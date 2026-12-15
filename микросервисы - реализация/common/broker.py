"""События через RabbitMQ: конверт события, Transactional Outbox и идемпотентный потребитель.

ADR-002: exchange типа topic на каждый сервис-источник, routing key = тип события,
очередь потребителя <сервис>.<exchange>, очередь мертвых писем <очередь>.dlq.
ADR-003: событие пишется в outbox в той же транзакции, что и данные, фоновый цикл отправляет его.
ADR-004: потребитель записывает eventId в processed_events в той же транзакции, что и обработку.
"""
import asyncio
import json
import logging
import uuid
from typing import Awaitable, Callable

import aio_pika

from common.db import iso, now

log = logging.getLogger("broker")


def make_event(event_type: str, producer: str, data: dict, correlation_id: str | None = None) -> dict:
    return {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "occurredAt": iso(now()),
        "producer": producer,
        "correlationId": correlation_id or str(uuid.uuid4()),
        "data": data,
    }


async def add_to_outbox(conn, event: dict) -> None:
    """Вызывать внутри транзакции, в которой меняются данные."""
    await conn.execute(
        "INSERT INTO outbox (event_id, event_type, payload) VALUES ($1, $2, $3)",
        event["eventId"], event["eventType"], event,
    )


def exchange_for(event_type: str) -> str:
    # order.gift-shipped -> order.events
    return event_type.split(".")[0] + ".events"


class Broker:
    """Подключение к RabbitMQ с переподключением.

    run() — фоновый цикл: подключиться, подписаться на очереди, ждать обрыва
    соединения, после обрыва подключиться заново. Сервис при этом продолжает
    отвечать на HTTP-запросы: без брокера задерживаются только события,
    а неотправленные события ждут в outbox.
    """

    def __init__(self, url: str, service_name: str):
        self.url = url
        self.service = service_name
        self.connection: aio_pika.abc.AbstractConnection | None = None
        self.publish_channel: aio_pika.abc.AbstractChannel | None = None
        self.exchanges: dict[str, aio_pika.abc.AbstractExchange] = {}
        self.subscriptions: list[tuple] = []

    def subscribe(self, pool, exchange_name: str, routing_keys: list[str],
                  handler: Callable[[object, dict], Awaitable[None]]) -> None:
        """Запомнить подписку: она создается при каждом подключении."""
        self.subscriptions.append((pool, exchange_name, routing_keys, handler))

    async def run(self, publisher: bool = True) -> None:
        while True:
            try:
                self.connection = await aio_pika.connect(self.url)
                if publisher:
                    self.exchanges = {}
                    self.publish_channel = await self.connection.channel(publisher_confirms=True)
                for subscription in self.subscriptions:
                    await self._consume(*subscription)
                log.info("подключились к RabbitMQ")
                # connected сбрасывается, когда брокер разорвал соединение (is_closed — только при нашем close)
                while self.connection.connected.is_set():
                    await asyncio.sleep(1)
                log.warning("соединение с RabbitMQ потеряно, переподключаемся")
            except Exception as e:  # noqa: BLE001
                log.warning("RabbitMQ недоступен (%s), повторим через 3 с", e)
            self.publish_channel = None
            if self.connection and not self.connection.is_closed:
                await self.connection.close()
            await asyncio.sleep(3)

    async def close(self) -> None:
        if self.connection and not self.connection.is_closed:
            await self.connection.close()

    # ---------- публикация из outbox ----------

    async def run_outbox(self, pool, interval: float = 1.0) -> None:
        while True:
            try:
                if self.publish_channel is not None:
                    await self._publish_pending(pool)
                    await pool.execute("DELETE FROM outbox WHERE sent_at < now() - interval '7 days'")
            except Exception as e:  # noqa: BLE001
                # брокер недоступен: события остаются в outbox и уйдут после переподключения
                log.warning("не удалось отправить события из outbox (%s), повторим", e)
                await asyncio.sleep(3)
            await asyncio.sleep(interval)

    async def _publish_pending(self, pool) -> None:
        rows = await pool.fetch("SELECT event_id, event_type, payload FROM outbox "
                                "WHERE sent_at IS NULL ORDER BY created_at LIMIT 100")
        for row in rows:
            name = exchange_for(row["event_type"])
            if name not in self.exchanges:
                self.exchanges[name] = await self.publish_channel.declare_exchange(
                    name, aio_pika.ExchangeType.TOPIC, durable=True)
            await self.exchanges[name].publish(
                aio_pika.Message(
                    body=json.dumps(row["payload"], ensure_ascii=False).encode(),
                    content_type="application/json",
                    message_id=str(row["event_id"]),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=row["event_type"],
            )
            # подтверждение брокера получено (publisher confirms), помечаем отправленным
            await pool.execute("UPDATE outbox SET sent_at = now() WHERE event_id = $1", row["event_id"])
            log.info("отправлено событие %s (%s)", row["event_type"], row["event_id"])

    # ---------- потребление ----------

    async def _consume(self, pool, exchange_name: str, routing_keys: list[str],
                       handler: Callable[[object, dict], Awaitable[None]]) -> None:
        channel = await self.connection.channel()
        # следующее сообщение — только после ack предыдущего: события одной очереди обрабатываются по порядку
        await channel.set_qos(prefetch_count=1)
        exchange = await channel.declare_exchange(exchange_name, aio_pika.ExchangeType.TOPIC, durable=True)
        queue_name = f"{self.service}.{exchange_name}"
        await channel.declare_queue(queue_name + ".dlq", durable=True)
        queue = await channel.declare_queue(queue_name, durable=True, arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": queue_name + ".dlq",
        })
        for key in routing_keys:
            await queue.bind(exchange, routing_key=key)

        async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            try:
                event = json.loads(message.body)
                async with pool.acquire() as conn, conn.transaction():
                    inserted = await conn.fetchval(
                        "INSERT INTO processed_events (event_id) VALUES ($1) "
                        "ON CONFLICT DO NOTHING RETURNING event_id", event["eventId"])
                    if inserted is None:
                        log.info("повтор события %s (%s), пропускаем", event["eventType"], event["eventId"])
                    else:
                        log.info("получено событие %s (%s)", event["eventType"], event["eventId"])
                        await handler(conn, event)
                await message.ack()  # подтверждаем только после коммита
            except Exception:  # noqa: BLE001
                log.exception("ошибка обработки сообщения")
                try:
                    # первая неудача — вернуть в очередь, повторная — в .dlq
                    await message.nack(requeue=not message.redelivered)
                except Exception:  # noqa: BLE001
                    pass  # соединение уже разорвано: брокер сам вернет сообщение в очередь

        await queue.consume(on_message)
        log.info("слушаем очередь %s: %s", queue_name, ", ".join(routing_keys))
