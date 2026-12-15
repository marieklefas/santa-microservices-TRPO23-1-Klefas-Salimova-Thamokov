"""Notification Service: уведомления в Telegram и на почту (ответственный: Анзор).

REST API нет, сервис только потребляет события. Уведомление сначала сохраняется
со статусом PENDING (в той же транзакции, что и обработка события), а отдельный
цикл его отправляет. Если канал недоступен, уведомление остается PENDING и
отправляется повторно. Telegram и SMTP в учебной версии эмулируются записью в лог.
"""
import asyncio
import logging
import os
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI

from common import web
from common.broker import Broker
from common.db import PROCESSED_EVENTS_SQL, create_pool

SERVICE = "notification-service"
web.setup_logging(SERVICE)
log = logging.getLogger("notify")

# каналы, которые «лежат» (для демонстрации): например CHANNELS_DOWN=TELEGRAM
CHANNELS_DOWN = {c.strip() for c in os.getenv("CHANNELS_DOWN", "").split(",") if c.strip()}

SCHEMA = PROCESSED_EVENTS_SQL + """
-- копия контактов из group.participant-joined
CREATE TABLE IF NOT EXISTS contacts (
    participant_id    uuid PRIMARY KEY,
    group_id          uuid NOT NULL,
    display_name      text NOT NULL,
    email             text NOT NULL,
    telegram_chat_id  text,
    active            boolean NOT NULL DEFAULT true
);
CREATE TABLE IF NOT EXISTS notifications (
    id               uuid PRIMARY KEY,
    participant_id   uuid NOT NULL,
    channel          text NOT NULL,
    type             text NOT NULL,
    text             text NOT NULL,
    status           text NOT NULL,
    source_event_id  uuid NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    sent_at          timestamptz
);
"""

REASONS = {
    "OUT_OF_STOCK": "товар закончился",
    "PAYMENT_DECLINED": "банк отклонил оплату",
    "MARKETPLACE_UNAVAILABLE": "маркетплейс недоступен",
    "PAYMENT_PROVIDER_UNAVAILABLE": "платежный сервис недоступен",
    "PRICE_CHANGED": "товар подорожал",
    "TIMEOUT": "заказ не успел оформиться",
    "PARTICIPANT_LEFT": "участник вышел из игры",
}

broker = Broker(os.environ["RABBITMQ_URL"], SERVICE)
pool = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await create_pool(os.environ["DATABASE_URL"], SCHEMA)
    broker.subscribe(pool, "group.events", ["group.participant-joined", "group.participant-left"], on_event)
    broker.subscribe(pool, "draw.events", ["draw.completed", "draw.reassigned"], on_event)
    broker.subscribe(pool, "order.events", ["order.*"], on_event)
    tasks = [asyncio.create_task(broker.run(publisher=False)), asyncio.create_task(send_loop())]
    yield
    for t in tasks:
        t.cancel()
    await broker.close()
    await pool.close()


app = FastAPI(title="Notification Service", lifespan=lifespan)
web.install(app)


async def notify(conn, event: dict, participant_id: str, ntype: str, text: str) -> None:
    contact = await conn.fetchrow("SELECT * FROM contacts WHERE participant_id = $1", participant_id)
    if contact is None:
        log.warning("нет контактов участника %s, уведомление %s пропущено", participant_id, ntype)
        return
    channels = ["EMAIL"] + (["TELEGRAM"] if contact["telegram_chat_id"] else [])
    for channel in channels:
        await conn.execute("INSERT INTO notifications (id, participant_id, channel, type, text, status, "
                           "source_event_id) VALUES ($1, $2, $3, $4, $5, 'PENDING', $6)",
                           str(uuid.uuid4()), participant_id, channel, ntype, text, event["eventId"])


async def on_event(conn, event: dict) -> None:
    d, t = event["data"], event["eventType"]
    if t == "group.participant-joined":
        await conn.execute("INSERT INTO contacts (participant_id, group_id, display_name, email, telegram_chat_id) "
                           "VALUES ($1, $2, $3, $4, $5) ON CONFLICT (participant_id) DO UPDATE "
                           "SET email = EXCLUDED.email, telegram_chat_id = EXCLUDED.telegram_chat_id",
                           d["participantId"], d["groupId"], d["displayName"], d["email"], d["telegramChatId"])
        await notify(conn, event, d["participantId"], "WELCOME", "Вы вступили в игру «Тайный Санта»")
    elif t == "group.participant-left":
        await conn.execute("UPDATE contacts SET active = false WHERE participant_id = $1", d["participantId"])
    elif t == "draw.completed":
        for p in d["pairs"]:
            await notify(conn, event, p["santaParticipantId"], "DRAW_RESULT",
                         f"Жеребьевка проведена! Ваш подопечный: {p['recipientDisplayName']}")
    elif t == "draw.reassigned":
        await notify(conn, event, d["santaParticipantId"], "RECIPIENT_CHANGED",
                     f"Ваш подопечный вышел из игры. Новый подопечный: {d['newRecipientDisplayName']}")
    elif t == "order.gift-ordered":
        await notify(conn, event, d["santaParticipantId"], "GIFT_ORDERED",
                     f"Подарок «{d['productName']}» для подопечного заказан и оплачен")
    elif t == "order.gift-failed":
        reason = REASONS.get(d["failureReason"], d["failureReason"])
        await notify(conn, event, d["santaParticipantId"], "CHOOSE_ANOTHER_GIFT",
                     f"Заказ не удался ({reason}), деньги не списаны. Выберите подарок заново")
    elif t == "order.gift-cancelled":
        await notify(conn, event, d["santaParticipantId"], "GIFT_CANCELLED",
                     "Заказ подарка отменен, потому что участник вышел из игры. Деньги вернутся на карту")
    elif t == "order.gift-shipped":
        await notify(conn, event, d["recipientParticipantId"], "GIFT_ON_THE_WAY",
                     "К вам едет подарок от Тайного Санты!")
    elif t == "order.gift-delivered":
        await notify(conn, event, d["recipientParticipantId"], "GIFT_DELIVERED", "Подарок доставлен!")
        await notify(conn, event, d["santaParticipantId"], "GIFT_DELIVERED", "Ваш подарок доставлен подопечному")


async def send(channel: str, contact, text: str) -> None:
    """Эмуляция Telegram Bot API и SMTP."""
    if channel in CHANNELS_DOWN:
        raise ConnectionError(f"{channel} недоступен")
    address = contact["email"] if channel == "EMAIL" else f"chat {contact['telegram_chat_id']}"
    log.info("[%s -> %s, %s] %s", channel, contact["display_name"], address, text)


async def send_loop() -> None:
    while True:
        try:
            rows = await pool.fetch(
                "SELECT n.*, c.display_name, c.email, c.telegram_chat_id FROM notifications n "
                "JOIN contacts c ON c.participant_id = n.participant_id "
                "WHERE n.status = 'PENDING' ORDER BY n.created_at LIMIT 50")
            for n in rows:
                try:
                    await send(n["channel"], n, n["text"])
                    await pool.execute("UPDATE notifications SET status = 'SENT', sent_at = now() WHERE id = $1",
                                       n["id"])
                except ConnectionError as e:
                    log.warning("уведомление %s не отправлено (%s), повторим позже", n["id"], e)
        except Exception:  # noqa: BLE001
            log.exception("ошибка отправки уведомлений")
        await asyncio.sleep(2)
