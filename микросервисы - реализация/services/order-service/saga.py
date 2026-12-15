"""Оркестратор саги заказа подарка (ADR-001, docs/04-main-process.md).

Шаги:          HOLD_PAYMENT -> GET_RECIPIENT_ADDRESS -> PLACE_MARKETPLACE_ORDER -> CAPTURE_PAYMENT -> COMPLETED
Компенсации:   CANCEL_MARKETPLACE_ORDER -> RELEASE_PAYMENT или REFUND_PAYMENT -> COMPLETED (заказ FAILED/CANCELLED)

Состояние саги хранится в таблице saga_state, а не в памяти: после падения сервиса
фоновый обработчик находит незавершенные саги и повторяет текущий шаг с тем же
ключом идемпотентности (сценарий сбоя 2).
"""
import asyncio
import logging
import os
from datetime import timedelta

import httpx

from common.broker import add_to_outbox, make_event
from common.db import now
from common.web import money

log = logging.getLogger("saga")

SERVICE = "order-service"
PAYMENT_URL = os.environ["PAYMENT_SERVICE_URL"]
GROUP_URL = os.environ["GROUP_SERVICE_URL"]
MARKETPLACE_URL = os.environ["MARKETPLACE_URL"]
# бизнес-правило 7: паузы между повторами 1, 5, 30 секунд, затем компенсация
RETRY_DELAYS = [int(x) for x in os.getenv("RETRY_DELAYS", "1,5,30").split(",")]
# бизнес-правило 5: холд живет 30 минут
HOLD_TIMEOUT = timedelta(seconds=int(os.getenv("HOLD_TIMEOUT_SECONDS", "1800")))

FORWARD = ("HOLD_PAYMENT", "GET_RECIPIENT_ADDRESS", "PLACE_MARKETPLACE_ORDER", "CAPTURE_PAYMENT")

pool = None
http: httpx.AsyncClient | None = None
# адрес подопечного держим только в памяти на время саги, в order_db его нет
address_cache: dict[str, dict] = {}
# флаг для демонстрации сбоя 2 (включается через /internal/debug/...)
debug = {"crash_after_marketplace_order": False}


class Retry(Exception):
    """Временная недоступность. give_up_reason — причина компенсации, когда попытки кончатся
    (None — повторять, пока не сработает таймаут саги)."""

    def __init__(self, message: str, give_up_reason: str | None):
        super().__init__(message)
        self.give_up_reason = give_up_reason


class Compensate(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


async def call(method: str, url: str, give_up_reason: str | None, key: str | None = None,
               json: dict | None = None) -> httpx.Response:
    headers = {"Idempotency-Key": key} if key else {}
    try:
        resp = await http.request(method, url, json=json, headers=headers)
    except httpx.HTTPError as e:
        # не отвечает наш сервис (Payment, Group) — ждем его до таймаута саги (defense.md);
        # не отвечает внешняя система — повторы, затем компенсация (правило 7)
        internal = url.startswith((PAYMENT_URL, GROUP_URL))
        raise Retry(f"{url}: {type(e).__name__}", None if internal else give_up_reason)
    if resp.status_code >= 500:
        raise Retry(f"{url}: HTTP {resp.status_code}", give_up_reason)
    return resp


# ---------- работа с состоянием ----------

async def load(conn, order_id: str):
    return await conn.fetchrow(
        "SELECT o.*, s.step, s.attempts, s.next_attempt_at, s.cancel_requested "
        "FROM gift_orders o JOIN saga_state s ON s.gift_order_id = o.id WHERE o.id = $1", order_id)


async def update_order(conn, order_id: str, **fields) -> None:
    if not fields:
        return
    sets = ", ".join(f"{k} = ${i}" for i, k in enumerate(fields, start=2))
    await conn.execute(f"UPDATE gift_orders SET {sets}, updated_at = now() WHERE id = $1",
                       order_id, *fields.values())


async def set_step(conn, order_id: str, step: str) -> None:
    await conn.execute("UPDATE saga_state SET step = $2, attempts = 0, next_attempt_at = now(), "
                       "updated_at = now() WHERE gift_order_id = $1", order_id, step)


async def advance(order_id: str, step: str, **fields) -> None:
    """Результат шага и следующий шаг сохраняются одной транзакцией."""
    async with pool.acquire() as conn, conn.transaction():
        await update_order(conn, order_id, **fields)
        await set_step(conn, order_id, step)
    log.info("заказ %s: -> %s %s", order_id, step, fields.get("status", ""))


def order_event(event_type: str, o, **extra) -> dict:
    data = {"giftOrderId": o["id"], "groupId": o["group_id"], "santaParticipantId": o["santa_participant_id"]}
    if event_type != "order.gift-failed":
        data["recipientParticipantId"] = o["recipient_participant_id"]
    data.update(extra)
    return make_event(event_type, SERVICE, data, correlation_id=o["id"])


def next_compensation(o, done: str | None = None) -> str | None:
    if done is None and o["marketplace_order_id"]:
        return "CANCEL_MARKETPLACE_ORDER"
    if done in (None, "CANCEL_MARKETPLACE_ORDER") and o["payment_id"]:
        return "REFUND_PAYMENT" if o["status"] == "PAID" else "RELEASE_PAYMENT"
    return None


async def finalize(conn, o, reason: str) -> None:
    """Компенсации выполнены: заказ FAILED (или CANCELLED, если вышел участник) + событие в outbox."""
    status = "CANCELLED" if reason == "PARTICIPANT_LEFT" else "FAILED"
    await update_order(conn, o["id"], status=status, failure_reason=reason)
    await set_step(conn, o["id"], "COMPLETED")
    event_type = "order.gift-cancelled" if status == "CANCELLED" else "order.gift-failed"
    await add_to_outbox(conn, order_event(event_type, o, failureReason=reason))
    log.info("заказ %s: %s, причина %s", o["id"], status, reason)


async def start_compensation(o, reason: str) -> None:
    log.info("заказ %s: компенсация, причина %s", o["id"], reason)
    async with pool.acquire() as conn, conn.transaction():
        await update_order(conn, o["id"], failure_reason=reason)
        step = next_compensation(o)
        if step:
            await set_step(conn, o["id"], step)
        else:
            await finalize(conn, o, reason)


async def compensation_done(o, done: str) -> None:
    async with pool.acquire() as conn, conn.transaction():
        step = next_compensation(o, done)
        if step:
            await set_step(conn, o["id"], step)
        else:
            await finalize(conn, o, o["failure_reason"])


async def schedule_retry(o, err: Retry) -> None:
    attempts = o["attempts"] + 1
    if err.give_up_reason and attempts > len(RETRY_DELAYS):
        log.warning("заказ %s: шаг %s не удался после %s попыток", o["id"], o["step"], attempts)
        await start_compensation(o, err.give_up_reason)
        return
    delay = RETRY_DELAYS[min(attempts - 1, len(RETRY_DELAYS) - 1)]
    log.warning("заказ %s: шаг %s, попытка %s не удалась (%s), повтор через %s с",
                o["id"], o["step"], attempts, err, delay)
    await pool.execute("UPDATE saga_state SET attempts = $2, next_attempt_at = $3, updated_at = now() "
                       "WHERE gift_order_id = $1", o["id"], attempts, now() + timedelta(seconds=delay))


# ---------- прямые шаги ----------

async def hold_payment(o) -> None:
    resp = await call("POST", f"{PAYMENT_URL}/internal/payments/holds", "PAYMENT_PROVIDER_UNAVAILABLE",
                      key=f"hold-{o['id']}", json={
                          "giftOrderId": o["id"], "payerParticipantId": o["santa_participant_id"],
                          "amount": money(o["price_amount"], o["price_currency"]),
                          "paymentMethodToken": o["payment_method_token"]})
    if resp.status_code in (200, 201):
        await advance(o["id"], "GET_RECIPIENT_ADDRESS", status="PAYMENT_HELD", payment_id=resp.json()["id"])
    else:
        raise Compensate("PAYMENT_DECLINED")


async def fetch_address(o) -> dict:
    resp = await call("GET", f"{GROUP_URL}/internal/groups/{o['group_id']}/participants/"
                             f"{o['recipient_participant_id']}/address", None)
    if resp.status_code != 200:
        raise Compensate("PARTICIPANT_LEFT")  # подопечный вышел из группы
    address_cache[o["id"]] = resp.json()
    return address_cache[o["id"]]


async def get_recipient_address(o) -> None:
    await fetch_address(o)
    await advance(o["id"], "PLACE_MARKETPLACE_ORDER")


async def place_marketplace_order(o) -> None:
    # после перезапуска кэша нет — адрес запрашивается заново (чтение, повтор безопасен)
    recipient = address_cache.get(o["id"]) or await fetch_address(o)

    # бизнес-правило 10: проверить текущую цену и наличие
    resp = await call("GET", f"{MARKETPLACE_URL}/products/{o['product_id']}", "MARKETPLACE_UNAVAILABLE")
    if resp.status_code == 404 or not resp.json()["inStock"]:
        raise Compensate("OUT_OF_STOCK")
    price = resp.json()["price"]["amount"]
    if price > o["price_amount"]:
        raise Compensate("PRICE_CHANGED")

    resp = await call("POST", f"{MARKETPLACE_URL}/orders", "MARKETPLACE_UNAVAILABLE",
                      key=f"order-{o['id']}", json={
                          "productId": o["product_id"], "externalOrderId": o["id"],
                          "expectedPrice": money(price, o["price_currency"]),
                          "recipientName": recipient["displayName"],
                          "deliveryAddress": recipient["deliveryAddress"]})
    if resp.status_code in (200, 201):
        if debug["crash_after_marketplace_order"]:
            log.error("ИМИТАЦИЯ ПАДЕНИЯ: маркетплейс принял заказ %s, а ответ не сохранен",
                      resp.json()["orderId"])
            os._exit(1)
        address_cache.pop(o["id"], None)
        await advance(o["id"], "CAPTURE_PAYMENT", status="ORDERED",
                      marketplace_order_id=resp.json()["orderId"], price_amount=price)
    else:
        code = resp.json().get("code")
        raise Compensate(code if code in ("OUT_OF_STOCK", "PRICE_CHANGED") else "OUT_OF_STOCK")


async def capture_payment(o) -> None:
    # списываем ровно цену заказа; если она ниже холда, остаток размораживается
    resp = await call("POST", f"{PAYMENT_URL}/internal/payments/{o['payment_id']}/capture",
                      "PAYMENT_PROVIDER_UNAVAILABLE", key=f"capture-{o['id']}",
                      json={"amount": money(o["price_amount"], o["price_currency"])})
    if resp.status_code != 200:
        raise Compensate("PAYMENT_DECLINED")
    async with pool.acquire() as conn, conn.transaction():
        s = await conn.fetchrow("SELECT * FROM saga_state WHERE gift_order_id = $1 FOR UPDATE", o["id"])
        await update_order(conn, o["id"], status="PAID")
        if s["cancel_requested"]:
            # участник вышел, пока шло списание: сразу отменяем заказ с возвратом
            await set_step(conn, o["id"], "CANCEL_MARKETPLACE_ORDER")
        else:
            # одна транзакция: PAID, COMPLETED и событие в outbox
            await set_step(conn, o["id"], "COMPLETED")
            await add_to_outbox(conn, order_event("order.gift-ordered", o, productName=o["product_name"]))
    log.info("заказ %s: PAID, сага завершена", o["id"])


# ---------- компенсации ----------

async def cancel_marketplace_order(o) -> None:
    resp = await call("POST", f"{MARKETPLACE_URL}/orders/{o['marketplace_order_id']}/cancel", None,
                      key=f"cancel-{o['id']}")
    if resp.status_code != 200:
        log.warning("заказ %s: маркетплейс не отменил заказ (%s)", o["id"], resp.status_code)
    await compensation_done(o, "CANCEL_MARKETPLACE_ORDER")


async def release_payment(o) -> None:
    resp = await call("POST", f"{PAYMENT_URL}/internal/payments/{o['payment_id']}/release", None,
                      key=f"release-{o['id']}")
    if resp.status_code == 409:
        # холд мог быть уже списан (сервис упал, не сохранив PAID) — тогда нужен возврат
        payment = (await call("GET", f"{PAYMENT_URL}/internal/payments/{o['payment_id']}", None)).json()
        if payment.get("status") == "CAPTURED":
            await advance(o["id"], "REFUND_PAYMENT")
            return
    await compensation_done(o, "RELEASE_PAYMENT")


async def refund_payment(o) -> None:
    await call("POST", f"{PAYMENT_URL}/internal/payments/{o['payment_id']}/refund", None,
               key=f"refund-{o['id']}")
    await compensation_done(o, "REFUND_PAYMENT")


STEPS = {
    "HOLD_PAYMENT": hold_payment,
    "GET_RECIPIENT_ADDRESS": get_recipient_address,
    "PLACE_MARKETPLACE_ORDER": place_marketplace_order,
    "CAPTURE_PAYMENT": capture_payment,
    "CANCEL_MARKETPLACE_ORDER": cancel_marketplace_order,
    "RELEASE_PAYMENT": release_payment,
    "REFUND_PAYMENT": refund_payment,
}


# ---------- фоновый обработчик ----------

async def process(order_id: str) -> None:
    """Выполнять шаги саги одного заказа, пока она не завершится или не уйдет в ожидание."""
    while True:
        async with pool.acquire() as conn:
            o = await load(conn, order_id)
        if o is None or o["step"] == "COMPLETED" or o["next_attempt_at"] > now():
            return
        try:
            if o["step"] in FORWARD:
                if o["cancel_requested"]:
                    raise Compensate("PARTICIPANT_LEFT")
                if now() - o["created_at"] > HOLD_TIMEOUT:
                    raise Compensate("TIMEOUT")
            log.info("заказ %s: выполняем шаг %s", order_id, o["step"])
            await STEPS[o["step"]](o)
        except Compensate as c:
            await start_compensation(o, c.reason)
        except Retry as r:
            await schedule_retry(o, r)
            return


async def run(db_pool) -> None:
    global pool, http
    pool = db_pool
    http = httpx.AsyncClient(timeout=5)
    unfinished = await pool.fetchval("SELECT count(*) FROM saga_state WHERE step <> 'COMPLETED'")
    if unfinished:
        log.info("найдено незавершенных саг после запуска: %s, продолжаем их", unfinished)
    while True:
        try:
            rows = await pool.fetch("SELECT gift_order_id FROM saga_state WHERE step <> 'COMPLETED' "
                                    "AND next_attempt_at <= now() ORDER BY next_attempt_at LIMIT 20")
            for r in rows:
                await process(r["gift_order_id"])
        except Exception:  # noqa: BLE001
            log.exception("ошибка в обработчике саг")
        await asyncio.sleep(1)
