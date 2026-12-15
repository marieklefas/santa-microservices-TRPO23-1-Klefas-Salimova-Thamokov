"""Order Service: выбор и заказ подарка, оркестратор саги (ответственный: Алиса)."""
import asyncio
import hashlib
import hmac
import json
import os
import uuid
from contextlib import asynccontextmanager

import asyncpg
import httpx
from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from common import web
from common.broker import Broker, add_to_outbox
from common.db import OUTBOX_SQL, PROCESSED_EVENTS_SQL, create_pool, iso
from common.web import ApiError, money, user_id

web.setup_logging("order-service")

from service import saga  # noqa: E402  (после настройки логов)

SERVICE = "order-service"
MARKETPLACE_URL = os.environ["MARKETPLACE_URL"]
WEBHOOK_SECRET = os.environ["MARKETPLACE_WEBHOOK_SECRET"]
ACTIVE = ("PENDING", "PAYMENT_HELD", "ORDERED", "PAID", "SHIPPED")  # бизнес-правило 3

SCHEMA = OUTBOX_SQL + PROCESSED_EVENTS_SQL + """
CREATE TABLE IF NOT EXISTS gift_orders (
    id                        uuid PRIMARY KEY,
    group_id                  uuid NOT NULL,
    santa_participant_id      uuid NOT NULL,
    santa_user_id             uuid NOT NULL,
    recipient_participant_id  uuid NOT NULL,
    product_id                text NOT NULL,
    product_name              text NOT NULL,
    price_amount              bigint NOT NULL,
    price_currency            text NOT NULL,
    payment_method_token      text NOT NULL,
    payment_id                uuid,
    marketplace_order_id      text,
    status                    text NOT NULL,
    failure_reason            text,
    created_at                timestamptz NOT NULL DEFAULT now(),
    updated_at                timestamptz NOT NULL DEFAULT now()
);
-- у Санты в группе только один активный заказ, даже при одновременных запросах
CREATE UNIQUE INDEX IF NOT EXISTS gift_orders_one_active ON gift_orders (group_id, santa_participant_id)
    WHERE status IN ('PENDING', 'PAYMENT_HELD', 'ORDERED', 'PAID', 'SHIPPED');
CREATE INDEX IF NOT EXISTS gift_orders_marketplace ON gift_orders (marketplace_order_id);

-- состояние саги: текущий шаг, повторы, флаг отмены
CREATE TABLE IF NOT EXISTS saga_state (
    gift_order_id     uuid PRIMARY KEY REFERENCES gift_orders(id),
    step              text NOT NULL,
    attempts          int NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    cancel_requested  boolean NOT NULL DEFAULT false,
    updated_at        timestamptz NOT NULL DEFAULT now()
);

-- ключи идемпотентности createGiftOrder (ADR-004)
CREATE TABLE IF NOT EXISTS idempotency_keys (
    user_id        uuid NOT NULL,
    key            text NOT NULL,
    request_hash   text NOT NULL,
    gift_order_id  uuid NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);

-- копии данных из событий
CREATE TABLE IF NOT EXISTS group_members (
    group_id        uuid NOT NULL,
    participant_id  uuid NOT NULL,
    user_id         uuid NOT NULL,
    display_name    text NOT NULL,
    active          boolean NOT NULL DEFAULT true,
    PRIMARY KEY (group_id, participant_id)
);
CREATE TABLE IF NOT EXISTS group_budgets (
    group_id  uuid PRIMARY KEY,
    amount    bigint NOT NULL,
    currency  text NOT NULL
);
CREATE TABLE IF NOT EXISTS assignments (
    group_id                  uuid NOT NULL,
    santa_participant_id      uuid NOT NULL,
    recipient_participant_id  uuid NOT NULL,
    PRIMARY KEY (group_id, santa_participant_id)
);
"""

broker = Broker(os.environ["RABBITMQ_URL"], SERVICE)
pool = None
http: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, http
    pool = await create_pool(os.environ["DATABASE_URL"], SCHEMA)
    http = httpx.AsyncClient(base_url=MARKETPLACE_URL, timeout=5)
    broker.subscribe(pool, "group.events", ["group.registration-closed", "group.participant-left"],
                     on_group_event)
    broker.subscribe(pool, "draw.events", ["draw.completed", "draw.reassigned"], on_draw_event)
    tasks = [asyncio.create_task(broker.run()), asyncio.create_task(broker.run_outbox(pool)),
             asyncio.create_task(saga.run(pool))]
    yield
    for t in tasks:
        t.cancel()
    await http.aclose()
    await broker.close()
    await pool.close()


app = FastAPI(title="Order Service", lifespan=lifespan)
web.install(app)


class CreateGiftOrderRequest(BaseModel):
    productId: str
    paymentMethodToken: str


def order_json(o) -> dict:
    """Заказ глазами Санты: без адреса и внутренних полей саги."""
    return {"id": o["id"], "groupId": o["group_id"], "recipientParticipantId": o["recipient_participant_id"],
            "productId": o["product_id"], "productName": o["product_name"],
            "price": money(o["price_amount"], o["price_currency"]), "status": o["status"],
            "failureReason": o["failure_reason"], "createdAt": iso(o["created_at"]),
            "updatedAt": iso(o["updated_at"])}


def product_json(p) -> dict:
    return {"productId": p["productId"], "name": p["name"], "price": p["price"],
            "imageUrl": p.get("imageUrl"), "inStock": p["inStock"]}


async def get_member(conn, group_id: str, uid: str):
    try:
        uuid.UUID(group_id)
    except ValueError:
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена")
    m = await conn.fetchrow("SELECT * FROM group_members WHERE group_id = $1 AND user_id = $2 AND active",
                            group_id, uid)
    if m is None:
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена или регистрация в ней еще не закрыта")
    return m


async def marketplace_get(path: str, params: dict | None = None) -> httpx.Response:
    try:
        resp = await http.get(path, params=params)
    except httpx.HTTPError:
        raise ApiError(503, "SERVICE_UNAVAILABLE", "Маркетплейс недоступен, повторите позже")
    if resp.status_code >= 500:
        raise ApiError(503, "SERVICE_UNAVAILABLE", "Маркетплейс недоступен, повторите позже")
    return resp


# ---------- REST API ----------

@app.get("/api/v1/groups/{group_id}/catalog/products")
async def search_products(group_id: str, query: str = "", page: int = 1, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        await get_member(conn, group_id, uid)
        budget = await conn.fetchrow("SELECT * FROM group_budgets WHERE group_id = $1", group_id)
    resp = await marketplace_get("/products", {"query": query, "maxPrice": budget["amount"], "page": page})
    data = resp.json()
    return {"items": [product_json(p) for p in data["items"]], "page": data["page"],
            "totalPages": data["totalPages"]}


@app.post("/api/v1/groups/{group_id}/gift-orders", status_code=202)
async def create_gift_order(group_id: str, body: CreateGiftOrderRequest, idempotency_key: str = Header(...),
                            uid: str = Depends(user_id)):
    request_hash = hashlib.sha256(json.dumps(body.model_dump(), sort_keys=True).encode()).hexdigest()
    async with pool.acquire() as conn:
        santa = await get_member(conn, group_id, uid)

        # повтор запроса с тем же ключом возвращает тот же заказ
        saved = await conn.fetchrow("SELECT * FROM idempotency_keys WHERE user_id = $1 AND key = $2",
                                    uid, idempotency_key)
        if saved:
            if saved["request_hash"] != request_hash:
                raise ApiError(422, "IDEMPOTENCY_KEY_REUSED", "Ключ уже использован с другим телом запроса")
            o = await conn.fetchrow("SELECT * FROM gift_orders WHERE id = $1", saved["gift_order_id"])
            return JSONResponse(status_code=202, content=order_json(o))

        pair = await conn.fetchrow("SELECT * FROM assignments WHERE group_id = $1 AND santa_participant_id = $2",
                                   group_id, santa["participant_id"])
        if pair is None:
            raise ApiError(409, "DRAW_NOT_COMPLETED", "Жеребьевки еще не было")
        active = await conn.fetchval("SELECT 1 FROM gift_orders WHERE group_id = $1 AND santa_participant_id = $2 "
                                     "AND status = ANY($3::text[])", group_id, santa["participant_id"], list(ACTIVE))
        if active:
            raise ApiError(409, "GIFT_ORDER_ALREADY_EXISTS", "У вас уже есть активный заказ в этой группе")
        budget = await conn.fetchrow("SELECT * FROM group_budgets WHERE group_id = $1", group_id)

    resp = await marketplace_get(f"/products/{body.productId}")
    if resp.status_code == 404 or not resp.json()["inStock"]:
        raise ApiError(409, "OUT_OF_STOCK", "Товар закончился")
    product = resp.json()
    if product["price"]["amount"] > budget["amount"]:  # бизнес-правило 2
        raise ApiError(422, "PRICE_EXCEEDS_BUDGET", "Товар дороже бюджета группы")

    order_id = str(uuid.uuid4())
    try:
        async with pool.acquire() as conn, conn.transaction():
            o = await conn.fetchrow(
                "INSERT INTO gift_orders (id, group_id, santa_participant_id, santa_user_id, recipient_participant_id, "
                "product_id, product_name, price_amount, price_currency, payment_method_token, status) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'PENDING') RETURNING *",
                order_id, group_id, santa["participant_id"], uid, pair["recipient_participant_id"],
                product["productId"], product["name"], product["price"]["amount"], product["price"]["currency"],
                body.paymentMethodToken)
            await conn.execute("INSERT INTO saga_state (gift_order_id, step) VALUES ($1, 'HOLD_PAYMENT')", order_id)
            await conn.execute("INSERT INTO idempotency_keys (user_id, key, request_hash, gift_order_id) "
                               "VALUES ($1, $2, $3, $4)", uid, idempotency_key, request_hash, order_id)
    except asyncpg.UniqueViolationError:
        raise ApiError(409, "GIFT_ORDER_ALREADY_EXISTS", "У вас уже есть активный заказ в этой группе")
    # дальше сага выполняется в фоне (saga.run)
    return JSONResponse(status_code=202, content=order_json(o))


@app.get("/api/v1/groups/{group_id}/gift-orders/my")
async def get_my_gift_order(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        santa = await get_member(conn, group_id, uid)
        o = await conn.fetchrow("SELECT * FROM gift_orders WHERE group_id = $1 AND santa_participant_id = $2 "
                                "ORDER BY created_at DESC LIMIT 1", group_id, santa["participant_id"])
    if o is None:
        raise ApiError(404, "GIFT_ORDER_NOT_FOUND", "Заказа еще нет")
    return order_json(o)


@app.get("/api/v1/gift-orders/{gift_order_id}")
async def get_gift_order(gift_order_id: str, uid: str = Depends(user_id)):
    try:
        uuid.UUID(gift_order_id)
    except ValueError:
        raise ApiError(404, "GIFT_ORDER_NOT_FOUND", "Заказ не найден")
    o = await pool.fetchrow("SELECT * FROM gift_orders WHERE id = $1 AND santa_user_id = $2", gift_order_id, uid)
    if o is None:
        raise ApiError(404, "GIFT_ORDER_NOT_FOUND", "Заказ не найден")
    return order_json(o)


@app.post("/webhooks/marketplace")
async def handle_marketplace_webhook(request: Request, x_signature: str = Header(...)):
    raw = await request.body()
    expected = hmac.new(WEBHOOK_SECRET.encode(), raw, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, x_signature):
        raise ApiError(401, "INVALID_SIGNATURE", "Неверная подпись")
    hook = json.loads(raw)
    transitions = {"ORDER_SHIPPED": ("PAID", "SHIPPED", "order.gift-shipped"),
                   "ORDER_DELIVERED": ("SHIPPED", "DELIVERED", "order.gift-delivered")}
    if hook["eventType"] not in transitions:
        return {"status": "ignored"}
    from_status, to_status, event_type = transitions[hook["eventType"]]

    async with pool.acquire() as conn, conn.transaction():
        o = await conn.fetchrow("SELECT * FROM gift_orders WHERE marketplace_order_id = $1 FOR UPDATE",
                                hook["marketplaceOrderId"])
        if o is None:
            raise ApiError(404, "GIFT_ORDER_NOT_FOUND", "Заказ не найден")
        # дедупликация вебхуков по webhookId (маркетплейс повторяет их до ответа 200)
        new = await conn.fetchval("INSERT INTO processed_events (event_id) VALUES ($1) "
                                  "ON CONFLICT DO NOTHING RETURNING event_id", "webhook-" + hook["webhookId"])
        if new and o["status"] == from_status:
            await conn.execute("UPDATE gift_orders SET status = $2, updated_at = now() WHERE id = $1",
                               o["id"], to_status)
            await add_to_outbox(conn, saga.order_event(event_type, o))
            saga.log.info("заказ %s: %s (вебхук маркетплейса)", o["id"], to_status)
    return {"status": "ok"}


@app.post("/internal/debug/crash-after-marketplace-order", include_in_schema=False)
async def debug_crash():
    """Только для демонстрации сбоя 2: следующий заказ упадет после ответа маркетплейса."""
    saga.debug["crash_after_marketplace_order"] = True
    return {"status": "armed"}


# ---------- обработчики событий ----------

async def on_group_event(conn, event: dict) -> None:
    d = event["data"]
    if event["eventType"] == "group.registration-closed":
        for p in d["participants"]:
            await conn.execute("INSERT INTO group_members (group_id, participant_id, user_id, display_name) "
                               "VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                               d["groupId"], p["participantId"], p["userId"], p["displayName"])
        await conn.execute("INSERT INTO group_budgets (group_id, amount, currency) VALUES ($1, $2, $3) "
                           "ON CONFLICT DO NOTHING", d["groupId"], d["budget"]["amount"], d["budget"]["currency"])
    elif event["eventType"] == "group.participant-left":
        await cancel_orders_of_left_participant(conn, d["groupId"], d["participantId"])


async def cancel_orders_of_left_participant(conn, group_id: str, x: str) -> None:
    """Сбой 3: отменить незавершенные заказы, где X — Санта или подопечный (бизнес-правило 6)."""
    await conn.execute("UPDATE group_members SET active = false WHERE group_id = $1 AND participant_id = $2",
                       group_id, x)
    rows = await conn.fetch(
        "SELECT o.id, o.status, s.step FROM gift_orders o JOIN saga_state s ON s.gift_order_id = o.id "
        "WHERE o.group_id = $1 AND (o.santa_participant_id = $2 OR o.recipient_participant_id = $2) "
        "AND o.status IN ('PENDING', 'PAYMENT_HELD', 'ORDERED', 'PAID') FOR UPDATE OF s", group_id, x)
    for r in rows:
        if r["step"] == "COMPLETED" and r["status"] == "PAID":
            # сага уже завершена: запускаем компенсацию (отмена на маркетплейсе + возврат)
            await conn.execute("UPDATE gift_orders SET failure_reason = 'PARTICIPANT_LEFT' WHERE id = $1", r["id"])
            await conn.execute("UPDATE saga_state SET step = 'CANCEL_MARKETPLACE_ORDER', attempts = 0, "
                               "next_attempt_at = now() WHERE gift_order_id = $1", r["id"])
        elif r["step"] in saga.FORWARD:
            # сага идет: обработчик саги увидит флаг перед следующим шагом
            await conn.execute("UPDATE saga_state SET cancel_requested = true, next_attempt_at = now() "
                               "WHERE gift_order_id = $1", r["id"])
        saga.log.info("заказ %s: участник %s вышел, заказ будет отменен", r["id"], x)
    # SHIPPED не отменяем: подарок уже в пути (см. «Редкая гонка» в 04-main-process.md)


async def on_draw_event(conn, event: dict) -> None:
    d = event["data"]
    if event["eventType"] == "draw.completed":
        for p in d["pairs"]:
            await conn.execute("INSERT INTO assignments (group_id, santa_participant_id, recipient_participant_id) "
                               "VALUES ($1, $2, $3) ON CONFLICT (group_id, santa_participant_id) "
                               "DO UPDATE SET recipient_participant_id = EXCLUDED.recipient_participant_id",
                               d["groupId"], p["santaParticipantId"], p["recipientParticipantId"])
    elif event["eventType"] == "draw.reassigned":
        await conn.execute("DELETE FROM assignments WHERE group_id = $1 AND santa_participant_id = $2",
                           d["groupId"], d["leftParticipantId"])
        await conn.execute("INSERT INTO assignments (group_id, santa_participant_id, recipient_participant_id) "
                           "VALUES ($1, $2, $3) ON CONFLICT (group_id, santa_participant_id) "
                           "DO UPDATE SET recipient_participant_id = EXCLUDED.recipient_participant_id",
                           d["groupId"], d["santaParticipantId"], d["newRecipientParticipantId"])
