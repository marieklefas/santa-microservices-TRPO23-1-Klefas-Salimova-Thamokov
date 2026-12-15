"""Group Service: группы, участники, адреса доставки (ответственный: Анзор)."""
import asyncio
import os
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import Depends, FastAPI, Response
from pydantic import BaseModel, Field

from common import web
from common.broker import Broker, add_to_outbox, make_event
from common.db import OUTBOX_SQL, PROCESSED_EVENTS_SQL, create_pool, iso, now
from common.web import ApiError, money, user_id

SERVICE = "group-service"
web.setup_logging(SERVICE)

SCHEMA = OUTBOX_SQL + PROCESSED_EVENTS_SQL + """
CREATE TABLE IF NOT EXISTS groups (
    id                        uuid PRIMARY KEY,
    name                      text NOT NULL,
    organizer_participant_id  uuid NOT NULL,
    invite_code               text NOT NULL,
    budget_amount             bigint NOT NULL,
    budget_currency           text NOT NULL,
    registration_deadline     timestamptz NOT NULL,
    gift_deadline             timestamptz NOT NULL,
    status                    text NOT NULL,
    created_at                timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS participants (
    id                uuid PRIMARY KEY,
    group_id          uuid NOT NULL REFERENCES groups(id),
    user_id           uuid NOT NULL,
    display_name      text NOT NULL,
    email             text NOT NULL,
    telegram_chat_id  text,
    delivery_address  jsonb NOT NULL,
    status            text NOT NULL,
    joined_at         timestamptz NOT NULL DEFAULT now(),
    left_at           timestamptz,
    UNIQUE (group_id, user_id)
);
-- копия из события order.gift-shipped (бизнес-правило 8)
CREATE TABLE IF NOT EXISTS shipped_gifts (
    gift_order_id             uuid PRIMARY KEY,
    group_id                  uuid NOT NULL,
    santa_participant_id      uuid NOT NULL,
    recipient_participant_id  uuid NOT NULL
);
"""


# ---------- модели запросов ----------

class Money(BaseModel):
    amount: int = Field(gt=0)
    currency: str = "RUB"


class DeliveryAddress(BaseModel):
    postalCode: str
    city: str
    street: str
    house: str
    apartment: str | None = None
    phone: str


class ParticipantData(BaseModel):
    displayName: str
    email: str
    telegramChatId: str | None = None
    deliveryAddress: DeliveryAddress


class CreateGroupRequest(BaseModel):
    name: str
    budget: Money
    registrationDeadline: datetime
    giftDeadline: datetime
    organizer: ParticipantData


class JoinGroupRequest(ParticipantData):
    inviteCode: str


# ---------- запуск ----------

broker = Broker(os.environ["RABBITMQ_URL"], SERVICE)
pool = None


async def finish_groups_loop():
    """Группа переходит в FINISHED, когда наступил giftDeadline."""
    while True:
        await pool.execute("UPDATE groups SET status = 'FINISHED' "
                           "WHERE status <> 'FINISHED' AND gift_deadline < now()")
        await asyncio.sleep(30)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await create_pool(os.environ["DATABASE_URL"], SCHEMA)
    broker.subscribe(pool, "draw.events", ["draw.completed"], on_draw_completed)
    broker.subscribe(pool, "order.events", ["order.gift-shipped"], on_gift_shipped)
    tasks = [asyncio.create_task(broker.run()), asyncio.create_task(broker.run_outbox(pool)),
             asyncio.create_task(finish_groups_loop())]
    yield
    for t in tasks:
        t.cancel()
    await broker.close()
    await pool.close()


app = FastAPI(title="Group Service", lifespan=lifespan)
web.install(app)


# ---------- вспомогательное ----------

def group_json(g, for_organizer: bool) -> dict:
    data = {
        "id": g["id"], "name": g["name"],
        "organizerParticipantId": g["organizer_participant_id"],
        "budget": money(g["budget_amount"], g["budget_currency"]),
        "registrationDeadline": iso(g["registration_deadline"]),
        "giftDeadline": iso(g["gift_deadline"]),
        "status": g["status"], "createdAt": iso(g["created_at"]),
    }
    if for_organizer:
        data["inviteCode"] = g["invite_code"]  # код видит только организатор
    return data


def participant_json(p) -> dict:
    return {
        "id": p["id"], "groupId": p["group_id"], "userId": p["user_id"],
        "displayName": p["display_name"], "email": p["email"],
        "telegramChatId": p["telegram_chat_id"], "deliveryAddress": p["delivery_address"],
        "status": p["status"], "joinedAt": iso(p["joined_at"]), "leftAt": iso(p["left_at"]),
    }


def joined_event(p) -> dict:
    return make_event("group.participant-joined", SERVICE, {
        "groupId": p["group_id"], "participantId": p["id"], "userId": p["user_id"],
        "displayName": p["display_name"], "email": p["email"], "telegramChatId": p["telegram_chat_id"],
    }, correlation_id=p["group_id"])


async def insert_participant(conn, group_id: str, uid: str, data: ParticipantData):
    return await conn.fetchrow(
        "INSERT INTO participants (id, group_id, user_id, display_name, email, telegram_chat_id, "
        "delivery_address, status) VALUES ($1, $2, $3, $4, $5, $6, $7, 'ACTIVE') RETURNING *",
        str(uuid.uuid4()), group_id, uid, data.displayName, data.email, data.telegramChatId,
        data.deliveryAddress.model_dump())


async def get_group_or_404(conn, group_id: str):
    try:
        uuid.UUID(group_id)
    except ValueError:
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена")
    g = await conn.fetchrow("SELECT * FROM groups WHERE id = $1", group_id)
    if g is None:
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена")
    return g


async def get_member_or_404(conn, group_id: str, uid: str, active_only: bool = False):
    p = await conn.fetchrow("SELECT * FROM participants WHERE group_id = $1 AND user_id = $2", group_id, uid)
    if p is None or (active_only and p["status"] != "ACTIVE"):
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена или вы в ней не состоите")
    return p


# ---------- REST API ----------

@app.post("/api/v1/groups", status_code=201)
async def create_group(body: CreateGroupRequest, uid: str = Depends(user_id)):
    group_id = str(uuid.uuid4())
    invite_code = f"SNOW-{random.randint(1000, 9999)}"
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO groups (id, name, organizer_participant_id, invite_code, budget_amount, "
            "budget_currency, registration_deadline, gift_deadline, status) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'OPEN')",
            group_id, body.name, str(uuid.uuid4()), invite_code, body.budget.amount,
            body.budget.currency, body.registrationDeadline, body.giftDeadline)
        p = await insert_participant(conn, group_id, uid, body.organizer)
        g = await conn.fetchrow("UPDATE groups SET organizer_participant_id = $2 WHERE id = $1 RETURNING *",
                                group_id, p["id"])
        await add_to_outbox(conn, joined_event(p))
    return group_json(g, for_organizer=True)


@app.get("/api/v1/groups/{group_id}")
async def get_group(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        g = await get_group_or_404(conn, group_id)
        p = await get_member_or_404(conn, group_id, uid)
    return group_json(g, for_organizer=p["id"] == g["organizer_participant_id"])


@app.post("/api/v1/groups/{group_id}/participants", status_code=201)
async def join_group(group_id: str, body: JoinGroupRequest, uid: str = Depends(user_id)):
    async with pool.acquire() as conn, conn.transaction():
        g = await get_group_or_404(conn, group_id)
        if body.inviteCode != g["invite_code"]:
            raise ApiError(403, "INVALID_INVITE_CODE", "Неверный код приглашения")
        if g["status"] != "OPEN" or g["registration_deadline"] < now():
            raise ApiError(409, "REGISTRATION_CLOSED", "Регистрация закрыта")
        exists = await conn.fetchval("SELECT 1 FROM participants WHERE group_id = $1 AND user_id = $2",
                                     group_id, uid)
        if exists:
            raise ApiError(409, "ALREADY_JOINED", "Вы уже участник этой группы")
        p = await insert_participant(conn, group_id, uid, body)
        await add_to_outbox(conn, joined_event(p))
    return participant_json(p)


@app.get("/api/v1/groups/{group_id}/participants")
async def list_participants(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        await get_group_or_404(conn, group_id)
        await get_member_or_404(conn, group_id, uid)
        rows = await conn.fetch("SELECT id, display_name, status FROM participants "
                                "WHERE group_id = $1 ORDER BY joined_at", group_id)
    # остальные видят только имена
    return [{"id": r["id"], "displayName": r["display_name"], "status": r["status"]} for r in rows]


@app.put("/api/v1/groups/{group_id}/participants/me/address")
async def update_my_address(group_id: str, body: DeliveryAddress, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        await get_group_or_404(conn, group_id)
        p = await get_member_or_404(conn, group_id, uid, active_only=True)
        p = await conn.fetchrow("UPDATE participants SET delivery_address = $2 WHERE id = $1 RETURNING *",
                                p["id"], body.model_dump())
    return participant_json(p)


@app.delete("/api/v1/groups/{group_id}/participants/me", status_code=204)
async def leave_group(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn, conn.transaction():
        await get_group_or_404(conn, group_id)
        # блокируем группу, чтобы два одновременных выхода не оставили меньше 2 участников
        g = await conn.fetchrow("SELECT * FROM groups WHERE id = $1 FOR UPDATE", group_id)
        p = await get_member_or_404(conn, group_id, uid, active_only=True)
        if g["status"] == "FINISHED":
            raise ApiError(409, "INVALID_STATE", "Игра уже завершена")
        # бизнес-правило 8: проверяем по своей копии shipped_gifts, без вызова Order Service
        shipped = await conn.fetchval(
            "SELECT 1 FROM shipped_gifts WHERE group_id = $1 "
            "AND (santa_participant_id = $2 OR recipient_participant_id = $2)", group_id, p["id"])
        if shipped:
            raise ApiError(409, "GIFT_ALREADY_SHIPPED", "Подарок от вас или для вас уже передан в доставку")
        # бизнес-правило 9
        active = await conn.fetchval("SELECT count(*) FROM participants WHERE group_id = $1 "
                                     "AND status = 'ACTIVE'", group_id)
        if active - 1 < 2:
            raise ApiError(409, "TOO_FEW_PARTICIPANTS", "После выхода останется меньше 2 участников")
        left = await conn.fetchrow("UPDATE participants SET status = 'LEFT', left_at = now() "
                                   "WHERE id = $1 RETURNING *", p["id"])
        await add_to_outbox(conn, make_event("group.participant-left", SERVICE, {
            "groupId": group_id, "participantId": p["id"], "leftAt": iso(left["left_at"]),
        }, correlation_id=group_id))
    return Response(status_code=204)


@app.post("/api/v1/groups/{group_id}/close-registration", status_code=202)
async def close_registration(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn, conn.transaction():
        await get_group_or_404(conn, group_id)
        g = await conn.fetchrow("SELECT * FROM groups WHERE id = $1 FOR UPDATE", group_id)
        p = await get_member_or_404(conn, group_id, uid)
        if p["id"] != g["organizer_participant_id"]:
            raise ApiError(403, "NOT_ORGANIZER", "Закрыть регистрацию может только организатор")
        if g["status"] != "OPEN":
            raise ApiError(409, "REGISTRATION_CLOSED", "Регистрация уже закрыта")
        members = await conn.fetch("SELECT id, user_id, display_name FROM participants "
                                   "WHERE group_id = $1 AND status = 'ACTIVE' ORDER BY joined_at", group_id)
        if len(members) < 3:  # бизнес-правило 1
            raise ApiError(409, "NOT_ENOUGH_PARTICIPANTS", "Нужно минимум 3 участника")
        g = await conn.fetchrow("UPDATE groups SET status = 'REGISTRATION_CLOSED' WHERE id = $1 RETURNING *",
                                group_id)
        await add_to_outbox(conn, make_event("group.registration-closed", SERVICE, {
            "groupId": group_id,
            "participants": [{"participantId": m["id"], "userId": m["user_id"],
                              "displayName": m["display_name"]} for m in members],
            "budget": money(g["budget_amount"], g["budget_currency"]),
        }, correlation_id=group_id))
    return group_json(g, for_organizer=True)


@app.get("/internal/groups/{group_id}/participants/{participant_id}/address")
async def get_participant_address(group_id: str, participant_id: str):
    """Адрес подопечного. Вызывает только Order Service, через Gateway путь недоступен."""
    async with pool.acquire() as conn:
        await get_group_or_404(conn, group_id)
        p = await conn.fetchrow("SELECT * FROM participants WHERE group_id = $1 AND id = $2",
                                group_id, participant_id)
    if p is None:
        raise ApiError(404, "GROUP_NOT_FOUND", "Участник не найден")
    if p["status"] != "ACTIVE":
        raise ApiError(409, "INVALID_STATE", "Участник вышел из группы")
    return {"participantId": p["id"], "displayName": p["display_name"],
            "deliveryAddress": p["delivery_address"]}


# ---------- обработчики событий ----------

async def on_draw_completed(conn, event: dict) -> None:
    # из события берем только groupId, пары не храним
    await conn.execute("UPDATE groups SET status = 'DRAWN' WHERE id = $1 AND status = 'REGISTRATION_CLOSED'",
                       event["data"]["groupId"])


async def on_gift_shipped(conn, event: dict) -> None:
    d = event["data"]
    await conn.execute(
        "INSERT INTO shipped_gifts (gift_order_id, group_id, santa_participant_id, recipient_participant_id) "
        "VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        d["giftOrderId"], d["groupId"], d["santaParticipantId"], d["recipientParticipantId"])
