"""Draw Service: жеребьевка и перестройка пар (ответственный: Маша)."""
import asyncio
import os
import random
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI

from common import web
from common.broker import Broker, add_to_outbox, make_event
from common.db import OUTBOX_SQL, PROCESSED_EVENTS_SQL, create_pool, iso
from common.web import ApiError, user_id

SERVICE = "draw-service"
web.setup_logging(SERVICE)

SCHEMA = OUTBOX_SQL + PROCESSED_EVENTS_SQL + """
-- копия участников из group.registration-closed: нужна, чтобы по userId найти участника
CREATE TABLE IF NOT EXISTS draw_participants (
    group_id        uuid NOT NULL,
    participant_id  uuid NOT NULL,
    user_id         uuid NOT NULL,
    display_name    text NOT NULL,
    active          boolean NOT NULL DEFAULT true,
    PRIMARY KEY (group_id, participant_id)
);
CREATE TABLE IF NOT EXISTS draws (
    id            uuid PRIMARY KEY,
    group_id      uuid NOT NULL UNIQUE,   -- жеребьевка для группы только одна
    status        text NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz
);
CREATE TABLE IF NOT EXISTS pairs (
    id                        uuid PRIMARY KEY,
    draw_id                   uuid NOT NULL REFERENCES draws(id),
    group_id                  uuid NOT NULL,
    santa_participant_id      uuid NOT NULL,
    recipient_participant_id  uuid NOT NULL,
    status                    text NOT NULL,
    created_at                timestamptz NOT NULL DEFAULT now()
);
-- у каждого ровно один активный подопечный и ровно один активный Санта
CREATE UNIQUE INDEX IF NOT EXISTS pairs_one_recipient ON pairs (group_id, santa_participant_id) WHERE status = 'ACTIVE';
CREATE UNIQUE INDEX IF NOT EXISTS pairs_one_santa ON pairs (group_id, recipient_participant_id) WHERE status = 'ACTIVE';
"""

broker = Broker(os.environ["RABBITMQ_URL"], SERVICE)
pool = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await create_pool(os.environ["DATABASE_URL"], SCHEMA)
    broker.subscribe(pool, "group.events", ["group.registration-closed", "group.participant-left"],
                     on_group_event)
    tasks = [asyncio.create_task(broker.run()), asyncio.create_task(broker.run_outbox(pool))]
    yield
    for t in tasks:
        t.cancel()
    await broker.close()
    await pool.close()


app = FastAPI(title="Draw Service", lifespan=lifespan)
web.install(app)


async def find_member(conn, group_id: str, uid: str):
    try:
        uuid.UUID(group_id)
    except ValueError:
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена")
    draw = await conn.fetchrow("SELECT * FROM draws WHERE group_id = $1", group_id)
    if draw is None:
        raise ApiError(409, "DRAW_NOT_COMPLETED", "Жеребьевка еще не проведена")
    member = await conn.fetchrow("SELECT * FROM draw_participants WHERE group_id = $1 AND user_id = $2 "
                                 "AND active", group_id, uid)
    if member is None:
        raise ApiError(404, "GROUP_NOT_FOUND", "Группа не найдена или вы в ней не состоите")
    return draw, member


@app.get("/api/v1/groups/{group_id}/draw")
async def get_draw_status(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        draw, _ = await find_member(conn, group_id, uid)
    return {"id": draw["id"], "groupId": draw["group_id"], "status": draw["status"],
            "createdAt": iso(draw["created_at"]), "completedAt": iso(draw["completed_at"])}


@app.get("/api/v1/groups/{group_id}/draw/my-recipient")
async def get_my_recipient(group_id: str, uid: str = Depends(user_id)):
    async with pool.acquire() as conn:
        draw, member = await find_member(conn, group_id, uid)
        if draw["status"] != "COMPLETED":
            raise ApiError(409, "DRAW_NOT_COMPLETED", "Жеребьевка еще не проведена")
        row = await conn.fetchrow(
            "SELECT p.recipient_participant_id, dp.display_name FROM pairs p "
            "JOIN draw_participants dp ON dp.group_id = p.group_id AND dp.participant_id = p.recipient_participant_id "
            "WHERE p.group_id = $1 AND p.santa_participant_id = $2 AND p.status = 'ACTIVE'",
            group_id, member["participant_id"])
    if row is None:
        raise ApiError(404, "GROUP_NOT_FOUND", "Подопечный не найден")
    # только имя, адрес Санте не показывается никогда
    return {"groupId": group_id, "recipientParticipantId": row["recipient_participant_id"],
            "recipientDisplayName": row["display_name"]}


# ---------- обработчики событий ----------

async def on_group_event(conn, event: dict) -> None:
    if event["eventType"] == "group.registration-closed":
        await run_draw(conn, event)
    elif event["eventType"] == "group.participant-left":
        await reassign(conn, event)


async def run_draw(conn, event: dict) -> None:
    d = event["data"]
    group_id = d["groupId"]
    draw_id = str(uuid.uuid4())
    inserted = await conn.fetchval("INSERT INTO draws (id, group_id, status) VALUES ($1, $2, 'PENDING') "
                                   "ON CONFLICT (group_id) DO NOTHING RETURNING id", draw_id, group_id)
    if inserted is None:
        return  # жеребьевка уже была
    names = {}
    for p in d["participants"]:
        names[p["participantId"]] = p["displayName"]
        await conn.execute("INSERT INTO draw_participants (group_id, participant_id, user_id, display_name) "
                           "VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                           group_id, p["participantId"], p["userId"], p["displayName"])

    # кольцо: перемешиваем участников, каждый дарит следующему, последний — первому
    ids = list(names)
    random.shuffle(ids)
    pairs = [(ids[i], ids[(i + 1) % len(ids)]) for i in range(len(ids))]
    for santa, recipient in pairs:
        await conn.execute("INSERT INTO pairs (id, draw_id, group_id, santa_participant_id, "
                           "recipient_participant_id, status) VALUES ($1, $2, $3, $4, $5, 'ACTIVE')",
                           str(uuid.uuid4()), draw_id, group_id, santa, recipient)
    await conn.execute("UPDATE draws SET status = 'COMPLETED', completed_at = now() WHERE id = $1", draw_id)
    await add_to_outbox(conn, make_event("draw.completed", SERVICE, {
        "groupId": group_id, "drawId": draw_id,
        "pairs": [{"santaParticipantId": s, "recipientParticipantId": r, "recipientDisplayName": names[r]}
                  for s, r in pairs],
    }, correlation_id=event["correlationId"]))


async def reassign(conn, event: dict) -> None:
    """Сбой 3: вырезаем X из кольца. S -> X и X -> R отменяются, создается S -> R."""
    d = event["data"]
    group_id, x = d["groupId"], d["participantId"]
    await conn.execute("UPDATE draw_participants SET active = false WHERE group_id = $1 AND participant_id = $2",
                       group_id, x)
    draw = await conn.fetchrow("SELECT * FROM draws WHERE group_id = $1", group_id)
    if draw is None:
        return  # вышел до жеребьевки: пар еще нет
    to_x = await conn.fetchrow("SELECT * FROM pairs WHERE group_id = $1 AND recipient_participant_id = $2 "
                               "AND status = 'ACTIVE'", group_id, x)
    from_x = await conn.fetchrow("SELECT * FROM pairs WHERE group_id = $1 AND santa_participant_id = $2 "
                                 "AND status = 'ACTIVE'", group_id, x)
    if to_x is None or from_x is None:
        return
    santa, recipient = to_x["santa_participant_id"], from_x["recipient_participant_id"]
    await conn.execute("UPDATE pairs SET status = 'CANCELLED' WHERE id = ANY($1::uuid[])",
                       [to_x["id"], from_x["id"]])
    await conn.execute("INSERT INTO pairs (id, draw_id, group_id, santa_participant_id, recipient_participant_id, "
                       "status) VALUES ($1, $2, $3, $4, $5, 'ACTIVE')",
                       str(uuid.uuid4()), draw["id"], group_id, santa, recipient)
    name = await conn.fetchval("SELECT display_name FROM draw_participants WHERE group_id = $1 "
                               "AND participant_id = $2", group_id, recipient)
    await add_to_outbox(conn, make_event("draw.reassigned", SERVICE, {
        "groupId": group_id, "drawId": draw["id"], "leftParticipantId": x,
        "santaParticipantId": santa, "newRecipientParticipantId": recipient, "newRecipientDisplayName": name,
    }, correlation_id=event["correlationId"]))
