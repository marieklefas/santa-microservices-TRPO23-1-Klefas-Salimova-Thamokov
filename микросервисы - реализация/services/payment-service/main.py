"""Payment Service: холд, списание, отмена холда, возврат (ответственный: Маша).

Вызывает только Order Service. Все операции идемпотентны (ADR-004):
повтор с тем же Idempotency-Key возвращает сохраненный ответ и не идет к провайдеру второй раз.
"""
import hashlib
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from common import web
from common.db import create_pool, iso
from common.web import ApiError

SERVICE = "payment-service"
web.setup_logging(SERVICE)
log = logging.getLogger("payment")

PROVIDER_URL = os.environ["PAYMENT_PROVIDER_URL"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS payments (
    id                    uuid PRIMARY KEY,
    gift_order_id         uuid NOT NULL,
    payer_participant_id  uuid NOT NULL,
    amount                bigint NOT NULL,
    currency              text NOT NULL,
    provider_payment_id   text,
    status                text NOT NULL,
    hold_key              text NOT NULL UNIQUE,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key            text PRIMARY KEY,
    request_hash   text NOT NULL,
    response_code  int NOT NULL,
    response_body  jsonb NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);
"""

pool = None
http: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, http
    pool = await create_pool(os.environ["DATABASE_URL"], SCHEMA)
    http = httpx.AsyncClient(base_url=PROVIDER_URL, timeout=5)
    yield
    await http.aclose()
    await pool.close()


app = FastAPI(title="Payment Service", lifespan=lifespan)
web.install(app)


class Money(BaseModel):
    amount: int = Field(gt=0)
    currency: str = "RUB"


class HoldRequest(BaseModel):
    giftOrderId: str
    payerParticipantId: str
    amount: Money
    paymentMethodToken: str


class CaptureRequest(BaseModel):
    amount: Money | None = None


def payment_json(p) -> dict:
    return {"id": p["id"], "giftOrderId": p["gift_order_id"], "payerParticipantId": p["payer_participant_id"],
            "amount": p["amount"], "currency": p["currency"], "providerPaymentId": p["provider_payment_id"],
            "status": p["status"], "createdAt": iso(p["created_at"]), "updatedAt": iso(p["updated_at"])}


class ProviderUnavailable(Exception):
    pass


async def call_provider(path: str, key: str, body: dict | None = None) -> httpx.Response:
    try:
        resp = await http.post(path, json=body or {}, headers={"Idempotency-Key": key})
    except httpx.HTTPError as e:
        raise ProviderUnavailable(str(e))
    if resp.status_code >= 500:
        raise ProviderUnavailable(f"HTTP {resp.status_code}")
    return resp


async def idempotent(key: str, request: dict, operation) -> JSONResponse:
    """Сохраненный ответ по ключу или выполнение операции с сохранением результата."""
    request_hash = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()
    saved = await pool.fetchrow("SELECT * FROM idempotency_keys WHERE key = $1", key)
    if saved:
        if saved["request_hash"] != request_hash:
            raise ApiError(422, "IDEMPOTENCY_KEY_REUSED", "Ключ уже использован с другим телом запроса")
        log.info("повтор запроса с ключом %s, отдаем сохраненный ответ", key)
        code = 200 if saved["response_code"] == 201 else saved["response_code"]
        return JSONResponse(status_code=code, content=saved["response_body"])
    try:
        code, body = await operation()
    except ProviderUnavailable as e:
        # ключ не сохраняем: повтор снова пойдет к провайдеру с тем же ключом
        log.warning("платежный провайдер недоступен: %s", e)
        raise ApiError(503, "SERVICE_UNAVAILABLE", "Платежный провайдер недоступен, повторите позже")
    await pool.execute("INSERT INTO idempotency_keys (key, request_hash, response_code, response_body) "
                       "VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING", key, request_hash, code, body)
    return JSONResponse(status_code=code, content=body)


def error_body(code: str, message: str) -> dict:
    return {"code": code, "message": message}


@app.post("/internal/payments/holds")
async def hold_payment(body: HoldRequest, idempotency_key: str = Header(...)):
    async def operation():
        async with pool.acquire() as conn, conn.transaction():
            p = await conn.fetchrow(
                "INSERT INTO payments (id, gift_order_id, payer_participant_id, amount, currency, status, hold_key) "
                "VALUES ($1, $2, $3, $4, $5, 'CREATED', $6) "
                "ON CONFLICT (hold_key) DO UPDATE SET updated_at = now() RETURNING *",
                str(uuid.uuid4()), body.giftOrderId, body.payerParticipantId, body.amount.amount,
                body.amount.currency, idempotency_key)
            p = await conn.fetchrow("SELECT * FROM payments WHERE id = $1 FOR UPDATE", p["id"])
            if p["status"] != "CREATED":
                return 201, payment_json(p)
            resp = await call_provider("/holds", idempotency_key, {
                "paymentMethodToken": body.paymentMethodToken, "amount": body.amount.model_dump()})
            if resp.status_code in (200, 201):
                p = await conn.fetchrow("UPDATE payments SET status = 'HELD', provider_payment_id = $2, "
                                        "updated_at = now() WHERE id = $1 RETURNING *", p["id"], resp.json()["id"])
                log.info("холд %s: %s коп. заморожено", p["id"], p["amount"])
                return 201, payment_json(p)
            await conn.execute("UPDATE payments SET status = 'FAILED', updated_at = now() WHERE id = $1", p["id"])
            log.info("холд %s: провайдер отклонил оплату", p["id"])
            return 402, error_body("PAYMENT_DECLINED", "Провайдер отклонил оплату")

    return await idempotent(idempotency_key, body.model_dump(), operation)


async def change_state(payment_id: str, key: str, request: dict, from_status: str, to_status: str,
                       provider_path: str, provider_body: dict | None = None, new_amount: int | None = None):
    """Общий код для capture / release / refund: переход статуса через провайдера."""
    try:
        uuid.UUID(payment_id)
    except ValueError:
        raise ApiError(404, "PAYMENT_NOT_FOUND", "Платеж не найден")

    async def operation():
        async with pool.acquire() as conn, conn.transaction():
            p = await conn.fetchrow("SELECT * FROM payments WHERE id = $1 FOR UPDATE", payment_id)
            if p is None:
                return 404, error_body("PAYMENT_NOT_FOUND", "Платеж не найден")
            if p["status"] == to_status:
                return 200, payment_json(p)  # уже выполнено, повторно к провайдеру не идем
            if p["status"] != from_status:
                return 409, error_body("INVALID_STATE", f"Платеж в статусе {p['status']}")
            if new_amount is not None and new_amount > p["amount"]:
                return 409, error_body("INVALID_STATE", "Нельзя списать больше замороженной суммы")
            path = provider_path.format(id=p["provider_payment_id"])
            resp = await call_provider(path, key, provider_body)
            if resp.status_code != 200:
                return 409, error_body("INVALID_STATE", f"Провайдер ответил {resp.status_code}")
            p = await conn.fetchrow("UPDATE payments SET status = $2, amount = COALESCE($3, amount), "
                                    "updated_at = now() WHERE id = $1 RETURNING *", payment_id, to_status, new_amount)
            log.info("платеж %s: %s -> %s", payment_id, from_status, to_status)
            return 200, payment_json(p)

    return await idempotent(key, request, operation)


@app.post("/internal/payments/{payment_id}/capture")
async def capture_payment(payment_id: str, body: CaptureRequest | None = None, idempotency_key: str = Header(...)):
    amount = body.amount.amount if body and body.amount else None
    provider_body = {"amount": body.amount.model_dump()} if amount else {}
    return await change_state(payment_id, idempotency_key, {"paymentId": payment_id, "amount": amount},
                              "HELD", "CAPTURED", "/holds/{id}/capture", provider_body, amount)


@app.post("/internal/payments/{payment_id}/release")
async def release_payment(payment_id: str, idempotency_key: str = Header(...)):
    return await change_state(payment_id, idempotency_key, {"paymentId": payment_id},
                              "HELD", "RELEASED", "/holds/{id}/release")


@app.post("/internal/payments/{payment_id}/refund")
async def refund_payment(payment_id: str, idempotency_key: str = Header(...)):
    return await change_state(payment_id, idempotency_key, {"paymentId": payment_id},
                              "CAPTURED", "REFUNDED", "/payments/{id}/refund")


@app.get("/internal/payments/{payment_id}")
async def get_payment(payment_id: str):
    try:
        uuid.UUID(payment_id)
    except ValueError:
        raise ApiError(404, "PAYMENT_NOT_FOUND", "Платеж не найден")
    p = await pool.fetchrow("SELECT * FROM payments WHERE id = $1", payment_id)
    if p is None:
        raise ApiError(404, "PAYMENT_NOT_FOUND", "Платеж не найден")
    return payment_json(p)
