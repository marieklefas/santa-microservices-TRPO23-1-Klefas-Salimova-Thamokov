"""Эмулятор платежного провайдера с двухстадийной оплатой (ADR-005) и ключами идемпотентности (ADR-004).

Данные в памяти. Управление для демонстрации сбоев:
  POST /admin/mode {"down": true}   — провайдер отвечает 503
  GET  /admin/holds                 — все холды и их статусы
Токен карты tok_declined всегда отклоняется (402).
"""
import logging
import uuid

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse

from common import web

web.setup_logging("payment-provider")
log = logging.getLogger("provider")

app = FastAPI(title="Payment Provider (emulator)")
holds: dict[str, dict] = {}
responses: dict[str, tuple[int, dict]] = {}  # Idempotency-Key -> сохраненный ответ
state = {"down": False}


def unavailable():
    return JSONResponse(status_code=503, content={"code": "PROVIDER_UNAVAILABLE"})


def idempotent(key: str, operation):
    if key in responses:
        code, body = responses[key]
        log.info("повтор с ключом %s, новая операция не выполняется", key)
        return JSONResponse(status_code=200 if code == 201 else code, content=body)
    code, body = operation()
    responses[key] = (code, body)
    return JSONResponse(status_code=code, content=body)


@app.post("/holds")
async def create_hold(body: dict, idempotency_key: str = Header(...)):
    if state["down"]:
        return unavailable()

    def op():
        if body["paymentMethodToken"] == "tok_declined":
            log.info("холд отклонен: недостаточно средств")
            return 402, {"code": "DECLINED"}
        hold = {"id": str(uuid.uuid4()), "amount": body["amount"]["amount"], "captured": 0, "status": "HELD"}
        holds[hold["id"]] = hold
        log.info("холд %s: заморожено %s коп.", hold["id"], hold["amount"])
        return 201, hold

    return idempotent(idempotency_key, op)


@app.post("/holds/{hold_id}/capture")
async def capture(hold_id: str, body: dict, idempotency_key: str = Header(...)):
    if state["down"]:
        return unavailable()

    def op():
        hold = holds.get(hold_id)
        if hold is None or hold["status"] != "HELD":
            return 409, {"code": "INVALID_STATE"}
        amount = body.get("amount", {}).get("amount", hold["amount"])
        if amount > hold["amount"]:
            return 409, {"code": "AMOUNT_EXCEEDS_HOLD"}
        hold.update(status="CAPTURED", captured=amount)
        log.info("холд %s: списано %s коп., разморожено %s коп.", hold_id, amount, hold["amount"] - amount)
        return 200, hold

    return idempotent(idempotency_key, op)


@app.post("/holds/{hold_id}/release")
async def release(hold_id: str, idempotency_key: str = Header(...)):
    if state["down"]:
        return unavailable()

    def op():
        hold = holds.get(hold_id)
        if hold is None or hold["status"] != "HELD":
            return 409, {"code": "INVALID_STATE"}
        hold["status"] = "RELEASED"
        log.info("холд %s: отменен, %s коп. разморожено", hold_id, hold["amount"])
        return 200, hold

    return idempotent(idempotency_key, op)


@app.post("/payments/{hold_id}/refund")
async def refund(hold_id: str, idempotency_key: str = Header(...)):
    if state["down"]:
        return unavailable()

    def op():
        hold = holds.get(hold_id)
        if hold is None or hold["status"] != "CAPTURED":
            return 409, {"code": "INVALID_STATE"}
        hold["status"] = "REFUNDED"
        log.info("платеж %s: возвращено %s коп.", hold_id, hold["captured"])
        return 200, hold

    return idempotent(idempotency_key, op)


@app.post("/admin/mode")
async def set_mode(body: dict):
    state["down"] = bool(body.get("down"))
    log.info("режим: %s", "НЕДОСТУПЕН" if state["down"] else "работает")
    return state


@app.get("/admin/holds")
async def list_holds():
    return list(holds.values())


@app.get("/health")
async def health():
    return {"status": "UP"}
