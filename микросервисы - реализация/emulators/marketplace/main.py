"""Эмулятор маркетплейса: каталог, заказы с ключами идемпотентности, вебхуки доставки.

Данные в памяти. Управление для демонстрации сбоев:
  POST /admin/mode {"down": true}                 — маркетплейс отвечает 503
  POST /admin/fail-next-order {"code": "OUT_OF_STOCK"} — следующий заказ будет отклонен (сбой 1)
  PUT  /admin/products/{id} {"price": 150000, "stock": 0} — изменить цену или остаток
  POST /admin/orders/{id}/ship, /admin/orders/{id}/deliver — отправить вебхук в Order Service
  GET  /admin/orders                              — все заказы
"""
import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import uuid

import httpx
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse

from common import web
from common.db import iso, now

web.setup_logging("marketplace")
log = logging.getLogger("marketplace")

WEBHOOK_URL = os.environ["WEBHOOK_URL"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]

app = FastAPI(title="Marketplace (emulator)")

CATALOG = [
    ("p-001", "Набор чая «Зимний вечер»", 99000, 10),
    ("p-002", "Шерстяные носки с оленями", 59000, 20),
    ("p-003", "Кружка с подогревом", 189000, 5),
    ("p-004", "Настольная игра «Каркассон»", 249000, 3),
    ("p-005", "Плед флисовый", 149000, 8),
    ("p-006", "Ароматическая свеча", 79000, 15),
    ("p-007", "Беспроводные наушники", 459000, 4),
    ("p-008", "Книга «Маленький принц», подарочное издание", 129000, 6),
    ("p-009", "Пазл 1000 деталей", 89000, 7),
    ("p-010", "Термос 0,5 л", 169000, 1),
]
products = {pid: {"productId": pid, "name": name, "price": {"amount": price, "currency": "RUB"},
                  "imageUrl": f"https://marketplace.example/img/{pid}.jpg", "stock": stock}
            for pid, name, price, stock in CATALOG}
orders: dict[str, dict] = {}
order_by_key: dict[str, str] = {}
state = {"down": False, "fail_next_order": None}


def product_json(p: dict) -> dict:
    return {k: v for k, v in p.items() if k != "stock"} | {"inStock": p["stock"] > 0}


def unavailable():
    return JSONResponse(status_code=503, content={"code": "MARKETPLACE_UNAVAILABLE"})


@app.get("/products")
async def search(query: str = "", maxPrice: int | None = None, page: int = 1, size: int = 5):
    if state["down"]:
        return unavailable()
    items = [p for p in products.values()
             if query.lower() in p["name"].lower() and (maxPrice is None or p["price"]["amount"] <= maxPrice)]
    total_pages = max(1, math.ceil(len(items) / size))
    return {"items": [product_json(p) for p in items[(page - 1) * size: page * size]],
            "page": page, "totalPages": total_pages}


@app.get("/products/{product_id}")
async def get_product(product_id: str):
    if state["down"]:
        return unavailable()
    p = products.get(product_id)
    if p is None:
        return JSONResponse(status_code=404, content={"code": "NOT_FOUND"})
    return product_json(p)


@app.post("/orders")
async def create_order(body: dict, idempotency_key: str = Header(...)):
    if state["down"]:
        return unavailable()
    # ключ уже был — возвращаем тот же заказ, новый не создаем (сбой 2)
    if idempotency_key in order_by_key:
        order = orders[order_by_key[idempotency_key]]
        log.info("повтор с ключом %s, возвращаем существующий заказ %s", idempotency_key, order["orderId"])
        return JSONResponse(status_code=200, content=order)
    if state["fail_next_order"]:
        code, state["fail_next_order"] = state["fail_next_order"], None
        log.info("заказ отклонен: %s", code)
        return JSONResponse(status_code=409, content={"code": code})
    p = products.get(body["productId"])
    if p is None or p["stock"] <= 0:
        return JSONResponse(status_code=409, content={"code": "OUT_OF_STOCK"})
    if p["price"]["amount"] != body["expectedPrice"]["amount"]:
        return JSONResponse(status_code=409, content={"code": "PRICE_CHANGED"})
    p["stock"] -= 1
    order = {"orderId": f"MP-{uuid.uuid4().hex[:8].upper()}", "productId": p["productId"],
             "externalOrderId": body.get("externalOrderId"), "price": p["price"], "status": "CREATED",
             "recipientName": body["recipientName"], "deliveryAddress": body["deliveryAddress"],
             "createdAt": iso(now())}
    orders[order["orderId"]] = order
    order_by_key[idempotency_key] = order["orderId"]
    log.info("заказ %s создан: %s для %s, %s", order["orderId"], p["name"], body["recipientName"],
             body["deliveryAddress"].get("city"))
    return JSONResponse(status_code=201, content=order)


@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: str):
    if state["down"]:
        return unavailable()
    order = orders.get(order_id)
    if order is None:
        return JSONResponse(status_code=404, content={"code": "NOT_FOUND"})
    if order["status"] in ("SHIPPED", "DELIVERED"):
        return JSONResponse(status_code=409, content={"code": "ALREADY_SHIPPED"})
    if order["status"] != "CANCELLED":
        order["status"] = "CANCELLED"
        products[order["productId"]]["stock"] += 1
        log.info("заказ %s отменен", order_id)
    return order


# ---------- вебхуки ----------

async def send_webhook(order: dict, event_type: str) -> None:
    """Повторяет вебхук, пока Order Service не ответит 200."""
    body = json.dumps({"webhookId": str(uuid.uuid4()), "eventType": event_type,
                       "marketplaceOrderId": order["orderId"], "occurredAt": iso(now())}).encode()
    signature = hmac.new(WEBHOOK_SECRET.encode(), body, hashlib.sha256).hexdigest()
    async with httpx.AsyncClient(timeout=5) as client:
        for attempt in range(1, 61):
            try:
                resp = await client.post(WEBHOOK_URL, content=body,
                                         headers={"Content-Type": "application/json", "X-Signature": signature})
                if resp.status_code == 200:
                    log.info("вебхук %s для %s доставлен", event_type, order["orderId"])
                    return
                log.warning("вебхук %s: ответ %s, повторим", event_type, resp.status_code)
            except httpx.HTTPError as e:
                log.warning("вебхук %s: Order Service недоступен (%s), повторим", event_type, type(e).__name__)
            await asyncio.sleep(5)


async def change_order_status(order_id: str, status: str, event_type: str):
    order = orders.get(order_id)
    if order is None:
        return JSONResponse(status_code=404, content={"code": "NOT_FOUND"})
    if order["status"] == "CANCELLED":
        return JSONResponse(status_code=409, content={"code": "CANCELLED"})
    order["status"] = status
    asyncio.create_task(send_webhook(order, event_type))
    return order


# ---------- управление эмулятором ----------

@app.post("/admin/orders/{order_id}/ship")
async def ship(order_id: str):
    return await change_order_status(order_id, "SHIPPED", "ORDER_SHIPPED")


@app.post("/admin/orders/{order_id}/deliver")
async def deliver(order_id: str):
    return await change_order_status(order_id, "DELIVERED", "ORDER_DELIVERED")


@app.get("/admin/orders")
async def list_orders():
    return list(orders.values())


@app.put("/admin/products/{product_id}")
async def update_product(product_id: str, body: dict):
    p = products[product_id]
    if "price" in body:
        p["price"]["amount"] = body["price"]
    if "stock" in body:
        p["stock"] = body["stock"]
    return p


@app.post("/admin/mode")
async def set_mode(body: dict):
    state["down"] = bool(body.get("down"))
    log.info("режим: %s", "НЕДОСТУПЕН" if state["down"] else "работает")
    return state


@app.post("/admin/fail-next-order")
async def fail_next_order(body: dict):
    state["fail_next_order"] = body.get("code", "OUT_OF_STOCK")
    return state


@app.get("/health")
async def health():
    return {"status": "UP"}
