"""API Gateway (ответственный: Анзор).

Единая точка входа: проверяет токен, передает сервисам X-User-Id и X-Request-Id,
закрывает внешний доступ к путям /internal.

Аутентификация вне рамок системы (conventions.md, глоссарий), поэтому в учебной
версии токен — это сам userId (UUID): Authorization: Bearer <userId>.
"""
import logging
import os
import re
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from common import web

web.setup_logging("api-gateway")
log = logging.getLogger("gateway")

# порядок важен: более конкретные пути раньше
ROUTES = [
    (re.compile(r"^/api/v1/groups/[^/]+/draw(/.*)?$"), os.environ["DRAW_SERVICE_URL"]),
    (re.compile(r"^/api/v1/groups/[^/]+/(catalog|gift-orders)(/.*)?$"), os.environ["ORDER_SERVICE_URL"]),
    (re.compile(r"^/api/v1/gift-orders(/.*)?$"), os.environ["ORDER_SERVICE_URL"]),
    (re.compile(r"^/api/v1/groups(/.*)?$"), os.environ["GROUP_SERVICE_URL"]),
]
PASS_HEADERS = {"content-type", "idempotency-key", "accept"}

http: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http
    http = httpx.AsyncClient(timeout=10)
    yield
    await http.aclose()


app = FastAPI(title="API Gateway", lifespan=lifespan)


def error(status: int, code: str, message: str, request_id: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"code": code, "message": message, "requestId": request_id},
                        headers={"X-Request-Id": request_id})


@app.get("/health")
async def health():
    return {"status": "UP"}


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy(path: str, request: Request):
    path = "/" + path
    request_id = request.headers.get("X-Request-Id") or str(uuid.uuid4())

    target = next((url for pattern, url in ROUTES if pattern.match(path)), None)
    if target is None:  # в том числе /internal/... — снаружи недоступно
        return error(404, "NOT_FOUND", "Путь не найден", request_id)

    auth = request.headers.get("Authorization", "")
    token = auth.removeprefix("Bearer ").strip()
    try:
        user_id = str(uuid.UUID(token))
    except ValueError:
        return error(401, "UNAUTHORIZED", "Нужен заголовок Authorization: Bearer <token>", request_id)

    headers = {k: v for k, v in request.headers.items() if k.lower() in PASS_HEADERS}
    headers.update({"X-User-Id": user_id, "X-Request-Id": request_id})
    try:
        resp = await http.request(request.method, target + path, params=request.query_params,
                                  content=await request.body(), headers=headers)
    except httpx.HTTPError as e:
        log.warning("%s %s: сервис недоступен (%s) [requestId=%s]", request.method, path, type(e).__name__,
                    request_id)
        return error(503, "SERVICE_UNAVAILABLE", "Сервис временно недоступен, повторите позже", request_id)
    log.info("%s %s -> %s %s [requestId=%s]", request.method, path, target, resp.status_code, request_id)
    out_headers = {"X-Request-Id": request_id}
    if "content-type" in resp.headers:
        out_headers["Content-Type"] = resp.headers["content-type"]
    return Response(content=resp.content, status_code=resp.status_code, headers=out_headers)
