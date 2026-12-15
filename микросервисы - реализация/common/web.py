"""Общее для HTTP: формат ошибки, X-Request-Id, X-User-Id, логирование."""
import logging
import uuid

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse


def setup_logging(service: str) -> None:
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s {service} %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("aiormq").setLevel(logging.WARNING)
    logging.getLogger("aio_pika").setLevel(logging.WARNING)


class ApiError(Exception):
    """Ошибка в формате { code, message, requestId } (conventions.md, раздел 5)."""

    def __init__(self, status: int, code: str, message: str):
        self.status = status
        self.code = code
        self.message = message


def install(app: FastAPI) -> None:
    access = logging.getLogger("http")

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next):
        request_id = request.headers.get("X-Request-Id") or str(uuid.uuid4())
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-Id"] = request_id
        if request.url.path != "/health":
            access.info("%s %s -> %s [requestId=%s]", request.method, request.url.path,
                        response.status_code, request_id)
        return response

    @app.exception_handler(ApiError)
    async def api_error_handler(request: Request, exc: ApiError):
        return JSONResponse(status_code=exc.status, content={
            "code": exc.code, "message": exc.message,
            "requestId": getattr(request.state, "request_id", None)})

    @app.exception_handler(RequestValidationError)
    async def validation_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(status_code=400, content={
            "code": "BAD_REQUEST", "message": str(exc.errors()),
            "requestId": getattr(request.state, "request_id", None)})

    @app.get("/health", include_in_schema=False)
    async def health():
        return {"status": "UP"}


def user_id(x_user_id: str = Header(...)) -> str:
    """userId из токена, его подставляет API Gateway."""
    return x_user_id


def money(amount: int, currency: str) -> dict:
    return {"amount": amount, "currency": currency}
