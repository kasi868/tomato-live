"""Plain ASGI middleware (BaseHTTPMiddleware would buffer and break SSE)."""

import logging
import re
import time
from uuid import uuid4

from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import get_settings
from app.core.exceptions import error_json
from app.core.logging import request_id_var
from app.core.metrics import HTTP_LATENCY, HTTP_REQUESTS

log = logging.getLogger("app.access")
QUIET = ("/health", "/ready", "/api/riders/{id}/location", "/api/riders/{id}/offers")  # high volume
_SAFE_ID = re.compile(r"^[\w\-.]{1,64}$")


class RequestContextMiddleware:
    """Correlation id, body size limit, access log and HTTP metrics."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        given = headers.get(b"x-request-id", b"").decode("latin-1")
        rid = given if _SAFE_ID.match(given) else uuid4().hex
        token = request_id_var.set(rid)
        started, status = time.perf_counter(), 500
        limit = get_settings().max_body_bytes
        received = 0

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    # An HTTPException, because FastAPI turns any other error here into a 400.
                    raise HTTPException(413, f"Request body is limited to {limit} bytes")
            return message

        async def tagged_send(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message["headers"] = [
                    *message["headers"],
                    (b"x-request-id", rid.encode()),
                    (b"x-content-type-options", b"nosniff"),
                ]
            await send(message)

        try:
            length = headers.get(b"content-length", b"0")
            if not length.isdigit() or int(length) > limit:
                too_big = error_json(413, "BODY_TOO_LARGE", f"Request body is limited to {limit} bytes")
                await too_big(scope, receive, tagged_send)
            else:
                await self.app(scope, limited_receive, tagged_send)
        finally:
            elapsed = time.perf_counter() - started
            route = getattr(scope.get("route"), "path", "unmatched")
            HTTP_REQUESTS.labels(scope["method"], route, status).inc()
            if not route.endswith("/track"):
                HTTP_LATENCY.labels(scope["method"], route).observe(elapsed)
            level = logging.DEBUG if route in QUIET else logging.INFO
            # Path only: the query string may carry a token.
            log.log(
                level,
                "request",
                extra={
                    "method": scope["method"],
                    "path": scope["path"],
                    "status": status,
                    "ms": round(elapsed * 1000, 1),
                },
            )
            request_id_var.reset(token)
