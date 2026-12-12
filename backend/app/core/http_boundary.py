from asyncio import Semaphore, timeout
from ipaddress import ip_address

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

JSON_LIMIT = 32 * 1024
UPLOAD_LIMIT = 1024 * 1024 + 32 * 1024


def error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": code, "message": message, "details": []}},
        status_code=status,
    )


def is_loopback(peer: str) -> bool:
    try:
        address = ip_address(peer)
        return address.is_loopback or bool(getattr(address, "ipv4_mapped", None) and address.ipv4_mapped.is_loopback)
    except ValueError:
        return False


class LocalHttpBoundary:
    def __init__(self, app: ASGIApp, origins: tuple[str, ...]) -> None:
        self.app = app
        self.origins = frozenset(origins)
        self.slots = Semaphore(16)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        peer = scope.get("client")
        if peer is None or not is_loopback(peer[0]):
            await error(403, "local_access_required", "The workspace API accepts loopback clients only.")(scope, receive, send)
            return
        headers = Headers(scope=scope)
        if len(headers.getlist("host")) != 1:
            await error(400, "invalid_request", "The request must include a single host.")(scope, receive, send)
            return
        if scope["path"].startswith("/api/"):
            origin = headers.get("origin")
            same_origin = f"{scope['scheme']}://{headers.get('host', '')}"
            if (
                len(headers.getlist("origin")) > 1
                or (origin is not None and origin not in self.origins and origin != same_origin)
                or (origin is None and headers.get("sec-fetch-site") == "cross-site")
            ):
                await error(403, "untrusted_origin", "The request origin is not authorized for this workspace.")(scope, receive, send)
                return
        if self.slots.locked():
            await error(503, "workspace_busy", "The local workspace has too many requests in progress.")(scope, receive, send)
            return

        async def send_private(message):
            if message["type"] == "http.response.start":
                response_headers = MutableHeaders(scope=message)
                response_headers["cache-control"] = "no-store"
                response_headers["x-content-type-options"] = "nosniff"
            await send(message)

        async with self.slots:
            if scope["method"] != "POST":
                await self.app(scope, receive, send_private)
                return
            await self._post(scope, receive, send_private, headers)

    async def _post(self, scope: Scope, receive: Receive, send: Send, headers: Headers) -> None:
        limit = UPLOAD_LIMIT if scope["path"].rstrip("/") == "/api/v1/pipelines" else JSON_LIMIT
        lengths = headers.getlist("content-length")
        large = error(413, "payload_too_large", "The request body exceeds the supported size.")
        if len(lengths) > 1 or (lengths and (not lengths[0].isascii() or not lengths[0].isdecimal())):
            await error(400, "invalid_request", "Invalid request length.")(scope, receive, send)
            return
        if lengths and (len(lengths[0]) > 10 or int(lengths[0]) > limit):
            await large(scope, receive, send)
            return
        if headers.get("content-encoding", "identity").lower() != "identity":
            await error(415, "unsupported_media_type", "Use an uncompressed request body.")(scope, receive, send)
            return
        body = bytearray()
        try:
            async with timeout(15):
                more = True
                while more:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    chunk = message.get("body", b"")
                    if len(body) + len(chunk) > limit:
                        await large(scope, receive, send)
                        return
                    body.extend(chunk)
                    more = message.get("more_body", False)
        except TimeoutError:
            await error(408, "request_timeout", "The request body was not received in time.")(scope, receive, send)
            return

        buffered = {"type": "http.request", "body": bytes(body), "more_body": False}

        async def replay():
            nonlocal buffered
            if buffered is None:
                return await receive()
            message, buffered = buffered, None
            return message

        await self.app(scope, replay, send)
