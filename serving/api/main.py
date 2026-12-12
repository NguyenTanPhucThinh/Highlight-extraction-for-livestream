"""ASGI entrypoint for the livestream upload control plane."""

from typing import Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from serving.api.deps import resource_lifespan
from serving.api.errors import ApiError, register_error_handlers
from serving.api.routes import health, jobs, uploads
from serving.common.config import Settings, get_settings

MAX_METADATA_BODY_BYTES = 16 * 1024
_UPLOAD_PREFIX = "/api/v1/uploads/"


def _is_upload_metadata(scope: Scope) -> bool:
    if scope["type"] != "http" or scope["method"] != "POST":
        return False
    path = scope["path"].removesuffix("/")
    root_path = scope.get("root_path", "").rstrip("/")
    if root_path and path.startswith(root_path + "/"):
        path = path.removeprefix(root_path)
    if not path.startswith(_UPLOAD_PREFIX):
        return False
    suffix = path.removeprefix(_UPLOAD_PREFIX)
    return suffix == "init" or suffix.partition("/")[2] == "complete"


class UploadMetadataGuard:
    """Pass only bounded JSON metadata to the upload route parsers."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if not _is_upload_metadata(scope):
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        media_type = headers.get("content-type", "").partition(";")[0].strip().lower()
        if media_type != "application/json":
            error = ApiError(415, "UNSUPPORTED_MEDIA_TYPE", "Send upload metadata as application/json.")
            await error.response()(scope, receive, send)
            return

        too_large = ApiError(413, "REQUEST_BODY_TOO_LARGE", "Upload metadata exceeds 16 KiB.")
        declared_length = headers.get("content-length", "").lstrip("0")
        if declared_length.isdecimal() and (
            len(declared_length) > len(str(MAX_METADATA_BODY_BYTES)) or int(declared_length) > MAX_METADATA_BODY_BYTES
        ):
            await too_large.response()(scope, receive, send)
            return

        body = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(body) + len(chunk) > MAX_METADATA_BODY_BYTES:
                await too_large.response()(scope, receive, send)
                return
            body.extend(chunk)
            if not message.get("more_body", False):
                break

        metadata: bytes | None = bytes(body)
        del body

        async def receive_metadata() -> Message:
            nonlocal metadata
            if metadata is None:
                return await receive()
            buffered, metadata = metadata, None
            return {"type": "http.request", "body": buffered, "more_body": False}

        await self.app(scope, receive_metadata, send)


def create_app(
    settings: Settings | None = None,
    *,
    db_engine: Any | None = None,
    s3_client: Any | None = None,
    public_s3_client: Any | None = None,
    kafka_producer: Any | None = None,
) -> FastAPI:
    """Compose the API with optional caller-owned infrastructure clients."""
    settings = settings if settings is not None else get_settings()
    app = FastAPI(
        title="Livestream Highlight API",
        lifespan=resource_lifespan(
            settings, db_engine=db_engine, s3_client=s3_client,
            public_s3_client=public_s3_client, kafka_producer=kafka_producer,
        ),
    )
    register_error_handlers(app)
    app.add_middleware(UploadMetadataGuard)
    app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origin_list, allow_methods=["GET", "POST"],
                       allow_headers=["Content-Type"])
    app.include_router(health.router)
    app.include_router(jobs.router)
    app.include_router(uploads.router)
    return app


app = create_app()
