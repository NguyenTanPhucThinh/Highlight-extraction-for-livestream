"""Public problem responses for API errors."""

import logging
from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException

logger = logging.getLogger(__name__)


class ProblemDetails(BaseModel):
    """RFC 7807 error envelope with a stable application code."""

    type: str
    title: str
    status: int
    detail: str
    error_code: str


class ApiError(Exception):
    """An error with a safe, client-facing description."""

    def __init__(self, status: int, error_code: str, detail: str) -> None:
        super().__init__(detail)
        self.problem = ProblemDetails(
            type=f"https://highlight-system.local/errors/{error_code.lower().replace('_', '-')}",
            title=HTTPStatus(status).phrase,
            status=status,
            detail=detail,
            error_code=error_code,
        )

    def response(self, headers: dict[str, str] | None = None) -> JSONResponse:
        """Serialize this error without exposing framework internals."""
        return JSONResponse(
            self.problem.model_dump(),
            status_code=self.problem.status,
            media_type="application/problem+json",
            headers=headers,
        )


def register_error_handlers(app: FastAPI) -> None:
    """Use the same public envelope for domain and framework errors."""

    @app.exception_handler(ApiError)
    async def handle_api_error(_request: Request, exc: ApiError) -> JSONResponse:
        return exc.response()

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(request: Request, _exc: RequestValidationError) -> JSONResponse:
        if request.url.path.startswith("/api/v1/uploads/"):
            return ApiError(400, "INVALID_VIDEO_FORMAT", "Provide valid MP4 upload metadata.").response()
        return ApiError(422, "VALIDATION_ERROR", "Provide valid path and query parameters.").response()

    @app.exception_handler(SQLAlchemyError)
    async def handle_database_error(_request: Request, exc: SQLAlchemyError) -> JSONResponse:
        logger.warning("API database operation failed", exc_info=exc)
        return ApiError(503, "DATABASE_UNAVAILABLE", "The database is unavailable.").response()

    @app.exception_handler(HTTPException)
    async def handle_http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        status = HTTPStatus(exc.status_code)
        return ApiError(status.value, status.name, status.phrase).response(exc.headers)

    @app.exception_handler(Exception)
    async def handle_unexpected_error(_request: Request, exc: Exception) -> JSONResponse:
        logger.error("Unhandled API error", exc_info=exc)
        return ApiError(500, "INTERNAL_ERROR", "The request could not be completed.").response()
