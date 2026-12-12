"""Process liveness routes."""

from fastapi import APIRouter

from serving.api.schemas import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health")
@router.get("/api/v1/health")
def health() -> HealthResponse:
    """Report that the API process can accept requests."""
    return HealthResponse()
