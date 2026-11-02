from fastapi import APIRouter

from url_shorten_project.api.v1 import health, urls

api_router = APIRouter()

api_router.include_router(
    health.router,
    prefix="/health"
)

api_router.include_router(
    urls.router
)