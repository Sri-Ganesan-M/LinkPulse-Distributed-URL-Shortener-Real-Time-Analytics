from fastapi import APIRouter

from url_shorten_project.api.v1 import health, urls

from url_shorten_project.api.v1 import analytics

api_router = APIRouter()

api_router.include_router(
    health.router,
    prefix="/health"
)

api_router.include_router(
    urls.router
)

api_router.include_router(analytics.router)