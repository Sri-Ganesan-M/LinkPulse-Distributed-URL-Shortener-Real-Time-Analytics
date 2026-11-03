from fastapi import APIRouter, status , Depends

from url_shorten_project.dependencies.common import DatabaseSession
from url_shorten_project.schemas.url import URLCreate, URLResponse
from url_shorten_project.services.url_service import create_short_url
from url_shorten_project.dependencies.rate_limit import rate_limit

router = APIRouter(
    prefix="/urls",
    tags=["URLs"]
)


@router.post(
    "/",
    response_model=URLResponse,
    dependencies=[Depends(rate_limit)],
)
async def create_url_endpoint(
    payload: URLCreate,
    db: DatabaseSession
):

    url = await create_short_url(
        db=db,
        original_url=str(payload.original_url),
        expires_at=payload.expires_at
    )

    return URLResponse(
        id=url.id,
        short_code=url.short_code,
        original_url=url.original_url,
        short_url=f"http://localhost:8000/{url.short_code}",
        created_at=url.created_at,
        expires_at=url.expires_at
    )