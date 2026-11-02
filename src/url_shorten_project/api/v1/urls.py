from fastapi import APIRouter

router = APIRouter(
    prefix="/urls",
    tags=["URLs"]
)


@router.get("/status")
async def url_service_status():

    return {
        "service": "url-management",
        "status": "not_implemented"
    }