from fastapi import APIRouter

router = APIRouter(
    tags=["Health"]
)


@router.get("/live")
async def health_check():

    return {
        "status": "healthy",
        "service": "linkpulse"
    }