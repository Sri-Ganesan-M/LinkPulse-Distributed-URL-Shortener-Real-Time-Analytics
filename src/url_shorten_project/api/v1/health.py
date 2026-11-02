from fastapi import APIRouter
from sqlalchemy import text

from url_shorten_project.dependencies.common import DatabaseSession


router = APIRouter(
    tags=["Health"]
)


@router.get("/live")
async def health_check():

    return {
        "status": "healthy",
        "service": "linkpulse"
    }


@router.get("/ready")

async def readiness_check(db: DatabaseSession):

    await db.execute(text("SELECT 1"))

    return {

        "status": "ready",

        "database": "connected"

    }