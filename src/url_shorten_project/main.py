from fastapi import FastAPI

app = FastAPI(
    title="LinkPulse",
    description="Distributed URL Shortening and Analytics Platform",
    version="0.1.0"
)

@app.get("/")
async def root():
    return {
        "message" : "Linkpulse",
        "status" : "running"
    }

@app.get("/health/live")
async def health_check():
    return {
        "status": "healthy"
    }