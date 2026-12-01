"""
PulseBoard API server.

    python -m ai_agents.main          # dev server on APP_HOST:APP_PORT (default 0.0.0.0:8000)
    open http://localhost:8000/docs   # interactive API docs
"""
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from ai_agents.api.routes import router
from helpers.database.postgres import get_engine
from helpers.logger import get_logger

load_dotenv()
logger = get_logger(__name__)

VERSION = "3.0.0"

app = FastAPI(
    title="PulseBoard API",
    version=VERSION,
    description="Upload data → instant dashboard → ask an AI data analyst",
)

# Only the frontend(s) listed in FRONTEND_URL (comma-separated) may call the API from a browser
frontend_origins = [o.strip() for o in os.getenv("FRONTEND_URL", "http://localhost:3000").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=frontend_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Disposition"],  # lets the browser read the export filename
)

app.include_router(router)


@app.get("/health", tags=["System"])
def health():
    """Service + database health."""
    db_ok = True
    try:
        with get_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as e:
        logger.error(f"Health check: database unreachable: {e}")
        db_ok = False
    return {
        "status": "healthy" if db_ok else "degraded",
        "database": "ok" if db_ok else "unreachable",
        "version": VERSION,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/", tags=["System"])
def root():
    return {"service": "PulseBoard API", "version": VERSION, "docs": "/docs", "health": "/health"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "ai_agents.main:app",
        host=os.getenv("APP_HOST", "0.0.0.0"),
        port=int(os.getenv("APP_PORT", "8000")),
        reload=os.getenv("DEBUG", "false").lower() == "true",
    )
