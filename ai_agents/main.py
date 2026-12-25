"""
PulseBoard API server.

    python -m ai_agents.main          # dev server on APP_HOST:APP_PORT (default 0.0.0.0:8000)
    open http://localhost:8000/docs   # interactive API docs
"""
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from ai_agents.api.routes import router
from helpers.database.postgres import get_engine
from helpers.jobs import recover_interrupted_jobs
from helpers.logger import get_logger
from pipelines.ingestion.history import fail_interrupted_loads
from pipelines.ingestion.storage import clean_leftovers

load_dotenv()
logger = get_logger(__name__)

VERSION = "3.0.0"


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        recover_interrupted_jobs()
        clean_leftovers()
        fail_interrupted_loads()
    except Exception as e:  # still start, so /health can say what's wrong
        logger.error(f"Startup clean-up skipped: {e}")
    yield


app = FastAPI(
    lifespan=lifespan,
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
