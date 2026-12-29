
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from sqlalchemy import text

from app.core.config import settings
from app.db.session import engine

from app.routers import (
    overview,
    incidents,
    campuses,
    ingestion,
    quality,
)


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description=(
        "Independent public-safety analytics research project "
        "using Penn State Daily Crime Log data."
    ),
    debug=settings.DEBUG,
)


app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        settings.FRONTEND_ORIGIN,
    ],
    allow_credentials=False,
    allow_methods=["GET", "PATCH"],
    allow_headers=["*"],
)


app.include_router(
    overview.router,
    prefix="/api/v1/overview",
    tags=["Overview"],
)

app.include_router(
    incidents.router,
    prefix="/api/v1/incidents",
    tags=["Incidents"],
)

app.include_router(
    campuses.router,
    prefix="/api/v1/campuses",
    tags=["Campuses"],
)

app.include_router(
    ingestion.router,
    prefix="/api/v1/ingestion",
    tags=["Ingestion"],
)

app.include_router(
    quality.router,
    prefix="/api/quality",
    tags=["Data Quality"],
)


@app.get("/")
def root():
    return {
        "message": "PSU Campus Crime Analytics API",
        "version": settings.APP_VERSION,
        "status": "running",
    }


@app.get("/health/live")
def health_live():
    return {
        "status": "healthy",
    }


@app.get("/health/ready")
def health_ready():
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        return {
            "status": "ready",
            "database": "connected",
        }

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "status": "not_ready",
                "database": "unavailable",
            },
        ) from exc
