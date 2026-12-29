
from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from sqlalchemy import text
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.config import settings
from app.db.session import engine

from app.routers import (
    overview,
    incidents,
    analytics,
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
    debug=False,
)


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(
        request: Request,
        exc: StarletteHTTPException,
):
    detail = exc.detail
    message = detail if isinstance(detail, str) else "Request failed."
    details = None if isinstance(detail, str) else detail
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "code": f"HTTP_{exc.status_code}",
                "message": message,
                "details": jsonable_encoder(details),
            },
        },
        headers=exc.headers,
    )


@app.exception_handler(RequestValidationError)
async def request_validation_exception_handler(
        request: Request,
        exc: RequestValidationError,
):
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "VALIDATION_ERROR",
                "message": "Request validation failed.",
                "details": jsonable_encoder(exc.errors()),
            },
        },
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(
        request: Request,
        exc: Exception,
):
    return JSONResponse(
        status_code=500,
        content={
            "error": {
                "code": "INTERNAL_SERVER_ERROR",
                "message": "An unexpected error occurred.",
                "details": None,
            },
        },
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
    analytics.router,
    prefix="/api/v1/analytics",
    tags=["Analytics"],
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
