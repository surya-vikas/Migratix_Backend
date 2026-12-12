import sqlite3
from contextlib import asynccontextmanager
from time import perf_counter

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException
from starlette.middleware.trustedhost import TrustedHostMiddleware

from backend.app.api.pipelines import router as pipeline_router
from backend.app.api.migrations import router as migration_router
from backend.app.api.verification import router as verification_router
from backend.app.api.orchestration import router as orchestration_router
from backend.app.api.routes import router
from backend.app.core.config import Settings
from backend.app.core.logging import configure_logging
from backend.app.core.http_boundary import LocalHttpBoundary
from backend.app.schemas.workspace import ApiError, ErrorDetail, ErrorResponse
from backend.app.services.ir_conversion import IRConversionError
from backend.app.services.migrations import ArtifactsUnavailable, MigrationNotFound
from backend.app.services.verification import VerificationBusy, VerificationNotFound, VerificationUnavailable
from backend.app.repositories.orchestrations import OrchestrationConflict, OrchestrationNotFound
from backend.app.services.target_expressions import MappingError
from backend.app.services.pipelines import AnalysisPending, PipelineNotFound
from backend.app.services.static_source import SourceError
from backend.app.services.workspace import Workspace

logger = configure_logging()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings if settings is not None else Settings.from_environment()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        application.state.workspace = Workspace(settings)
        logger.info("application_ready", extra={"fields": {"version": settings.version}})
        yield

    application = FastAPI(
        title=settings.name,
        version=settings.version,
        description="Workspace API for migrating Airflow and PySpark pipelines to Databricks.",
        lifespan=lifespan,
    )
    @application.middleware("http")
    async def log_request(request: Request, call_next):
        started = perf_counter()
        try:
            response = await call_next(request)
        except Exception as exc:
            logger.error("unexpected_error", extra={"fields": {"error_type": type(exc).__name__}})
            error = ApiError(code="internal_error", message="An unexpected error occurred.")
            response = JSONResponse(status_code=500, content=ErrorResponse(error=error).model_dump())
        logger.info(
            "request_completed",
            extra={"fields": {
                "method": request.method,
                "route": getattr(request.scope.get("route"), "path", None),
                "status_code": response.status_code,
                "duration_ms": round((perf_counter() - started) * 1000, 2),
            }},
        )
        return response

    application.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_methods=["GET", "POST"],
        allow_headers=["Accept", "Content-Type"],
    )
    application.add_middleware(LocalHttpBoundary, origins=settings.cors_origins)
    application.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])

    @application.exception_handler(HTTPException)
    async def handle_http_error(_request: Request, exc: HTTPException):
        codes = {
            404: "not_found", 405: "method_not_allowed", 413: "payload_too_large",
            415: "unsupported_media_type", 503: "unavailable",
        }
        error = ApiError(code=codes.get(exc.status_code, "http_error"), message=str(exc.detail))
        return JSONResponse(
            status_code=exc.status_code,
            content=ErrorResponse(error=error).model_dump(),
            headers=exc.headers,
        )

    @application.exception_handler(RequestValidationError)
    async def handle_validation_error(_request: Request, exc: RequestValidationError):
        error = ApiError(
            code="validation_error",
            message="One or more request parameters are invalid.",
            details=[
                ErrorDetail(field=".".join(map(str, item["loc"])), code=item["type"])
                for item in exc.errors()
            ],
        )
        return JSONResponse(status_code=422, content=ErrorResponse(error=error).model_dump())

    @application.exception_handler(sqlite3.Error)
    async def handle_database_error(_request: Request, _exc: sqlite3.Error):
        logger.error("metadata_query_failed")
        error = ApiError(code="unavailable", message="Metadata database is unavailable")
        return JSONResponse(status_code=503, content=ErrorResponse(error=error).model_dump())

    @application.exception_handler(SourceError)
    @application.exception_handler(PipelineNotFound)
    @application.exception_handler(AnalysisPending)
    @application.exception_handler(IRConversionError)
    @application.exception_handler(MappingError)
    @application.exception_handler(MigrationNotFound)
    @application.exception_handler(ArtifactsUnavailable)
    @application.exception_handler(VerificationNotFound)
    @application.exception_handler(VerificationBusy)
    @application.exception_handler(VerificationUnavailable)
    @application.exception_handler(OrchestrationConflict)
    @application.exception_handler(OrchestrationNotFound)
    async def handle_source_error(_request: Request, exc: Exception):
        status_code, code = {
            SourceError: (422, "invalid_source"),
            PipelineNotFound: (404, "not_found"),
            AnalysisPending: (409, "analysis_pending"),
            IRConversionError: (422, "invalid_ir"),
            MappingError: (422, "migration_mapping_error"),
            MigrationNotFound: (404, "not_found"),
            ArtifactsUnavailable: (409, "artifacts_unavailable"),
            VerificationNotFound: (404, "not_found"),
            VerificationBusy: (409, "verification_busy"),
            VerificationUnavailable: (409, "verification_unavailable"),
            OrchestrationConflict: (409, "orchestration_conflict"),
            OrchestrationNotFound: (404, "not_found"),
        }[type(exc)]
        error = ApiError(code=code, message=str(exc))
        return JSONResponse(status_code=status_code, content=ErrorResponse(error=error).model_dump())

    application.include_router(router)
    application.include_router(pipeline_router)
    application.include_router(migration_router)
    application.include_router(verification_router)
    application.include_router(orchestration_router)
    return application


app = create_app()
