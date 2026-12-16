"""FastAPI service entry point: uvicorn backend.api.main:app."""

import asyncio
import logging
from contextlib import asynccontextmanager, suppress

import asyncpg
from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi_pagination import add_pagination
from openai import OpenAIError
from prometheus_fastapi_instrumentator import Instrumentator
from redis.exceptions import RedisError
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware
from starlette.exceptions import HTTPException

from backend.api import websocket
from backend.api.auth import AuthService, current_user
from backend.api.auth import router as auth_router
from backend.api.limiter import limiter
from backend.api.observe import SlowRequestMiddleware
from backend.api.routes import (
    analysis_rules,
    candles,
    collection,
    consensus,
    desk,
    exchange,
    funding,
    health,
    instruments,
    jev_settings,
    library,
    library_cycles,
    liquidations,
    m2,
    mark_index,
    movers,
    open_interest,
    opportunity_model,
    picks,
    quality,
    status,
    trades,
)
from backend.api.routes import (
    settings as ai_settings,
)
from backend.collector.instrument_discovery import InstrumentDiscovery
from backend.config.key_store import load_openai_key, warn_encryption_key
from backend.config.settings import get_settings
from backend.features.runtime import M2Runtime
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient
from backend.utils.logger import configure_logging


@asynccontextmanager
async def lifespan(app):
    settings = app.state.settings
    configure_logging(settings.log_level)
    app.state.auth = AuthService(settings)
    warn_encryption_key(settings)
    load_openai_key(settings)
    database, redis = TimescaleClient(settings), RedisClient(settings)
    discovery = InstrumentDiscovery(settings, None)
    app.state.database, app.state.redis = database, redis
    app.state.discovery, app.state.catalog_lock = discovery, asyncio.Lock()
    publisher = None
    runtime = None
    try:
        await database.connect()
        await redis.connect()
        runtime = M2Runtime(
            database.pool, discovery, settings, redis=redis.connection()
        )
        app.state.m2 = runtime
        runtime.start()
        publisher = asyncio.create_task(websocket.market_publisher(app))
        yield
    finally:
        try:
            if runtime:
                await runtime.close()
        finally:
            if publisher:
                publisher.cancel()
                with suppress(asyncio.CancelledError):
                    await publisher
            try:
                await discovery.close()
            finally:
                try:
                    await redis.close()
                finally:
                    await database.close()


def create_app(settings=None):
    settings = settings or get_settings()
    app = FastAPI(
        docs_url="/docs" if settings.api_docs_enabled else None,
        redoc_url="/redoc" if settings.api_docs_enabled else None,
        openapi_url="/openapi.json" if settings.api_docs_enabled else None,
        title="SentinelPerp API",
        version="1.0.0",
        lifespan=lifespan,
        description=(
            "USDT perpetual history and live data. All time filters require a timezone."
        ),
    )
    app.state.settings = settings
    app.state.auth = AuthService(app.state.settings)
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.add_middleware(SlowAPIMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=app.state.settings.api_cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE"],
        allow_headers=["*"],
    )
    # Outermost user middleware so the timer covers routing and the handler.
    app.add_middleware(SlowRequestMiddleware)

    @app.exception_handler(HTTPException)
    async def http_error(request, exc):
        return JSONResponse(
            {"error": {"code": exc.status_code, "message": exc.detail}},
            status_code=exc.status_code,
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        return JSONResponse(
            {
                "error": {
                    "code": 422,
                    "message": (
                        "共识条件请求参数无效。"
                        if request.url.path.startswith("/api/library/consensus")
                        else "案例请求参数无效，请检查时间、标题和标签。"
                        if request.url.path.startswith("/api/library/")
                        else "Invalid request"
                    ),
                    "details": [
                        {"loc": e["loc"], "msg": e["msg"]} for e in exc.errors()
                    ],
                }
            },
            status_code=422,
        )

    @app.exception_handler(Exception)
    async def unexpected_error(request: Request, exc: Exception):
        unavailable = isinstance(
            exc, (asyncpg.PostgresError, RedisError, OpenAIError, OSError, TimeoutError)
        )
        code = 503 if unavailable else 500
        logging.getLogger(__name__).exception("API request failed")
        return JSONResponse(
            {
                "error": {
                    "code": code,
                    "message": "Dependency unavailable"
                    if unavailable
                    else "Internal server error",
                }
            },
            status_code=code,
        )

    for error_type in (
        asyncpg.PostgresError,
        RedisError,
        OpenAIError,
        OSError,
        TimeoutError,
    ):
        app.add_exception_handler(error_type, unexpected_error)

    # Authentication routes
    app.include_router(auth_router, tags=["Authentication"])

    app.include_router(health.router, tags=["Health"])
    for module in (
        collection,
        instruments,
        trades,
        candles,
        funding,
        open_interest,
        liquidations,
        mark_index,
        quality,
        status,
    ):
        app.include_router(
            module.router,
            prefix="/api/v1",
            tags=[module.__name__.split(".")[-1]],
            dependencies=[Depends(current_user)],
        )
    app.include_router(ai_settings.router, prefix="/api", tags=["Settings"])
    app.include_router(jev_settings.router, prefix="/api", tags=["Settings"])
    app.include_router(exchange.router, prefix="/api", tags=["Exchanges"])
    app.include_router(
        analysis_rules.router,
        prefix="/api",
        tags=["Analysis rules"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(
        m2.router, prefix="/api", tags=["M2"], dependencies=[Depends(current_user)]
    )
    app.include_router(
        library_cycles.router,
        prefix="/api",
        tags=["Cycle library"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(
        library.router,
        prefix="/api",
        tags=["Case library"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(
        consensus.router,
        prefix="/api",
        tags=["Case library"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(
        movers.router,
        prefix="/api",
        tags=["Movers"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(
        opportunity_model.router,
        prefix="/api",
        tags=["Opportunity model"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(
        desk.router, prefix="/api", tags=["Desk"], dependencies=[Depends(current_user)]
    )
    app.include_router(
        picks.router,
        prefix="/api",
        tags=["Picks"],
        dependencies=[Depends(current_user)],
    )
    app.include_router(websocket.router)
    add_pagination(app)
    Instrumentator(
        should_instrument_requests_inprogress=True,
        excluded_handlers=["/metrics"],
    ).instrument(app).expose(
        app, endpoint="/metrics", dependencies=[Depends(current_user)]
    )
    return app


app = create_app()
