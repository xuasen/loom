"""
Baton Backend API

FastAPI application behind the Baton UI: Cognito sign-in and the Claude Code
session API used by the Claude worker.
"""
import logging
import os
from contextlib import asynccontextmanager
from typing import AsyncGenerator

# Delegate TLS verification to the OS trust store when enabled (e.g. behind a
# corporate TLS-intercepting proxy such as Zscaler, whose root CA OpenSSL 3.x
# rejects). Must run before any module creates an SSL context.
if os.getenv("LOOM_USE_SYSTEM_TRUST_STORE", "").lower() in ("1", "true", "yes"):
    import truststore

    truststore.inject_into_ssl()

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.routers import auth, claude

# Configure logging
LOG_LEVEL = os.getenv("LOG_LEVEL", "info").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Application lifespan handler."""
    logger.info("Initializing Baton backend...")

    # Refuse to serve at all if the local-dev auth bypass is enabled somewhere
    # that looks deployed. Deliberately the very first thing in startup: the
    # failure this guards against is an open admin panel, so it must not be
    # possible to serve a single request while it holds.
    from app.dependencies.auth import assert_local_dev_bypass_not_deployed
    assert_local_dev_bypass_not_deployed()

    yield

    logger.info("Shutting down Baton backend...")


# Create FastAPI application
app = FastAPI(
    title="Baton Backend API",
    description="Backend API for Baton: Claude Code sessions",
    version="2.0.0",
    lifespan=lifespan,
    docs_url="/api/docs",
    redoc_url="/api/redoc",
    openapi_url="/api/openapi.json",
)

# Configure CORS
FRONTEND_PORT = os.getenv("LOOM_FRONTEND_PORT", "5173")
_default_origins = [
    f"http://localhost:{FRONTEND_PORT}",
    "http://127.0.0.1:5173",
]
_extra_origins = os.getenv("LOOM_ALLOWED_ORIGINS", "")
ALLOWED_ORIGINS = _default_origins + [o.strip() for o in _extra_origins.split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth.router)
app.include_router(claude.router)


@app.get("/")
async def root() -> dict:
    """Root endpoint - health check."""
    return {
        "service": "Baton Backend API",
        "version": "2.0.0",
        "status": "running"
    }


@app.get("/health")
async def health() -> dict:
    """Health check endpoint."""
    return {"status": "healthy"}


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("LOOM_BACKEND_PORT", "8000"))
    host = os.getenv("LOOM_BACKEND_HOST", "127.0.0.1")  # nosec B104
    uvicorn.run(
        "app.main:app",
        host=host,
        port=port,
        reload=True,
        log_level=LOG_LEVEL.lower()
    )
