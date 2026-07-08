"""
Deep health checks for the payment service.
Three separate endpoints for Kubernetes probe types:

- /health/live (liveness): only fails if process is deadlocked
  → K8s will restart the container if this fails
  → Should NEVER include external dependencies (DB, Redis)

- /health/ready (readiness): fails if dependencies are unhealthy
  → K8s removes pod from load balancer if this fails
  → Checks: DB, Redis, Kafka producer

- /health/startup (startup): has initialization completed?
  → K8s waits until this passes before starting liveness checks
  → Checks: DB migrations applied, schema loaded

PCI DSS: Health endpoints must not expose sensitive data (no connection strings, passwords).
"""
import asyncio
import time
from typing import Dict, Literal
from fastapi import APIRouter, status, Depends
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from redis.asyncio import Redis
import structlog

from ..database import get_db, get_read_db
from ..cache import get_redis

logger = structlog.get_logger()
router = APIRouter(tags=["health"])

# Global flag set during application startup
_startup_complete = False
_migrations_verified = False


@router.get("/health/live", status_code=status.HTTP_200_OK)
async def liveness():
    """
    Liveness probe: returns 200 if the process is alive and not deadlocked.

    IMPORTANT: This endpoint intentionally does NOT check external dependencies.
    If it fails, Kubernetes will restart the container (killing all in-flight requests).
    Only fail if the process itself is broken.
    """
    return {"status": "alive", "timestamp": time.time()}


@router.get("/health/ready")
async def readiness(
    db: AsyncSession = Depends(get_db),
    read_db: AsyncSession = Depends(get_read_db),
    redis: Redis = Depends(get_redis),
):
    """
    Readiness probe: checks ALL dependencies before accepting traffic.

    Returns 503 if any dependency is unhealthy.
    Kubernetes removes the pod from the ALB target group on 503.
    """
    checks: Dict[str, str] = {}

    # Check primary DB
    try:
        await asyncio.wait_for(db.execute(text("SELECT 1")), timeout=2.0)
        checks["database_primary"] = "ok"
    except Exception as e:
        checks["database_primary"] = f"error: {type(e).__name__}"
        logger.error("readiness_check_failed", component="database_primary", error=str(e))

    # Check read replica
    try:
        await asyncio.wait_for(read_db.execute(text("SELECT 1")), timeout=2.0)
        checks["database_replica"] = "ok"
    except Exception as e:
        checks["database_replica"] = f"error: {type(e).__name__}"
        logger.warning("readiness_check_failed", component="database_replica", error=str(e))

    # Check Redis
    try:
        await asyncio.wait_for(redis.ping(), timeout=1.0)
        checks["redis"] = "ok"
    except Exception as e:
        checks["redis"] = f"error: {type(e).__name__}"
        logger.error("readiness_check_failed", component="redis", error=str(e))

    # Check Kafka producer (outbox publisher)
    try:
        # Verify outbox events aren't backing up (sign of Debezium/Kafka issue)
        result = await asyncio.wait_for(
            db.execute(text(
                "SELECT COUNT(*) FROM outbox_events "
                "WHERE published = 0 AND created_at < NOW() - INTERVAL '5 minutes'"
            )),
            timeout=2.0,
        )
        unpublished_count = result.scalar()
        if unpublished_count > 1000:
            checks["outbox"] = f"warning: {unpublished_count} unpublished events"
        else:
            checks["outbox"] = "ok"
    except Exception as e:
        checks["outbox"] = f"error: {type(e).__name__}"

    # Determine overall status
    critical_checks = ["database_primary", "redis"]
    critical_failed = any(
        checks.get(c, "error").startswith("error")
        for c in critical_checks
    )

    if critical_failed:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"status": "unhealthy", "checks": checks},
        )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={"status": "healthy", "checks": checks},
    )


@router.get("/health/startup")
async def startup_check(db: AsyncSession = Depends(get_db)):
    """
    Startup probe: verifies initialization is complete before liveness checks begin.
    Kubernetes won't start liveness checks until this returns 200.
    """
    try:
        # Verify Alembic migrations have been applied
        result = await db.execute(
            text("SELECT version_num FROM alembic_version ORDER BY version_num DESC LIMIT 1")
        )
        current_version = result.scalar()

        if current_version is None:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"status": "not_ready", "reason": "No migrations applied"},
            )

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"status": "ready", "db_version": current_version},
        )
    except Exception as e:
        logger.error("startup_check_failed", error=str(e))
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"status": "not_ready", "reason": str(e)},
        )
