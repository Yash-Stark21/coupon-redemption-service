from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Header, Path, Request
from fastapi.responses import JSONResponse

from app.config import get_settings
from app.db import close_db_pool, create_db_pool
from app.errors import CouponServiceError
from app.schemas import (
    CancelOrderResponse,
    CouponResponse,
    CreateCouponRequest,
    HealthResponse,
    RedeemRequest,
    RedeemSuccessResponse,
)
from app.services import cancel_order, create_coupon, get_coupon, redeem_coupon


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    pool = await create_db_pool(settings)
    app.state.settings = settings
    app.state.db_pool = pool
    try:
        yield
    finally:
        await close_db_pool(pool)


app = FastAPI(
    title="Coupon Redemption Service",
    description=(
        "Backend-only proof-of-concept FastAPI + PostgreSQL coupon redemption API "
        "with strict concurrency, expiry, cancellation reversal, and idempotency guarantees."
    ),
    version="0.1.0",
    lifespan=lifespan,
)


@app.exception_handler(CouponServiceError)
async def coupon_service_error_handler(
    _request: Request,
    exc: CouponServiceError,
) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content=exc.to_body())


def _get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.db_pool


@app.get("/health", response_model=HealthResponse, tags=["Health"])
async def health_check(request: Request) -> HealthResponse:
    pool = _get_pool(request)
    settings = request.app.state.settings
    await pool.fetchval("SELECT 1")
    return HealthResponse(
        status="ok",
        instance_id=settings.instance_id,
        pid=os.getpid(),
        database="connected",
    )


@app.post("/coupons", response_model=CouponResponse, status_code=201, tags=["Coupons"])
async def create_coupon_endpoint(
    payload: CreateCouponRequest,
    request: Request,
) -> CouponResponse:
    return await create_coupon(_get_pool(request), payload)


@app.get("/coupons/{code}", response_model=CouponResponse, tags=["Coupons"])
async def get_coupon_endpoint(
    request: Request,
    code: str = Path(..., description="Coupon code (e.g. coupon1 or scoupon1)", examples=["coupon1"]),
) -> CouponResponse:
    return await get_coupon(_get_pool(request), code)


@app.post("/redeem", response_model=RedeemSuccessResponse, tags=["Redemptions"])
async def redeem_coupon_endpoint(
    payload: RedeemRequest,
    request: Request,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        include_in_schema=False,
    ),
) -> RedeemSuccessResponse:
    if idempotency_key is None or not idempotency_key.strip():
        cleaned_key = f"auto-{uuid.uuid4().hex}"
    else:
        cleaned_key = idempotency_key.strip()
        if len(cleaned_key) > 255:
            raise CouponServiceError(
                status_code=400,
                error_code="invalid_idempotency_key",
                message="The 'Idempotency-Key' header must be at most 255 characters.",
            )

    return await redeem_coupon(_get_pool(request), cleaned_key, payload)


@app.post(
    "/orders/{order_id}/cancel",
    response_model=CancelOrderResponse,
    summary="Cancel Order & Reverse Coupon Redemption",
    description=(
        "Idempotently cancels active coupon redemption(s) for the given order_id "
        "and returns the slot(s) to the coupon pool."
    ),
    tags=["Redemptions", "Orders"],
)
async def cancel_order_endpoint(
    request: Request,
    order_id: str = Path(
        ...,
        description="Order ID to cancel (e.g. ord-1)",
        examples=["ord-1"],
    ),
) -> CancelOrderResponse:
    if not order_id.strip():
        raise CouponServiceError(
            status_code=400,
            error_code="invalid_order_id",
            message="order_id must not be blank.",
        )
    return await cancel_order(_get_pool(request), order_id)
