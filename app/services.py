from __future__ import annotations

import hashlib
import json
from collections import Counter
from typing import Any

import asyncpg

from app.errors import CouponServiceError
from app.schemas import (
    CancelOrderResponse,
    CouponResponse,
    CouponType,
    CreateCouponRequest,
    RedeemRequest,
    RedeemSuccessResponse,
    ReversedCouponDetail,
)


def compute_request_hash(req: RedeemRequest) -> str:
    """Deterministic SHA-256 hash of a POST /redeem payload for idempotency checks."""
    canonical = json.dumps(
        {
            "code": req.code,
            "customer_id": req.customer_id,
            "order_id": req.order_id,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _parse_jsonb(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        return json.loads(value)
    return dict(value)


async def _complete_idempotency_key(
    conn: asyncpg.Connection,
    idempotency_key: str,
    status_code: int,
    response_body: dict[str, Any],
) -> None:
    await conn.execute(
        """
        UPDATE idempotency_keys
        SET status = 'COMPLETED',
            response_status = $2,
            response_body = $3::jsonb,
            completed_at = clock_timestamp()
        WHERE key = $1
        """,
        idempotency_key,
        status_code,
        json.dumps(response_body),
    )


async def create_coupon(
    pool: asyncpg.Pool,
    req: CreateCouponRequest,
) -> CouponResponse:
    """Seed a new coupon row in PostgreSQL."""
    try:
        row = await pool.fetchrow(
            """
            INSERT INTO coupons (code, type, max_redemptions, redeemed_count, discount_percent, expires_at)
            VALUES ($1, $2::coupon_type, $3, 0, $4, $5)
            RETURNING code, type, max_redemptions, redeemed_count,
                      (max_redemptions - redeemed_count) AS remaining,
                      discount_percent, expires_at
            """,
            req.code,
            req.type.value,
            req.max_redemptions,
            req.discount_percent,
            req.expires_at,
        )
    except asyncpg.UniqueViolationError as exc:
        raise CouponServiceError(
            status_code=409,
            error_code="coupon_already_exists",
            message=f"Coupon with code '{req.code}' already exists.",
        ) from exc

    assert row is not None
    return CouponResponse(
        code=row["code"],
        type=CouponType(row["type"]),
        max_redemptions=row["max_redemptions"],
        redeemed_count=row["redeemed_count"],
        remaining=row["remaining"],
        discount_percent=float(row["discount_percent"]),
        expires_at=row["expires_at"],
    )


async def get_coupon(pool: asyncpg.Pool, code: str) -> CouponResponse:
    """Strongly consistent direct read of current coupon counts from PostgreSQL."""
    cleaned = code.strip()
    row = await pool.fetchrow(
        """
        SELECT code, type, max_redemptions, redeemed_count,
               (max_redemptions - redeemed_count) AS remaining,
               discount_percent, expires_at
        FROM coupons
        WHERE code = $1
        """,
        cleaned,
    )
    if row is None:
        raise CouponServiceError(
            status_code=404,
            error_code="unknown_code",
            message=f"Coupon '{cleaned}' does not exist.",
        )

    return CouponResponse(
        code=row["code"],
        type=CouponType(row["type"]),
        max_redemptions=row["max_redemptions"],
        redeemed_count=row["redeemed_count"],
        remaining=row["remaining"],
        discount_percent=float(row["discount_percent"]),
        expires_at=row["expires_at"],
    )


async def redeem_coupon(
    pool: asyncpg.Pool,
    idempotency_key: str,
    req: RedeemRequest,
) -> RedeemSuccessResponse:
    """Atomically redeem a coupon under PostgreSQL row locks.

    Lock hierarchy (strictly acyclic across all endpoints):
        idempotency_keys (PK insert/conflict) -> coupons (FOR UPDATE) -> redemptions (INSERT)

    Expiry is evaluated using PostgreSQL's `clock_timestamp()` strictly AFTER
    acquiring the exclusive row lock on `coupons`, ensuring linearizable,
    clock-skew-free resolution right across `expires_at`.
    """
    request_hash = compute_request_hash(req)
    rejection: CouponServiceError | None = None
    success_response: RedeemSuccessResponse | None = None

    async with pool.acquire() as conn:
        async with conn.transaction(isolation="read_committed"):
            # 1. Idempotency gate: concurrent identical keys block in PostgreSQL on the
            #    PK index until the first transaction commits or rolls back.
            claimed_key = await conn.fetchval(
                """
                INSERT INTO idempotency_keys (key, request_hash, status)
                VALUES ($1, $2, 'PROCESSING')
                ON CONFLICT (key) DO NOTHING
                RETURNING key
                """,
                idempotency_key,
                request_hash,
            )

            if claimed_key is None:
                existing = await conn.fetchrow(
                    """
                    SELECT request_hash, status, response_status, response_body
                    FROM idempotency_keys
                    WHERE key = $1
                    """,
                    idempotency_key,
                )
                assert existing is not None
                if existing["request_hash"] != request_hash:
                    raise CouponServiceError(
                        status_code=422,
                        error_code="idempotency_key_conflict",
                        message="Idempotency-Key was already used with a different request payload.",
                    )
                raise CouponServiceError(
                    status_code=409,
                    error_code="idempotency_replay",
                    message="This Idempotency-Key has already been processed.",
                    extra={
                        "original_status": existing["response_status"],
                        "original_response": _parse_jsonb(existing["response_body"]),
                    },
                )

            # 2. Acquire exclusive row lock on the coupon FIRST.
            coupon = await conn.fetchrow(
                """
                SELECT code, type, max_redemptions, redeemed_count, discount_percent, expires_at
                FROM coupons
                WHERE code = $1
                FOR UPDATE
                """,
                req.code,
            )

            if coupon is None:
                rejection = CouponServiceError(
                    status_code=404,
                    error_code="unknown_code",
                    message=f"Coupon '{req.code}' does not exist.",
                )
            else:
                # 3. Sample PostgreSQL authoritative wall clock strictly AFTER lock acquisition.
                db_now = await conn.fetchval("SELECT clock_timestamp()")

                if coupon["expires_at"] <= db_now:
                    rejection = CouponServiceError(
                        status_code=410,
                        error_code="expired",
                        message=f"Coupon '{req.code}' has expired.",
                    )
                else:
                    # 4. Prevent duplicate redemption of the same coupon on the same order.
                    order_exists = await conn.fetchval(
                        """
                        SELECT EXISTS(
                            SELECT 1
                            FROM redemptions
                            WHERE order_id = $1 AND coupon_code = $2
                        )
                        """,
                        req.order_id,
                        req.code,
                    )

                    if order_exists:
                        rejection = CouponServiceError(
                            status_code=409,
                            error_code="order_already_redeemed",
                            message=(
                                f"Order '{req.order_id}' already has a redemption record "
                                f"for coupon '{req.code}'."
                            ),
                        )
                    else:
                        # 5. Enforce STANDARD per-customer rule:
                        #    - Max 1 active redemption at any time
                        #    - Allowed to reuse ONCE after first cancellation (attempt 2),
                        #      and blocked permanently after a second cancellation.
                        customer_attempt_no: int | None = None
                        if coupon["type"] == CouponType.STANDARD.value:
                            history = await conn.fetchrow(
                                """
                                SELECT
                                    COUNT(*)::int AS total_count,
                                    COUNT(*) FILTER (WHERE status = 'ACTIVE')::int AS active_count
                                FROM redemptions
                                WHERE coupon_code = $1 AND customer_id = $2
                                """,
                                req.code,
                                req.customer_id,
                            )
                            assert history is not None
                            if history["active_count"] > 0:
                                rejection = CouponServiceError(
                                    status_code=409,
                                    error_code="already_used",
                                    message=(
                                        f"Customer '{req.customer_id}' has already redeemed "
                                        f"STANDARD coupon '{req.code}'."
                                    ),
                                )
                            elif history["total_count"] >= 2:
                                rejection = CouponServiceError(
                                    status_code=409,
                                    error_code="already_used",
                                    message=(
                                        f"Customer '{req.customer_id}' has already used "
                                        f"STANDARD coupon '{req.code}' and exhausted their "
                                        "single post-cancellation reuse."
                                    ),
                                )
                            else:
                                customer_attempt_no = history["total_count"] + 1

                        # 6. Enforce global redemption cap (evaluated after per-customer check
                        #    so a customer reusing a STANDARD coupon gets 'already_used' even if
                        #    remaining == 0).
                        if rejection is None and coupon["redeemed_count"] >= coupon["max_redemptions"]:
                            rejection = CouponServiceError(
                                status_code=409,
                                error_code="no_redemptions_left",
                                message=f"Coupon '{req.code}' has no redemptions left.",
                            )

                        # 7. All checks passed -> insert redemption, increment counter, complete key.
                        if rejection is None:
                            redemption_id = await conn.fetchval(
                                """
                                INSERT INTO redemptions (
                                    coupon_code,
                                    coupon_type,
                                    customer_id,
                                    order_id,
                                    status,
                                    customer_attempt_no,
                                    idempotency_key,
                                    redeemed_at
                                )
                                VALUES ($1, $2::coupon_type, $3, $4, 'ACTIVE', $5, $6, $7)
                                RETURNING id
                                """,
                                req.code,
                                coupon["type"],
                                req.customer_id,
                                req.order_id,
                                customer_attempt_no,
                                idempotency_key,
                                db_now,
                            )

                            updated = await conn.fetchrow(
                                """
                                UPDATE coupons
                                SET redeemed_count = redeemed_count + 1
                                WHERE code = $1
                                  AND redeemed_count < max_redemptions
                                RETURNING redeemed_count, (max_redemptions - redeemed_count) AS remaining
                                """,
                                req.code,
                            )
                            if updated is None:
                                # Unreachable under FOR UPDATE, kept as defense-in-depth
                                raise RuntimeError("Atomic coupon counter update unexpectedly affected 0 rows")

                            success_response = RedeemSuccessResponse(
                                success=True,
                                remaining=updated["remaining"],
                                code=req.code,
                                discount_percent=float(coupon["discount_percent"]),
                                order_id=req.order_id,
                                redemption_id=redemption_id,
                            )
                            await _complete_idempotency_key(
                                conn,
                                idempotency_key,
                                200,
                                success_response.model_dump(mode="json"),
                            )

            # For deterministic business rejections (4xx), commit ONLY the completed
            # idempotency record (coupons and redemptions were never mutated), then raise
            # outside the transaction block.
            if rejection is not None:
                await _complete_idempotency_key(
                    conn,
                    idempotency_key,
                    rejection.status_code,
                    rejection.to_body(),
                )

    if rejection is not None:
        raise rejection

    assert success_response is not None
    return success_response


async def cancel_order(pool: asyncpg.Pool, order_id: str) -> CancelOrderResponse:
    """Idempotently reverse active coupon redemption(s) tied to an order.

    Acquires locks on `coupons` FIRST (ordered by code ASC) before updating
    `redemptions`, matching `redeem_coupon`'s lock hierarchy to prevent deadlocks.
    """
    cleaned_order_id = order_id.strip()

    async with pool.acquire() as conn:
        async with conn.transaction(isolation="read_committed"):
            # 1. Plain non-locking read to identify candidate coupon codes.
            active_codes_rows = await conn.fetch(
                """
                SELECT DISTINCT coupon_code
                FROM redemptions
                WHERE order_id = $1 AND status = 'ACTIVE'
                ORDER BY coupon_code ASC
                """,
                cleaned_order_id,
            )

            if not active_codes_rows:
                had_cancelled = await conn.fetchval(
                    """
                    SELECT EXISTS(
                        SELECT 1
                        FROM redemptions
                        WHERE order_id = $1 AND status = 'CANCELLED'
                    )
                    """,
                    cleaned_order_id,
                )
                return CancelOrderResponse(
                    order_id=cleaned_order_id,
                    reversed=False,
                    reason="already_cancelled" if had_cancelled else "no_redemption_found",
                    reversed_coupons=[],
                )

            coupon_codes = [row["coupon_code"] for row in active_codes_rows]

            # 2. Lock coupons FIRST in deterministic alphabetical order.
            await conn.fetch(
                """
                SELECT code
                FROM coupons
                WHERE code = ANY($1::varchar[])
                ORDER BY code ASC
                FOR UPDATE
                """,
                coupon_codes,
            )

            # 3. Atomically transition ACTIVE -> CANCELLED only for locked coupons.
            transitioned = await conn.fetch(
                """
                UPDATE redemptions
                SET status = 'CANCELLED',
                    cancelled_at = clock_timestamp()
                WHERE order_id = $1
                  AND status = 'ACTIVE'
                  AND coupon_code = ANY($2::varchar[])
                RETURNING coupon_code
                """,
                cleaned_order_id,
                coupon_codes,
            )

            if not transitioned:
                # Lost race to a concurrent cancel on another instance -> safe no-op.
                return CancelOrderResponse(
                    order_id=cleaned_order_id,
                    reversed=False,
                    reason="already_cancelled",
                    reversed_coupons=[],
                )

            # 4. Decrement each affected coupon by the exact number of rows transitioned.
            counts_by_code = Counter(row["coupon_code"] for row in transitioned)
            reversed_details: list[ReversedCouponDetail] = []

            for code in sorted(counts_by_code):
                slots = counts_by_code[code]
                updated = await conn.fetchrow(
                    """
                    UPDATE coupons
                    SET redeemed_count = redeemed_count - $2
                    WHERE code = $1
                      AND redeemed_count >= $2
                    RETURNING code, redeemed_count, (max_redemptions - redeemed_count) AS remaining
                    """,
                    code,
                    slots,
                )
                assert updated is not None
                reversed_details.append(
                    ReversedCouponDetail(
                        coupon_code=updated["code"],
                        slots_returned=slots,
                        redeemed_count=updated["redeemed_count"],
                        remaining=updated["remaining"],
                    )
                )

            return CancelOrderResponse(
                order_id=cleaned_order_id,
                reversed=True,
                reason=None,
                reversed_coupons=reversed_details,
            )
