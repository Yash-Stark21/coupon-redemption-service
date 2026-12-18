from __future__ import annotations

from datetime import datetime, timedelta, timezone

import asyncpg
import httpx
import pytest


def _future_iso(seconds: int = 3600) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def _past_iso(seconds: int = 60) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()


@pytest.mark.asyncio
async def test_dual_instances_are_distinct_os_processes(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls
    r1 = await http_client.get(f"{app1}/health")
    r2 = await http_client.get(f"{app2}/health")

    assert r1.status_code == 200
    assert r2.status_code == 200
    b1, b2 = r1.json(), r2.json()
    assert b1["database"] == "connected"
    assert b2["database"] == "connected"
    assert b1["pid"] != b2["pid"]
    assert b1["instance_id"] != b2["instance_id"]


@pytest.mark.asyncio
async def test_create_and_get_coupon_across_instances(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls
    payload = {
        "code": "WELCOME10",
        "max_redemptions": 5,
        "discount_percent": 10.5,
        "expires_at": _future_iso(),
        "type": "STANDARD",
    }

    created = await http_client.post(f"{app1}/coupons", json=payload)
    assert created.status_code == 201
    assert created.json()["redeemed_count"] == 0
    assert created.json()["remaining"] == 5

    # Strongly consistent read on app2 immediately sees coupon seeded on app1
    fetched = await http_client.get(f"{app2}/coupons/WELCOME10")
    assert fetched.status_code == 200
    body = fetched.json()
    assert body["code"] == "WELCOME10"
    assert body["redeemed_count"] == 0
    assert body["remaining"] == 5
    assert body["max_redemptions"] == 5
    assert body["discount_percent"] == 10.5
    assert body["type"] == "STANDARD"

    # Duplicate code rejected cleanly
    dup = await http_client.post(f"{app2}/coupons", json=payload)
    assert dup.status_code == 409
    assert dup.json()["error"] == "coupon_already_exists"

    # Unknown code returns 404
    missing = await http_client.get(f"{app1}/coupons/NO_SUCH_CODE")
    assert missing.status_code == 404
    assert missing.json()["error"] == "unknown_code"


@pytest.mark.asyncio
async def test_standard_coupon_single_reuse_after_first_cancel_and_blocked_after_second(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    app1, app2 = dual_instance_urls

    r = await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "STD_REUSE",
            "max_redemptions": 2,
            "discount_percent": 20,
            "expires_at": _future_iso(),
            "type": "STANDARD",
        },
    )
    assert r.status_code == 201

    # 1. Initial redemption by cust-1 on ord-1 succeeds
    r1 = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "k-1"},
        json={"code": "STD_REUSE", "customer_id": "cust-1", "order_id": "ord-1"},
    )
    assert r1.status_code == 200
    assert r1.json()["success"] is True
    assert r1.json()["remaining"] == 1

    # 2. Second attempt while ord-1 is active is rejected
    r_active_dup = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "k-active-dup"},
        json={"code": "STD_REUSE", "customer_id": "cust-1", "order_id": "ord-2"},
    )
    assert r_active_dup.status_code == 409
    assert r_active_dup.json()["error"] == "already_used"

    # 3. Cancel ord-1 (1st cancellation) -> slot returned
    c1 = await http_client.post(f"{app2}/orders/ord-1/cancel")
    assert c1.status_code == 200
    assert c1.json()["reversed"] is True
    assert c1.json()["reversed_coupons"][0]["remaining"] == 2

    # 4. First (and only) allowed reuse after 1st cancellation on ord-2 succeeds
    r2 = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "k-2"},
        json={"code": "STD_REUSE", "customer_id": "cust-1", "order_id": "ord-2"},
    )
    assert r2.status_code == 200
    assert r2.json()["success"] is True
    assert r2.json()["remaining"] == 1

    # 5. Another attempt while ord-2 is active is rejected
    r_active_dup2 = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "k-active-dup-2"},
        json={"code": "STD_REUSE", "customer_id": "cust-1", "order_id": "ord-3"},
    )
    assert r_active_dup2.status_code == 409
    assert r_active_dup2.json()["error"] == "already_used"

    # 6. Cancel ord-2 (2nd cancellation) -> global slot returned to pool
    c2 = await http_client.post(f"{app1}/orders/ord-2/cancel")
    assert c2.status_code == 200
    assert c2.json()["reversed"] is True
    assert c2.json()["reversed_coupons"][0]["remaining"] == 2

    # 7. Customer tries to reuse a 3rd time after 2nd cancellation -> BLOCKED!
    r3 = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "k-3"},
        json={"code": "STD_REUSE", "customer_id": "cust-1", "order_id": "ord-3"},
    )
    assert r3.status_code == 409
    assert r3.json()["error"] == "already_used"

    # 8. Another customer CAN claim the returned global slot
    r_other = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "k-other"},
        json={"code": "STD_REUSE", "customer_id": "cust-2", "order_id": "ord-4"},
    )
    assert r_other.status_code == 200
    assert r_other.json()["remaining"] == 1

    status = (await http_client.get(f"{app2}/coupons/STD_REUSE")).json()
    assert status["redeemed_count"] == 1
    assert status["remaining"] == 1

    active_rows = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'STD_REUSE' AND status = 'ACTIVE'"
    )
    assert active_rows == 1


@pytest.mark.asyncio
async def test_standard_already_used_takes_precedence_when_remaining_zero(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "ONE_SHOT",
            "max_redemptions": 1,
            "discount_percent": 50,
            "expires_at": _future_iso(),
            "type": "STANDARD",
        },
    )

    ok = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "one-1"},
        json={"code": "ONE_SHOT", "customer_id": "cust-a", "order_id": "ord-a1"},
    )
    assert ok.status_code == 200
    assert ok.json()["remaining"] == 0

    same_customer = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "one-2"},
        json={"code": "ONE_SHOT", "customer_id": "cust-a", "order_id": "ord-a2"},
    )
    assert same_customer.status_code == 409
    assert same_customer.json()["error"] == "already_used"

    other_customer = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "one-3"},
        json={"code": "ONE_SHOT", "customer_id": "cust-b", "order_id": "ord-b1"},
    )
    assert other_customer.status_code == 409
    assert other_customer.json()["error"] == "no_redemptions_left"


@pytest.mark.asyncio
async def test_stackable_coupon_unlimited_per_customer_respects_global_cap(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "REFERRAL",
            "max_redemptions": 3,
            "discount_percent": 15,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    for i in range(1, 4):
        target = app1 if i % 2 == 1 else app2
        resp = await http_client.post(
            f"{target}/redeem",
            headers={"Idempotency-Key": f"ref-{i}"},
            json={"code": "REFERRAL", "customer_id": "same-cust", "order_id": f"ord-{i}"},
        )
        assert resp.status_code == 200
        assert resp.json()["remaining"] == 3 - i

    # 4th hits global cap
    fourth = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "ref-4"},
        json={"code": "REFERRAL", "customer_id": "same-cust", "order_id": "ord-4"},
    )
    assert fourth.status_code == 409
    assert fourth.json()["error"] == "no_redemptions_left"

    # Cancel one order -> slot returns and same customer can redeem again
    cancel = await http_client.post(f"{app2}/orders/ord-2/cancel")
    assert cancel.status_code == 200
    assert cancel.json()["reversed"] is True

    fifth = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "ref-5"},
        json={"code": "REFERRAL", "customer_id": "same-cust", "order_id": "ord-5"},
    )
    assert fifth.status_code == 200
    assert fifth.json()["remaining"] == 0


@pytest.mark.asyncio
async def test_expired_and_unknown_coupon_rejection(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "EXPIRED_CODE",
            "max_redemptions": 10,
            "discount_percent": 25,
            "expires_at": _past_iso(30),
            "type": "STANDARD",
        },
    )

    r_exp = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "exp-1"},
        json={"code": "EXPIRED_CODE", "customer_id": "c1", "order_id": "o1"},
    )
    assert r_exp.status_code == 410
    assert r_exp.json()["error"] == "expired"

    r_unknown = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "unk-1"},
        json={"code": "DOES_NOT_EXIST", "customer_id": "c1", "order_id": "o2"},
    )
    assert r_unknown.status_code == 404
    assert r_unknown.json()["error"] == "unknown_code"

    status = (await http_client.get(f"{app1}/coupons/EXPIRED_CODE")).json()
    assert status["redeemed_count"] == 0
    assert status["remaining"] == 10


@pytest.mark.asyncio
async def test_redeem_without_idempotency_key_auto_generates_key(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "NO_IK_TEST",
            "max_redemptions": 5,
            "discount_percent": 10,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    # Omitted header -> auto-generates key and succeeds
    no_hdr = await http_client.post(
        f"{app1}/redeem",
        json={"code": "NO_IK_TEST", "customer_id": "c1", "order_id": "o-no-hdr"},
    )
    assert no_hdr.status_code == 200
    assert no_hdr.json()["remaining"] == 4

    # Empty header -> auto-generates key and succeeds
    blank_hdr = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": ""},
        json={"code": "NO_IK_TEST", "customer_id": "c1", "order_id": "o-blank-hdr"},
    )
    assert blank_hdr.status_code == 200
    assert blank_hdr.json()["remaining"] == 3

    # Duplicate order_id without header is still rejected via order_already_redeemed
    dup_order = await http_client.post(
        f"{app1}/redeem",
        json={"code": "NO_IK_TEST", "customer_id": "c1", "order_id": "o-no-hdr"},
    )
    assert dup_order.status_code == 409
    assert dup_order.json()["error"] == "order_already_redeemed"


@pytest.mark.asyncio
async def test_idempotency_replay_conflict_missing_header_and_post_cancel_retry(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "IDEMP_TEST",
            "max_redemptions": 5,
            "discount_percent": 10,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    # Overlong header -> 400
    long_hdr = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "k" * 256},
        json={"code": "IDEMP_TEST", "customer_id": "c1", "order_id": "o1"},
    )
    assert long_hdr.status_code == 400
    assert long_hdr.json()["error"] == "invalid_idempotency_key"

    # First call succeeds on app1
    payload = {"code": "IDEMP_TEST", "customer_id": "c1", "order_id": "o1"}
    first = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "idem-key-1"},
        json=payload,
    )
    assert first.status_code == 200
    assert first.json()["remaining"] == 4

    # Replay same key + same payload on app2 -> 409 idempotency_replay, NOT double-charged
    replay = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "idem-key-1"},
        json=payload,
    )
    assert replay.status_code == 409
    replay_body = replay.json()
    assert replay_body["success"] is False
    assert replay_body["error"] == "idempotency_replay"
    assert replay_body["original_status"] == 200
    assert replay_body["original_response"]["remaining"] == 4

    # Replay same key + DIFFERENT payload -> 422 idempotency_key_conflict
    mismatch = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "idem-key-1"},
        json={"code": "IDEMP_TEST", "customer_id": "c1", "order_id": "o-different"},
    )
    assert mismatch.status_code == 422
    assert mismatch.json()["error"] == "idempotency_key_conflict"

    # Count is STILL 1
    status = (await http_client.get(f"{app1}/coupons/IDEMP_TEST")).json()
    assert status["redeemed_count"] == 1
    assert status["remaining"] == 4

    # Cancel o1, then stale network retry with idem-key-1 must STILL return 409 replay (not re-redeem!)
    await http_client.post(f"{app1}/orders/o1/cancel")
    stale_retry = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "idem-key-1"},
        json=payload,
    )
    assert stale_retry.status_code == 409
    assert stale_retry.json()["error"] == "idempotency_replay"
    assert (await http_client.get(f"{app2}/coupons/IDEMP_TEST")).json()["redeemed_count"] == 0

    # Retrying a previously rejected key also returns 409 idempotency_replay with original error
    bad_first = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "idem-key-unknown"},
        json={"code": "NOPE", "customer_id": "c1", "order_id": "o-bad"},
    )
    assert bad_first.status_code == 404
    bad_retry = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "idem-key-unknown"},
        json={"code": "NOPE", "customer_id": "c1", "order_id": "o-bad"},
    )
    assert bad_retry.status_code == 409
    assert bad_retry.json()["error"] == "idempotency_replay"
    assert bad_retry.json()["original_status"] == 404


@pytest.mark.asyncio
async def test_order_already_redeemed_and_double_cancel_noop(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "CANCEL_TEST",
            "max_redemptions": 5,
            "discount_percent": 15,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    # Cancelling an order with no coupon is a clean no-op
    no_coupon = await http_client.post(f"{app1}/orders/ord-none/cancel")
    assert no_coupon.status_code == 200
    assert no_coupon.json()["reversed"] is False
    assert no_coupon.json()["reason"] == "no_redemption_found"

    # Redeem ord-1
    r1 = await http_client.post(
        f"{app1}/redeem",
        headers={"Idempotency-Key": "c-key-1"},
        json={"code": "CANCEL_TEST", "customer_id": "cust-1", "order_id": "ord-1"},
    )
    assert r1.status_code == 200

    # Different idempotency key on the SAME (order_id, coupon_code) is rejected
    r_dup_order = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "c-key-2"},
        json={"code": "CANCEL_TEST", "customer_id": "cust-1", "order_id": "ord-1"},
    )
    assert r_dup_order.status_code == 409
    assert r_dup_order.json()["error"] == "order_already_redeemed"

    # First cancel reverses the slot
    c1 = await http_client.post(f"{app1}/orders/ord-1/cancel")
    assert c1.status_code == 200
    assert c1.json()["reversed"] is True
    assert (await http_client.get(f"{app2}/coupons/CANCEL_TEST")).json()["redeemed_count"] == 0

    # Second cancel on the same order is a strict no-op (never decrements below 0)
    c2 = await http_client.post(f"{app2}/orders/ord-1/cancel")
    assert c2.status_code == 200
    assert c2.json()["reversed"] is False
    assert c2.json()["reason"] == "already_cancelled"
    assert (await http_client.get(f"{app1}/coupons/CANCEL_TEST")).json()["redeemed_count"] == 0
