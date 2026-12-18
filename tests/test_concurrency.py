from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import asyncpg
import httpx
import pytest


def _future_iso(seconds: int = 3600) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


@pytest.mark.asyncio
async def test_flash_sale_standard_cap_exact_across_two_instances(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    """60 simultaneous redemptions across app1 & app2 against max_redemptions=10."""
    app1, app2 = dual_instance_urls
    max_redemptions = 10
    total_requests = 60

    resp = await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "FLASH_STD",
            "max_redemptions": max_redemptions,
            "discount_percent": 30,
            "expires_at": _future_iso(),
            "type": "STANDARD",
        },
    )
    assert resp.status_code == 201

    async def fire(i: int) -> httpx.Response:
        target = app1 if i % 2 == 0 else app2
        return await http_client.post(
            f"{target}/redeem",
            headers={"Idempotency-Key": f"flash-std-{i}"},
            json={
                "code": "FLASH_STD",
                "customer_id": f"cust-{i}",
                "order_id": f"ord-std-{i}",
            },
        )

    responses = await asyncio.gather(*(fire(i) for i in range(total_requests)))

    successes = [r for r in responses if r.status_code == 200]
    exhausted = [
        r for r in responses
        if r.status_code == 409 and r.json().get("error") == "no_redemptions_left"
    ]

    assert len(successes) == max_redemptions
    assert len(exhausted) == total_requests - max_redemptions

    # Strict serialization proof: returned remaining counts form the exact set {0..9}
    remaining_values = sorted(r.json()["remaining"] for r in successes)
    assert remaining_values == list(range(max_redemptions))

    # Both instances report exact count immediately
    for url in (app1, app2):
        status = (await http_client.get(f"{url}/coupons/FLASH_STD")).json()
        assert status["redeemed_count"] == max_redemptions
        assert status["remaining"] == 0

    db_count = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'FLASH_STD' AND status = 'ACTIVE'"
    )
    assert db_count == max_redemptions


@pytest.mark.asyncio
async def test_flash_sale_stackable_same_customer_cap_exact_across_two_instances(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    """50 simultaneous STACKABLE redemptions for the SAME customer across app1 & app2."""
    app1, app2 = dual_instance_urls
    max_redemptions = 15
    total_requests = 50

    resp = await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "FLASH_STACK",
            "max_redemptions": max_redemptions,
            "discount_percent": 12.5,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )
    assert resp.status_code == 201

    async def fire(i: int) -> httpx.Response:
        target = app1 if i % 2 == 0 else app2
        return await http_client.post(
            f"{target}/redeem",
            headers={"Idempotency-Key": f"flash-stack-{i}"},
            json={
                "code": "FLASH_STACK",
                "customer_id": "power-customer",
                "order_id": f"ord-stack-{i}",
            },
        )

    responses = await asyncio.gather(*(fire(i) for i in range(total_requests)))

    successes = [r for r in responses if r.status_code == 200]
    exhausted = [
        r for r in responses
        if r.status_code == 409 and r.json().get("error") == "no_redemptions_left"
    ]

    assert len(successes) == max_redemptions
    assert len(exhausted) == total_requests - max_redemptions
    assert sorted(r.json()["remaining"] for r in successes) == list(range(max_redemptions))

    status = (await http_client.get(f"{app2}/coupons/FLASH_STACK")).json()
    assert status["redeemed_count"] == max_redemptions
    assert status["remaining"] == 0

    db_count = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'FLASH_STACK' AND status = 'ACTIVE'"
    )
    assert db_count == max_redemptions


@pytest.mark.asyncio
async def test_same_customer_standard_concurrent_race_and_single_reuse_limit(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
) -> None:
    """Same customer hammers STANDARD coupon concurrently: 1 initial, 1 reuse after 1st cancel, 0 after 2nd cancel."""
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "STD_RACE",
            "max_redemptions": 20,
            "discount_percent": 25,
            "expires_at": _future_iso(),
            "type": "STANDARD",
        },
    )

    async def wave(prefix: str, count: int) -> list[httpx.Response]:
        async def send(i: int) -> httpx.Response:
            target = app1 if i % 2 == 0 else app2
            return await http_client.post(
                f"{target}/redeem",
                headers={"Idempotency-Key": f"{prefix}-k-{i}"},
                json={
                    "code": "STD_RACE",
                    "customer_id": "racer-1",
                    "order_id": f"{prefix}-ord-{i}",
                },
            )

        return list(await asyncio.gather(*(send(i) for i in range(count))))

    # Wave 1: 20 simultaneous initial attempts -> exactly 1 succeeds, 19 already_used
    w1 = await wave("w1", 20)
    w1_ok = [r for r in w1 if r.status_code == 200]
    w1_dup = [r for r in w1 if r.status_code == 409 and r.json().get("error") == "already_used"]
    assert len(w1_ok) == 1
    assert len(w1_dup) == 19

    # Cancel 1st winning order
    first_order_id = w1_ok[0].json()["order_id"]
    c1 = await http_client.post(f"{app2}/orders/{first_order_id}/cancel")
    assert c1.status_code == 200
    assert c1.json()["reversed"] is True

    # Wave 2: 20 simultaneous reuse attempts -> exactly 1 succeeds (single allowed reuse), 19 already_used
    w2 = await wave("w2", 20)
    w2_ok = [r for r in w2 if r.status_code == 200]
    w2_dup = [r for r in w2 if r.status_code == 409 and r.json().get("error") == "already_used"]
    assert len(w2_ok) == 1
    assert len(w2_dup) == 19

    # Cancel 2nd winning order
    second_order_id = w2_ok[0].json()["order_id"]
    c2 = await http_client.post(f"{app1}/orders/{second_order_id}/cancel")
    assert c2.status_code == 200
    assert c2.json()["reversed"] is True

    # Wave 3: 10 simultaneous attempts after 2nd cancel -> 0 succeed, 10 already_used
    w3 = await wave("w3", 10)
    w3_ok = [r for r in w3 if r.status_code == 200]
    w3_dup = [r for r in w3 if r.status_code == 409 and r.json().get("error") == "already_used"]
    assert len(w3_ok) == 0
    assert len(w3_dup) == 10

    status = (await http_client.get(f"{app1}/coupons/STD_RACE")).json()
    assert status["redeemed_count"] == 0
    assert status["remaining"] == 20


@pytest.mark.asyncio
async def test_concurrent_idempotency_key_storm_charged_once(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    """15 simultaneous requests with identical Idempotency-Key split across app1 & app2."""
    app1, app2 = dual_instance_urls
    storm_size = 15

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "IDEMP_STORM",
            "max_redemptions": 10,
            "discount_percent": 15,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    payload = {"code": "IDEMP_STORM", "customer_id": "cust-1", "order_id": "ord-storm-1"}

    async def fire(i: int) -> httpx.Response:
        target = app1 if i % 2 == 0 else app2
        return await http_client.post(
            f"{target}/redeem",
            headers={"Idempotency-Key": "shared-storm-key"},
            json=payload,
        )

    responses = await asyncio.gather(*(fire(i) for i in range(storm_size)))

    winners = [r for r in responses if r.status_code == 200]
    replays = [
        r for r in responses
        if r.status_code == 409 and r.json().get("error") == "idempotency_replay"
    ]

    assert len(winners) == 1
    assert len(replays) == storm_size - 1
    for rep in replays:
        body = rep.json()
        assert body["original_status"] == 200
        assert body["original_response"]["remaining"] == 9

    status = (await http_client.get(f"{app2}/coupons/IDEMP_STORM")).json()
    assert status["redeemed_count"] == 1
    assert status["remaining"] == 9

    db_count = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'IDEMP_STORM'"
    )
    assert db_count == 1


@pytest.mark.asyncio
async def test_concurrent_double_cancel_storm_returns_slot_once(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    """15 simultaneous POST /orders/:order_id/cancel calls across app1 & app2 decrement count once."""
    app1, app2 = dual_instance_urls
    storm_size = 15

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "CANCEL_STORM",
            "max_redemptions": 5,
            "discount_percent": 20,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    # Seed two active redemptions so remaining should land at 4 (redeemed_count = 1)
    for idx in (1, 2):
        r = await http_client.post(
            f"{app1}/redeem",
            headers={"Idempotency-Key": f"cs-k-{idx}"},
            json={"code": "CANCEL_STORM", "customer_id": f"c-{idx}", "order_id": f"ord-cs-{idx}"},
        )
        assert r.status_code == 200

    async def fire_cancel(i: int) -> httpx.Response:
        target = app1 if i % 2 == 0 else app2
        return await http_client.post(f"{target}/orders/ord-cs-1/cancel")

    responses = await asyncio.gather(*(fire_cancel(i) for i in range(storm_size)))
    assert all(r.status_code == 200 for r in responses)

    reversed_true = [r for r in responses if r.json()["reversed"] is True]
    reversed_false = [r for r in responses if r.json()["reversed"] is False]

    assert len(reversed_true) == 1
    assert len(reversed_false) == storm_size - 1
    assert all(r.json()["reason"] == "already_cancelled" for r in reversed_false)

    status = (await http_client.get(f"{app1}/coupons/CANCEL_STORM")).json()
    assert status["redeemed_count"] == 1
    assert status["remaining"] == 4

    active_count = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'CANCEL_STORM' AND status = 'ACTIVE'"
    )
    assert active_count == 1


@pytest.mark.asyncio
async def test_concurrent_redeem_and_cancel_no_deadlocks_exact_count(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    """Simultaneous redeems and cancels on the same coupon never deadlock and stay exact."""
    app1, app2 = dual_instance_urls

    await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "MIX_STORM",
            "max_redemptions": 15,
            "discount_percent": 10,
            "expires_at": _future_iso(),
            "type": "STACKABLE",
        },
    )

    # Seed 10 initial active redemptions
    for i in range(10):
        r = await http_client.post(
            f"{app1}/redeem",
            headers={"Idempotency-Key": f"mix-init-{i}"},
            json={"code": "MIX_STORM", "customer_id": f"init-{i}", "order_id": f"ord-init-{i}"},
        )
        assert r.status_code == 200

    async def do_cancel(i: int) -> httpx.Response:
        target = app1 if i % 2 == 0 else app2
        return await http_client.post(f"{target}/orders/ord-init-{i}/cancel")

    async def do_redeem(i: int) -> httpx.Response:
        target = app2 if i % 2 == 0 else app1
        return await http_client.post(
            f"{target}/redeem",
            headers={"Idempotency-Key": f"mix-new-{i}"},
            json={"code": "MIX_STORM", "customer_id": f"new-{i}", "order_id": f"ord-new-{i}"},
        )

    tasks = [do_cancel(i) for i in range(10)] + [do_redeem(i) for i in range(20)]
    results = await asyncio.gather(*tasks)

    cancel_resps = results[:10]
    redeem_resps = results[10:]

    # Zero 5xx errors or deadlocks
    assert all(r.status_code == 200 for r in cancel_resps)
    assert all(r.status_code in (200, 409) for r in redeem_resps)

    cancelled_count = sum(1 for r in cancel_resps if r.json()["reversed"] is True)
    new_redeemed_count = sum(1 for r in redeem_resps if r.status_code == 200)
    assert cancelled_count == 10

    expected_active = 10 - cancelled_count + new_redeemed_count
    assert 0 <= expected_active <= 15

    status = (await http_client.get(f"{app2}/coupons/MIX_STORM")).json()
    assert status["redeemed_count"] == expected_active
    assert status["remaining"] == 15 - expected_active

    db_active = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'MIX_STORM' AND status = 'ACTIVE'"
    )
    assert db_active == expected_active


@pytest.mark.asyncio
async def test_in_flight_expiry_boundary_consistent_across_two_instances(
    dual_instance_urls: tuple[str, str],
    http_client: httpx.AsyncClient,
    db_pool: asyncpg.Pool,
) -> None:
    """Requests straddling the exact expires_at instant resolve atomically against DB clock_timestamp()."""
    app1, app2 = dual_instance_urls

    # Anchor expires_at directly to PostgreSQL's clock (~450ms from now)
    expires_at = await db_pool.fetchval(
        "SELECT clock_timestamp() + interval '450 milliseconds'"
    )

    resp = await http_client.post(
        f"{app1}/coupons",
        json={
            "code": "EXPIRY_EDGE",
            "max_redemptions": 100,
            "discount_percent": 40,
            "expires_at": expires_at.isoformat(),
            "type": "STACKABLE",
        },
    )
    assert resp.status_code == 201

    # Stagger 40 requests from 0ms to ~780ms across both instances so they cleanly
    # straddle the exact 450ms expiry instant.
    async def staggered_fire(i: int) -> httpx.Response:
        await asyncio.sleep(i * 0.02)
        target = app1 if i % 2 == 0 else app2
        return await http_client.post(
            f"{target}/redeem",
            headers={"Idempotency-Key": f"exp-edge-{i}"},
            json={
                "code": "EXPIRY_EDGE",
                "customer_id": f"cust-{i}",
                "order_id": f"ord-exp-{i}",
            },
        )

    responses = await asyncio.gather(*(staggered_fire(i) for i in range(40)))

    successes = [r for r in responses if r.status_code == 200]
    expired = [r for r in responses if r.status_code == 410 and r.json().get("error") == "expired"]

    assert len(successes) + len(expired) == 40
    assert len(successes) > 0, "Expected some early requests before expires_at to succeed"
    assert len(expired) > 0, "Expected late requests after expires_at to be rejected"

    # Exact consistency between HTTP 200 count, GET /coupons/:code, and SQL table
    status = (await http_client.get(f"{app1}/coupons/EXPIRY_EDGE")).json()
    assert status["redeemed_count"] == len(successes)
    assert status["remaining"] == 100 - len(successes)

    db_count = await db_pool.fetchval(
        "SELECT COUNT(*) FROM redemptions WHERE coupon_code = 'EXPIRY_EDGE' AND status = 'ACTIVE'"
    )
    assert db_count == len(successes)

    # Provable SQL invariant: ZERO accepted redemptions occurred at or after expires_at
    post_expiry_violations = await db_pool.fetchval(
        """
        SELECT COUNT(*)
        FROM redemptions r
        JOIN coupons c ON c.code = r.coupon_code
        WHERE c.code = 'EXPIRY_EDGE'
          AND r.redeemed_at >= c.expires_at
        """
    )
    assert post_expiry_violations == 0

    # Any post-expiry call is strictly rejected
    late = await http_client.post(
        f"{app2}/redeem",
        headers={"Idempotency-Key": "exp-edge-after"},
        json={"code": "EXPIRY_EDGE", "customer_id": "late-c", "order_id": "late-o"},
    )
    assert late.status_code == 410
    assert late.json()["error"] == "expired"
