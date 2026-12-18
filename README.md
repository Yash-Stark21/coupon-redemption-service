# Coupon Redemption Service (FastAPI + Local PostgreSQL)

Backend-only proof-of-concept **Coupon Redemption Service** built with **FastAPI**, **`asyncpg`**, and **local PostgreSQL** using a hand-authored raw SQL schema (zero ORM auto-DDL).

> **Note on Database Choice:** The original candidate brief specified MySQL. This POC intentionally targets a **local PostgreSQL** server per project requirements, while preserving every functional, concurrency, schema-ownership, and multi-process verification requirement in full.

---

## Core Guarantees & Design

All correctness guarantees live inside PostgreSQL transactions, row-level locks, and database constraints—**never in application memory**—so running multiple independent FastAPI processes against the same database preserves every invariant:

1. **Exact Global Redemption Cap Under Concurrency**
   - `POST /redeem` acquires an exclusive row lock (`SELECT ... FROM coupons WHERE code = $1 FOR UPDATE`) before validating and incrementing `redeemed_count`.
   - Defense-in-depth `CHECK (redeemed_count >= 0 AND redeemed_count <= max_redemptions)` constraint on `coupons`.
2. **`STANDARD` vs `STACKABLE` Coupon Rules**
   - **`STANDARD`**: Max 1 `ACTIVE` redemption per `(coupon_code, customer_id)` at any time. If the customer's **first** order is cancelled, they are allowed **exactly one reuse** (`customer_attempt_no = 2`) on a new order. If that second order is cancelled, the global slot returns to the pool for other customers, **but that customer is permanently blocked from redeeming a third time** (`409 already_used`). Enforced in SQL via `CHECK (customer_attempt_no IN (1, 2))`, composite FK `(coupon_code, coupon_type)`, and two partial unique indexes (`uq_redemptions_standard_active`, `uq_redemptions_standard_attempt`).
   - **`STACKABLE`**: No per-customer limit (`customer_attempt_no IS NULL`), still strictly respects global `max_redemptions`.
3. **Consistent In-Flight Expiry Resolution**
   - Expiry is never evaluated against Python's local clock (which can drift across app instances) nor PostgreSQL's `NOW()` (which freezes at transaction `BEGIN` and could let delayed transactions commit after `expires_at`).
   - Instead, `clock_timestamp()` is sampled **strictly after** acquiring `FOR UPDATE` on the coupon row. Once PostgreSQL time crosses `expires_at`, no subsequent locked transaction can succeed, and every committed row satisfies `redemptions.redeemed_at < coupons.expires_at`.
4. **Deadlock-Free Cancellation Reversal & Double-Cancel Safety**
   - Both `/redeem` and `/orders/{order_id}/cancel` follow a strict global lock hierarchy:
     `idempotency_keys` → `coupons (FOR UPDATE, sorted by code ASC)` → `redemptions`.
   - `cancel` transitions `redemptions` atomically with `WHERE order_id = $1 AND status = 'ACTIVE'` and decrements `coupons.redeemed_count` strictly by the count of rows transitioned. Calling cancel twice (sequentially or simultaneously across two processes) is a safe no-op.
5. **Multi-Process Idempotency (`Idempotency-Key` Header)**
   - Single-transaction `INSERT INTO idempotency_keys ... ON CONFLICT (key) DO NOTHING RETURNING key` gate.
   - Simultaneous requests with the exact same `Idempotency-Key` block cleanly in PostgreSQL on the primary key index until the first transaction commits or rolls back (zero zombie `PROCESSING` locks if an app crashes).
   - Replaying an already-processed key with the same payload returns **`409 Conflict`** (`error: "idempotency_replay"`) along with `original_status` and `original_response`, without double-charging.
   - Reusing an `Idempotency-Key` with a different payload returns **`422 Unprocessable Entity`** (`error: "idempotency_key_conflict"`).
6. **Strongly Consistent Reads (`GET /coupons/{code}`)**
   - `coupons.redeemed_count` is updated synchronously inside the same ACID transaction as every redemption and cancellation—never eventually consistent.

---

## Project Layout

```text
E_com/
├── db/
│   └── schema.sql                  # Hand-authored PostgreSQL DDL & constraints
├── app/
│   ├── config.py                   # .env / environment settings
│   ├── db.py                       # asyncpg connection pool lifecycle
│   ├── errors.py                   # Structured domain exceptions
│   ├── schemas.py                  # Pydantic v2 request/response models
│   ├── services.py                 # Core transactional SQL operations
│   └── main.py                     # FastAPI endpoints & exception handler
├── scripts/
│   ├── apply_schema.py             # Creates DB (optional) and applies db/schema.sql
│   └── run_dual_instances.py       # Launches two independent uvicorn OS processes
├── tests/
│   ├── conftest.py                 # Dual-process fixtures + DB cleanup
│   ├── test_api.py                 # End-to-end functional & edge-case tests
│   └── test_concurrency.py         # Multi-process concurrency stress tests
├── pyproject.toml
├── .env.example
└── README.md
```

---

## Quick Start (Local PostgreSQL)

### 1. Configure `.env`

Copy `.env.example` to `.env` and set `DATABASE_URL` for your local PostgreSQL server:

```powershell
Copy-Item .env.example .env
# Edit .env and update DATABASE_URL with your local PostgreSQL user/password/port
```

### 2. Install Dependencies

```powershell
uv sync
```

### 3. Create the Database & Apply the Hand-Authored Schema

Option A — via the included Python script (creates `coupon_service` if needed and executes `db/schema.sql`):

```powershell
uv run python scripts/apply_schema.py --create-db
```

Option B — directly via `psql` (PostgreSQL 18 on Windows):

```powershell
& 'C:\Program Files\PostgreSQL\18\bin\psql.exe' -U postgres -c "CREATE DATABASE coupon_service;"
& 'C:\Program Files\PostgreSQL\18\bin\psql.exe' -U postgres -d coupon_service -f db/schema.sql
```

### 4. Run Two Independent App Processes

Option A — single command launcher (spawns two separate OS `uvicorn` processes on ports `8001` and `8002`):

```powershell
uv run python scripts/run_dual_instances.py
```

Option B — two separate PowerShell terminals:

```powershell
# Terminal 1
$env:INSTANCE_ID = "app1"
uv run uvicorn app.main:app --host 127.0.0.1 --port 8001

# Terminal 2
$env:INSTANCE_ID = "app2"
uv run uvicorn app.main:app --host 127.0.0.1 --port 8002
```

Verify both instances are live with distinct OS PIDs:

```powershell
Invoke-RestMethod http://127.0.0.1:8001/health
Invoke-RestMethod http://127.0.0.1:8002/health
```

Interactive OpenAPI (Swagger) docs are exposed at:
- `http://127.0.0.1:8001/docs`
- `http://127.0.0.1:8002/docs`

---

## API Reference

### Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/coupons` | Seed a coupon (`code`, `max_redemptions`, `discount_percent`, `expires_at`, `type`) |
| `POST` | `/redeem` | Redeem a coupon (body: `code`, `customer_id`, `order_id`; optional `Idempotency-Key` header — auto-generated if omitted) |
| `POST` | `/orders/{order_id}/cancel` | Reverses active coupon redemption(s) for `order_id`; idempotent no-op if called twice |
| `GET` | `/coupons/{code}` | Strongly consistent `{ code, redeemed_count, remaining, max_redemptions, ... }` |
| `GET` | `/health` | DB connectivity check + `instance_id` and OS `pid` |

### Error Modes

All error responses follow `{ "success": false, "error": "<code>", "message": "..." }`:

| HTTP Status | `error` | Meaning |
|---|---|---|
| `400` | `invalid_idempotency_key` | `Idempotency-Key` header exceeds 255 characters on `POST /redeem` |
| `404` | `unknown_code` | Coupon code does not exist |
| `409` | `coupon_already_exists` | Duplicate coupon code on `POST /coupons` |
| `409` | `idempotency_replay` | `Idempotency-Key` already processed with same payload (includes `original_status` & `original_response`) |
| `409` | `already_used` | `STANDARD` coupon currently active for customer, or customer already exhausted their single post-cancel reuse |
| `409` | `no_redemptions_left` | Global `redeemed_count == max_redemptions` |
| `409` | `order_already_redeemed` | `(order_id, coupon_code)` already redeemed under another idempotency key |
| `410` | `expired` | Coupon `expires_at <= clock_timestamp()` at lock acquisition |
| `422` | `idempotency_key_conflict` | `Idempotency-Key` reused with a different request payload |

### Sample Walkthrough (PowerShell)

```powershell
# 1. Seed a STANDARD coupon on app1
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8001/coupons `
  -ContentType "application/json" `
  -Body '{"code":"FLASH20","max_redemptions":2,"discount_percent":20,"expires_at":"2027-12-31T23:59:59Z","type":"STANDARD"}'

# 2. Redeem on app1
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8001/redeem `
  -Headers @{"Idempotency-Key"="req-001"} `
  -ContentType "application/json" `
  -Body '{"code":"FLASH20","customer_id":"cust-1","order_id":"ord-1"}'

# 3. Read strongly consistent count from app2
Invoke-RestMethod http://127.0.0.1:8002/coupons/FLASH20

# 4. Retry same Idempotency-Key on app2 -> 409 idempotency_replay (count stays 1)
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8002/redeem `
  -Headers @{"Idempotency-Key"="req-001"} `
  -ContentType "application/json" `
  -Body '{"code":"FLASH20","customer_id":"cust-1","order_id":"ord-1"}'

# 5. Cancel twice across app1 and app2 -> first reverses slot, second is a no-op
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8001/orders/ord-1/cancel
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8002/orders/ord-1/cancel
```

---

## Verification & Multi-Process Concurrency Tests

Run the entire functional and dual-instance concurrency test suite:

```powershell
uv run pytest -v
```

*(If `app1:8001` and `app2:8002` are already running via `scripts/run_dual_instances.py`, pytest targets them directly; otherwise pytest automatically spawns two separate local `uvicorn` OS subprocesses, verifies distinct PIDs, runs all tests across both, and cleans them up.)*

### Rule-by-Rule Verification Matrix

| Rule | Verified By |
|---|---|
| Two independent app processes (no in-memory locks) | `test_dual_instances_are_distinct_os_processes` (`pid1 != pid2`) + all concurrency tests split 50/50 across `app1` & `app2` |
| Global cap exact under flash-sale burst (`STANDARD` & `STACKABLE`) | `test_flash_sale_standard_cap_exact_across_two_instances` (60 vs cap 10), `test_flash_sale_stackable_same_customer_cap_exact_across_two_instances` (50 vs cap 15) — asserts exact remaining permutation `{0..cap-1}` and SQL `COUNT(*)` match |
| `STANDARD` single reuse after 1st cancel & block after 2nd cancel | `test_standard_coupon_single_reuse_after_first_cancel_and_blocked_after_second`, `test_same_customer_standard_concurrent_race_and_single_reuse_limit` |
| `STACKABLE` unlimited per customer up to global cap | `test_stackable_coupon_unlimited_per_customer_respects_global_cap`, `test_flash_sale_stackable_same_customer_cap_exact_across_two_instances` |
| Consistent in-flight expiry at exact `expires_at` boundary | `test_expired_and_unknown_coupon_rejection`, `test_in_flight_expiry_boundary_consistent_across_two_instances` (verifies zero SQL rows with `redeemed_at >= expires_at`) |
| Cancellation reversal & double-cancel safety | `test_order_already_redeemed_and_double_cancel_noop`, `test_concurrent_double_cancel_storm_returns_slot_once` (15 simultaneous cancels across 2 processes), `test_concurrent_redeem_and_cancel_no_deadlocks_exact_count` |
| `Idempotency-Key` replay (`409 idempotency_replay`) & conflict (`422`) | `test_idempotency_replay_conflict_missing_header_and_post_cancel_retry`, `test_concurrent_idempotency_key_storm_charged_once` (15 simultaneous identical keys across 2 processes) |
| `GET /coupons/{code}` strongly consistent at all times | Verified after every test against both app instances and direct PostgreSQL `COUNT(*)` |

---

## Scope & Trade-Offs (What Was Cut and Why)

Per the POC brief, effort was prioritized on provable concurrency correctness and cancellation reversal. The following production features were intentionally omitted:
- **Authentication / Authorization**: No JWT/API-key middleware or admin RBAC on `POST /coupons`, as this POC focuses strictly on redemption semantics.
- **Idempotency-Key TTL Pruning**: `idempotency_keys` rows are retained indefinitely; in production a scheduled job or partitioned table would expire keys older than e.g. 24–72 hours.
- **External Orders Integration**: `order_id` is trusted as caller-supplied input without validating against an external Orders service.
- **Read Replicas / Caching**: Intentionally omitted so `GET /coupons/{code}` always reflects strongly consistent committed state directly from the primary database.
- **Frontend UI**: API-only service (FastAPI exposes OpenAPI docs at `/docs`).
