-- db/schema.sql
-- Hand-authored PostgreSQL schema for the Coupon Redemption Service.
-- Zero ORM auto-generation: every concurrency, cap, reuse, and idempotency
-- invariant is enforced directly at the PostgreSQL layer.

BEGIN;

-- 1. Custom ENUM types (idempotent creation)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'coupon_type') THEN
        CREATE TYPE coupon_type AS ENUM ('STANDARD', 'STACKABLE');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'redemption_status') THEN
        CREATE TYPE redemption_status AS ENUM ('ACTIVE', 'CANCELLED');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'idempotency_status') THEN
        CREATE TYPE idempotency_status AS ENUM ('PROCESSING', 'COMPLETED');
    END IF;
END $$;

-- 2. Coupons table
CREATE TABLE IF NOT EXISTS coupons (
    code              VARCHAR(64)    PRIMARY KEY,
    type              coupon_type    NOT NULL,
    max_redemptions   INTEGER        NOT NULL CHECK (max_redemptions > 0),
    redeemed_count    INTEGER        NOT NULL DEFAULT 0,
    discount_percent  NUMERIC(5, 2)  NOT NULL CHECK (discount_percent > 0 AND discount_percent <= 100),
    expires_at        TIMESTAMPTZ    NOT NULL,
    created_at        TIMESTAMPTZ    NOT NULL DEFAULT clock_timestamp(),

    -- Defense-in-depth: physically forbids over-redemption or negative counts
    CONSTRAINT chk_coupons_redeemed_bounds
        CHECK (redeemed_count >= 0 AND redeemed_count <= max_redemptions),

    -- Supports composite FK from redemptions(coupon_code, coupon_type)
    CONSTRAINT uq_coupons_code_type
        UNIQUE (code, type)
);

-- 3. Idempotency keys table
-- Created before redemptions so redemptions.idempotency_key can enforce FK integrity.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key              VARCHAR(255)        PRIMARY KEY,
    request_hash     CHAR(64)            NOT NULL,
    status           idempotency_status  NOT NULL DEFAULT 'PROCESSING',
    response_status  INTEGER,
    response_body    JSONB,
    created_at       TIMESTAMPTZ         NOT NULL DEFAULT clock_timestamp(),
    completed_at     TIMESTAMPTZ,

    CONSTRAINT chk_idempotency_completed_fields CHECK (
        (status = 'PROCESSING' AND response_status IS NULL AND response_body IS NULL AND completed_at IS NULL)
        OR (status = 'COMPLETED' AND response_status IS NOT NULL AND response_body IS NOT NULL AND completed_at IS NOT NULL)
    )
);

-- 4. Redemptions table
CREATE TABLE IF NOT EXISTS redemptions (
    id                  BIGSERIAL          PRIMARY KEY,
    coupon_code         VARCHAR(64)        NOT NULL,
    coupon_type         coupon_type        NOT NULL,
    customer_id         VARCHAR(128)       NOT NULL,
    order_id            VARCHAR(128)       NOT NULL,
    status              redemption_status  NOT NULL DEFAULT 'ACTIVE',
    -- For STANDARD coupons:
    --   1 = initial redemption
    --   2 = single allowed reuse after cancelling the first redemption
    -- NULL for STACKABLE coupons (no per-customer limit).
    customer_attempt_no SMALLINT,
    idempotency_key     VARCHAR(255)       NOT NULL REFERENCES idempotency_keys(key) ON DELETE RESTRICT,
    redeemed_at         TIMESTAMPTZ        NOT NULL DEFAULT clock_timestamp(),
    cancelled_at        TIMESTAMPTZ,

    -- Guarantees coupon_type on redemptions ALWAYS matches coupons.type
    CONSTRAINT fk_redemptions_coupon_code_type
        FOREIGN KEY (coupon_code, coupon_type)
        REFERENCES coupons (code, type)
        ON DELETE RESTRICT,

    -- Physically forbids >2 total attempts on STANDARD coupons (initial + 1 post-cancel reuse)
    CONSTRAINT chk_standard_attempt_bounds CHECK (
        (coupon_type = 'STANDARD' AND customer_attempt_no IN (1, 2))
        OR (coupon_type = 'STACKABLE' AND customer_attempt_no IS NULL)
    ),

    CONSTRAINT chk_cancelled_at_consistency CHECK (
        (status = 'ACTIVE' AND cancelled_at IS NULL)
        OR (status = 'CANCELLED' AND cancelled_at IS NOT NULL)
    ),

    -- Prevents the same order from redeeming the same coupon twice via different idempotency keys
    CONSTRAINT uq_redemptions_order_coupon UNIQUE (order_id, coupon_code),
    CONSTRAINT uq_redemptions_idempotency_key UNIQUE (idempotency_key)
);

-- A STANDARD coupon can have at most ONE ACTIVE redemption per customer at any time
CREATE UNIQUE INDEX IF NOT EXISTS uq_redemptions_standard_active
    ON redemptions (coupon_code, customer_id)
    WHERE coupon_type = 'STANDARD' AND status = 'ACTIVE';

-- Combined with chk_standard_attempt_bounds (IN (1, 2)), a customer can never
-- redeem a STANDARD coupon more than twice total (1st redemption + at most 1 reuse after 1st cancel)
CREATE UNIQUE INDEX IF NOT EXISTS uq_redemptions_standard_attempt
    ON redemptions (coupon_code, customer_id, customer_attempt_no)
    WHERE coupon_type = 'STANDARD';

-- Fast lookup for POST /orders/:order_id/cancel
CREATE INDEX IF NOT EXISTS idx_redemptions_order_id
    ON redemptions (order_id);

-- Fast lookup for per-customer STANDARD history checks
CREATE INDEX IF NOT EXISTS idx_redemptions_coupon_customer
    ON redemptions (coupon_code, customer_id);

COMMIT;
