-- All monetary balances and amounts are stored as BIGINT micro-credits:
-- 1 credit = 1,000,000 micro-credits. Never use floating-point types.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Tenants: API customers using our metering engine.
CREATE TABLE IF NOT EXISTS tenants (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Accounts: live prepaid balances (1-to-1 with tenants).
-- Invariant: available_balance + held_balance == SUM(ledger_entries.amount_delta)
CREATE TABLE IF NOT EXISTS accounts (
    tenant_id         UUID PRIMARY KEY REFERENCES tenants(id),
    available_balance BIGINT NOT NULL DEFAULT 0 CHECK (available_balance >= 0),
    held_balance      BIGINT NOT NULL DEFAULT 0 CHECK (held_balance >= 0),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Reservations: two-phase credit holds (RESERVED -> COMMITTED | RELEASED | EXPIRED).
CREATE TABLE IF NOT EXISTS reservations (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id),
    idempotency_key  TEXT NOT NULL,
    request_hash     TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('RESERVED', 'COMMITTED', 'RELEASED', 'EXPIRED')),
    estimated_amount BIGINT NOT NULL CHECK (estimated_amount > 0),
    actual_amount    BIGINT CHECK (actual_amount IS NULL OR actual_amount >= 0),
    expires_at       TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, idempotency_key)
);

-- Partial index: only active holds stay in this index so the Reaper never scans
-- millions of already-committed/released historical rows.
CREATE INDEX IF NOT EXISTS idx_reservations_reaper
    ON reservations (expires_at)
    WHERE status = 'RESERVED';

-- 4. Ledger Entries: immutable financial log (append-only).
-- Only TOPUP (+amount) and COMMIT (-actual_amount) ever write here.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id             BIGSERIAL PRIMARY KEY,
    tenant_id      UUID NOT NULL REFERENCES tenants(id),
    reservation_id UUID REFERENCES reservations(id),
    entry_type     TEXT NOT NULL CHECK (entry_type IN ('TOPUP', 'COMMIT')),
    amount_delta   BIGINT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (
        (entry_type = 'TOPUP' AND amount_delta > 0 AND reservation_id IS NULL) OR
        (entry_type = 'COMMIT' AND amount_delta <= 0 AND reservation_id IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_tenant
    ON ledger_entries (tenant_id, id);

-- Guarantees a single reservation can never be settled into the ledger twice.
CREATE UNIQUE INDEX IF NOT EXISTS idx_ledger_unique_reservation
    ON ledger_entries (reservation_id)
    WHERE reservation_id IS NOT NULL;

-- 5. Outbox Events: written in the same ACID transaction as COMMIT so Kafka
-- never misses an event if the API server crashes right after committing.
CREATE TABLE IF NOT EXISTS outbox_events (
    id           BIGSERIAL PRIMARY KEY,
    event_id     UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    tenant_id    UUID NOT NULL REFERENCES tenants(id),
    event_type   TEXT NOT NULL,
    payload      JSONB NOT NULL,
    traceparent  TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

-- Partial index: only unpublished events stay indexed for the Outbox relay worker.
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (id)
    WHERE published_at IS NULL;
