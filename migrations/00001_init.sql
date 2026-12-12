-- +goose Up
CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT uuidv7(),
    name        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE api_keys (
    id            UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id     UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    prefix        TEXT NOT NULL UNIQUE,          -- public lookup part, e.g. "ch_7f3a9c1e"
    key_hash      BYTEA NOT NULL,                -- SHA-256 of the secret part
    -- 'dashboard' (UI login) is never a default; it must be granted explicitly
    scopes        TEXT[] NOT NULL DEFAULT '{events:write,endpoints:manage,attempts:read,attempts:replay}',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at  TIMESTAMPTZ,
    revoked_at    TIMESTAMPTZ
);

CREATE TABLE endpoints (
    id                       UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id                UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    url                      TEXT NOT NULL,
    description              TEXT NOT NULL DEFAULT '',
    subscribed_event_types   TEXT[] NOT NULL DEFAULT '{}',   -- empty = all
    -- signing secrets (AES-256-GCM, nonce || ciphertext, AAD = endpoint id)
    secret_enc               BYTEA NOT NULL,
    secret_key_version       INT NOT NULL,
    prev_secret_enc          BYTEA,
    prev_secret_key_version  INT,
    prev_secret_expires_at   TIMESTAMPTZ,
    -- limits
    rate_limit_rps           INT NOT NULL DEFAULT 25 CHECK (rate_limit_rps > 0),
    max_concurrency          INT NOT NULL DEFAULT 8  CHECK (max_concurrency > 0),
    -- lifecycle & circuit breaker
    is_active                BOOLEAN NOT NULL DEFAULT TRUE,
    consecutive_failures     INT NOT NULL DEFAULT 0,
    failing_since            TIMESTAMPTZ,
    disabled_until           TIMESTAMPTZ,
    breaker_trips            INT NOT NULL DEFAULT 0,        -- drives open-period backoff
    auto_disabled_at         TIMESTAMPTZ,                   -- set by auto-disable only (not manual pause)
    disabled_reason          TEXT,
    deleted_at               TIMESTAMPTZ,                   -- soft delete; purged by background job
    created_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_deleted_inactive CHECK (deleted_at IS NULL OR NOT is_active)
);

CREATE INDEX idx_endpoints_tenant_active ON endpoints (tenant_id, is_active) WHERE deleted_at IS NULL;

CREATE TABLE events (
    id               UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    idempotency_key  TEXT,                         -- optional; NULLs never conflict
    request_hash     BYTEA NOT NULL,               -- SHA-256 of the producer's request body
    event_type       TEXT NOT NULL,
    payload_raw      BYTEA NOT NULL CHECK (octet_length(payload_raw) <= 262144),
    occurred_at      TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_events_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_events_tenant_created ON events (tenant_id, created_at DESC);

CREATE TABLE delivery_attempts (
    id                UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id         UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    event_id          UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    endpoint_id       UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    status            TEXT NOT NULL DEFAULT 'pending',
    attempt_count     INT NOT NULL DEFAULT 0,
    max_attempts      INT NOT NULL DEFAULT 15,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by         TEXT,                         -- diagnostics only
    locked_until      TIMESTAMPTZ,
    lease_seq         BIGINT NOT NULL DEFAULT 0,    -- fencing token: +1 per claim, never decremented
    last_http_status  INT,
    last_error        TEXT,
    delivered_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_attempt_event_endpoint UNIQUE (event_id, endpoint_id),
    CONSTRAINT chk_attempt_status CHECK (
        status IN ('pending', 'in_flight', 'delivered', 'retrying', 'dead_letter'))
);

-- Claim hot path: the skip-scan finds each endpoint's oldest queued row, and the
-- per-endpoint LATERAL claims in order (§5.2).
CREATE INDEX idx_attempts_endpoint_due ON delivery_attempts (endpoint_id, next_attempt_at, id)
    WHERE status IN ('pending', 'retrying');
-- Sweeper.
CREATE INDEX idx_attempts_stale_lease ON delivery_attempts (locked_until)
    WHERE status = 'in_flight';
-- Per-endpoint in-flight counting (claim budget), DLQ views, bulk replay.
CREATE INDEX idx_attempts_endpoint_status ON delivery_attempts (endpoint_id, status);
-- Tenant listings in API/dashboard.
CREATE INDEX idx_attempts_tenant_created ON delivery_attempts (tenant_id, created_at DESC);

-- Each delivery updates the row 2–3 times and changes indexed columns, so HOT updates
-- are impossible. Vacuum this table far more aggressively than the default 20%.
ALTER TABLE delivery_attempts SET (
    autovacuum_vacuum_scale_factor  = 0.01,
    autovacuum_analyze_scale_factor = 0.02
);

CREATE TABLE workers (
    id            TEXT PRIMARY KEY,              -- hostname + random suffix, new per process start
    started_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    heartbeat_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE delivery_logs (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id           UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    attempt_id          UUID NOT NULL REFERENCES delivery_attempts(id) ON DELETE CASCADE,
    endpoint_id         UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    attempt_number      INT NOT NULL,
    request_headers     JSONB NOT NULL,            -- signature header removed
    response_status     INT,
    response_body_snip  TEXT,                      -- first 4 KB, valid UTF-8 only
    duration_ms         INT NOT NULL,
    error_message       TEXT,
    lease_lost          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_delivery_logs_attempt ON delivery_logs (attempt_id, attempt_number);
CREATE INDEX idx_delivery_logs_created ON delivery_logs (created_at);   -- retention

-- +goose Down
DROP TABLE delivery_logs, workers, delivery_attempts, events, endpoints, api_keys, tenants;
