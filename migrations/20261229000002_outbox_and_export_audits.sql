-- ============================================================================
-- Transactional Outbox Queue (Zero-Redis, Zero-Idle-Poll) & Export Audit Logs
-- ============================================================================

CREATE TABLE IF NOT EXISTS outbox_jobs (
    id              UUID PRIMARY KEY,
    job_type        TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          vowroll_job_status NOT NULL DEFAULT 'PENDING',
    attempts        INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 5,
    run_after       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_at       TIMESTAMPTZ,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS export_audits (
    id                  UUID PRIMARY KEY,
    event_id            UUID NOT NULL REFERENCES wedding_events(id) ON DELETE CASCADE,
    host_id             UUID NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    captures_exported   INT NOT NULL,
    estimated_bytes     BIGINT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
