-- ============================================================================
-- Hot-Path Partial Indexes (Cursor Pagination, Outbox SKIP LOCKED, Reveal Sweep)
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_captures_gallery_feed
    ON captures (event_id, id DESC)
    WHERE moderation_status = 'APPROVED';

CREATE INDEX IF NOT EXISTS idx_captures_guest_feed
    ON captures (event_id, guest_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_captures_popular
    ON captures (event_id, reactions_count DESC, id DESC)
    WHERE moderation_status = 'APPROVED';

CREATE INDEX IF NOT EXISTS idx_upload_intents_expired
    ON upload_intents (expires_at)
    WHERE status = 'ISSUED';

CREATE INDEX IF NOT EXISTS idx_outbox_jobs_claimable
    ON outbox_jobs (run_after ASC, id ASC)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_wedding_events_due_reveal
    ON wedding_events (reveal_at)
    WHERE status IN ('ACTIVE', 'DEVELOPING') AND visibility_mode = 'DELAYED_REVEAL';
