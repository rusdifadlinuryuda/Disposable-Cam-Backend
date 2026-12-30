-- ============================================================================
-- VOWROLL Rust Backend: Core Schema (UUIDv7 + Strict Relational Integrity)
-- Uses distinct vowroll_* enums and wedding_* / captures table names so it
-- coexists cleanly with any legacy tables on the same Neon database.
-- ============================================================================

DO $$ BEGIN
    CREATE TYPE vowroll_event_status AS ENUM (
        'DRAFT', 'ACTIVE', 'DEVELOPING', 'REVEALED', 'ARCHIVED'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_visibility_mode AS ENUM (
        'DELAYED_REVEAL', 'LIVE_ALBUM', 'HOST_ONLY_PRIVATE'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_moderation_mode AS ENUM (
        'AUTO_APPROVE', 'MANUAL_APPROVE'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_film_preset AS ENUM (
        'KODAK_PORTRA_400',
        'FUJI_SUPERIA_400',
        'ILFORD_HP5_BW',
        'CINESTILL_800T',
        'DISPO_WARM_98',
        'NATURAL_RAW'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_capture_status AS ENUM (
        'PENDING_UPLOAD', 'PROCESSING', 'READY', 'FAILED', 'DELETED'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_moderation_status AS ENUM (
        'PENDING_MODERATION', 'APPROVED', 'REJECTED', 'DELETED'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_upload_intent_status AS ENUM (
        'ISSUED', 'CONFIRMED', 'EXPIRED', 'ABORTED'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE vowroll_job_status AS ENUM (
        'PENDING', 'RUNNING', 'COMPLETED', 'DEAD_LETTER'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS hosts (
    id              UUID PRIMARY KEY,
    email           TEXT NOT NULL UNIQUE,
    password_hash   TEXT NOT NULL,
    display_name    TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS host_sessions (
    id              UUID PRIMARY KEY,
    host_id         UUID NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    token_hash      TEXT NOT NULL UNIQUE,
    expires_at      TIMESTAMPTZ NOT NULL,
    ip_address      TEXT,
    user_agent      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_host_sessions_host_id ON host_sessions (host_id);

CREATE TABLE IF NOT EXISTS wedding_events (
    id                      UUID PRIMARY KEY,
    host_id                 UUID NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    slug                    TEXT NOT NULL UNIQUE,
    title                   TEXT NOT NULL,
    subtitle                TEXT,
    cover_object_key        TEXT,
    status                  vowroll_event_status NOT NULL DEFAULT 'ACTIVE',
    visibility_mode         vowroll_visibility_mode NOT NULL DEFAULT 'DELAYED_REVEAL',
    moderation_mode         vowroll_moderation_mode NOT NULL DEFAULT 'AUTO_APPROVE',
    shot_limit_per_guest    INT NOT NULL DEFAULT 24 CHECK (shot_limit_per_guest >= 0 AND shot_limit_per_guest <= 500),
    max_total_photos        INT NOT NULL DEFAULT 5000,
    allow_gallery_upload    BOOLEAN NOT NULL DEFAULT TRUE,
    allow_filter_switch     BOOLEAN NOT NULL DEFAULT TRUE,
    default_film_preset     vowroll_film_preset NOT NULL DEFAULT 'KODAK_PORTRA_400',
    access_pin_hash         TEXT,
    live_wall_token         TEXT NOT NULL,
    timezone                TEXT NOT NULL DEFAULT 'Asia/Jakarta',
    starts_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    capture_closes_at       TIMESTAMPTZ,
    reveal_at               TIMESTAMPTZ,
    revealed_at             TIMESTAMPTZ,
    revealed_notified_at    TIMESTAMPTZ,
    total_guests_count      INT NOT NULL DEFAULT 0,
    total_photos_count      INT NOT NULL DEFAULT 0,
    total_bytes_used_kb     BIGINT NOT NULL DEFAULT 0,
    theme_config            JSONB NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wedding_events_host_id ON wedding_events (host_id);

CREATE TABLE IF NOT EXISTS wedding_guests (
    id              UUID PRIMARY KEY,
    event_id        UUID NOT NULL REFERENCES wedding_events(id) ON DELETE CASCADE,
    display_name    TEXT NOT NULL,
    notify_email    TEXT,
    device_hash     TEXT NOT NULL,
    shots_used      INT NOT NULL DEFAULT 0 CHECK (shots_used >= 0),
    bonus_shots     INT NOT NULL DEFAULT 0 CHECK (bonus_shots >= 0),
    is_blocked      BOOLEAN NOT NULL DEFAULT FALSE,
    user_agent      TEXT,
    last_active_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, device_hash)
);

CREATE INDEX IF NOT EXISTS idx_wedding_guests_event_id ON wedding_guests (event_id);

CREATE TABLE IF NOT EXISTS upload_intents (
    id                          UUID PRIMARY KEY,
    idempotency_key             TEXT NOT NULL,
    event_id                    UUID NOT NULL REFERENCES wedding_events(id) ON DELETE CASCADE,
    guest_id                    UUID NOT NULL REFERENCES wedding_guests(id) ON DELETE CASCADE,
    object_key_hd               TEXT NOT NULL,
    object_key_thumb            TEXT NOT NULL,
    expected_size_hd_bytes      BIGINT NOT NULL,
    expected_size_thumb_bytes   BIGINT NOT NULL,
    mime_type                   TEXT NOT NULL DEFAULT 'image/webp',
    film_preset                 vowroll_film_preset NOT NULL,
    source                      TEXT NOT NULL DEFAULT 'CAMERA',
    status                      vowroll_upload_intent_status NOT NULL DEFAULT 'ISSUED',
    expires_at                  TIMESTAMPTZ NOT NULL,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (guest_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS captures (
    id                  UUID PRIMARY KEY,
    event_id            UUID NOT NULL REFERENCES wedding_events(id) ON DELETE CASCADE,
    guest_id            UUID NOT NULL REFERENCES wedding_guests(id) ON DELETE CASCADE,
    upload_intent_id    UUID UNIQUE REFERENCES upload_intents(id) ON DELETE SET NULL,
    object_key_hd       TEXT NOT NULL,
    object_key_thumb    TEXT NOT NULL,
    size_hd_bytes       BIGINT NOT NULL,
    size_thumb_bytes    BIGINT NOT NULL,
    width               INT NOT NULL,
    height              INT NOT NULL,
    thumb_hash          TEXT NOT NULL,
    blurhash            TEXT,
    film_preset         vowroll_film_preset NOT NULL,
    source              TEXT NOT NULL DEFAULT 'CAMERA',
    caption             TEXT,
    processing_status   vowroll_capture_status NOT NULL DEFAULT 'READY',
    moderation_status   vowroll_moderation_status NOT NULL DEFAULT 'APPROVED',
    is_featured         BOOLEAN NOT NULL DEFAULT FALSE,
    reactions_count     INT NOT NULL DEFAULT 0,
    captured_at         TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS capture_reactions (
    id          UUID PRIMARY KEY,
    capture_id  UUID NOT NULL REFERENCES captures(id) ON DELETE CASCADE,
    guest_id    UUID NOT NULL REFERENCES wedding_guests(id) ON DELETE CASCADE,
    emoji       TEXT NOT NULL DEFAULT 'HEART',
    wish_note   TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (capture_id, guest_id, emoji)
);

CREATE TABLE IF NOT EXISTS reveal_subscribers (
    id          UUID PRIMARY KEY,
    event_id    UUID NOT NULL REFERENCES wedding_events(id) ON DELETE CASCADE,
    guest_id    UUID REFERENCES wedding_guests(id) ON DELETE SET NULL,
    email       TEXT NOT NULL,
    notified_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, email)
);
