use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, patch, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use infra_cache::MokaCacheStore;
use infra_notifier::render_qr_svg;
use infra_queue::{JobPayload, OutboxQueue};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use svc_identity::require_host;
use uuid::Uuid;
use wedding_config::SecurityConfig;
use wedding_core::{
    new_uuid_v7, ok_json, ok_status, parse_uuid, AppError, AppResult, EventStatus,
    EventThemeConfig, FilmPreset, ModerationMode, VisibilityMode,
};
use wedding_crypto::{hash_password, random_hex};

#[derive(Clone)]
pub struct EventState {
    pub pool: PgPool,
    pub cache: MokaCacheStore,
    pub queue: OutboxQueue,
    pub security: SecurityConfig,
    pub frontend_origin: String,
}

#[derive(sqlx::FromRow)]
struct EventDbRow {
    id: Uuid,
    host_id: Uuid,
    slug: String,
    title: String,
    subtitle: Option<String>,
    status: EventStatus,
    visibility_mode: VisibilityMode,
    moderation_mode: ModerationMode,
    shot_limit_per_guest: i32,
    max_total_photos: i32,
    allow_gallery_upload: bool,
    allow_filter_switch: bool,
    default_film_preset: FilmPreset,
    access_pin_hash: Option<String>,
    live_wall_token: String,
    timezone: String,
    starts_at: DateTime<Utc>,
    capture_closes_at: Option<DateTime<Utc>>,
    reveal_at: Option<DateTime<Utc>>,
    revealed_at: Option<DateTime<Utc>>,
    total_guests_count: i32,
    total_photos_count: i32,
    total_bytes_used_kb: i64,
    theme_config: serde_json::Value,
    created_at: DateTime<Utc>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublicEventDto {
    id: String,
    slug: String,
    title: String,
    subtitle: Option<String>,
    status: EventStatus,
    visibility_mode: VisibilityMode,
    moderation_mode: ModerationMode,
    shot_limit_per_guest: i32,
    max_total_photos: i32,
    allow_gallery_upload: bool,
    allow_filter_switch: bool,
    default_film_preset: FilmPreset,
    requires_pin: bool,
    timezone: String,
    starts_at: String,
    capture_closes_at: Option<String>,
    reveal_at: Option<String>,
    revealed_at: Option<String>,
    total_guests_count: i32,
    total_photos_count: i32,
    theme_config: EventThemeConfig,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HostEventDto {
    id: String,
    slug: String,
    title: String,
    subtitle: Option<String>,
    status: EventStatus,
    visibility_mode: VisibilityMode,
    moderation_mode: ModerationMode,
    shot_limit_per_guest: i32,
    max_total_photos: i32,
    allow_gallery_upload: bool,
    allow_filter_switch: bool,
    default_film_preset: FilmPreset,
    has_pin: bool,
    live_wall_token: String,
    timezone: String,
    starts_at: String,
    capture_closes_at: Option<String>,
    reveal_at: Option<String>,
    revealed_at: Option<String>,
    total_guests_count: i32,
    total_photos_count: i32,
    total_bytes_used_kb: i64,
    theme_config: EventThemeConfig,
    created_at: String,
}

impl From<EventDbRow> for PublicEventDto {
    fn from(r: EventDbRow) -> Self {
        Self {
            id: r.id.to_string(),
            slug: r.slug,
            title: r.title,
            subtitle: r.subtitle,
            status: r.status,
            visibility_mode: r.visibility_mode,
            moderation_mode: r.moderation_mode,
            shot_limit_per_guest: r.shot_limit_per_guest,
            max_total_photos: r.max_total_photos,
            allow_gallery_upload: r.allow_gallery_upload,
            allow_filter_switch: r.allow_filter_switch,
            default_film_preset: r.default_film_preset,
            requires_pin: r.access_pin_hash.is_some(),
            timezone: r.timezone,
            starts_at: r.starts_at.to_rfc3339(),
            capture_closes_at: r.capture_closes_at.map(|d| d.to_rfc3339()),
            reveal_at: r.reveal_at.map(|d| d.to_rfc3339()),
            revealed_at: r.revealed_at.map(|d| d.to_rfc3339()),
            total_guests_count: r.total_guests_count,
            total_photos_count: r.total_photos_count,
            theme_config: serde_json::from_value(r.theme_config).unwrap_or_default(),
        }
    }
}

impl From<EventDbRow> for HostEventDto {
    fn from(r: EventDbRow) -> Self {
        let has_pin = r.access_pin_hash.is_some();
        Self {
            id: r.id.to_string(),
            slug: r.slug,
            title: r.title,
            subtitle: r.subtitle,
            status: r.status,
            visibility_mode: r.visibility_mode,
            moderation_mode: r.moderation_mode,
            shot_limit_per_guest: r.shot_limit_per_guest,
            max_total_photos: r.max_total_photos,
            allow_gallery_upload: r.allow_gallery_upload,
            allow_filter_switch: r.allow_filter_switch,
            default_film_preset: r.default_film_preset,
            has_pin,
            live_wall_token: r.live_wall_token,
            timezone: r.timezone,
            starts_at: r.starts_at.to_rfc3339(),
            capture_closes_at: r.capture_closes_at.map(|d| d.to_rfc3339()),
            reveal_at: r.reveal_at.map(|d| d.to_rfc3339()),
            revealed_at: r.revealed_at.map(|d| d.to_rfc3339()),
            total_guests_count: r.total_guests_count,
            total_photos_count: r.total_photos_count,
            total_bytes_used_kb: r.total_bytes_used_kb,
            theme_config: serde_json::from_value(r.theme_config).unwrap_or_default(),
            created_at: r.created_at.to_rfc3339(),
        }
    }
}

async fn get_public_event(
    State(state): State<EventState>,
    Path(slug_raw): Path<String>,
) -> AppResult<impl IntoResponse> {
    let slug = slug_raw.trim().to_lowercase();
    let cache_key = format!("event:slug:{slug}");
    if let Some(cached) = state.cache.get_json::<PublicEventDto>(&cache_key).await {
        return Ok(ok_json(cached));
    }

    let row = sqlx::query_as::<_, EventDbRow>(
        "SELECT * FROM wedding_events WHERE slug = $1",
    )
    .bind(&slug)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara pernikahan tidak ditemukan."))?;

    let dto = PublicEventDto::from(row);
    state.cache.set_json(cache_key, &dto).await;
    Ok(ok_json(dto))
}

async fn list_host_events(
    State(state): State<EventState>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let rows = sqlx::query_as::<_, EventDbRow>(
        "SELECT * FROM wedding_events WHERE host_id = $1 ORDER BY created_at DESC",
    )
    .bind(host.id)
    .fetch_all(&state.pool)
    .await?;

    let events: Vec<HostEventDto> = rows.into_iter().map(HostEventDto::from).collect();
    Ok(ok_json(serde_json::json!({ "events": events })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateEventReq {
    slug: String,
    title: String,
    subtitle: Option<String>,
    visibility_mode: Option<VisibilityMode>,
    moderation_mode: Option<ModerationMode>,
    shot_limit_per_guest: Option<i32>,
    max_total_photos: Option<i32>,
    allow_gallery_upload: Option<bool>,
    allow_filter_switch: Option<bool>,
    default_film_preset: Option<FilmPreset>,
    access_pin: Option<String>,
    timezone: Option<String>,
    reveal_at: Option<String>,
    capture_closes_at: Option<String>,
    theme_config: Option<EventThemeConfig>,
}

async fn create_event(
    State(state): State<EventState>,
    headers: HeaderMap,
    Json(body): Json<CreateEventReq>,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let slug = body.slug.trim().to_lowercase();
    if slug.len() < 3 || body.title.trim().is_empty() {
        return Err(AppError::validation("Slug dan judul acara wajib diisi."));
    }

    let taken = sqlx::query_scalar::<_, Uuid>("SELECT id FROM wedding_events WHERE slug = $1")
        .bind(&slug)
        .fetch_optional(&state.pool)
        .await?;
    if taken.is_some() {
        return Err(AppError::conflict(format!(
            "Slug \"/e/{slug}\" sudah digunakan. Pilih nama tautan lain."
        )));
    }

    let pin_hash = match body.access_pin.as_deref() {
        Some(p) if p.trim().len() >= 4 => Some(hash_password(p.trim())?),
        _ => None,
    };

    let reveal_at: Option<DateTime<Utc>> = body
        .reveal_at
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));

    let capture_closes_at: Option<DateTime<Utc>> = body
        .capture_closes_at
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));

    let theme_json = serde_json::to_value(body.theme_config.unwrap_or_default())
        .unwrap_or_else(|_| serde_json::json!({}));

    let row = sqlx::query_as::<_, EventDbRow>(
        r#"
        INSERT INTO wedding_events (
            id, host_id, slug, title, subtitle, status, visibility_mode, moderation_mode,
            shot_limit_per_guest, max_total_photos, allow_gallery_upload, allow_filter_switch,
            default_film_preset, access_pin_hash, live_wall_token, timezone, reveal_at,
            capture_closes_at, theme_config
        ) VALUES (
            $1, $2, $3, $4, $5, 'ACTIVE', $6, $7,
            $8, $9, $10, $11,
            $12, $13, $14, $15, $16,
            $17, $18
        )
        RETURNING *
        "#,
    )
    .bind(new_uuid_v7())
    .bind(host.id)
    .bind(&slug)
    .bind(body.title.trim())
    .bind(body.subtitle.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()))
    .bind(body.visibility_mode.unwrap_or(VisibilityMode::DelayedReveal))
    .bind(body.moderation_mode.unwrap_or(ModerationMode::AutoApprove))
    .bind(body.shot_limit_per_guest.unwrap_or(24).clamp(0, 500))
    .bind(body.max_total_photos.unwrap_or(5000).clamp(10, 100_000))
    .bind(body.allow_gallery_upload.unwrap_or(true))
    .bind(body.allow_filter_switch.unwrap_or(true))
    .bind(body.default_film_preset.unwrap_or(FilmPreset::KodakPortra400))
    .bind(pin_hash)
    .bind(random_hex(24))
    .bind(body.timezone.unwrap_or_else(|| "Asia/Jakarta".to_string()))
    .bind(reveal_at)
    .bind(capture_closes_at)
    .bind(theme_json)
    .fetch_one(&state.pool)
    .await?;

    Ok(ok_status(
        StatusCode::CREATED,
        serde_json::json!({ "event": HostEventDto::from(row) }),
    ))
}

async fn get_host_event(
    State(state): State<EventState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let row = sqlx::query_as::<_, EventDbRow>(
        "SELECT * FROM wedding_events WHERE id = $1 AND host_id = $2",
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM captures WHERE event_id = $1 AND moderation_status = 'PENDING_MODERATION'",
    )
    .bind(row.id)
    .fetch_one(&state.pool)
    .await?;

    Ok(ok_json(serde_json::json!({
        "event": HostEventDto::from(row),
        "pendingModerationCount": pending_count
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateEventReq {
    title: Option<String>,
    subtitle: Option<String>,
    slug: Option<String>,
    status: Option<EventStatus>,
    visibility_mode: Option<VisibilityMode>,
    moderation_mode: Option<ModerationMode>,
    shot_limit_per_guest: Option<i32>,
    max_total_photos: Option<i32>,
    allow_gallery_upload: Option<bool>,
    allow_filter_switch: Option<bool>,
    default_film_preset: Option<FilmPreset>,
    timezone: Option<String>,
    reveal_at: Option<Option<String>>,
    capture_closes_at: Option<Option<String>>,
    access_pin: Option<String>,
    clear_pin: Option<bool>,
    theme_config: Option<EventThemeConfig>,
}

async fn update_event(
    State(state): State<EventState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
    Json(body): Json<UpdateEventReq>,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let existing = sqlx::query_as::<_, EventDbRow>(
        "SELECT * FROM wedding_events WHERE id = $1 AND host_id = $2",
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let next_slug = body
        .slug
        .as_deref()
        .map(|s| s.trim().to_lowercase())
        .unwrap_or_else(|| existing.slug.clone());

    if next_slug != existing.slug {
        let taken = sqlx::query_scalar::<_, Uuid>("SELECT id FROM wedding_events WHERE slug = $1")
            .bind(&next_slug)
            .fetch_optional(&state.pool)
            .await?;
        if taken.is_some() {
            return Err(AppError::conflict("Slug sudah dipakai acara lain."));
        }
    }

    let next_pin = if body.clear_pin == Some(true) {
        None
    } else if let Some(pin) = body.access_pin.as_deref().filter(|p| p.trim().len() >= 4) {
        Some(hash_password(pin.trim())?)
    } else {
        existing.access_pin_hash.clone()
    };

    let next_reveal = match body.reveal_at {
        Some(Some(s)) => DateTime::parse_from_rfc3339(&s)
            .ok()
            .map(|d| d.with_timezone(&Utc)),
        Some(None) => None,
        None => existing.reveal_at,
    };

    let next_closes = match body.capture_closes_at {
        Some(Some(s)) => DateTime::parse_from_rfc3339(&s)
            .ok()
            .map(|d| d.with_timezone(&Utc)),
        Some(None) => None,
        None => existing.capture_closes_at,
    };

    let next_theme = match body.theme_config {
        Some(t) => serde_json::to_value(t).unwrap_or(existing.theme_config),
        None => existing.theme_config,
    };

    let updated = sqlx::query_as::<_, EventDbRow>(
        r#"
        UPDATE wedding_events SET
            slug = $2,
            title = $3,
            subtitle = $4,
            status = $5,
            visibility_mode = $6,
            moderation_mode = $7,
            shot_limit_per_guest = $8,
            max_total_photos = $9,
            allow_gallery_upload = $10,
            allow_filter_switch = $11,
            default_film_preset = $12,
            access_pin_hash = $13,
            timezone = $14,
            reveal_at = $15,
            capture_closes_at = $16,
            theme_config = $17,
            updated_at = NOW()
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(existing.id)
    .bind(&next_slug)
    .bind(body.title.as_deref().map(str::trim).unwrap_or(&existing.title))
    .bind(body.subtitle.or(existing.subtitle))
    .bind(body.status.unwrap_or(existing.status))
    .bind(body.visibility_mode.unwrap_or(existing.visibility_mode))
    .bind(body.moderation_mode.unwrap_or(existing.moderation_mode))
    .bind(body.shot_limit_per_guest.unwrap_or(existing.shot_limit_per_guest).clamp(0, 500))
    .bind(body.max_total_photos.unwrap_or(existing.max_total_photos))
    .bind(body.allow_gallery_upload.unwrap_or(existing.allow_gallery_upload))
    .bind(body.allow_filter_switch.unwrap_or(existing.allow_filter_switch))
    .bind(body.default_film_preset.unwrap_or(existing.default_film_preset))
    .bind(next_pin)
    .bind(body.timezone.unwrap_or(existing.timezone))
    .bind(next_reveal)
    .bind(next_closes)
    .bind(next_theme)
    .fetch_one(&state.pool)
    .await?;

    state
        .cache
        .invalidate(&format!("event:slug:{}", existing.slug))
        .await;
    if next_slug != existing.slug {
        state
            .cache
            .invalidate(&format!("event:slug:{next_slug}"))
            .await;
    }

    Ok(ok_json(serde_json::json!({ "event": HostEventDto::from(updated) })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RevealNowReq {
    #[serde(default = "default_true")]
    notify_subscribers: bool,
}

fn default_true() -> bool {
    true
}

async fn reveal_now(
    State(state): State<EventState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
    Json(body): Json<RevealNowReq>,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let mut tx = state.pool.begin().await?;
    let updated = sqlx::query_as::<_, EventDbRow>(
        r#"
        UPDATE wedding_events
        SET status = 'REVEALED', revealed_at = COALESCE(revealed_at, NOW()), updated_at = NOW()
        WHERE id = $1 AND host_id = $2
        RETURNING *
        "#,
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let mut notified_count = 0_i64;
    if body.notify_subscribers {
        notified_count = sqlx::query_scalar(
            "SELECT COUNT(*) FROM reveal_subscribers WHERE event_id = $1 AND notified_at IS NULL",
        )
        .bind(updated.id)
        .fetch_one(&mut *tx)
        .await?;

        if notified_count > 0 {
            state
                .queue
                .enqueue_tx(&mut tx, &JobPayload::SendRevealBatch { event_id: updated.id })
                .await?;
        }
    }

    tx.commit().await?;
    state.queue.notify_worker();
    state
        .cache
        .invalidate(&format!("event:slug:{}", updated.slug))
        .await;

    let _ = updated.host_id;
    Ok(ok_json(serde_json::json!({
        "event": HostEventDto::from(updated),
        "notifiedCount": notified_count
    })))
}

async fn qr_svg_handler(
    State(state): State<EventState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let slug = sqlx::query_scalar::<_, String>(
        "SELECT slug FROM wedding_events WHERE id = $1 AND host_id = $2",
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let url = format!("{}/e/{slug}", state.frontend_origin.trim_end_matches('/'));
    let svg = render_qr_svg(&url).map_err(|_| AppError::internal("Gagal merender QR SVG."))?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")],
        svg,
    ))
}

async fn list_guests(
    State(state): State<EventState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let owns = sqlx::query_scalar::<_, Uuid>(
        "SELECT id FROM wedding_events WHERE id = $1 AND host_id = $2",
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?;
    if owns.is_none() {
        return Err(AppError::not_found("Acara tidak ditemukan."));
    }

    #[derive(sqlx::FromRow)]
    struct GuestListRow {
        id: Uuid,
        display_name: String,
        shots_used: i32,
        bonus_shots: i32,
        is_blocked: bool,
        last_active_at: DateTime<Utc>,
        created_at: DateTime<Utc>,
    }

    let rows = sqlx::query_as::<_, GuestListRow>(
        r#"
        SELECT id, display_name, shots_used, bonus_shots, is_blocked, last_active_at, created_at
        FROM wedding_guests
        WHERE event_id = $1
        ORDER BY last_active_at DESC
        "#,
    )
    .bind(event_id)
    .fetch_all(&state.pool)
    .await?;

    let guests: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|g| {
            serde_json::json!({
                "id": g.id.to_string(),
                "displayName": g.display_name,
                "shotsUsed": g.shots_used,
                "bonusShots": g.bonus_shots,
                "isBlocked": g.is_blocked,
                "lastActiveAt": g.last_active_at.to_rfc3339(),
                "createdAt": g.created_at.to_rfc3339(),
            })
        })
        .collect();

    Ok(ok_json(serde_json::json!({ "guests": guests })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BonusShotsReq {
    extra_shots: i32,
}

async fn grant_bonus_shots(
    State(state): State<EventState>,
    Path((event_id_raw, guest_id_raw)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<BonusShotsReq>,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let guest_id = parse_uuid(&guest_id_raw, "guestId")?;

    let extra = body.extra_shots.clamp(1, 200);
    let updated = sqlx::query_as::<_, (Uuid, i32, i32)>(
        r#"
        UPDATE wedding_guests g
        SET bonus_shots = g.bonus_shots + $3
        FROM wedding_events e
        WHERE g.id = $1 AND g.event_id = $2 AND e.id = g.event_id AND e.host_id = $4
        RETURNING g.id, g.shots_used, g.bonus_shots
        "#,
    )
    .bind(guest_id)
    .bind(event_id)
    .bind(extra)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Tamu tidak ditemukan."))?;

    Ok(ok_json(serde_json::json!({
        "guestId": updated.0.to_string(),
        "shotsUsed": updated.1,
        "bonusShots": updated.2
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BlockGuestReq {
    is_blocked: bool,
}

async fn toggle_block_guest(
    State(state): State<EventState>,
    Path((event_id_raw, guest_id_raw)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<BlockGuestReq>,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let guest_id = parse_uuid(&guest_id_raw, "guestId")?;

    let updated = sqlx::query_as::<_, (Uuid, bool)>(
        r#"
        UPDATE wedding_guests g
        SET is_blocked = $3
        FROM wedding_events e
        WHERE g.id = $1 AND g.event_id = $2 AND e.id = g.event_id AND e.host_id = $4
        RETURNING g.id, g.is_blocked
        "#,
    )
    .bind(guest_id)
    .bind(event_id)
    .bind(body.is_blocked)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Tamu tidak ditemukan."))?;

    Ok(ok_json(serde_json::json!({
        "guestId": updated.0.to_string(),
        "isBlocked": updated.1
    })))
}

pub fn router(state: EventState) -> Router {
    Router::new()
        .route("/api/v1/public/events/{slug}", get(get_public_event))
        .route("/api/v1/events/{slug}/public", get(get_public_event))
        .route("/api/v1/events", get(list_host_events).post(create_event))
        .route(
            "/api/v1/events/{event_id}",
            get(get_host_event).patch(update_event),
        )
        .route("/api/v1/events/{event_id}/rules", patch(update_event))
        .route("/api/v1/events/{event_id}/reveal-now", post(reveal_now))
        .route("/api/v1/events/{event_id}/qr.svg", get(qr_svg_handler))
        .route("/api/v1/events/{event_id}/guests", get(list_guests))
        .route(
            "/api/v1/events/{event_id}/guests/{guest_id}/bonus-shots",
            post(grant_bonus_shots),
        )
        .route(
            "/api/v1/events/{event_id}/guests/{guest_id}/block",
            patch(toggle_block_guest),
        )
        .with_state(state)
}
