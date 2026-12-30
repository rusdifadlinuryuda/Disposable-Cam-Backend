use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
    Json, Router,
};
use chrono::{DateTime, Duration, Utc};
use infra_cache::MokaCacheStore;
use infra_neon_storage::NeonStorageClient;
use infra_queue::{JobPayload, OutboxQueue};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use svc_identity::require_guest;
use svc_photowall::{LiveWallPhoto, WallEvent, WallHub};
use uuid::Uuid;
use wedding_config::SecurityConfig;
use wedding_core::{
    new_uuid_v7, ok_json, ok_status, parse_uuid,
    upload_limits::{
        GALLERY_SIGNED_GET_TTL_SECONDS, MAX_HD_BYTES, MAX_SINGLE_UPLOAD_BYTES, MAX_THUMB_BYTES,
        PRESIGN_TTL_SECONDS,
    },
    AppError, AppResult, EventStatus, FilmPreset, ModerationMode, ModerationStatus,
    UploadIntentStatus, VisibilityMode,
};
use wedding_crypto::{detect_image_mime_from_magic_bytes, random_hex};

#[derive(Clone)]
pub struct CameraState {
    pub pool: PgPool,
    pub storage: NeonStorageClient,
    pub cache: MokaCacheStore,
    pub queue: OutboxQueue,
    pub wall_hub: WallHub,
    pub security: SecurityConfig,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresignReq {
    event_id: String,
    idempotency_key: String,
    size_hd_bytes: i64,
    size_thumb_bytes: i64,
    mime_type: String,
    film_preset: FilmPreset,
    #[serde(default = "default_camera")]
    source: String,
}

fn default_camera() -> String {
    "CAMERA".to_string()
}

#[derive(sqlx::FromRow)]
struct EventRuleRow {
    id: Uuid,
    slug: String,
    status: EventStatus,
    visibility_mode: VisibilityMode,
    moderation_mode: ModerationMode,
    shot_limit_per_guest: i32,
    max_total_photos: i32,
    allow_gallery_upload: bool,
    allow_filter_switch: bool,
    default_film_preset: FilmPreset,
    capture_closes_at: Option<DateTime<Utc>>,
    total_photos_count: i32,
}

#[derive(sqlx::FromRow)]
struct GuestQuotaRow {
    id: Uuid,
    shots_used: i32,
    bonus_shots: i32,
    is_blocked: bool,
}

#[derive(sqlx::FromRow)]
struct IntentRow {
    id: Uuid,
    event_id: Uuid,
    object_key_hd: String,
    object_key_thumb: String,
    expected_size_hd_bytes: i64,
    expected_size_thumb_bytes: i64,
    film_preset: FilmPreset,
    source: String,
    status: UploadIntentStatus,
    expires_at: DateTime<Utc>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PresignResp {
    intent_id: String,
    already_confirmed: bool,
    photo_id: Option<String>,
    upload_url_hd: Option<String>,
    upload_url_thumb: Option<String>,
    expires_at: String,
}

async fn presign_upload(
    State(state): State<CameraState>,
    headers: HeaderMap,
    Json(body): Json<PresignReq>,
) -> AppResult<impl IntoResponse> {
    let guest_auth = require_guest(&headers, &state.security)?;
    let event_id = parse_uuid(&body.event_id, "eventId")?;

    if event_id != guest_auth.event_id {
        return Err(AppError::forbidden(
            "Token tamu tidak cocok dengan acara ini.",
        ));
    }

    let mime = body.mime_type.trim().to_lowercase();
    if mime != "image/webp" && mime != "image/jpeg" {
        return Err(AppError::new(
            "INVALID_FILE_TYPE",
            "Format gambar yang didukung hanya WebP atau JPEG.",
            StatusCode::BAD_REQUEST,
        ));
    }

    if body.size_hd_bytes <= 0
        || body.size_hd_bytes > MAX_HD_BYTES
        || body.size_thumb_bytes <= 0
        || body.size_thumb_bytes > MAX_THUMB_BYTES
    {
        return Err(AppError::new(
            "FILE_TOO_LARGE",
            "Ukuran berkas foto melebihi batas unggahan.",
            StatusCode::BAD_REQUEST,
        ));
    }

    let event = sqlx::query_as::<_, EventRuleRow>(
        r#"
        SELECT id, slug, status, visibility_mode, moderation_mode, shot_limit_per_guest,
               max_total_photos, allow_gallery_upload, allow_filter_switch,
               default_film_preset, capture_closes_at, total_photos_count
        FROM wedding_events WHERE id = $1
        "#,
    )
    .bind(event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    if event.status != EventStatus::Active {
        return Err(AppError::new(
            "EVENT_CLOSED",
            "Pengambilan foto untuk acara ini telah ditutup.",
            StatusCode::FORBIDDEN,
        ));
    }

    if let Some(closes) = event.capture_closes_at {
        if closes < Utc::now() {
            return Err(AppError::new(
                "EVENT_CLOSED",
                "Waktu pengambilan foto untuk acara ini telah berakhir.",
                StatusCode::FORBIDDEN,
            ));
        }
    }

    if body.source == "GALLERY" && !event.allow_gallery_upload {
        return Err(AppError::forbidden(
            "Host menonaktifkan unggahan dari galeri untuk acara ini.",
        ));
    }

    if event.total_photos_count >= event.max_total_photos {
        return Err(AppError::new(
            "QUOTA_EXCEEDED",
            "Kapasitas total album acara telah penuh.",
            StatusCode::FORBIDDEN,
        ));
    }

    let guest = sqlx::query_as::<_, GuestQuotaRow>(
        "SELECT id, shots_used, bonus_shots, is_blocked FROM wedding_guests WHERE id = $1",
    )
    .bind(guest_auth.guest_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::forbidden("Tamu tidak diizinkan mengunggah foto."))?;

    if guest.is_blocked {
        return Err(AppError::forbidden("Tamu tidak diizinkan mengunggah foto."));
    }

    // 1. Idempotency check
    let existing = sqlx::query_as::<_, IntentRow>(
        r#"
        SELECT id, event_id, object_key_hd, object_key_thumb, expected_size_hd_bytes,
               expected_size_thumb_bytes, film_preset, source, status, expires_at
        FROM upload_intents
        WHERE guest_id = $1 AND idempotency_key = $2
        "#,
    )
    .bind(guest.id)
    .bind(body.idempotency_key.trim())
    .fetch_optional(&state.pool)
    .await?;

    if let Some(intent) = existing {
        if intent.status == UploadIntentStatus::Confirmed {
            let pid: Option<Uuid> = sqlx::query_scalar(
                "SELECT id FROM captures WHERE upload_intent_id = $1",
            )
            .bind(intent.id)
            .fetch_optional(&state.pool)
            .await?;

            return Ok(ok_json(PresignResp {
                intent_id: intent.id.to_string(),
                already_confirmed: true,
                photo_id: pid.map(|id| id.to_string()),
                upload_url_hd: None,
                upload_url_thumb: None,
                expires_at: intent.expires_at.to_rfc3339(),
            }));
        }

        if intent.status == UploadIntentStatus::Issued
            && intent.expires_at > Utc::now() + Duration::seconds(15)
        {
            let upload_url_hd = state
                .storage
                .presign_put(
                    &intent.object_key_hd,
                    &mime,
                    intent.expected_size_hd_bytes,
                    Some(PRESIGN_TTL_SECONDS),
                )
                .await?;
            let upload_url_thumb = state
                .storage
                .presign_put(
                    &intent.object_key_thumb,
                    &mime,
                    intent.expected_size_thumb_bytes,
                    Some(PRESIGN_TTL_SECONDS),
                )
                .await?;
            return Ok(ok_json(PresignResp {
                intent_id: intent.id.to_string(),
                already_confirmed: false,
                photo_id: None,
                upload_url_hd: Some(upload_url_hd),
                upload_url_thumb: Some(upload_url_thumb),
                expires_at: intent.expires_at.to_rfc3339(),
            }));
        }
    }

    if event.shot_limit_per_guest > 0
        && guest.shots_used >= event.shot_limit_per_guest + guest.bonus_shots
    {
        return Err(AppError::shot_limit_reached(
            format!(
                "Rol film kamu sudah habis ({}/{} foto).",
                guest.shots_used,
                event.shot_limit_per_guest + guest.bonus_shots
            ),
            serde_json::json!({
                "shotsUsed": guest.shots_used,
                "shotLimit": event.shot_limit_per_guest + guest.bonus_shots,
            }),
        ));
    }

    let intent_id = new_uuid_v7();
    let nonce = random_hex(12);
    let ext = if mime == "image/jpeg" { "jpg" } else { "webp" };
    let key_hd = format!("events/{}/hd/{}_{}.{}", event.id, intent_id, nonce, ext);
    let key_thumb = format!("events/{}/th/{}_{}.{}", event.id, intent_id, nonce, ext);
    let expires_at = Utc::now() + Duration::seconds(PRESIGN_TTL_SECONDS as i64);
    let applied_preset = if event.allow_filter_switch {
        body.film_preset
    } else {
        event.default_film_preset
    };

    sqlx::query(
        r#"
        INSERT INTO upload_intents (
            id, idempotency_key, event_id, guest_id, object_key_hd, object_key_thumb,
            expected_size_hd_bytes, expected_size_thumb_bytes, mime_type, film_preset,
            source, status, expires_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'ISSUED', $12)
        "#,
    )
    .bind(intent_id)
    .bind(body.idempotency_key.trim())
    .bind(event.id)
    .bind(guest.id)
    .bind(&key_hd)
    .bind(&key_thumb)
    .bind(body.size_hd_bytes)
    .bind(body.size_thumb_bytes)
    .bind(&mime)
    .bind(applied_preset)
    .bind(&body.source)
    .bind(expires_at)
    .execute(&state.pool)
    .await?;

    let upload_url_hd = state
        .storage
        .presign_put(&key_hd, &mime, body.size_hd_bytes, Some(PRESIGN_TTL_SECONDS))
        .await?;
    let upload_url_thumb = state
        .storage
        .presign_put(
            &key_thumb,
            &mime,
            body.size_thumb_bytes,
            Some(PRESIGN_TTL_SECONDS),
        )
        .await?;

    Ok(ok_json(PresignResp {
        intent_id: intent_id.to_string(),
        already_confirmed: false,
        photo_id: None,
        upload_url_hd: Some(upload_url_hd),
        upload_url_thumb: Some(upload_url_thumb),
        expires_at: expires_at.to_rfc3339(),
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfirmReq {
    intent_id: String,
    width: i32,
    height: i32,
    thumb_hash: String,
    captured_at: String,
    caption: Option<String>,
}

async fn confirm_upload(
    State(state): State<CameraState>,
    headers: HeaderMap,
    Json(body): Json<ConfirmReq>,
) -> AppResult<impl IntoResponse> {
    let guest_auth = require_guest(&headers, &state.security)?;
    let intent_id = parse_uuid(&body.intent_id, "intentId")?;

    let intent = sqlx::query_as::<_, IntentRow>(
        r#"
        SELECT id, event_id, object_key_hd, object_key_thumb, expected_size_hd_bytes,
               expected_size_thumb_bytes, film_preset, source, status, expires_at
        FROM upload_intents
        WHERE id = $1 AND guest_id = $2
        "#,
    )
    .bind(intent_id)
    .bind(guest_auth.guest_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Upload intent tidak ditemukan."))?;

    // Idempotent fast-path
    if intent.status == UploadIntentStatus::Confirmed {
        let existing_photo: Option<(Uuid, ModerationStatus)> = sqlx::query_as(
            "SELECT id, moderation_status FROM captures WHERE upload_intent_id = $1",
        )
        .bind(intent.id)
        .fetch_optional(&state.pool)
        .await?;

        let guest_row: Option<(i32, i32)> =
            sqlx::query_as("SELECT shots_used, bonus_shots FROM wedding_guests WHERE id = $1")
                .bind(guest_auth.guest_id)
                .fetch_optional(&state.pool)
                .await?;
        let shot_limit: Option<i32> = sqlx::query_scalar(
            "SELECT shot_limit_per_guest FROM wedding_events WHERE id = $1",
        )
        .bind(intent.event_id)
        .fetch_optional(&state.pool)
        .await?;

        let (used, bonus) = guest_row.unwrap_or((0, 0));
        let remaining = shot_limit.and_then(|lim| {
            if lim == 0 {
                None
            } else {
                Some((lim + bonus - used).max(0))
            }
        });

        return Ok(ok_status(
            StatusCode::OK,
            serde_json::json!({
                "photoId": existing_photo.map(|(id, _)| id.to_string()),
                "shotsUsed": used,
                "shotsRemaining": remaining,
                "status": existing_photo.map(|(_, s)| s).unwrap_or(ModerationStatus::Approved),
            }),
        ));
    }

    if intent.status != UploadIntentStatus::Issued {
        return Err(AppError::conflict(
            "Upload intent sudah kedaluwarsa atau dibatalkan.",
        ));
    }

    let event = sqlx::query_as::<_, EventRuleRow>(
        r#"
        SELECT id, slug, status, visibility_mode, moderation_mode, shot_limit_per_guest,
               max_total_photos, allow_gallery_upload, allow_filter_switch,
               default_film_preset, capture_closes_at, total_photos_count
        FROM wedding_events WHERE id = $1
        "#,
    )
    .bind(intent.event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    // 1. Verify objects exist on Neon Object Storage + check sizes
    let (head_hd, head_thumb) = tokio::join!(
        state.storage.head_object(&intent.object_key_hd),
        state.storage.head_object(&intent.object_key_thumb),
    );
    let head_hd = head_hd?.ok_or_else(|| {
        AppError::new(
            "UPLOAD_OBJECT_MISSING",
            "File foto HD belum selesai diunggah ke penyimpanan.",
            StatusCode::BAD_REQUEST,
        )
    })?;
    let head_thumb = head_thumb?.ok_or_else(|| {
        AppError::new(
            "UPLOAD_OBJECT_MISSING",
            "File thumbnail foto belum selesai diunggah ke penyimpanan.",
            StatusCode::BAD_REQUEST,
        )
    })?;

    if head_hd.size > MAX_HD_BYTES
        || head_thumb.size > MAX_THUMB_BYTES
        || head_hd.size != intent.expected_size_hd_bytes
        || head_thumb.size != intent.expected_size_thumb_bytes
    {
        let storage_bg = state.storage.clone();
        let keys = vec![intent.object_key_hd.clone(), intent.object_key_thumb.clone()];
        tokio::spawn(async move {
            let _ = storage_bg.delete_objects(&keys).await;
        });
        return Err(AppError::new(
            "FILE_TOO_LARGE",
            "Ukuran berkas foto tidak sesuai dengan izin upload.",
            StatusCode::BAD_REQUEST,
        ));
    }

    // 2. Range GET magic bytes verification (never trust Content-Type)
    let (magic_hd, magic_thumb) = tokio::join!(
        state.storage.read_head_bytes(&intent.object_key_hd, 16),
        state.storage.read_head_bytes(&intent.object_key_thumb, 16),
    );
    let magic_ok = magic_hd?
        .as_deref()
        .and_then(detect_image_mime_from_magic_bytes)
        .is_some()
        && magic_thumb?
            .as_deref()
            .and_then(detect_image_mime_from_magic_bytes)
            .is_some();

    if !magic_ok {
        let storage_bg = state.storage.clone();
        let keys = vec![intent.object_key_hd.clone(), intent.object_key_thumb.clone()];
        tokio::spawn(async move {
            let _ = storage_bg.delete_objects(&keys).await;
        });
        return Err(AppError::new(
            "INVALID_FILE_TYPE",
            "Berkas yang diunggah bukan gambar WebP atau JPEG yang valid.",
            StatusCode::BAD_REQUEST,
        ));
    }

    // 3. Atomic SQLx Transaction: Claim intent + Conditional quota increment + Insert capture
    let mut tx = state.pool.begin().await?;

    let claimed: Option<Uuid> = sqlx::query_scalar(
        r#"
        UPDATE upload_intents
        SET status = 'CONFIRMED'
        WHERE id = $1 AND status = 'ISSUED'
        RETURNING id
        "#,
    )
    .bind(intent.id)
    .fetch_optional(&mut *tx)
    .await?;

    if claimed.is_none() {
        tx.rollback().await?;
        let existing_photo: Option<(Uuid, ModerationStatus)> = sqlx::query_as(
            "SELECT id, moderation_status FROM captures WHERE upload_intent_id = $1",
        )
        .bind(intent.id)
        .fetch_optional(&state.pool)
        .await?;
        return Ok(ok_status(
            StatusCode::OK,
            serde_json::json!({
                "photoId": existing_photo.map(|(id, _)| id.to_string()),
                "shotsUsed": 0,
                "shotsRemaining": null,
                "status": existing_photo.map(|(_, s)| s).unwrap_or(ModerationStatus::Approved),
            }),
        ));
    }

    let guest_after: Option<(i32, i32)> = sqlx::query_as(
        r#"
        UPDATE wedding_guests
        SET shots_used = shots_used + 1, last_active_at = NOW()
        WHERE id = $1
          AND is_blocked = FALSE
          AND ($2 = 0 OR shots_used < ($2 + bonus_shots))
        RETURNING shots_used, bonus_shots
        "#,
    )
    .bind(guest_auth.guest_id)
    .bind(event.shot_limit_per_guest)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((shots_used, bonus_shots)) = guest_after else {
        tx.rollback().await?;
        let _ = sqlx::query("UPDATE upload_intents SET status = 'ABORTED' WHERE id = $1")
            .bind(intent.id)
            .execute(&state.pool)
            .await;
        let _ = state
            .queue
            .enqueue(&JobPayload::DeleteS3Objects {
                keys: vec![intent.object_key_hd, intent.object_key_thumb],
            })
            .await;
        return Err(AppError::quota_exceeded(
            "Rol film Anda sudah habis! Tidak dapat menyimpan jepretan tambahan.",
        ));
    };

    let moderation_status = match event.moderation_mode {
        ModerationMode::AutoApprove => ModerationStatus::Approved,
        ModerationMode::ManualApprove => ModerationStatus::PendingModeration,
    };

    let captured_at = DateTime::parse_from_rfc3339(&body.captured_at)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());

    let photo_id = new_uuid_v7();
    let total_kb = ((head_hd.size + head_thumb.size) as f64 / 1024.0)
        .round()
        .max(1.0) as i64;

    sqlx::query(
        r#"
        INSERT INTO captures (
            id, event_id, guest_id, upload_intent_id, object_key_hd, object_key_thumb,
            size_hd_bytes, size_thumb_bytes, width, height, thumb_hash, film_preset,
            source, caption, processing_status, moderation_status, captured_at
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10, $11, $12,
            $13, $14, 'READY', $15, $16
        )
        "#,
    )
    .bind(photo_id)
    .bind(event.id)
    .bind(guest_auth.guest_id)
    .bind(intent.id)
    .bind(&intent.object_key_hd)
    .bind(&intent.object_key_thumb)
    .bind(head_hd.size)
    .bind(head_thumb.size)
    .bind(body.width.clamp(1, 10_000))
    .bind(body.height.clamp(1, 10_000))
    .bind(&body.thumb_hash)
    .bind(intent.film_preset)
    .bind(&intent.source)
    .bind(body.caption.as_deref().map(|s| s.trim().chars().take(280).collect::<String>()))
    .bind(moderation_status)
    .bind(captured_at)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE wedding_events
        SET total_photos_count = total_photos_count + 1,
            total_bytes_used_kb = total_bytes_used_kb + $2,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(event.id)
    .bind(total_kb)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    state
        .cache
        .invalidate(&format!("event:slug:{}", event.slug))
        .await;

    // Broadcast to SSE Live Photo Wall if LIVE_ALBUM + APPROVED
    if event.visibility_mode == VisibilityMode::LiveAlbum
        && moderation_status == ModerationStatus::Approved
    {
        let storage_bg = state.storage.clone();
        let hub = state.wall_hub.clone();
        let key_hd = intent.object_key_hd.clone();
        let key_th = intent.object_key_thumb.clone();
        let guest_name = guest_auth.display_name.clone();
        let caption = body.caption.clone();
        let preset = intent.film_preset;
        let w = body.width;
        let h = body.height;
        let th_hash = body.thumb_hash.clone();
        let eid = event.id;

        tokio::spawn(async move {
            if let (Ok(thumb_url), Ok(hd_url)) = tokio::join!(
                storage_bg.presign_get(&key_th, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None),
                storage_bg.presign_get(&key_hd, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None),
            ) {
                hub.publish(
                    eid,
                    WallEvent::NewPhotoSlide(LiveWallPhoto {
                        id: photo_id.to_string(),
                        guest_name,
                        width: w,
                        height: h,
                        thumb_hash: th_hash,
                        film_preset: preset,
                        caption,
                        is_featured: false,
                        reactions_count: 0,
                        captured_at: captured_at.to_rfc3339(),
                        thumb_url,
                        hd_url,
                    }),
                );
            }
        });
    }

    let shots_remaining = if event.shot_limit_per_guest == 0 {
        None
    } else {
        Some((event.shot_limit_per_guest + bonus_shots - shots_used).max(0))
    };

    Ok(ok_status(
        StatusCode::CREATED,
        serde_json::json!({
            "photoId": photo_id.to_string(),
            "shotsUsed": shots_used,
            "shotsRemaining": shots_remaining,
            "status": moderation_status,
        }),
    ))
}

// ---------- Blueprint Single-File Capture Alias Routes (triggers svc-media-worker) ----------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SinglePresignReq {
    idempotency_key: String,
    size_bytes: i64,
    mime_type: String,
    film_preset: Option<FilmPreset>,
}

async fn single_capture_presign(
    State(state): State<CameraState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SinglePresignReq>,
) -> AppResult<impl IntoResponse> {
    let guest_auth = require_guest(&headers, &state.security)?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    if event_id != guest_auth.event_id {
        return Err(AppError::forbidden("Token tamu tidak cocok."));
    }
    if body.size_bytes <= 0 || body.size_bytes > MAX_SINGLE_UPLOAD_BYTES {
        return Err(AppError::validation("Ukuran berkas tidak valid (maks 10 MB)."));
    }

    let event = sqlx::query_as::<_, EventRuleRow>(
        r#"
        SELECT id, slug, status, visibility_mode, moderation_mode, shot_limit_per_guest,
               max_total_photos, allow_gallery_upload, allow_filter_switch,
               default_film_preset, capture_closes_at, total_photos_count
        FROM wedding_events WHERE id = $1
        "#,
    )
    .bind(event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let mut tx = state.pool.begin().await?;
    let updated_guest: Option<(i32, i32)> = sqlx::query_as(
        r#"
        UPDATE wedding_guests
        SET shots_used = shots_used + 1, last_active_at = NOW()
        WHERE id = $1 AND is_blocked = FALSE
          AND ($2 = 0 OR shots_used < ($2 + bonus_shots))
        RETURNING shots_used, bonus_shots
        "#,
    )
    .bind(guest_auth.guest_id)
    .bind(event.shot_limit_per_guest)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((shots_used, bonus_shots)) = updated_guest else {
        tx.rollback().await?;
        return Err(AppError::quota_exceeded("Rol film kamu sudah habis."));
    };

    let capture_id = new_uuid_v7();
    let nonce = random_hex(12);
    let ext = if body.mime_type == "image/jpeg" { "jpg" } else { "webp" };
    let key_orig = format!("events/{}/originals/{}_{}.{}", event.id, capture_id, nonce, ext);
    let key_thumb = format!("events/{}/thumbs/{}_{}.webp", event.id, capture_id, nonce);
    let preset = body.film_preset.unwrap_or(event.default_film_preset);

    sqlx::query(
        r#"
        INSERT INTO captures (
            id, event_id, guest_id, object_key_hd, object_key_thumb,
            size_hd_bytes, size_thumb_bytes, width, height, thumb_hash,
            film_preset, source, processing_status, moderation_status, captured_at
        ) VALUES (
            $1, $2, $3, $4, $5,
            $6, 0, 0, 0, 'pending',
            $7, 'CAMERA', 'PENDING_UPLOAD', 'PENDING_MODERATION', NOW()
        )
        "#,
    )
    .bind(capture_id)
    .bind(event.id)
    .bind(guest_auth.guest_id)
    .bind(&key_orig)
    .bind(&key_thumb)
    .bind(body.size_bytes)
    .bind(preset)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let put_url = state
        .storage
        .presign_put(&key_orig, &body.mime_type, body.size_bytes, Some(PRESIGN_TTL_SECONDS))
        .await?;
    let _ = body.idempotency_key;

    Ok(ok_status(
        StatusCode::CREATED,
        serde_json::json!({
            "captureId": capture_id.to_string(),
            "presignedPutUrl": put_url,
            "shotsUsed": shots_used,
            "shotsRemaining": if event.shot_limit_per_guest == 0 { None } else { Some((event.shot_limit_per_guest + bonus_shots - shots_used).max(0)) },
        }),
    ))
}

async fn single_capture_complete(
    State(state): State<CameraState>,
    Path((event_id_raw, capture_id_raw)): Path<(String, String)>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let guest_auth = require_guest(&headers, &state.security)?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let capture_id = parse_uuid(&capture_id_raw, "captureId")?;

    let key_orig: String = sqlx::query_scalar(
        "SELECT object_key_hd FROM captures WHERE id = $1 AND event_id = $2 AND guest_id = $3",
    )
    .bind(capture_id)
    .bind(event_id)
    .bind(guest_auth.guest_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Capture tidak ditemukan."))?;

    let head = state
        .storage
        .head_object(&key_orig)
        .await?
        .ok_or_else(|| AppError::validation("File belum selesai diunggah ke S3."))?;
    let magic = state
        .storage
        .read_head_bytes(&key_orig, 16)
        .await?
        .unwrap_or_default();
    if detect_image_mime_from_magic_bytes(&magic).is_none() {
        return Err(AppError::validation("File bukan gambar yang valid."));
    }

    let mut tx = state.pool.begin().await?;
    sqlx::query(
        "UPDATE captures SET processing_status = 'PROCESSING', size_hd_bytes = $2 WHERE id = $1",
    )
    .bind(capture_id)
    .bind(head.size)
    .execute(&mut *tx)
    .await?;

    state
        .queue
        .enqueue_tx(
            &mut tx,
            &JobPayload::ProcessCapture {
                capture_id,
                event_id,
                object_key_original: key_orig,
            },
        )
        .await?;
    tx.commit().await?;
    state.queue.notify_worker();

    Ok(ok_status(
        StatusCode::ACCEPTED,
        serde_json::json!({
            "captureId": capture_id.to_string(),
            "status": "PROCESSING"
        }),
    ))
}

pub fn router(state: CameraState) -> Router {
    Router::new()
        .route("/api/v1/uploads/presign", post(presign_upload))
        .route("/api/v1/uploads/confirm", post(confirm_upload))
        .route(
            "/api/v1/events/{event_id}/captures/presign",
            post(single_capture_presign),
        )
        .route(
            "/api/v1/events/{event_id}/captures/{capture_id}/complete",
            post(single_capture_complete),
        )
        .with_state(state)
}
