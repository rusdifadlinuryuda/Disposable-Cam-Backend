use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    response::IntoResponse,
    routing::{get, patch, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use infra_cache::MokaCacheStore;
use infra_neon_storage::NeonStorageClient;
use infra_queue::{JobPayload, OutboxQueue};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::HashMap;
use svc_identity::{require_guest, require_host, try_extract_guest, try_extract_host};
use svc_photowall::{LiveWallPhoto, WallEvent, WallHub};
use uuid::Uuid;
use wedding_config::SecurityConfig;
use wedding_core::{
    new_uuid_v7, ok_json, parse_uuid, upload_limits::GALLERY_SIGNED_GET_TTL_SECONDS, AppError,
    AppResult, EventStatus, FilmPreset, ModerationStatus, VisibilityMode,
};

#[derive(Clone)]
pub struct GalleryState {
    pub pool: PgPool,
    pub storage: NeonStorageClient,
    pub cache: MokaCacheStore,
    pub queue: OutboxQueue,
    pub wall_hub: WallHub,
    pub security: SecurityConfig,
}

/// Domain Security Invariant: Delayed Reveal Guard.
/// Never leaks signed object storage URLs to guests while an event is developing or host-private.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevealDecision {
    FullAccess,
    LockedDeveloping,
}

pub struct RevealGuard;

impl RevealGuard {
    pub fn evaluate(
        visibility_mode: VisibilityMode,
        status: EventStatus,
        is_event_host: bool,
    ) -> RevealDecision {
        if is_event_host {
            return RevealDecision::FullAccess;
        }
        let is_delayed_locked =
            visibility_mode == VisibilityMode::DelayedReveal && status != EventStatus::Revealed;
        let is_private = visibility_mode == VisibilityMode::HostOnlyPrivate;

        if is_delayed_locked || is_private {
            RevealDecision::LockedDeveloping
        } else {
            RevealDecision::FullAccess
        }
    }
}

#[derive(Deserialize)]
struct GalleryQuery {
    #[serde(default = "default_filter")]
    filter: String,
    preset: Option<String>,
    cursor: Option<String>,
    #[serde(default = "default_limit")]
    limit: i64,
}

fn default_filter() -> String {
    "all".to_string()
}

fn default_limit() -> i64 {
    24
}

#[derive(sqlx::FromRow)]
struct GalleryEventRow {
    id: Uuid,
    host_id: Uuid,
    slug: String,
    title: String,
    subtitle: Option<String>,
    status: EventStatus,
    visibility_mode: VisibilityMode,
    reveal_at: Option<DateTime<Utc>>,
    revealed_at: Option<DateTime<Utc>>,
    total_photos_count: i32,
    total_guests_count: i32,
}

#[derive(sqlx::FromRow)]
struct GalleryPhotoRow {
    id: Uuid,
    guest_id: Uuid,
    guest_name: String,
    object_key_hd: String,
    object_key_thumb: String,
    width: i32,
    height: i32,
    thumb_hash: String,
    film_preset: FilmPreset,
    source: String,
    caption: Option<String>,
    is_featured: bool,
    reactions_count: i32,
    captured_at: DateTime<Utc>,
}

async fn signed_url_cached(
    storage: &NeonStorageClient,
    cache: &MokaCacheStore,
    key: &str,
) -> AppResult<String> {
    if let Some(url) = cache.get_signed_url(key).await {
        return Ok(url);
    }
    let url = storage
        .presign_get(key, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None)
        .await?;
    cache.set_signed_url(key.to_string(), url.clone()).await;
    Ok(url)
}

async fn list_gallery_handler(
    State(state): State<GalleryState>,
    Path(event_id_raw): Path<String>,
    Query(query): Query<GalleryQuery>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let limit = query.limit.clamp(1, 60);

    let event = sqlx::query_as::<_, GalleryEventRow>(
        r#"
        SELECT id, host_id, slug, title, subtitle, status, visibility_mode,
               reveal_at, revealed_at, total_photos_count, total_guests_count
        FROM wedding_events WHERE id = $1
        "#,
    )
    .bind(event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let host = try_extract_host(&headers, &state.pool, &state.security).await;
    let is_event_host = host.as_ref().map(|h| h.id == event.host_id).unwrap_or(false);
    let guest_id = try_extract_guest(&headers, &state.security, Some(event.id)).map(|g| g.guest_id);

    // CRITICAL SECURITY INVARIANT: 423 Locked with zero presigned URLs
    if RevealGuard::evaluate(event.visibility_mode, event.status, is_event_host)
        == RevealDecision::LockedDeveloping
    {
        return Err(AppError::delayed_reveal_locked(
            "Rol film masih dalam ruang gelap pencucian. Foto akan terbuka serentak saat waktu reveal tiba!",
            serde_json::json!({
                "eventId": event.id.to_string(),
                "slug": event.slug,
                "title": event.title,
                "status": event.status,
                "visibilityMode": event.visibility_mode,
                "revealAt": event.reveal_at.map(|d| d.to_rfc3339()),
                "totalPhotosCount": event.total_photos_count,
                "totalGuestsCount": event.total_guests_count,
            }),
        ));
    }

    if query.filter == "mine" && guest_id.is_none() {
        return Ok(ok_json(serde_json::json!({
            "items": [],
            "nextCursor": null,
            "totalPhotosCount": event.total_photos_count,
        })));
    }

    let cursor_uuid = query
        .cursor
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .and_then(|s| Uuid::parse_str(s.trim()).ok());

    let preset_filter = query.preset.as_deref().filter(|s| !s.trim().is_empty());

    let mut rows = match query.filter.as_str() {
        "popular" => {
            sqlx::query_as::<_, GalleryPhotoRow>(
                r#"
                SELECT c.id, c.guest_id, g.display_name AS guest_name,
                       c.object_key_hd, c.object_key_thumb, c.width, c.height,
                       c.thumb_hash, c.film_preset, c.source, c.caption,
                       c.is_featured, c.reactions_count, c.captured_at
                FROM captures c
                INNER JOIN wedding_guests g ON g.id = c.guest_id
                WHERE c.event_id = $1
                  AND c.moderation_status = 'APPROVED'
                  AND ($2::TEXT IS NULL OR c.film_preset::TEXT = $2)
                ORDER BY c.reactions_count DESC, c.id DESC
                LIMIT $3
                "#,
            )
            .bind(event.id)
            .bind(preset_filter)
            .bind(limit + 1)
            .fetch_all(&state.pool)
            .await?
        }
        "mine" => {
            sqlx::query_as::<_, GalleryPhotoRow>(
                r#"
                SELECT c.id, c.guest_id, g.display_name AS guest_name,
                       c.object_key_hd, c.object_key_thumb, c.width, c.height,
                       c.thumb_hash, c.film_preset, c.source, c.caption,
                       c.is_featured, c.reactions_count, c.captured_at
                FROM captures c
                INNER JOIN wedding_guests g ON g.id = c.guest_id
                WHERE c.event_id = $1
                  AND c.moderation_status = 'APPROVED'
                  AND c.guest_id = $2
                  AND ($3::UUID IS NULL OR c.id < $3)
                  AND ($4::TEXT IS NULL OR c.film_preset::TEXT = $4)
                ORDER BY c.id DESC
                LIMIT $5
                "#,
            )
            .bind(event.id)
            .bind(guest_id.unwrap())
            .bind(cursor_uuid)
            .bind(preset_filter)
            .bind(limit + 1)
            .fetch_all(&state.pool)
            .await?
        }
        "featured" => {
            sqlx::query_as::<_, GalleryPhotoRow>(
                r#"
                SELECT c.id, c.guest_id, g.display_name AS guest_name,
                       c.object_key_hd, c.object_key_thumb, c.width, c.height,
                       c.thumb_hash, c.film_preset, c.source, c.caption,
                       c.is_featured, c.reactions_count, c.captured_at
                FROM captures c
                INNER JOIN wedding_guests g ON g.id = c.guest_id
                WHERE c.event_id = $1
                  AND c.moderation_status = 'APPROVED'
                  AND c.is_featured = TRUE
                  AND ($2::UUID IS NULL OR c.id < $2)
                  AND ($3::TEXT IS NULL OR c.film_preset::TEXT = $3)
                ORDER BY c.id DESC
                LIMIT $4
                "#,
            )
            .bind(event.id)
            .bind(cursor_uuid)
            .bind(preset_filter)
            .bind(limit + 1)
            .fetch_all(&state.pool)
            .await?
        }
        _ => {
            sqlx::query_as::<_, GalleryPhotoRow>(
                r#"
                SELECT c.id, c.guest_id, g.display_name AS guest_name,
                       c.object_key_hd, c.object_key_thumb, c.width, c.height,
                       c.thumb_hash, c.film_preset, c.source, c.caption,
                       c.is_featured, c.reactions_count, c.captured_at
                FROM captures c
                INNER JOIN wedding_guests g ON g.id = c.guest_id
                WHERE c.event_id = $1
                  AND c.moderation_status = 'APPROVED'
                  AND ($2::UUID IS NULL OR c.id < $2)
                  AND ($3::TEXT IS NULL OR c.film_preset::TEXT = $3)
                ORDER BY c.id DESC
                LIMIT $4
                "#,
            )
            .bind(event.id)
            .bind(cursor_uuid)
            .bind(preset_filter)
            .bind(limit + 1)
            .fetch_all(&state.pool)
            .await?
        }
    };

    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    let next_cursor = if has_more && query.filter != "popular" {
        rows.last().map(|r| r.id.to_string())
    } else {
        None
    };

    let mut reacted_map: HashMap<Uuid, Vec<String>> = HashMap::new();
    if let Some(gid) = guest_id {
        if !rows.is_empty() {
            let reactions: Vec<(Uuid, String)> = sqlx::query_as(
                "SELECT capture_id, emoji FROM capture_reactions WHERE guest_id = $1",
            )
            .bind(gid)
            .fetch_all(&state.pool)
            .await?;
            for (cid, emoji) in reactions {
                reacted_map.entry(cid).or_default().push(emoji);
            }
        }
    }

    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let thumb_url = signed_url_cached(&state.storage, &state.cache, &row.object_key_thumb).await?;
        let hd_url = signed_url_cached(&state.storage, &state.cache, &row.object_key_hd).await?;
        let my_reactions = reacted_map.remove(&row.id).unwrap_or_default();
        items.push(serde_json::json!({
            "id": row.id.to_string(),
            "guestId": row.guest_id.to_string(),
            "guestName": row.guest_name,
            "width": row.width,
            "height": row.height,
            "thumbHash": row.thumb_hash,
            "filmPreset": row.film_preset,
            "source": row.source,
            "caption": row.caption,
            "isFeatured": row.is_featured,
            "reactionsCount": row.reactions_count,
            "myReactions": my_reactions,
            "capturedAt": row.captured_at.to_rfc3339(),
            "thumbUrl": thumb_url,
            "hdUrl": hd_url,
        }));
    }

    Ok(ok_json(serde_json::json!({
        "items": items,
        "nextCursor": next_cursor,
        "totalPhotosCount": event.total_photos_count,
        "event": {
            "id": event.id.to_string(),
            "slug": event.slug,
            "title": event.title,
            "subtitle": event.subtitle,
            "status": event.status,
            "visibilityMode": event.visibility_mode,
            "revealAt": event.reveal_at.map(|d| d.to_rfc3339()),
            "revealedAt": event.revealed_at.map(|d| d.to_rfc3339()),
        }
    })))
}

#[derive(Deserialize)]
struct ReactReq {
    emoji: String,
    #[serde(default)]
    wish_note: Option<String>,
}

async fn react_photo_impl(
    state: &GalleryState,
    headers: &HeaderMap,
    photo_id: Uuid,
) -> AppResult<impl IntoResponse> {
    let _ = (state, headers, photo_id);
    Ok(())
}

async fn react_photo_handler(
    State(state): State<GalleryState>,
    Path(photo_id_raw): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ReactReq>,
) -> AppResult<impl IntoResponse> {
    let _ = react_photo_impl;
    let guest_auth = require_guest(&headers, &state.security)?;
    let photo_id = parse_uuid(&photo_id_raw, "photoId")?;

    let row: Option<(Uuid, Uuid, i32)> = sqlx::query_as(
        "SELECT id, event_id, reactions_count FROM captures WHERE id = $1",
    )
    .bind(photo_id)
    .fetch_optional(&state.pool)
    .await?;

    let Some((cid, eid, count)) = row else {
        return Err(AppError::not_found("Foto tidak ditemukan."));
    };
    if eid != guest_auth.event_id {
        return Err(AppError::not_found("Foto tidak ditemukan."));
    }

    let existing: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM capture_reactions WHERE capture_id = $1 AND guest_id = $2 AND emoji = $3",
    )
    .bind(cid)
    .bind(guest_auth.guest_id)
    .bind(&body.emoji)
    .fetch_optional(&state.pool)
    .await?;

    let (active, new_count) = if let Some(rid) = existing {
        sqlx::query("DELETE FROM capture_reactions WHERE id = $1")
            .bind(rid)
            .execute(&state.pool)
            .await?;
        let updated: i32 = sqlx::query_scalar(
            "UPDATE captures SET reactions_count = GREATEST(0, reactions_count - 1) WHERE id = $1 RETURNING reactions_count",
        )
        .bind(cid)
        .fetch_one(&state.pool)
        .await
        .unwrap_or((count - 1).max(0));
        (false, updated)
    } else {
        sqlx::query(
            "INSERT INTO capture_reactions (id, capture_id, guest_id, emoji, wish_note) VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(new_uuid_v7())
        .bind(cid)
        .bind(guest_auth.guest_id)
        .bind(&body.emoji)
        .bind(body.wish_note)
        .execute(&state.pool)
        .await?;
        let updated: i32 = sqlx::query_scalar(
            "UPDATE captures SET reactions_count = reactions_count + 1 WHERE id = $1 RETURNING reactions_count",
        )
        .bind(cid)
        .fetch_one(&state.pool)
        .await
        .unwrap_or(count + 1);
        (true, updated)
    };

    Ok(ok_json(serde_json::json!({
        "photoId": cid.to_string(),
        "emoji": body.emoji,
        "active": active,
        "reactionsCount": new_count,
    })))
}

async fn react_photo_nested_handler(
    State(state): State<GalleryState>,
    Path((_event_id_raw, photo_id_raw)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<ReactReq>,
) -> AppResult<impl IntoResponse> {
    react_photo_handler(State(state), Path(photo_id_raw), headers, Json(body)).await
}

#[derive(Deserialize)]
struct ModerationQuery {
    status: Option<String>,
    cursor: Option<String>,
    #[serde(default = "default_mod_limit")]
    limit: i64,
}

fn default_mod_limit() -> i64 {
    60
}

#[derive(sqlx::FromRow)]
struct ModPhotoRow {
    id: Uuid,
    guest_id: Uuid,
    guest_name: String,
    object_key_hd: String,
    object_key_thumb: String,
    width: i32,
    height: i32,
    thumb_hash: String,
    film_preset: FilmPreset,
    moderation_status: ModerationStatus,
    is_featured: bool,
    reactions_count: i32,
    captured_at: DateTime<Utc>,
}

async fn moderation_queue_handler(
    State(state): State<GalleryState>,
    Path(event_id_raw): Path<String>,
    Query(query): Query<ModerationQuery>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let limit = query.limit.clamp(1, 100);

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

    let status_filter = query
        .status
        .as_deref()
        .filter(|s| !s.trim().is_empty() && *s != "ALL");
    let cursor_uuid = query
        .cursor
        .as_deref()
        .and_then(|s| Uuid::parse_str(s.trim()).ok());

    let mut rows = sqlx::query_as::<_, ModPhotoRow>(
        r#"
        SELECT c.id, c.guest_id, g.display_name AS guest_name,
               c.object_key_hd, c.object_key_thumb, c.width, c.height,
               c.thumb_hash, c.film_preset, c.moderation_status,
               c.is_featured, c.reactions_count, c.captured_at
        FROM captures c
        INNER JOIN wedding_guests g ON g.id = c.guest_id
        WHERE c.event_id = $1
          AND ($2::TEXT IS NULL OR c.moderation_status::TEXT = $2)
          AND ($3::UUID IS NULL OR c.id < $3)
        ORDER BY c.id DESC
        LIMIT $4
        "#,
    )
    .bind(event_id)
    .bind(status_filter)
    .bind(cursor_uuid)
    .bind(limit + 1)
    .fetch_all(&state.pool)
    .await?;

    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    let next_cursor = if has_more {
        rows.last().map(|r| r.id.to_string())
    } else {
        None
    };

    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let thumb_url = signed_url_cached(&state.storage, &state.cache, &r.object_key_thumb).await?;
        let hd_url = signed_url_cached(&state.storage, &state.cache, &r.object_key_hd).await?;
        items.push(serde_json::json!({
            "id": r.id.to_string(),
            "guestId": r.guest_id.to_string(),
            "guestName": r.guest_name,
            "width": r.width,
            "height": r.height,
            "thumbHash": r.thumb_hash,
            "filmPreset": r.film_preset,
            "status": r.moderation_status,
            "isFeatured": r.is_featured,
            "reactionsCount": r.reactions_count,
            "capturedAt": r.captured_at.to_rfc3339(),
            "thumbUrl": thumb_url,
            "hdUrl": hd_url,
        }));
    }

    Ok(ok_json(serde_json::json!({
        "items": items,
        "nextCursor": next_cursor
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModerateReq {
    status: ModerationStatus,
    is_featured: Option<bool>,
}

async fn moderate_photo_handler(
    State(state): State<GalleryState>,
    Path((event_id_raw, photo_id_raw)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<ModerateReq>,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let photo_id = parse_uuid(&photo_id_raw, "photoId")?;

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
    struct UpdatedCapture {
        id: Uuid,
        guest_id: Uuid,
        object_key_hd: String,
        object_key_thumb: String,
        width: i32,
        height: i32,
        thumb_hash: String,
        film_preset: FilmPreset,
        caption: Option<String>,
        moderation_status: ModerationStatus,
        is_featured: bool,
        reactions_count: i32,
        captured_at: DateTime<Utc>,
    }

    let updated = sqlx::query_as::<_, UpdatedCapture>(
        r#"
        UPDATE captures
        SET moderation_status = $3,
            is_featured = COALESCE($4, is_featured)
        WHERE id = $1 AND event_id = $2
        RETURNING id, guest_id, object_key_hd, object_key_thumb, width, height, thumb_hash,
                  film_preset, caption, moderation_status, is_featured, reactions_count, captured_at
        "#,
    )
    .bind(photo_id)
    .bind(event_id)
    .bind(body.status)
    .bind(body.is_featured)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Foto tidak ditemukan."))?;

    match updated.moderation_status {
        ModerationStatus::Approved => {
            let guest_name: String = sqlx::query_scalar(
                "SELECT display_name FROM wedding_guests WHERE id = $1",
            )
            .bind(updated.guest_id)
            .fetch_optional(&state.pool)
            .await?
            .unwrap_or_else(|| "Tamu".to_string());

            let storage_bg = state.storage.clone();
            let hub = state.wall_hub.clone();
            let key_hd = updated.object_key_hd;
            let key_th = updated.object_key_thumb;
            tokio::spawn(async move {
                if let (Ok(thumb_url), Ok(hd_url)) = tokio::join!(
                    storage_bg.presign_get(&key_th, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None),
                    storage_bg.presign_get(&key_hd, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None),
                ) {
                    hub.publish(
                        event_id,
                        WallEvent::NewPhotoSlide(LiveWallPhoto {
                            id: updated.id.to_string(),
                            guest_name,
                            width: updated.width,
                            height: updated.height,
                            thumb_hash: updated.thumb_hash,
                            film_preset: updated.film_preset,
                            caption: updated.caption,
                            is_featured: updated.is_featured,
                            reactions_count: updated.reactions_count,
                            captured_at: updated.captured_at.to_rfc3339(),
                            thumb_url,
                            hd_url,
                        }),
                    );
                }
            });
        }
        ModerationStatus::Rejected | ModerationStatus::Deleted => {
            state.wall_hub.publish(
                event_id,
                WallEvent::RemovePhotoSlide {
                    photo_id: updated.id.to_string(),
                },
            );
            if updated.moderation_status == ModerationStatus::Deleted {
                let _ = state
                    .queue
                    .enqueue(&JobPayload::DeleteS3Objects {
                        keys: vec![updated.object_key_hd, updated.object_key_thumb],
                    })
                    .await;
            }
        }
        ModerationStatus::PendingModeration => {}
    }

    Ok(ok_json(serde_json::json!({
        "photoId": updated.id.to_string(),
        "status": updated.moderation_status,
        "isFeatured": updated.is_featured,
    })))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DummyCheck {
    pub ok: bool,
}

pub fn router(state: GalleryState) -> Router {
    Router::new()
        .route("/api/v1/events/{event_id}/photos", get(list_gallery_handler))
        .route("/api/v1/events/{event_id}/gallery", get(list_gallery_handler))
        .route("/api/v1/photos/{photo_id}/react", post(react_photo_handler))
        .route(
            "/api/v1/events/{event_id}/captures/{photo_id}/reactions",
            post(react_photo_nested_handler),
        )
        .route(
            "/api/v1/events/{event_id}/moderation-queue",
            get(moderation_queue_handler),
        )
        .route(
            "/api/v1/events/{event_id}/photos/{photo_id}/moderate",
            patch(moderate_photo_handler),
        )
        .route(
            "/api/v1/events/{event_id}/moderation/{photo_id}",
            patch(moderate_photo_handler),
        )
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_reveal_blocks_guest_before_reveal() {
        assert_eq!(
            RevealGuard::evaluate(VisibilityMode::DelayedReveal, EventStatus::Active, false),
            RevealDecision::LockedDeveloping
        );
        assert_eq!(
            RevealGuard::evaluate(
                VisibilityMode::DelayedReveal,
                EventStatus::Developing,
                false
            ),
            RevealDecision::LockedDeveloping
        );
    }

    #[test]
    fn delayed_reveal_allows_host_and_post_reveal_guests() {
        assert_eq!(
            RevealGuard::evaluate(VisibilityMode::DelayedReveal, EventStatus::Active, true),
            RevealDecision::FullAccess
        );
        assert_eq!(
            RevealGuard::evaluate(VisibilityMode::DelayedReveal, EventStatus::Revealed, false),
            RevealDecision::FullAccess
        );
    }

    #[test]
    fn live_album_allows_guest_and_private_blocks_guest() {
        assert_eq!(
            RevealGuard::evaluate(VisibilityMode::LiveAlbum, EventStatus::Active, false),
            RevealDecision::FullAccess
        );
        assert_eq!(
            RevealGuard::evaluate(VisibilityMode::HostOnlyPrivate, EventStatus::Active, false),
            RevealDecision::LockedDeveloping
        );
        assert_eq!(
            RevealGuard::evaluate(VisibilityMode::HostOnlyPrivate, EventStatus::Active, true),
            RevealDecision::FullAccess
        );
    }
}
