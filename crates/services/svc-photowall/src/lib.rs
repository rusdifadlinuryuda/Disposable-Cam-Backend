use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::get,
    Router,
};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use futures_util::stream::Stream;
use infra_cache::MokaCacheStore;
use infra_neon_storage::NeonStorageClient;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use uuid::Uuid;
use wedding_core::{
    ok_json, parse_uuid, upload_limits::GALLERY_SIGNED_GET_TTL_SECONDS, AppError, AppResult,
    EventThemeConfig, FilmPreset,
};
use wedding_crypto::{constant_time_eq, sha256_hex};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveWallPhoto {
    pub id: String,
    pub guest_name: String,
    pub width: i32,
    pub height: i32,
    pub thumb_hash: String,
    pub film_preset: FilmPreset,
    pub caption: Option<String>,
    pub is_featured: bool,
    pub reactions_count: i32,
    pub captured_at: String,
    pub thumb_url: String,
    pub hd_url: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", content = "data", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WallEvent {
    NewPhotoSlide(LiveWallPhoto),
    RemovePhotoSlide { photo_id: String },
}

#[derive(Clone, Default)]
pub struct WallHub {
    channels: Arc<DashMap<Uuid, broadcast::Sender<WallEvent>>>,
}

impl WallHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&self, event_id: Uuid) -> broadcast::Receiver<WallEvent> {
        self.channels
            .entry(event_id)
            .or_insert_with(|| {
                let (tx, _) = broadcast::channel(64);
                tx
            })
            .subscribe()
    }

    pub fn publish(&self, event_id: Uuid, event: WallEvent) {
        if let Some(tx) = self.channels.get(&event_id) {
            let _ = tx.send(event);
        }
    }
}

#[derive(Clone)]
pub struct PhotoWallState {
    pub pool: PgPool,
    pub storage: NeonStorageClient,
    pub cache: MokaCacheStore,
    pub hub: WallHub,
}

#[derive(Deserialize)]
struct WallQuery {
    token: Option<String>,
}

#[derive(sqlx::FromRow)]
struct EventWallRow {
    id: Uuid,
    slug: String,
    title: String,
    subtitle: Option<String>,
    live_wall_token: String,
    total_photos_count: i32,
    theme_config: serde_json::Value,
}

#[derive(sqlx::FromRow)]
struct PhotoWallRow {
    id: Uuid,
    guest_name: String,
    object_key_hd: String,
    object_key_thumb: String,
    width: i32,
    height: i32,
    thumb_hash: String,
    film_preset: FilmPreset,
    caption: Option<String>,
    is_featured: bool,
    reactions_count: i32,
    captured_at: DateTime<Utc>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LiveFeedEventInfo {
    id: String,
    slug: String,
    title: String,
    subtitle: Option<String>,
    total_photos_count: i32,
    theme_config: EventThemeConfig,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LiveFeedResponse {
    event: LiveFeedEventInfo,
    photos: Vec<LiveWallPhoto>,
    ably_token_request: Option<serde_json::Value>,
    sse_url: String,
}

async fn get_signed_cached(
    storage: &NeonStorageClient,
    cache: &MokaCacheStore,
    key: &str,
) -> AppResult<String> {
    if let Some(cached) = cache.get_signed_url(key).await {
        return Ok(cached);
    }
    let signed = storage
        .presign_get(key, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None)
        .await?;
    cache.set_signed_url(key.to_string(), signed.clone()).await;
    Ok(signed)
}

async fn live_feed_handler(
    State(state): State<PhotoWallState>,
    Path(event_id_raw): Path<String>,
    Query(query): Query<WallQuery>,
    headers: HeaderMap,
) -> AppResult<Response> {
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let token = query.token.unwrap_or_default();

    let event = sqlx::query_as::<_, EventWallRow>(
        r#"
        SELECT id, slug, title, subtitle, live_wall_token, total_photos_count, theme_config
        FROM wedding_events WHERE id = $1
        "#,
    )
    .bind(event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    if token.is_empty() || !constant_time_eq(&token, &event.live_wall_token) {
        return Err(AppError::forbidden("Token Live Wall proyektor tidak valid."));
    }

    let rows = sqlx::query_as::<_, PhotoWallRow>(
        r#"
        SELECT c.id, g.display_name AS guest_name, c.object_key_hd, c.object_key_thumb,
               c.width, c.height, c.thumb_hash, c.film_preset, c.caption,
               c.is_featured, c.reactions_count, c.captured_at
        FROM captures c
        INNER JOIN wedding_guests g ON g.id = c.guest_id
        WHERE c.event_id = $1 AND c.moderation_status = 'APPROVED'
        ORDER BY c.id DESC
        LIMIT 50
        "#,
    )
    .bind(event.id)
    .fetch_all(&state.pool)
    .await?;

    let newest_id = rows
        .first()
        .map(|r| r.id.to_string())
        .unwrap_or_else(|| "empty".to_string());
    let etag_seed = format!("{}:{}:{}", event.id, event.total_photos_count, newest_id);
    let etag = format!("\"{}\"", &sha256_hex(&etag_seed)[..16]);

    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        == Some(etag.as_str())
    {
        return Ok((
            StatusCode::NOT_MODIFIED,
            [
                (header::ETAG, etag),
                (header::CACHE_CONTROL, "private, max-age=2".to_string()),
            ],
        )
            .into_response());
    }

    let mut photos = Vec::with_capacity(rows.len());
    for r in rows {
        let thumb_url = get_signed_cached(&state.storage, &state.cache, &r.object_key_thumb).await?;
        let hd_url = get_signed_cached(&state.storage, &state.cache, &r.object_key_hd).await?;
        photos.push(LiveWallPhoto {
            id: r.id.to_string(),
            guest_name: r.guest_name,
            width: r.width,
            height: r.height,
            thumb_hash: r.thumb_hash,
            film_preset: r.film_preset,
            caption: r.caption,
            is_featured: r.is_featured,
            reactions_count: r.reactions_count,
            captured_at: r.captured_at.to_rfc3339(),
            thumb_url,
            hd_url,
        });
    }

    let theme_config: EventThemeConfig =
        serde_json::from_value(event.theme_config).unwrap_or_default();

    let payload = LiveFeedResponse {
        event: LiveFeedEventInfo {
            id: event.id.to_string(),
            slug: event.slug,
            title: event.title,
            subtitle: event.subtitle,
            total_photos_count: event.total_photos_count,
            theme_config,
        },
        photos,
        ably_token_request: None,
        sse_url: format!("/api/v1/wall/{}/stream?token={}", event.id, token),
    };

    Ok((
        StatusCode::OK,
        [
            (header::ETAG, etag),
            (header::CACHE_CONTROL, "private, max-age=2".to_string()),
        ],
        ok_json(payload),
    )
        .into_response())
}

async fn wall_sse_handler(
    State(state): State<PhotoWallState>,
    Path(event_id_raw): Path<String>,
    Query(query): Query<WallQuery>,
) -> AppResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    let event_id = parse_uuid(&event_id_raw, "eventId")?;
    let token = query.token.unwrap_or_default();

    let stored_token = sqlx::query_scalar::<_, String>(
        "SELECT live_wall_token FROM wedding_events WHERE id = $1",
    )
    .bind(event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    if token.is_empty() || !constant_time_eq(&token, &stored_token) {
        return Err(AppError::forbidden("Token Live Wall proyektor tidak valid."));
    }

    let rx = state.hub.subscribe(event_id);
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(event) => {
            let json = serde_json::to_string(&event).ok()?;
            Some(Ok(Event::default().event("wall").data(json)))
        }
        Err(_) => None,
    });

    Ok(Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("ping"),
    ))
}

pub fn router(state: PhotoWallState) -> Router {
    Router::new()
        .route("/api/v1/events/{event_id}/live-feed", get(live_feed_handler))
        .route("/api/v1/wall/{event_id}/stream", get(wall_sse_handler))
        .with_state(state)
}
