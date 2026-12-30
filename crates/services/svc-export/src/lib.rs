use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use infra_media::{stream_zip_from_s3, ZipEntrySpec};
use infra_neon_storage::NeonStorageClient;
use serde::Deserialize;
use sqlx::PgPool;
use svc_identity::require_host;
use uuid::Uuid;
use wedding_config::SecurityConfig;
use wedding_core::{
    new_uuid_v7, ok_json, parse_uuid, upload_limits::EXPORT_SIGNED_GET_TTL_SECONDS, AppError,
    AppResult,
};

#[derive(Clone)]
pub struct ExportState {
    pub pool: PgPool,
    pub storage: NeonStorageClient,
    pub security: SecurityConfig,
}

#[derive(sqlx::FromRow)]
struct ExportPhotoRow {
    id: Uuid,
    guest_name: String,
    object_key_hd: String,
    size_hd_bytes: i64,
}

fn sanitize_slug_name(raw: &str) -> String {
    let s: String = raw
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let trimmed = s.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "guest".to_string()
    } else {
        trimmed
    }
}

async fn export_manifest_handler(
    State(state): State<ExportState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let event: Option<(Uuid, String, String)> = sqlx::query_as(
        "SELECT id, slug, title FROM wedding_events WHERE id = $1 AND host_id = $2",
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?;

    let Some((eid, slug, title)) = event else {
        return Err(AppError::not_found("Acara tidak ditemukan."));
    };

    let rows = sqlx::query_as::<_, ExportPhotoRow>(
        r#"
        SELECT c.id, g.display_name AS guest_name, c.object_key_hd, c.size_hd_bytes
        FROM captures c
        INNER JOIN wedding_guests g ON g.id = c.guest_id
        WHERE c.event_id = $1 AND c.moderation_status = 'APPROVED'
        ORDER BY c.captured_at DESC
        "#,
    )
    .bind(eid)
    .fetch_all(&state.pool)
    .await?;

    let mut files = Vec::with_capacity(rows.len());
    let mut total_bytes = 0_i64;
    for (idx, p) in rows.into_iter().enumerate() {
        let safe_guest = sanitize_slug_name(&p.guest_name);
        let ext = if p.object_key_hd.ends_with(".jpg") {
            "jpg"
        } else {
            "webp"
        };
        let pid_str = p.id.to_string();
        let short = &pid_str[pid_str.len().saturating_sub(6)..];
        let filename = format!("{:04}_{}_{}.{}", idx + 1, safe_guest, short, ext);
        let url = state
            .storage
            .presign_get(
                &p.object_key_hd,
                Some(EXPORT_SIGNED_GET_TTL_SECONDS),
                Some(&filename),
            )
            .await?;
        total_bytes += p.size_hd_bytes;
        files.push(serde_json::json!({
            "photoId": pid_str,
            "filename": filename,
            "hdSignedUrl": url,
            "sizeBytes": p.size_hd_bytes,
        }));
    }

    Ok(ok_json(serde_json::json!({
        "eventId": eid.to_string(),
        "slug": slug,
        "title": title,
        "totalFiles": files.len(),
        "totalEstimatedBytes": total_bytes,
        "recommendedPartSize": 250,
        "files": files,
    })))
}

#[derive(Deserialize)]
struct DownloadZipQuery {
    part: Option<i64>,
    limit: Option<i64>,
}

/// Server-side O(1) RAM streaming ZIP export via `async_zip` (Compression::Stored)
/// piped directly from Neon Object Storage to the HTTP response stream.
async fn download_zip_handler(
    State(state): State<ExportState>,
    Path(event_id_raw): Path<String>,
    Query(query): Query<DownloadZipQuery>,
    headers: HeaderMap,
) -> AppResult<Response> {
    let host = require_host(&headers, &state.pool, &state.security).await?;
    let event_id = parse_uuid(&event_id_raw, "eventId")?;

    let event: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT id, slug FROM wedding_events WHERE id = $1 AND host_id = $2",
    )
    .bind(event_id)
    .bind(host.id)
    .fetch_optional(&state.pool)
    .await?;

    let Some((eid, slug)) = event else {
        return Err(AppError::not_found("Acara tidak ditemukan."));
    };

    let limit = query.limit.unwrap_or(1000).clamp(1, 2000);
    let part = query.part.unwrap_or(1).max(1);
    let offset = (part - 1) * limit;

    let rows = sqlx::query_as::<_, ExportPhotoRow>(
        r#"
        SELECT c.id, g.display_name AS guest_name, c.object_key_hd, c.size_hd_bytes
        FROM captures c
        INNER JOIN wedding_guests g ON g.id = c.guest_id
        WHERE c.event_id = $1 AND c.moderation_status = 'APPROVED'
        ORDER BY c.captured_at DESC
        LIMIT $2 OFFSET $3
        "#,
    )
    .bind(eid)
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.pool)
    .await?;

    if rows.is_empty() {
        return Err(AppError::not_found(
            "Belum ada foto yang siap diunduh pada bagian ini.",
        ));
    }

    let estimated_bytes: i64 = rows.iter().map(|r| r.size_hd_bytes).sum();
    let captures_exported = rows.len() as i32;

    let entries: Vec<ZipEntrySpec> = rows
        .into_iter()
        .enumerate()
        .map(|(idx, p)| {
            let safe_guest = sanitize_slug_name(&p.guest_name);
            let ext = if p.object_key_hd.ends_with(".jpg") {
                "jpg"
            } else {
                "webp"
            };
            let pid_str = p.id.to_string();
            let short = &pid_str[pid_str.len().saturating_sub(6)..];
            ZipEntrySpec {
                filename: format!("{:04}_{}_{}.{}", offset as usize + idx + 1, safe_guest, short, ext),
                object_key: p.object_key_hd,
            }
        })
        .collect();

    let _ = sqlx::query(
        r#"
        INSERT INTO export_audits (id, event_id, host_id, captures_exported, estimated_bytes)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(new_uuid_v7())
    .bind(eid)
    .bind(host.id)
    .bind(captures_exported)
    .bind(estimated_bytes)
    .execute(&state.pool)
    .await;

    let body = stream_zip_from_s3(state.storage.clone(), entries);
    let zip_name = if query.part.is_some() {
        format!("{slug}-vowroll-part{part}.zip")
    } else {
        format!("{slug}-vowroll-album.zip")
    };

    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/zip".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{zip_name}\""),
            ),
            (header::CACHE_CONTROL, "no-store".to_string()),
        ],
        body,
    )
        .into_response())
}

pub fn router(state: ExportState) -> Router {
    Router::new()
        .route(
            "/api/v1/events/{event_id}/export-manifest",
            get(export_manifest_handler),
        )
        .route(
            "/api/v1/events/{event_id}/export/manifest",
            get(export_manifest_handler),
        )
        .route(
            "/api/v1/events/{event_id}/export/download.zip",
            get(download_zip_handler),
        )
        .with_state(state)
}
