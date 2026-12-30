use axum::{
    extract::State,
    http::HeaderMap,
    response::IntoResponse,
    routing::post,
    Router,
};
use bytes::Bytes;
use infra_cache::MokaCacheStore;
use infra_queue::{JobPayload, OutboxQueue};
use sqlx::PgPool;
use uuid::Uuid;
use wedding_config::SecurityConfig;
use wedding_core::{ok_json, AppError, AppResult};
use wedding_crypto::{constant_time_eq, hmac_sha256_hex};

#[derive(Clone)]
pub struct NotificationState {
    pub pool: PgPool,
    pub cache: MokaCacheStore,
    pub queue: OutboxQueue,
    pub security: SecurityConfig,
}

/// HMAC-protected cron webhook endpoint for free external schedulers (GitHub Actions / cron-job.org).
/// Zero background polling required so Neon Postgres scales to zero cleanly when idle!
async fn sweep_reveals_handler(
    State(state): State<NotificationState>,
    headers: HeaderMap,
    body: Bytes,
) -> AppResult<impl IntoResponse> {
    let provided = headers
        .get("x-cron-signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let expected = hmac_sha256_hex(&state.security.cron_webhook_hmac_secret, &body);

    if provided.is_empty() || !constant_time_eq(provided, &expected) {
        return Err(AppError::forbidden("Tanda tangan webhook cron tidak valid."));
    }

    // 1. Unlock due DELAYED_REVEAL events
    let due_events: Vec<(Uuid, String)> = sqlx::query_as(
        r#"
        UPDATE wedding_events
        SET status = 'REVEALED', revealed_at = NOW(), updated_at = NOW()
        WHERE status IN ('ACTIVE', 'DEVELOPING')
          AND visibility_mode = 'DELAYED_REVEAL'
          AND reveal_at IS NOT NULL
          AND reveal_at <= NOW()
        RETURNING id, slug
        "#,
    )
    .fetch_all(&state.pool)
    .await?;

    let mut revealed_count = 0usize;
    for (event_id, slug) in &due_events {
        state
            .cache
            .invalidate(&format!("event:slug:{slug}"))
            .await;
        let _ = state
            .queue
            .enqueue(&JobPayload::SendRevealBatch {
                event_id: *event_id,
            })
            .await;
        revealed_count += 1;
    }

    // 2. Reap expired upload intents & queue S3 orphan cleanup
    let expired: Vec<(Uuid, String, String)> = sqlx::query_as(
        r#"
        UPDATE upload_intents
        SET status = 'EXPIRED'
        WHERE status = 'ISSUED' AND expires_at < NOW()
        RETURNING id, object_key_hd, object_key_thumb
        "#,
    )
    .fetch_all(&state.pool)
    .await?;

    let expired_count = expired.len();
    if !expired.is_empty() {
        let mut keys = Vec::with_capacity(expired.len() * 2);
        for (_, hd, th) in expired {
            keys.push(hd);
            keys.push(th);
        }
        let _ = state
            .queue
            .enqueue(&JobPayload::DeleteS3Objects { keys })
            .await;
    }

    Ok(ok_json(serde_json::json!({
        "revealedEvents": revealed_count,
        "expiredIntentsReaped": expired_count
    })))
}

pub fn router(state: NotificationState) -> Router {
    Router::new()
        .route("/internal/v1/cron/sweep-reveals", post(sweep_reveals_handler))
        .with_state(state)
}
