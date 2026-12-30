use anyhow::Result;
use chrono::{DateTime, Utc};
use infra_media::process_image_to_webp_thumb;
use infra_neon_storage::NeonStorageClient;
use infra_notifier::EmailNotifier;
use infra_queue::JobPayload;
use sqlx::PgPool;
use svc_photowall::{LiveWallPhoto, WallEvent, WallHub};
use uuid::Uuid;
use wedding_core::{upload_limits::GALLERY_SIGNED_GET_TTL_SECONDS, FilmPreset, ModerationMode};

#[derive(Clone)]
pub struct WorkerContext {
    pub pool: PgPool,
    pub storage: NeonStorageClient,
    pub notifier: EmailNotifier,
    pub wall_hub: WallHub,
    pub frontend_origin: String,
}

pub async fn execute_job(ctx: WorkerContext, payload: JobPayload) -> Result<()> {
    match payload {
        JobPayload::ProcessCapture {
            capture_id,
            event_id,
            object_key_original,
        } => {
            process_capture_job(&ctx, capture_id, event_id, &object_key_original).await?;
        }
        JobPayload::SendRevealBatch { event_id } => {
            send_reveal_batch_job(&ctx, event_id).await?;
        }
        JobPayload::DeleteS3Objects { keys } => {
            ctx.storage.delete_objects(&keys).await?;
        }
        JobPayload::ReapExpiredIntents => {
            reap_expired_intents(&ctx).await?;
        }
    }
    Ok(())
}

async fn process_capture_job(
    ctx: &WorkerContext,
    capture_id: Uuid,
    event_id: Uuid,
    key_original: &str,
) -> Result<()> {
    let original_bytes = ctx.storage.get_bytes(key_original).await?;
    let processed =
        tokio::task::spawn_blocking(move || process_image_to_webp_thumb(&original_bytes, 480))
            .await??;

    let thumb_key: String =
        sqlx::query_scalar("SELECT object_key_thumb FROM captures WHERE id = $1")
            .bind(capture_id)
            .fetch_one(&ctx.pool)
            .await?;

    let thumb_size = processed.thumb_webp.len() as i64;
    ctx.storage
        .put_bytes(&thumb_key, processed.thumb_webp, "image/webp")
        .await?;

    let mod_mode: ModerationMode = sqlx::query_scalar(
        "SELECT moderation_mode FROM wedding_events WHERE id = $1",
    )
    .bind(event_id)
    .fetch_one(&ctx.pool)
    .await?;

    let next_mod = match mod_mode {
        ModerationMode::AutoApprove => "APPROVED",
        ModerationMode::ManualApprove => "PENDING_MODERATION",
    };

    #[derive(sqlx::FromRow)]
    struct ReadyRow {
        guest_name: String,
        film_preset: FilmPreset,
        caption: Option<String>,
        captured_at: DateTime<Utc>,
    }

    sqlx::query(
        r#"
        UPDATE captures
        SET processing_status = 'READY',
            moderation_status = $2::vowroll_moderation_status,
            size_thumb_bytes = $3,
            width = $4,
            height = $5,
            blurhash = $6,
            thumb_hash = $6
        WHERE id = $1
        "#,
    )
    .bind(capture_id)
    .bind(next_mod)
    .bind(thumb_size)
    .bind(processed.width as i32)
    .bind(processed.height as i32)
    .bind(&processed.blurhash)
    .execute(&ctx.pool)
    .await?;

    if next_mod == "APPROVED" {
        if let Ok(Some(r)) = sqlx::query_as::<_, ReadyRow>(
            r#"
            SELECT g.display_name AS guest_name, c.film_preset, c.caption, c.captured_at
            FROM captures c INNER JOIN wedding_guests g ON g.id = c.guest_id
            WHERE c.id = $1
            "#,
        )
        .bind(capture_id)
        .fetch_optional(&ctx.pool)
        .await
        {
            if let (Ok(thumb_url), Ok(hd_url)) = tokio::join!(
                ctx.storage
                    .presign_get(&thumb_key, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None),
                ctx.storage
                    .presign_get(key_original, Some(GALLERY_SIGNED_GET_TTL_SECONDS), None),
            ) {
                ctx.wall_hub.publish(
                    event_id,
                    WallEvent::NewPhotoSlide(LiveWallPhoto {
                        id: capture_id.to_string(),
                        guest_name: r.guest_name,
                        width: processed.width as i32,
                        height: processed.height as i32,
                        thumb_hash: processed.blurhash,
                        film_preset: r.film_preset,
                        caption: r.caption,
                        is_featured: false,
                        reactions_count: 0,
                        captured_at: r.captured_at.to_rfc3339(),
                        thumb_url,
                        hd_url,
                    }),
                );
            }
        }
    }

    Ok(())
}

async fn send_reveal_batch_job(ctx: &WorkerContext, event_id: Uuid) -> Result<()> {
    let event: Option<(String, String)> =
        sqlx::query_as("SELECT slug, title FROM wedding_events WHERE id = $1")
            .bind(event_id)
            .fetch_optional(&ctx.pool)
            .await?;
    let Some((slug, title)) = event else {
        return Ok(());
    };

    let subs: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT id, email FROM reveal_subscribers WHERE event_id = $1 AND notified_at IS NULL",
    )
    .bind(event_id)
    .fetch_all(&ctx.pool)
    .await?;

    let gallery_url = format!(
        "{}/e/{slug}/gallery",
        ctx.frontend_origin.trim_end_matches('/')
    );

    for (sub_id, email) in subs {
        let _ = ctx
            .notifier
            .send_reveal_email(&email, &title, &gallery_url)
            .await;
        let _ = sqlx::query("UPDATE reveal_subscribers SET notified_at = NOW() WHERE id = $1")
            .bind(sub_id)
            .execute(&ctx.pool)
            .await;
    }

    Ok(())
}

async fn reap_expired_intents(ctx: &WorkerContext) -> Result<()> {
    let expired: Vec<(String, String)> = sqlx::query_as(
        r#"
        UPDATE upload_intents
        SET status = 'EXPIRED'
        WHERE status = 'ISSUED' AND expires_at < NOW()
        RETURNING object_key_hd, object_key_thumb
        "#,
    )
    .fetch_all(&ctx.pool)
    .await?;

    let mut keys = Vec::with_capacity(expired.len() * 2);
    for (hd, th) in expired {
        keys.push(hd);
        keys.push(th);
    }
    if !keys.is_empty() {
        ctx.storage.delete_objects(&keys).await?;
    }
    Ok(())
}
