use chrono::{DateTime, Duration, Utc};
use rand::Rng;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use std::{future::Future, sync::Arc};
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use wedding_core::{new_uuid_v7, AppError, AppResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobPayload {
    ProcessCapture {
        capture_id: Uuid,
        event_id: Uuid,
        object_key_original: String,
    },
    SendRevealBatch {
        event_id: Uuid,
    },
    DeleteS3Objects {
        keys: Vec<String>,
    },
    ReapExpiredIntents,
}

impl JobPayload {
    pub fn job_type(&self) -> &'static str {
        match self {
            Self::ProcessCapture { .. } => "PROCESS_CAPTURE",
            Self::SendRevealBatch { .. } => "SEND_REVEAL_BATCH",
            Self::DeleteS3Objects { .. } => "DELETE_S3_OBJECTS",
            Self::ReapExpiredIntents => "REAP_EXPIRED_INTENTS",
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct OutboxJobRow {
    pub id: Uuid,
    pub job_type: String,
    pub payload: serde_json::Value,
    pub attempts: i32,
    pub max_attempts: i32,
}

/// Zero-Redis, Zero-Idle-Poll transactional outbox queue backed by Postgres + tokio::sync::Notify.
/// When the queue is empty, the worker sleeps completely with 0 DB queries so Neon scales to zero.
#[derive(Clone)]
pub struct OutboxQueue {
    pool: PgPool,
    notify: Arc<Notify>,
}

impl OutboxQueue {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn notify_worker(&self) {
        self.notify.notify_one();
    }

    pub async fn enqueue_tx(&self, conn: &mut PgConnection, payload: &JobPayload) -> AppResult<Uuid> {
        let id = new_uuid_v7();
        let json = serde_json::to_value(payload)
            .map_err(|_| AppError::internal("Failed to serialize outbox job payload"))?;
        sqlx::query(
            r#"
            INSERT INTO outbox_jobs (id, job_type, payload, status, run_after)
            VALUES ($1, $2, $3, 'PENDING', NOW())
            "#,
        )
        .bind(id)
        .bind(payload.job_type())
        .bind(json)
        .execute(conn)
        .await?;
        Ok(id)
    }

    pub async fn enqueue(&self, payload: &JobPayload) -> AppResult<Uuid> {
        let mut conn = self.pool.acquire().await?;
        let id = self.enqueue_tx(&mut conn, payload).await?;
        self.notify_worker();
        Ok(id)
    }

    pub async fn claim_next_job(&self) -> Result<Option<OutboxJobRow>, sqlx::Error> {
        sqlx::query_as::<_, OutboxJobRow>(
            r#"
            UPDATE outbox_jobs
            SET status = 'RUNNING',
                locked_at = NOW(),
                attempts = attempts + 1
            WHERE id = (
                SELECT id FROM outbox_jobs
                WHERE status = 'PENDING' AND run_after <= NOW()
                ORDER BY run_after ASC, id ASC
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            RETURNING id, job_type, payload, attempts, max_attempts
            "#,
        )
        .fetch_optional(&self.pool)
        .await
    }

    pub async fn mark_completed(&self, job_id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE outbox_jobs SET status = 'COMPLETED', locked_at = NULL WHERE id = $1",
        )
        .bind(job_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_failed_or_dlq(
        &self,
        job_id: Uuid,
        attempts: i32,
        max_attempts: i32,
        error_msg: &str,
    ) -> Result<(), sqlx::Error> {
        if attempts >= max_attempts {
            sqlx::query(
                r#"
                UPDATE outbox_jobs
                SET status = 'DEAD_LETTER', locked_at = NULL, last_error = $2
                WHERE id = $1
                "#,
            )
            .bind(job_id)
            .bind(error_msg)
            .execute(&self.pool)
            .await?;
        } else {
            let base_secs = 2_i64.saturating_pow(attempts.min(8) as u32);
            let jitter_secs = rand::thread_rng().gen_range(0..=3_i64);
            let run_after: DateTime<Utc> = Utc::now() + Duration::seconds(base_secs + jitter_secs);
            sqlx::query(
                r#"
                UPDATE outbox_jobs
                SET status = 'PENDING', locked_at = NULL, last_error = $2, run_after = $3
                WHERE id = $1
                "#,
            )
            .bind(job_id)
            .bind(error_msg)
            .bind(run_after)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    /// Run once on server wake/startup to reclaim jobs interrupted during deploy or sleep.
    pub async fn recover_stale_jobs(&self) -> Result<u64, sqlx::Error> {
        let res = sqlx::query(
            r#"
            UPDATE outbox_jobs
            SET status = 'PENDING', locked_at = NULL
            WHERE status = 'RUNNING' AND locked_at < NOW() - INTERVAL '5 minutes'
            "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Event-driven worker loop: drains all ready jobs, then blocks on Notify with ZERO polling.
    pub async fn run_idle_aware_loop<F, Fut>(
        self,
        shutdown: CancellationToken,
        max_concurrent: usize,
        handler: F,
    ) where
        F: Fn(JobPayload) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let semaphore = Arc::new(Semaphore::new(max_concurrent.max(1)));
        let handler = Arc::new(handler);

        // Drain any recovered jobs once on startup before going to sleep
        if let Ok(recovered) = self.recover_stale_jobs().await {
            if recovered > 0 {
                tracing::info!(recovered, "Recovered stale outbox jobs on startup");
                self.notify_worker();
            }
        }

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    tracing::info!("Outbox worker received shutdown signal");
                    break;
                }
                _ = self.notify.notified() => {
                    loop {
                        if shutdown.is_cancelled() {
                            break;
                        }
                        let permit = match semaphore.clone().acquire_owned().await {
                            Ok(p) => p,
                            Err(_) => break,
                        };
                        match self.claim_next_job().await {
                            Ok(Some(job)) => {
                                let queue = self.clone();
                                let handler_clone = handler.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    match serde_json::from_value::<JobPayload>(job.payload) {
                                        Ok(payload) => match handler_clone(payload).await {
                                            Ok(()) => {
                                                let _ = queue.mark_completed(job.id).await;
                                            }
                                            Err(err) => {
                                                tracing::warn!(job_id = %job.id, error = %err, "Outbox job failed");
                                                let _ = queue
                                                    .mark_failed_or_dlq(
                                                        job.id,
                                                        job.attempts,
                                                        job.max_attempts,
                                                        &err.to_string(),
                                                    )
                                                    .await;
                                            }
                                        },
                                        Err(e) => {
                                            let _ = queue
                                                .mark_failed_or_dlq(
                                                    job.id,
                                                    job.max_attempts,
                                                    job.max_attempts,
                                                    &format!("Invalid payload: {e}"),
                                                )
                                                .await;
                                        }
                                    }
                                });
                            }
                            Ok(None) => {
                                drop(permit);
                                break; // Queue empty -> return to zero-poll sleep
                            }
                            Err(e) => {
                                drop(permit);
                                tracing::warn!(error = %e, "Failed to claim outbox job");
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
}
