use anyhow::Result;
use axum::{
    extract::Request,
    http::{header, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use governor::{
    clock::DefaultClock,
    state::{InMemoryState, NotKeyed},
    Quota, RateLimiter,
};
use infra_cache::MokaCacheStore;
use infra_neon_db::{check_readiness, create_pool};
use infra_neon_storage::NeonStorageClient;
use infra_notifier::EmailNotifier;
use infra_queue::OutboxQueue;
use std::{net::SocketAddr, num::NonZeroU32, sync::Arc};
use svc_camera::CameraState;
use svc_event::EventState;
use svc_export::ExportState;
use svc_gallery::GalleryState;
use svc_identity::IdentityState;
use svc_media_worker::{execute_job, WorkerContext};
use svc_notification::NotificationState;
use svc_photowall::{PhotoWallState, WallHub};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower_http::{
    cors::{AllowOrigin, CorsLayer},
    limit::RequestBodyLimitLayer,
    set_header::SetResponseHeaderLayer,
    trace::TraceLayer,
};
use wedding_config::AppConfig;
use wedding_core::{ok_json, AppError};
use wedding_telemetry::{init_tracing, shutdown_signal};

fn main() -> Result<()> {
    let config = AppConfig::from_env()?;
    init_tracing(config.is_prod());

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.tokio_worker_threads.max(1))
        .enable_all()
        .build()?;

    runtime.block_on(async move { run(config).await })
}

async fn run(config: AppConfig) -> Result<()> {
    let pool = create_pool(&config.database)?;
    let storage = NeonStorageClient::new(&config.storage)?;
    let cache = MokaCacheStore::new(config.moka_max_capacity_bytes);
    let queue = OutboxQueue::new(pool.clone());
    let wall_hub = WallHub::new();
    let notifier = EmailNotifier::new(config.resend.clone());

    let shutdown_token = CancellationToken::new();

    // Spawn embedded zero-idle-poll background worker
    let worker_ctx = WorkerContext {
        pool: pool.clone(),
        storage: storage.clone(),
        notifier,
        wall_hub: wall_hub.clone(),
        frontend_origin: config.frontend_origin.clone(),
    };
    let worker_queue = queue.clone();
    let worker_shutdown = shutdown_token.clone();
    let max_jobs = config.media_max_concurrent_jobs;
    let worker_handle = tokio::spawn(async move {
        worker_queue
            .run_idle_aware_loop(worker_shutdown, max_jobs, move |payload| {
                let ctx = worker_ctx.clone();
                async move { execute_job(ctx, payload).await }
            })
            .await;
    });

    // Global GCRA rate limiter (in-memory, zero Redis cost)
    let limiter = Arc::new(RateLimiter::<NotKeyed, InMemoryState, DefaultClock>::direct(
        Quota::per_second(NonZeroU32::new(60).unwrap()).allow_burst(NonZeroU32::new(120).unwrap()),
    ));

    let env_name = config.env.clone();
    let ready_pool = pool.clone();
    let ready_storage = storage.clone();

    let identity_state = IdentityState {
        pool: pool.clone(),
        security: config.security.clone(),
        cache: cache.clone(),
        is_prod: config.is_prod(),
    };
    let event_state = EventState {
        pool: pool.clone(),
        cache: cache.clone(),
        queue: queue.clone(),
        security: config.security.clone(),
        frontend_origin: config.frontend_origin.clone(),
    };
    let camera_state = CameraState {
        pool: pool.clone(),
        storage: storage.clone(),
        cache: cache.clone(),
        queue: queue.clone(),
        wall_hub: wall_hub.clone(),
        security: config.security.clone(),
    };
    let gallery_state = GalleryState {
        pool: pool.clone(),
        storage: storage.clone(),
        cache: cache.clone(),
        queue: queue.clone(),
        wall_hub: wall_hub.clone(),
        security: config.security.clone(),
    };
    let photowall_state = PhotoWallState {
        pool: pool.clone(),
        storage: storage.clone(),
        cache: cache.clone(),
        hub: wall_hub.clone(),
    };
    let export_state = ExportState {
        pool: pool.clone(),
        storage: storage.clone(),
        security: config.security.clone(),
    };
    let notification_state = NotificationState {
        pool: pool.clone(),
        cache: cache.clone(),
        queue: queue.clone(),
        security: config.security.clone(),
    };

    let frontend_origin = config.frontend_origin.clone();
    let is_prod = config.is_prod();
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(move |origin: &HeaderValue, _| {
            let Ok(o) = origin.to_str() else {
                return false;
            };
            if o == frontend_origin {
                return true;
            }
            if !is_prod
                && (o.starts_with("http://localhost:")
                    || o.starts_with("http://127.0.0.1:")
                    || o.starts_with("http://192.168.")
                    || o.starts_with("http://10.")
                    || o.ends_with(".trycloudflare.com")
                    || o.ends_with(".ngrok-free.app"))
            {
                return true;
            }
            false
        }))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PATCH,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            header::IF_NONE_MATCH,
            header::HeaderName::from_static("idempotency-key"),
        ])
        .expose_headers([header::ETAG, header::CONTENT_DISPOSITION])
        .allow_credentials(true);

    let env_for_health = env_name.clone();
    let env_for_live = env_name.clone();

    let app = Router::new()
        // Liveness probes NEVER wake Neon Postgres (preserves scale-to-zero!)
        .route(
            "/health",
            get(move || {
                let env_s = env_for_health.clone();
                async move {
                    ok_json(serde_json::json!({
                        "service": "vowroll-rust-api",
                        "runtime": "rust-axum",
                        "env": env_s,
                        "status": "healthy"
                    }))
                }
            }),
        )
        .route(
            "/health/live",
            get(move || {
                let env_s = env_for_live.clone();
                async move {
                    ok_json(serde_json::json!({
                        "service": "vowroll-rust-api",
                        "env": env_s,
                        "status": "alive"
                    }))
                }
            }),
        )
        // Readiness probe explicitly verifies Neon Postgres + Neon Object Storage
        .route(
            "/health/ready",
            get(move || {
                let p = ready_pool.clone();
                let s = ready_storage.clone();
                async move {
                    let (db_ok, s3_ok) = tokio::join!(check_readiness(&p), s.check_bucket_access());
                    let status = if db_ok && s3_ok {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    };
                    (
                        status,
                        Json(serde_json::json!({
                            "ok": db_ok && s3_ok,
                            "database": if db_ok { "connected" } else { "unreachable" },
                            "objectStorage": if s3_ok { "connected" } else { "unreachable" },
                            "bucket": s.bucket(),
                        })),
                    )
                }
            }),
        )
        .merge(svc_identity::router(identity_state))
        .merge(svc_photowall::router(photowall_state))
        .merge(svc_gallery::router(gallery_state))
        .merge(svc_camera::router(camera_state))
        .merge(svc_export::router(export_state))
        .merge(svc_event::router(event_state))
        .merge(svc_notification::router(notification_state))
        .fallback(|| async { AppError::not_found("Endpoint tidak ditemukan.") })
        .layer(middleware::from_fn(move |req: Request, next: Next| {
            let lim = limiter.clone();
            async move {
                if req.uri().path().starts_with("/health") {
                    return next.run(req).await;
                }
                if lim.check().is_err() {
                    return AppError::too_many_requests(
                        "Terlalu banyak permintaan. Mohon tunggu sebentar.",
                    )
                    .into_response();
                }
                next.run(req).await
            }
        }))
        .layer(cors)
        .layer(RequestBodyLimitLayer::new(2 * 1024 * 1024))
        .layer(SetResponseHeaderLayer::overriding(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ))
        .layer(SetResponseHeaderLayer::overriding(
            header::REFERRER_POLICY,
            HeaderValue::from_static("strict-origin-when-cross-origin"),
        ))
        .layer(TraceLayer::new_for_http());

    let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(
        address = %addr,
        bucket = %storage.bucket(),
        "VOWROLL Rust API Gateway listening (Neon Postgres + Neon S3)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            shutdown_token.cancel();
        })
        .await?;

    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), worker_handle).await;
    pool.close().await;
    tracing::info!("Graceful shutdown complete");
    Ok(())
}

#[allow(dead_code)]
fn _assert_response_type(_: Response) {}
