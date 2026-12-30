use anyhow::{Context, Result};
use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions},
    PgPool,
};
use std::{str::FromStr, time::Duration};
use url::Url;
use wedding_config::DatabaseConfig;

/// Parses a Neon PostgreSQL URL into PgConnectOptions.
/// Some sqlx 0.8 builds reject `channel_binding=require` in the query string,
/// so we strip only that parameter as fallback while strictly preserving `sslmode=require`.
pub fn parse_neon_connect_options(raw_url: &str) -> Result<PgConnectOptions> {
    if let Ok(opts) = PgConnectOptions::from_str(raw_url) {
        return Ok(opts);
    }

    let mut parsed = Url::parse(raw_url).context("Invalid PostgreSQL URL")?;
    let filtered: Vec<(String, String)> = parsed
        .query_pairs()
        .filter(|(k, _)| k != "channel_binding")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();

    {
        let mut pairs = parsed.query_pairs_mut();
        pairs.clear();
        for (k, v) in filtered {
            pairs.append_pair(&k, &v);
        }
    }

    PgConnectOptions::from_str(parsed.as_str())
        .context("Failed to parse sanitized Neon PostgreSQL connection options")
}

/// Creates a Neon-tuned PgPool that allows scale-to-zero (`min_connections = 0`).
pub fn create_pool(cfg: &DatabaseConfig) -> Result<PgPool> {
    let connect_opts = parse_neon_connect_options(&cfg.url)?;
    let pool = PgPoolOptions::new()
        .max_connections(cfg.max_connections)
        .min_connections(cfg.min_connections)
        .idle_timeout(Duration::from_secs(cfg.idle_timeout_secs))
        .acquire_timeout(Duration::from_secs(12))
        .test_before_acquire(true)
        .connect_lazy_with(connect_opts);

    Ok(pool)
}

/// Runs embedded SQLx migrations against the direct (unpooled) Neon URL.
pub async fn run_migrations(direct_url: &str) -> Result<()> {
    let connect_opts = parse_neon_connect_options(direct_url)?;
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(20))
        .connect_with(connect_opts)
        .await
        .context("Failed to connect to Neon direct URL for migrations")?;

    tracing::info!("Running SQLx migrations against Neon PostgreSQL...");
    sqlx::migrate!("../../../migrations")
        .run(&pool)
        .await
        .context("SQLx migration failed")?;

    pool.close().await;
    tracing::info!("Migrations completed successfully");
    Ok(())
}

/// Readiness probe check (NEVER call from /health/live to preserve scale-to-zero).
pub async fn check_readiness(pool: &PgPool) -> bool {
    sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(pool)
        .await
        .is_ok()
}
