use anyhow::{Context, Result};
use std::env;

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub env: String,
    pub host: String,
    pub port: u16,
    pub frontend_origin: String,
    pub tokio_worker_threads: usize,
    pub moka_max_capacity_bytes: u64,
    pub media_max_concurrent_jobs: usize,
    pub database: DatabaseConfig,
    pub storage: StorageConfig,
    pub security: SecurityConfig,
    pub resend: Option<ResendConfig>,
}

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub url: String,
    pub direct_url: String,
    pub max_connections: u32,
    pub min_connections: u32,
    pub idle_timeout_secs: u64,
}

#[derive(Debug, Clone)]
pub struct StorageConfig {
    pub endpoint_url: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    pub presign_put_ttl_secs: u64,
    pub presign_get_ttl_secs: u64,
}

#[derive(Debug, Clone)]
pub struct SecurityConfig {
    pub jwt_host_secret: String,
    pub jwt_guest_secret: String,
    pub cron_webhook_hmac_secret: String,
}

#[derive(Debug, Clone)]
pub struct ResendConfig {
    pub api_key: String,
    pub email_from: String,
}

impl AppConfig {
    pub fn from_env() -> Result<Self> {
        let _ = dotenvy::dotenv();

        let app_env = env_or("APP_ENV", "development");
        let host = env_or("APP_HOST", "127.0.0.1");
        let port: u16 = env::var("PORT")
            .or_else(|_| env::var("APP_PORT"))
            .unwrap_or_else(|_| "8787".to_string())
            .parse()
            .context("PORT / APP_PORT must be a valid u16")?;

        let frontend_origin = env_or("FRONTEND_ORIGIN", "http://localhost:3100");
        let tokio_worker_threads = env_parse("TOKIO_WORKER_THREADS", 2usize);
        let moka_max_capacity_bytes = env_parse("MOKA_MAX_CAPACITY_BYTES", 33_554_432u64);
        let media_max_concurrent_jobs = env_parse("MEDIA_MAX_CONCURRENT_JOBS", 2usize);

        let database_url =
            env_required("DATABASE_URL").context("Missing DATABASE_URL for Neon PostgreSQL")?;
        let direct_url = env::var("DATABASE_URL_UNPOOLED")
            .or_else(|_| env::var("DATABASE_DIRECT_URL"))
            .unwrap_or_else(|_| database_url.clone());

        let db_max_connections = env_parse("DB_MAX_CONNECTIONS", 10u32);
        let db_min_connections = env_parse("DB_MIN_CONNECTIONS", 0u32);
        let db_idle_timeout_secs = env_parse("DB_IDLE_TIMEOUT_SECS", 60u64);

        let endpoint_url = env_required("AWS_ENDPOINT_URL_S3")
            .context("Missing AWS_ENDPOINT_URL_S3 for Neon Object Storage")?;
        let region = env_or("AWS_REGION", "ap-southeast-1");
        let access_key_id =
            env_required("AWS_ACCESS_KEY_ID").context("Missing AWS_ACCESS_KEY_ID")?;
        let secret_access_key =
            env_required("AWS_SECRET_ACCESS_KEY").context("Missing AWS_SECRET_ACCESS_KEY")?;
        let bucket = env::var("S3_BUCKET")
            .or_else(|_| env::var("S3_PRIVATE_BUCKET"))
            .unwrap_or_else(|_| "uploads".to_string());
        let presign_put_ttl_secs = env_parse("S3_PRESIGN_PUT_TTL_SECS", 300u64);
        let presign_get_ttl_secs = env_parse("S3_PRESIGN_GET_TTL_SECS", 1200u64);

        let jwt_host_secret = env_or(
            "JWT_HOST_SECRET",
            "dev-host-jwt-secret-change-me-in-production-64-chars-minimum-0001",
        );
        let jwt_guest_secret = env_or(
            "JWT_GUEST_SECRET",
            "dev-guest-jwt-secret-change-me-in-production-64-chars-minimum-002",
        );
        let cron_webhook_hmac_secret = env_or(
            "CRON_WEBHOOK_HMAC_SECRET",
            "dev-cron-hmac-secret-change-me-in-production-64-chars-minimum-003",
        );

        let resend = env::var("RESEND_API_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty())
            .map(|api_key| ResendConfig {
                api_key,
                email_from: env_or("EMAIL_FROM", "VOWROLL <memories@vowroll.app>"),
            });

        Ok(Self {
            env: app_env,
            host,
            port,
            frontend_origin,
            tokio_worker_threads,
            moka_max_capacity_bytes,
            media_max_concurrent_jobs,
            database: DatabaseConfig {
                url: database_url,
                direct_url,
                max_connections: db_max_connections,
                min_connections: db_min_connections,
                idle_timeout_secs: db_idle_timeout_secs,
            },
            storage: StorageConfig {
                endpoint_url,
                region,
                access_key_id,
                secret_access_key,
                bucket,
                presign_put_ttl_secs,
                presign_get_ttl_secs,
            },
            security: SecurityConfig {
                jwt_host_secret,
                jwt_guest_secret,
                cron_webhook_hmac_secret,
            },
            resend,
        })
    }

    pub fn is_prod(&self) -> bool {
        self.env.eq_ignore_ascii_case("production")
    }
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().trim_matches('"').to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_required(key: &str) -> Result<String> {
    let val = env::var(key)
        .with_context(|| format!("Environment variable {key} is required"))?
        .trim()
        .trim_matches('"')
        .to_string();
    if val.is_empty() {
        anyhow::bail!("Environment variable {key} cannot be empty");
    }
    Ok(val)
}

fn env_parse<T: std::str::FromStr>(key: &str, default: T) -> T {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().trim_matches('"').parse::<T>().ok())
        .unwrap_or(default)
}
