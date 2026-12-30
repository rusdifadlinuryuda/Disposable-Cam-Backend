use anyhow::Result;
use chrono::{Duration, Utc};
use clap::{Parser, Subcommand};
use infra_media::generate_sample_film_jpeg;
use infra_neon_db::{create_pool, run_migrations};
use infra_neon_storage::NeonStorageClient;
use sqlx::PgPool;
use std::collections::HashSet;
use uuid::Uuid;
use wedding_config::AppConfig;
use wedding_core::{new_uuid_v7, EventThemeConfig};
use wedding_crypto::{hash_password, random_hex};
use wedding_telemetry::init_tracing;

const DEMO_HOST_EMAIL: &str = "host@vowroll.app";
const DEMO_HOST_PASS: &str = "vowroll2026";

#[derive(Parser)]
#[command(name = "vowroll-cli", about = "VOWROLL Rust backend ops & maintenance CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run embedded SQLx migrations against Neon direct URL
    Migrate,
    /// Idempotently seed demo host, events, and real sample film JPEGs into Neon S3
    SeedDemo,
    /// Compare Neon DB object keys vs Neon S3 bucket contents to detect orphan files
    ReconcileS3 {
        #[arg(long)]
        purge: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = AppConfig::from_env()?;
    init_tracing(false);

    let cli = Cli::parse();
    match cli.command {
        Commands::Migrate => {
            run_migrations(&config.database.direct_url).await?;
        }
        Commands::SeedDemo => {
            let pool = create_pool(&config.database)?;
            let storage = NeonStorageClient::new(&config.storage)?;
            seed_demo(&pool, &storage).await?;
            pool.close().await;
        }
        Commands::ReconcileS3 { purge } => {
            let pool = create_pool(&config.database)?;
            let storage = NeonStorageClient::new(&config.storage)?;
            reconcile_s3(&pool, &storage, purge).await?;
            pool.close().await;
        }
    }

    Ok(())
}

async fn seed_demo(pool: &PgPool, storage: &NeonStorageClient) -> Result<()> {
    // 1. Seed Demo Host
    let existing_host: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM hosts WHERE email = $1")
            .bind(DEMO_HOST_EMAIL)
            .fetch_optional(pool)
            .await?;

    let host_id = match existing_host {
        Some(id) => id,
        None => {
            let id = new_uuid_v7();
            let password_hash = hash_password(DEMO_HOST_PASS)?;
            sqlx::query(
                "INSERT INTO hosts (id, email, password_hash, display_name) VALUES ($1, $2, $3, $4)",
            )
            .bind(id)
            .bind(DEMO_HOST_EMAIL)
            .bind(password_hash)
            .bind("Raka & Nadya Studio")
            .execute(pool)
            .await?;
            tracing::info!("Seeded demo host: {DEMO_HOST_EMAIL}");
            id
        }
    };

    // 2. Seed LIVE_ALBUM Demo Event: /e/raka-nadya
    let live_exists: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM wedding_events WHERE slug = 'raka-nadya'")
            .fetch_optional(pool)
            .await?;

    if live_exists.is_none() {
        let live_id = new_uuid_v7();
        let theme = serde_json::to_value(EventThemeConfig {
            primary_color: "#C85A32".to_string(),
            accent_color: "#F4EBD9".to_string(),
            camera_skin: "CLASSIC_YELLOW".to_string(),
            show_date_stamp: true,
            date_stamp_format: "YY_MM_DD".to_string(),
            welcome_message:
                "Selamat datang di resepsi kami! Jepret momen candid terbaikmu — foto terpilih tampil langsung di layar pelaminan."
                    .to_string(),
        })?;

        sqlx::query(
            r#"
            INSERT INTO wedding_events (
                id, host_id, slug, title, subtitle, status, visibility_mode, moderation_mode,
                shot_limit_per_guest, max_total_photos, allow_gallery_upload, allow_filter_switch,
                default_film_preset, live_wall_token, timezone, total_guests_count,
                total_photos_count, total_bytes_used_kb, theme_config
            ) VALUES (
                $1, $2, 'raka-nadya', 'The Wedding of Raka & Nadya',
                '7 Desember 2026 • Glass House Bandung', 'ACTIVE', 'LIVE_ALBUM', 'AUTO_APPROVE',
                24, 5000, TRUE, TRUE, 'KODAK_PORTRA_400', 'demo-live-wall-raka-nadya-2026',
                'Asia/Jakarta', 3, 4, 128, $3
            )
            "#,
        )
        .bind(live_id)
        .bind(host_id)
        .bind(theme)
        .execute(pool)
        .await?;

        let guest_names = ["Salsa — Bridesmaid", "Dimas — Kampus ITB", "Tante Maya"];
        let mut guest_ids = Vec::new();
        for (i, name) in guest_names.iter().enumerate() {
            let gid = new_uuid_v7();
            guest_ids.push(gid);
            sqlx::query(
                r#"
                INSERT INTO wedding_guests (id, event_id, display_name, device_hash, shots_used)
                VALUES ($1, $2, $3, $4, $5)
                "#,
            )
            .bind(gid)
            .bind(live_id)
            .bind(*name)
            .bind(format!("demo-hash-{i}-{live_id}"))
            .bind(if i == 0 { 2 } else { 1 })
            .execute(pool)
            .await?;
        }

        let samples = [
            (
                0usize,
                "KODAK_PORTRA_400",
                "First toast di taman kaca",
                [232, 168, 118],
                [94, 52, 34],
                [255, 228, 174],
            ),
            (
                1usize,
                "CINESTILL_800T",
                "Lampu malam & dance floor",
                [36, 62, 92],
                [18, 22, 34],
                [255, 118, 72],
            ),
            (
                2usize,
                "FUJI_SUPERIA_400",
                "Keluarga besar sebelum masuk pelaminan",
                [98, 148, 126],
                [26, 48, 42],
                [234, 240, 210],
            ),
            (
                0usize,
                "ILFORD_HP5_BW",
                "Momen haru akad nikah",
                [195, 192, 184],
                [38, 36, 34],
                [244, 240, 232],
            ),
        ];

        for (i, (gidx, preset, caption, top, bottom, accent)) in samples.iter().enumerate() {
            let pid = new_uuid_v7();
            let nonce = random_hex(8);
            let key_hd = format!("events/{live_id}/hd/{pid}_{nonce}.jpg");
            let key_th = format!("events/{live_id}/th/{pid}_{nonce}.jpg");
            let hd_bytes = generate_sample_film_jpeg(640, 480, *top, *bottom, *accent)?;
            let th_bytes = generate_sample_film_jpeg(320, 240, *top, *bottom, *accent)?;
            let hd_len = hd_bytes.len() as i64;
            let th_len = th_bytes.len() as i64;

            storage.put_bytes(&key_hd, hd_bytes, "image/jpeg").await?;
            storage.put_bytes(&key_th, th_bytes, "image/jpeg").await?;

            sqlx::query(
                r#"
                INSERT INTO captures (
                    id, event_id, guest_id, object_key_hd, object_key_thumb,
                    size_hd_bytes, size_thumb_bytes, width, height, thumb_hash,
                    film_preset, source, caption, processing_status, moderation_status,
                    is_featured, reactions_count, captured_at
                ) VALUES (
                    $1, $2, $3, $4, $5,
                    $6, $7, 640, 480, 'IQgKAQA=',
                    $8::vowroll_film_preset, 'CAMERA', $9, 'READY', 'APPROVED',
                    $10, $11, $12
                )
                "#,
            )
            .bind(pid)
            .bind(live_id)
            .bind(guest_ids[*gidx])
            .bind(&key_hd)
            .bind(&key_th)
            .bind(hd_len)
            .bind(th_len)
            .bind(*preset)
            .bind(*caption)
            .bind(i == 0)
            .bind((4 - i) as i32)
            .bind(Utc::now() - Duration::minutes(((4 - i) * 18) as i64))
            .execute(pool)
            .await?;
        }
        tracing::info!("Seeded /e/raka-nadya with 4 real film JPEGs uploaded to Neon S3");
    }

    // 3. Seed DELAYED_REVEAL Demo Event: /e/dimas-clara
    let delayed_exists: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM wedding_events WHERE slug = 'dimas-clara'")
            .fetch_optional(pool)
            .await?;

    if delayed_exists.is_none() {
        let delayed_id = new_uuid_v7();
        let theme = serde_json::to_value(EventThemeConfig {
            primary_color: "#1B5E4B".to_string(),
            accent_color: "#F6F2EA".to_string(),
            camera_skin: "WEDDING_IVORY".to_string(),
            show_date_stamp: true,
            date_stamp_format: "DD_MM_YY".to_string(),
            welcome_message:
                "Setiap jepretan Anda terkunci di ruang gelap dan baru akan dicuci serentak besok pagi!"
                    .to_string(),
        })?;

        sqlx::query(
            r#"
            INSERT INTO wedding_events (
                id, host_id, slug, title, subtitle, status, visibility_mode, moderation_mode,
                shot_limit_per_guest, max_total_photos, allow_gallery_upload, allow_filter_switch,
                default_film_preset, live_wall_token, timezone, reveal_at,
                total_guests_count, total_photos_count, total_bytes_used_kb, theme_config
            ) VALUES (
                $1, $2, 'dimas-clara', 'Dimas & Clara Intimate Reception',
                '8 Desember 2026 • Uluwatu Cliffside', 'ACTIVE', 'DELAYED_REVEAL', 'AUTO_APPROVE',
                15, 3000, TRUE, TRUE, 'DISPO_WARM_98', 'demo-live-wall-dimas-clara-2026',
                'Asia/Jakarta', $3, 12, 48, 18400, $4
            )
            "#,
        )
        .bind(delayed_id)
        .bind(host_id)
        .bind(Utc::now() + Duration::hours(22))
        .bind(theme)
        .execute(pool)
        .await?;
        tracing::info!("Seeded /e/dimas-clara (DELAYED_REVEAL)");
    }

    tracing::info!("Demo seed complete! Host login: {DEMO_HOST_EMAIL} / {DEMO_HOST_PASS}");
    Ok(())
}

async fn reconcile_s3(pool: &PgPool, storage: &NeonStorageClient, purge: bool) -> Result<()> {
    let db_rows: Vec<(String, String)> =
        sqlx::query_as("SELECT object_key_hd, object_key_thumb FROM captures")
            .fetch_all(pool)
            .await?;
    let intent_rows: Vec<(String, String)> =
        sqlx::query_as("SELECT object_key_hd, object_key_thumb FROM upload_intents WHERE status = 'ISSUED'")
            .fetch_all(pool)
            .await?;

    let mut referenced = HashSet::new();
    for (hd, th) in db_rows.into_iter().chain(intent_rows) {
        referenced.insert(hd);
        referenced.insert(th);
    }

    let bucket_keys = storage.list_all_keys(Some("events/")).await?;
    let orphans: Vec<String> = bucket_keys
        .into_iter()
        .filter(|k| !referenced.contains(k))
        .collect();

    tracing::info!(
        referenced = referenced.len(),
        orphans = orphans.len(),
        "S3 reconciliation scan complete"
    );

    if purge && !orphans.is_empty() {
        storage.delete_objects(&orphans).await?;
        tracing::info!(deleted = orphans.len(), "Purged orphan S3 objects");
    }
    Ok(())
}
