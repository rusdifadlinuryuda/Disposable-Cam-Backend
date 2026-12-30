use chrono::Utc;
use infra_neon_db::create_pool;
use infra_neon_storage::NeonStorageClient;
use wedding_config::AppConfig;
use wedding_core::{new_uuid_v7, EventThemeConfig};
use wedding_crypto::{detect_image_mime_from_magic_bytes, random_hex};

#[tokio::test]
async fn live_neon_s3_presign_put_head_range_delete_roundtrip() {
    let config = AppConfig::from_env().expect("Load backend/.env");
    let storage = NeonStorageClient::new(&config.storage).expect("Build Neon S3 client");
    let http = reqwest::Client::new();

    // Minimal valid WebP magic header payload (20 bytes)
    let mut payload = b"RIFF\x0c\x00\x00\x00WEBPVP8 \x00\x00\x00\x00".to_vec();
    let test_key = format!("events/_smoke-test/{}.webp", new_uuid_v7());

    // 1. Presign PUT (path-style SigV4, no x-amz-acl, WhenRequired checksum)
    let put_url = storage
        .presign_put(&test_key, "image/webp", payload.len() as i64, Some(120))
        .await
        .expect("Presign PUT URL");

    // 2. Real HTTP PUT matching browser behavior
    let put_res = http
        .put(&put_url)
        .header("Content-Type", "image/webp")
        .body(payload.clone())
        .send()
        .await
        .expect("Execute HTTP PUT to Neon S3");
    assert!(
        put_res.status().is_success(),
        "Neon S3 presigned PUT failed: HTTP {}",
        put_res.status()
    );

    // 3. HeadObject size verification
    let head = storage
        .head_object(&test_key)
        .await
        .expect("HeadObject call")
        .expect("Uploaded object must exist");
    assert_eq!(head.size, payload.len() as i64);

    // 4. Range GET magic bytes check
    let head_bytes = storage
        .read_head_bytes(&test_key, 12)
        .await
        .expect("Range GET call")
        .expect("Must return magic bytes");
    assert_eq!(
        detect_image_mime_from_magic_bytes(&head_bytes),
        Some("image/webp")
    );

    // 5. Presigned GET check
    let get_url = storage
        .presign_get(&test_key, Some(120), None)
        .await
        .expect("Presign GET URL");
    let get_res = http.get(&get_url).send().await.expect("GET presigned URL");
    assert!(get_res.status().is_success());
    let downloaded = get_res.bytes().await.unwrap();
    payload.truncate(downloaded.len());
    assert_eq!(&downloaded[..], &payload[..]);

    // 6. Cleanup
    storage
        .delete_objects(std::slice::from_ref(&test_key))
        .await
        .expect("Delete smoke-test object");
}

#[tokio::test]
async fn live_neon_atomic_shot_quota_prevents_over_shoot_race() {
    let config = AppConfig::from_env().expect("Load backend/.env");
    let pool = create_pool(&config.database).expect("Create Neon pool");

    let host_id = new_uuid_v7();
    let event_id = new_uuid_v7();
    let guest_id = new_uuid_v7();
    let nonce = random_hex(6);
    let email = format!("race-{nonce}@vowroll.test");
    let slug = format!("race-test-{nonce}");

    sqlx::query("INSERT INTO hosts (id, email, password_hash, display_name) VALUES ($1, $2, 'test', 'Race Host')")
        .bind(host_id)
        .bind(&email)
        .execute(&pool)
        .await
        .expect("Insert temp host");

    sqlx::query(
        r#"
        INSERT INTO wedding_events (
            id, host_id, slug, title, status, visibility_mode, moderation_mode,
            shot_limit_per_guest, max_total_photos, live_wall_token, theme_config, created_at
        ) VALUES (
            $1, $2, $3, 'Race Test', 'ACTIVE', 'DELAYED_REVEAL', 'AUTO_APPROVE',
            2, 100, 'tok', $4, $5
        )
        "#,
    )
    .bind(event_id)
    .bind(host_id)
    .bind(&slug)
    .bind(serde_json::to_value(EventThemeConfig::default()).unwrap())
    .bind(Utc::now())
    .execute(&pool)
    .await
    .expect("Insert temp event");

    sqlx::query(
        "INSERT INTO wedding_guests (id, event_id, display_name, device_hash) VALUES ($1, $2, 'Speedy', $3)",
    )
    .bind(guest_id)
    .bind(event_id)
    .bind(format!("hash-{nonce}"))
    .execute(&pool)
    .await
    .expect("Insert temp guest");

    // Fire 5 simultaneous atomic shot-quota increments against a limit of 2
    let mut handles = Vec::new();
    for _ in 0..5 {
        let p = pool.clone();
        handles.push(tokio::spawn(async move {
            sqlx::query_scalar::<_, i32>(
                r#"
                UPDATE wedding_guests
                SET shots_used = shots_used + 1
                WHERE id = $1 AND shots_used < (2 + bonus_shots)
                RETURNING shots_used
                "#,
            )
            .bind(guest_id)
            .fetch_optional(&p)
            .await
            .expect("Execute atomic update")
        }));
    }

    let mut wins = 0;
    for h in handles {
        if h.await.unwrap().is_some() {
            wins += 1;
        }
    }

    let final_used: i32 = sqlx::query_scalar("SELECT shots_used FROM wedding_guests WHERE id = $1")
        .bind(guest_id)
        .fetch_one(&pool)
        .await
        .unwrap();

    // Cleanup temp host (cascades to event & guest)
    let _ = sqlx::query("DELETE FROM hosts WHERE id = $1")
        .bind(host_id)
        .execute(&pool)
        .await;
    pool.close().await;

    assert_eq!(wins, 2, "Only 2 concurrent shots must succeed when limit=2");
    assert_eq!(final_used, 2, "shots_used must never exceed shot limit");
}
