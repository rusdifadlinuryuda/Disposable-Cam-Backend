use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use axum_extra::extract::cookie::{Cookie, SameSite};
use chrono::{DateTime, Duration, Utc};
use infra_cache::MokaCacheStore;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;
use wedding_config::SecurityConfig;
use wedding_core::{
    new_uuid_v7, ok_json, parse_uuid, AppError, AppResult, EventStatus, EventThemeConfig,
    FilmPreset, ModerationMode, VisibilityMode,
};
use wedding_crypto::{
    hash_password, random_hex, sha256_hex, sign_guest_jwt, sign_host_jwt, verify_guest_jwt,
    verify_host_jwt, verify_password, GuestClaims,
};

pub const HOST_COOKIE_NAME: &str = "vowroll_host_session";

#[derive(Clone)]
pub struct IdentityState {
    pub pool: PgPool,
    pub security: SecurityConfig,
    pub cache: MokaCacheStore,
    pub is_prod: bool,
}

#[derive(Debug, Clone)]
pub struct AuthHost {
    pub id: Uuid,
    pub email: String,
    pub name: String,
    pub session_id: Uuid,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct AuthGuest {
    pub guest_id: Uuid,
    pub event_id: Uuid,
    pub display_name: String,
}

fn parse_cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    for val in headers.get_all(header::COOKIE) {
        if let Ok(s) = val.to_str() {
            for part in s.split(';') {
                let trimmed = part.trim();
                if let Some((k, v)) = trimmed.split_once('=') {
                    if k.trim() == name {
                        return Some(v.trim().to_string());
                    }
                }
            }
        }
    }
    None
}

fn find_any_guest_cookie(headers: &HeaderMap, target_event_id: Option<Uuid>) -> Option<String> {
    if let Some(eid) = target_event_id {
        let specific = format!("vowroll_guest_{}", eid.simple());
        if let Some(v) = parse_cookie_value(headers, &specific) {
            return Some(v);
        }
        let legacy = format!("vowroll_guest_{eid}");
        if let Some(v) = parse_cookie_value(headers, &legacy) {
            return Some(v);
        }
    }
    for val in headers.get_all(header::COOKIE) {
        if let Ok(s) = val.to_str() {
            for part in s.split(';') {
                let trimmed = part.trim();
                if let Some((k, v)) = trimmed.split_once('=') {
                    if k.trim().starts_with("vowroll_guest_") {
                        return Some(v.trim().to_string());
                    }
                }
            }
        }
    }
    None
}

pub async fn try_extract_host(
    headers: &HeaderMap,
    pool: &PgPool,
    security: &SecurityConfig,
) -> Option<AuthHost> {
    // 1. Bearer JWT (for API/CLI clients)
    if let Some(auth_val) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(token) = auth_val.strip_prefix("Bearer ").map(str::trim) {
            if let Some(claims) = verify_host_jwt(token, &security.jwt_host_secret) {
                let expires_at =
                    DateTime::from_timestamp(claims.exp as i64, 0).unwrap_or_else(Utc::now);
                return Some(AuthHost {
                    id: claims.sub,
                    email: claims.email,
                    name: claims.name,
                    session_id: claims.sid,
                    expires_at,
                });
            }
        }
    }

    // 2. HttpOnly Session Cookie (for Next.js Host Studio)
    let raw_token = parse_cookie_value(headers, HOST_COOKIE_NAME)?;
    let token_hash = sha256_hex(&raw_token);

    #[derive(sqlx::FromRow)]
    struct SessionRow {
        session_id: Uuid,
        host_id: Uuid,
        email: String,
        display_name: String,
        expires_at: DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, SessionRow>(
        r#"
        SELECT s.id AS session_id, h.id AS host_id, h.email, h.display_name, s.expires_at
        FROM host_sessions s
        INNER JOIN hosts h ON h.id = s.host_id
        WHERE s.token_hash = $1 AND s.expires_at > NOW()
        "#,
    )
    .bind(token_hash)
    .fetch_optional(pool)
    .await
    .ok()??;

    Some(AuthHost {
        id: row.host_id,
        email: row.email,
        name: row.display_name,
        session_id: row.session_id,
        expires_at: row.expires_at,
    })
}

pub async fn require_host(
    headers: &HeaderMap,
    pool: &PgPool,
    security: &SecurityConfig,
) -> AppResult<AuthHost> {
    try_extract_host(headers, pool, security)
        .await
        .ok_or_else(|| AppError::unauthorized("Silakan masuk sebagai Host terlebih dahulu."))
}

pub fn try_extract_guest(
    headers: &HeaderMap,
    security: &SecurityConfig,
    target_event_id: Option<Uuid>,
) -> Option<AuthGuest> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|s| s.trim().to_string())
        .or_else(|| find_any_guest_cookie(headers, target_event_id))?;

    let claims: GuestClaims = verify_guest_jwt(&token, &security.jwt_guest_secret)?;
    if let Some(eid) = target_event_id {
        if claims.event_id != eid {
            return None;
        }
    }

    Some(AuthGuest {
        guest_id: claims.guest_id,
        event_id: claims.event_id,
        display_name: claims.display_name,
    })
}

pub fn require_guest(headers: &HeaderMap, security: &SecurityConfig) -> AppResult<AuthGuest> {
    try_extract_guest(headers, security, None)
        .ok_or_else(|| AppError::unauthorized("Sesi tamu belum aktif. Silakan isi nama Anda."))
}

fn build_host_cookie(token: String, is_prod: bool) -> Cookie<'static> {
    Cookie::build((HOST_COOKIE_NAME, token))
        .http_only(true)
        .path("/")
        .max_age(time::Duration::days(14))
        .same_site(if is_prod {
            SameSite::None
        } else {
            SameSite::Lax
        })
        .secure(is_prod)
        .build()
}

fn build_clear_host_cookie(is_prod: bool) -> Cookie<'static> {
    Cookie::build((HOST_COOKIE_NAME, ""))
        .http_only(true)
        .path("/")
        .max_age(time::Duration::seconds(0))
        .same_site(if is_prod {
            SameSite::None
        } else {
            SameSite::Lax
        })
        .secure(is_prod)
        .build()
}

async fn create_host_session_response(
    state: &IdentityState,
    host_id: Uuid,
    email: &str,
    name: &str,
    headers: &HeaderMap,
) -> AppResult<Response> {
    let raw_token = random_hex(32);
    let token_hash = sha256_hex(&raw_token);
    let session_id = new_uuid_v7();
    let expires_at = Utc::now() + Duration::days(14);
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.chars().take(300).collect::<String>());

    sqlx::query(
        r#"
        INSERT INTO host_sessions (id, host_id, token_hash, expires_at, user_agent)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(session_id)
    .bind(host_id)
    .bind(token_hash)
    .bind(expires_at)
    .bind(ua)
    .execute(&state.pool)
    .await?;

    let access_token = sign_host_jwt(
        host_id,
        email,
        name,
        session_id,
        &state.security.jwt_host_secret,
        14,
    )?;

    let cookie = build_host_cookie(raw_token, state.is_prod);
    let body = serde_json::json!({
        "token": access_token,
        "user": {
            "id": host_id.to_string(),
            "name": name,
            "email": email,
            "image": null
        },
        "session": {
            "id": session_id.to_string(),
            "expiresAt": expires_at.to_rfc3339()
        }
    });

    Ok((
        StatusCode::OK,
        [(header::SET_COOKIE, cookie.to_string())],
        Json(body),
    )
        .into_response())
}

// ---------- Host Auth Handlers (Better Auth compatible + /api/v1/auth/hosts/*) ----------

#[derive(Deserialize)]
struct SignInEmailReq {
    email: String,
    password: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SignUpEmailReq {
    name: Option<String>,
    display_name: Option<String>,
    email: String,
    password: String,
}

async fn get_session_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
) -> Response {
    match try_extract_host(&headers, &state.pool, &state.security).await {
        Some(host) => Json(serde_json::json!({
            "user": {
                "id": host.id.to_string(),
                "name": host.name,
                "email": host.email,
                "image": null
            },
            "session": {
                "id": host.session_id.to_string(),
                "expiresAt": host.expires_at.to_rfc3339()
            }
        }))
        .into_response(),
        None => Json(serde_json::Value::Null).into_response(),
    }
}

async fn sign_in_email_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
    Json(body): Json<SignInEmailReq>,
) -> AppResult<Response> {
    let email = body.email.trim().to_lowercase();
    if email.is_empty() || body.password.is_empty() {
        return Err(AppError::validation("Email dan kata sandi wajib diisi."));
    }

    #[derive(sqlx::FromRow)]
    struct HostRow {
        id: Uuid,
        email: String,
        display_name: String,
        password_hash: String,
    }

    let host = sqlx::query_as::<_, HostRow>(
        "SELECT id, email, display_name, password_hash FROM hosts WHERE email = $1",
    )
    .bind(&email)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::unauthorized("Email atau kata sandi salah."))?;

    if !verify_password(&body.password, &host.password_hash) {
        return Err(AppError::unauthorized("Email atau kata sandi salah."));
    }

    create_host_session_response(&state, host.id, &host.email, &host.display_name, &headers).await
}

async fn sign_up_email_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
    Json(body): Json<SignUpEmailReq>,
) -> AppResult<Response> {
    let email = body.email.trim().to_lowercase();
    let display_name = body
        .name
        .or(body.display_name)
        .unwrap_or_else(|| "Wedding Host".to_string())
        .trim()
        .to_string();

    if !email.contains('@') || body.password.len() < 8 {
        return Err(AppError::validation(
            "Email harus valid dan kata sandi minimal 8 karakter.",
        ));
    }

    let existing = sqlx::query_scalar::<_, Uuid>("SELECT id FROM hosts WHERE email = $1")
        .bind(&email)
        .fetch_optional(&state.pool)
        .await?;
    if existing.is_some() {
        return Err(AppError::conflict("Email sudah terdaftar."));
    }

    let host_id = new_uuid_v7();
    let password_hash = hash_password(&body.password)?;

    sqlx::query(
        r#"
        INSERT INTO hosts (id, email, password_hash, display_name)
        VALUES ($1, $2, $3, $4)
        "#,
    )
    .bind(host_id)
    .bind(&email)
    .bind(password_hash)
    .bind(&display_name)
    .execute(&state.pool)
    .await?;

    create_host_session_response(&state, host_id, &email, &display_name, &headers).await
}

async fn sign_out_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
) -> Response {
    if let Some(raw) = parse_cookie_value(&headers, HOST_COOKIE_NAME) {
        let token_hash = sha256_hex(&raw);
        let _ = sqlx::query("DELETE FROM host_sessions WHERE token_hash = $1")
            .bind(token_hash)
            .execute(&state.pool)
            .await;
    }

    let clear = build_clear_host_cookie(state.is_prod);
    (
        StatusCode::OK,
        [(header::SET_COOKIE, clear.to_string())],
        Json(serde_json::json!({ "success": true })),
    )
        .into_response()
}

async fn unconfigured_social_handler() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "message": "Google OAuth belum dikonfigurasi pada server Rust ini."
        })),
    )
        .into_response()
}

async fn magic_link_handler() -> Response {
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "status": true,
            "message": "Magic link dikirim jika layanan email aktif."
        })),
    )
        .into_response()
}

// ---------- Guest Session Handlers ----------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GuestJoinReq {
    slug: Option<String>,
    display_name: Option<String>,
    nickname: Option<String>,
    device_uuid: String,
    pin: Option<String>,
    notify_email: Option<String>,
}

#[derive(sqlx::FromRow)]
struct JoinEventRow {
    id: Uuid,
    slug: String,
    title: String,
    subtitle: Option<String>,
    status: EventStatus,
    visibility_mode: VisibilityMode,
    moderation_mode: ModerationMode,
    shot_limit_per_guest: i32,
    allow_gallery_upload: bool,
    allow_filter_switch: bool,
    default_film_preset: FilmPreset,
    access_pin_hash: Option<String>,
    reveal_at: Option<DateTime<Utc>>,
    theme_config: serde_json::Value,
}

#[derive(sqlx::FromRow)]
struct GuestRow {
    id: Uuid,
    display_name: String,
    shots_used: i32,
    bonus_shots: i32,
    is_blocked: bool,
}

async fn perform_guest_join(
    state: &IdentityState,
    headers: &HeaderMap,
    slug_raw: String,
    body: GuestJoinReq,
) -> AppResult<Response> {
    let slug = slug_raw.trim().to_lowercase();
    let display_name = body
        .display_name
        .or(body.nickname)
        .unwrap_or_default()
        .trim()
        .to_string();

    if display_name.is_empty() || display_name.chars().count() > 60 {
        return Err(AppError::validation(
            "Nama panggilan harus diisi (maks 60 karakter).",
        ));
    }
    if body.device_uuid.trim().len() < 8 {
        return Err(AppError::validation("Identitas perangkat tidak valid."));
    }

    let event = sqlx::query_as::<_, JoinEventRow>(
        r#"
        SELECT id, slug, title, subtitle, status, visibility_mode, moderation_mode,
               shot_limit_per_guest, allow_gallery_upload, allow_filter_switch,
               default_film_preset, access_pin_hash, reveal_at, theme_config
        FROM wedding_events
        WHERE slug = $1
        "#,
    )
    .bind(&slug)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    if matches!(event.status, EventStatus::Draft | EventStatus::Archived) {
        return Err(AppError::new(
            "EVENT_CLOSED",
            "Kamera untuk acara ini sedang tidak aktif.",
            StatusCode::FORBIDDEN,
        ));
    }

    if let Some(pin_hash) = &event.access_pin_hash {
        let pin_ok = body
            .pin
            .as_deref()
            .map(|p| verify_password(p, pin_hash))
            .unwrap_or(false);
        if !pin_ok {
            return Err(AppError::new(
                "INVALID_PIN",
                "PIN acara salah. Periksa kembali kartu QR meja Anda.",
                StatusCode::FORBIDDEN,
            ));
        }
    }

    let device_hash = sha256_hex(&format!("{}:{}", event.id, body.device_uuid.trim()));
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.chars().take(300).collect::<String>());

    let existing = sqlx::query_as::<_, GuestRow>(
        r#"
        SELECT id, display_name, shots_used, bonus_shots, is_blocked
        FROM wedding_guests
        WHERE event_id = $1 AND device_hash = $2
        "#,
    )
    .bind(event.id)
    .bind(&device_hash)
    .fetch_optional(&state.pool)
    .await?;

    let guest = match existing {
        None => {
            let gid = new_uuid_v7();
            let inserted = sqlx::query_as::<_, GuestRow>(
                r#"
                INSERT INTO wedding_guests (id, event_id, display_name, notify_email, device_hash, user_agent)
                VALUES ($1, $2, $3, $4, $5, $6)
                RETURNING id, display_name, shots_used, bonus_shots, is_blocked
                "#,
            )
            .bind(gid)
            .bind(event.id)
            .bind(&display_name)
            .bind(body.notify_email.map(|e| e.trim().to_lowercase()))
            .bind(&device_hash)
            .bind(ua)
            .fetch_one(&state.pool)
            .await?;

            sqlx::query(
                r#"
                UPDATE wedding_events
                SET total_guests_count = total_guests_count + 1, updated_at = NOW()
                WHERE id = $1
                "#,
            )
            .bind(event.id)
            .execute(&state.pool)
            .await?;

            state.cache.invalidate(&format!("event:slug:{}", event.slug)).await;
            inserted
        }
        Some(g) => {
            if g.is_blocked {
                return Err(AppError::forbidden(
                    "Akses perangkat ini telah dibatasi oleh Host.",
                ));
            }
            sqlx::query_as::<_, GuestRow>(
                r#"
                UPDATE wedding_guests
                SET display_name = $1, last_active_at = NOW()
                WHERE id = $2
                RETURNING id, display_name, shots_used, bonus_shots, is_blocked
                "#,
            )
            .bind(&display_name)
            .bind(g.id)
            .fetch_one(&state.pool)
            .await?
        }
    };

    let token = sign_guest_jwt(
        guest.id,
        event.id,
        &guest.display_name,
        &state.security.jwt_guest_secret,
    )?;

    let cookie_name = format!("vowroll_guest_{}", event.id.simple());
    let cookie = Cookie::build((cookie_name, token.clone()))
        .http_only(true)
        .path("/")
        .max_age(time::Duration::days(30))
        .same_site(if state.is_prod {
            SameSite::None
        } else {
            SameSite::Lax
        })
        .secure(state.is_prod)
        .build();

    let total_allowance = if event.shot_limit_per_guest == 0 {
        None
    } else {
        Some(event.shot_limit_per_guest + guest.bonus_shots)
    };
    let shots_remaining = total_allowance.map(|a| (a - guest.shots_used).max(0));
    let theme_config: EventThemeConfig =
        serde_json::from_value(event.theme_config).unwrap_or_default();

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct JoinGuestInfo {
        id: String,
        display_name: String,
        shots_used: i32,
        bonus_shots: i32,
        shots_remaining: Option<i32>,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct JoinEventInfo {
        id: String,
        slug: String,
        title: String,
        subtitle: Option<String>,
        status: EventStatus,
        visibility_mode: VisibilityMode,
        moderation_mode: ModerationMode,
        shot_limit_per_guest: i32,
        allow_gallery_upload: bool,
        allow_filter_switch: bool,
        default_film_preset: FilmPreset,
        reveal_at: Option<String>,
        theme_config: EventThemeConfig,
    }

    #[derive(Serialize)]
    struct JoinResp {
        token: String,
        guest: JoinGuestInfo,
        event: JoinEventInfo,
    }

    Ok((
        StatusCode::OK,
        [(header::SET_COOKIE, cookie.to_string())],
        ok_json(JoinResp {
            token,
            guest: JoinGuestInfo {
                id: guest.id.to_string(),
                display_name: guest.display_name,
                shots_used: guest.shots_used,
                bonus_shots: guest.bonus_shots,
                shots_remaining,
            },
            event: JoinEventInfo {
                id: event.id.to_string(),
                slug: event.slug,
                title: event.title,
                subtitle: event.subtitle,
                status: event.status,
                visibility_mode: event.visibility_mode,
                moderation_mode: event.moderation_mode,
                shot_limit_per_guest: event.shot_limit_per_guest,
                allow_gallery_upload: event.allow_gallery_upload,
                allow_filter_switch: event.allow_filter_switch,
                default_film_preset: event.default_film_preset,
                reveal_at: event.reveal_at.map(|d| d.to_rfc3339()),
                theme_config,
            },
        }),
    )
        .into_response())
}

async fn guest_join_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
    Json(body): Json<GuestJoinReq>,
) -> AppResult<Response> {
    let slug = body
        .slug
        .clone()
        .ok_or_else(|| AppError::validation("Slug acara wajib diisi."))?;
    perform_guest_join(&state, &headers, slug, body).await
}

async fn event_slug_join_handler(
    State(state): State<IdentityState>,
    Path(slug): Path<String>,
    headers: HeaderMap,
    Json(body): Json<GuestJoinReq>,
) -> AppResult<Response> {
    perform_guest_join(&state, &headers, slug, body).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GuestMeQuery {
    event_id: Option<String>,
}

async fn guest_me_impl(
    state: &IdentityState,
    headers: &HeaderMap,
    event_id_override: Option<Uuid>,
) -> AppResult<impl IntoResponse> {
    let guest_auth = try_extract_guest(headers, &state.security, event_id_override)
        .ok_or_else(|| AppError::unauthorized("Sesi tamu belum aktif."))?;

    let guest = sqlx::query_as::<_, GuestRow>(
        r#"
        SELECT id, display_name, shots_used, bonus_shots, is_blocked
        FROM wedding_guests WHERE id = $1
        "#,
    )
    .bind(guest_auth.guest_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Data tamu tidak ditemukan."))?;

    #[derive(sqlx::FromRow)]
    struct EventMini {
        status: EventStatus,
        visibility_mode: VisibilityMode,
        shot_limit_per_guest: i32,
        reveal_at: Option<DateTime<Utc>>,
    }

    let event = sqlx::query_as::<_, EventMini>(
        r#"
        SELECT status, visibility_mode, shot_limit_per_guest, reveal_at
        FROM wedding_events WHERE id = $1
        "#,
    )
    .bind(guest_auth.event_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::not_found("Acara tidak ditemukan."))?;

    let confirmed_keys: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT idempotency_key FROM upload_intents
        WHERE guest_id = $1 AND status = 'CONFIRMED'
        "#,
    )
    .bind(guest.id)
    .fetch_all(&state.pool)
    .await?;

    let total_allowance = if event.shot_limit_per_guest == 0 {
        None
    } else {
        Some(event.shot_limit_per_guest + guest.bonus_shots)
    };
    let shots_remaining = total_allowance.map(|a| (a - guest.shots_used).max(0));

    Ok(ok_json(serde_json::json!({
        "guest": {
            "id": guest.id.to_string(),
            "displayName": guest.display_name,
            "shotsUsed": guest.shots_used,
            "bonusShots": guest.bonus_shots,
            "shotsRemaining": shots_remaining,
        },
        "eventStatus": event.status,
        "visibilityMode": event.visibility_mode,
        "revealAt": event.reveal_at.map(|d| d.to_rfc3339()),
        "confirmedIdempotencyKeys": confirmed_keys,
    })))
}

async fn guest_me_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
    Query(query): Query<GuestMeQuery>,
) -> AppResult<impl IntoResponse> {
    let target = match query.event_id {
        Some(ref s) if !s.trim().is_empty() => Some(parse_uuid(s, "eventId")?),
        _ => None,
    };
    guest_me_impl(&state, &headers, target).await
}

async fn my_roll_handler(
    State(state): State<IdentityState>,
    Path(event_id_raw): Path<String>,
    headers: HeaderMap,
) -> AppResult<impl IntoResponse> {
    let eid = parse_uuid(&event_id_raw, "eventId")?;
    guest_me_impl(&state, &headers, Some(eid)).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeRevealReq {
    event_id: String,
    email: String,
}

async fn subscribe_reveal_handler(
    State(state): State<IdentityState>,
    headers: HeaderMap,
    Json(body): Json<SubscribeRevealReq>,
) -> AppResult<impl IntoResponse> {
    let event_id = parse_uuid(&body.event_id, "eventId")?;
    let email = body.email.trim().to_lowercase();
    if !email.contains('@') || email.len() > 200 {
        return Err(AppError::validation("Alamat email tidak valid."));
    }

    let exists = sqlx::query_scalar::<_, Uuid>("SELECT id FROM wedding_events WHERE id = $1")
        .bind(event_id)
        .fetch_optional(&state.pool)
        .await?;
    if exists.is_none() {
        return Err(AppError::not_found("Acara tidak ditemukan."));
    }

    let guest_id = try_extract_guest(&headers, &state.security, Some(event_id)).map(|g| g.guest_id);

    sqlx::query(
        r#"
        INSERT INTO reveal_subscribers (id, event_id, guest_id, email)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (event_id, email) DO NOTHING
        "#,
    )
    .bind(new_uuid_v7())
    .bind(event_id)
    .bind(guest_id)
    .bind(&email)
    .execute(&state.pool)
    .await?;

    Ok(ok_json(serde_json::json!({
        "subscribed": true,
        "email": email
    })))
}

pub fn router(state: IdentityState) -> Router {
    Router::new()
        // Better Auth compatible endpoints used by apps/web/src/lib/auth-client.ts
        .route("/api/auth/get-session", get(get_session_handler))
        .route("/api/auth/sign-in/email", post(sign_in_email_handler))
        .route("/api/auth/sign-up/email", post(sign_up_email_handler))
        .route("/api/auth/sign-out", post(sign_out_handler))
        .route("/api/auth/sign-in/magic-link", post(magic_link_handler))
        .route("/api/auth/sign-in/social", post(unconfigured_social_handler))
        // Rust Blueprint v1 auth aliases
        .route("/api/v1/auth/hosts/login", post(sign_in_email_handler))
        .route("/api/v1/auth/hosts/register", post(sign_up_email_handler))
        .route("/api/v1/auth/hosts/logout", post(sign_out_handler))
        // Guest endpoints
        .route("/api/v1/guest/join", post(guest_join_handler))
        .route("/api/v1/events/{slug}/join", post(event_slug_join_handler))
        .route("/api/v1/guest/me", get(guest_me_handler))
        .route("/api/v1/events/{event_id}/my-roll", get(my_roll_handler))
        .route(
            "/api/v1/guest/subscribe-reveal",
            post(subscribe_reveal_handler),
        )
        .with_state(state)
}
