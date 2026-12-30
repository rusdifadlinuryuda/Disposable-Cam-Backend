use argon2::{
    password_hash::{rand_core::OsRng, PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use chrono::{Duration, Utc};
use hmac::{Hmac, Mac};
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;
use wedding_core::{AppError, AppResult};

type HmacSha256 = Hmac<Sha256>;

pub fn hash_password(password: &str) -> AppResult<String> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|_| AppError::internal("Gagal mengenkripsi kata sandi."))
}

pub fn verify_password(password: &str, phc_hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(phc_hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn random_hex(num_bytes: usize) -> String {
    let mut bytes = vec![0u8; num_bytes];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

pub fn hmac_sha256_hex(secret: &str, payload: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any size");
    mac.update(payload);
    hex::encode(mac.finalize().into_bytes())
}

pub fn constant_time_eq(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostClaims {
    pub sub: Uuid,
    pub email: String,
    pub name: String,
    pub sid: Uuid,
    pub exp: usize,
    pub iat: usize,
}

pub fn sign_host_jwt(
    host_id: Uuid,
    email: &str,
    name: &str,
    session_id: Uuid,
    secret: &str,
    ttl_days: i64,
) -> AppResult<String> {
    let now = Utc::now();
    let exp = now + Duration::days(ttl_days);
    let claims = HostClaims {
        sub: host_id,
        email: email.to_string(),
        name: name.to_string(),
        sid: session_id,
        exp: exp.timestamp() as usize,
        iat: now.timestamp() as usize,
    };
    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .map_err(|_| AppError::internal("Gagal menandatangani token host."))
}

pub fn verify_host_jwt(token: &str, secret: &str) -> Option<HostClaims> {
    let validation = Validation::new(Algorithm::HS256);
    decode::<HostClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .ok()
    .map(|d| d.claims)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuestClaims {
    pub guest_id: Uuid,
    pub event_id: Uuid,
    pub display_name: String,
    pub exp: usize,
    pub iat: usize,
}

pub fn sign_guest_jwt(
    guest_id: Uuid,
    event_id: Uuid,
    display_name: &str,
    secret: &str,
) -> AppResult<String> {
    let now = Utc::now();
    let exp = now + Duration::days(30);
    let claims = GuestClaims {
        guest_id,
        event_id,
        display_name: display_name.to_string(),
        exp: exp.timestamp() as usize,
        iat: now.timestamp() as usize,
    };
    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .map_err(|_| AppError::internal("Gagal menandatangani token tamu."))
}

pub fn verify_guest_jwt(token: &str, secret: &str) -> Option<GuestClaims> {
    let validation = Validation::new(Algorithm::HS256);
    decode::<GuestClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .ok()
    .map(|d| d.claims)
}

/// Validates image header magic bytes directly from object storage bytes (never trusts Content-Type).
pub fn detect_image_mime_from_magic_bytes(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return Some("image/jpeg");
    }
    if bytes.len() >= 8 && bytes[0..8] == [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A] {
        return Some("image/png");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn argon2_round_trip() {
        let hash = hash_password("vowroll2026").unwrap();
        assert!(verify_password("vowroll2026", &hash));
        assert!(!verify_password("wrong-password", &hash));
    }

    #[test]
    fn guest_jwt_round_trip() {
        let gid = Uuid::now_v7();
        let eid = Uuid::now_v7();
        let secret = "test-secret-key-at-least-32-chars-long!!";
        let token = sign_guest_jwt(gid, eid, "Salsa", secret).unwrap();
        let decoded = verify_guest_jwt(&token, secret).unwrap();
        assert_eq!(decoded.guest_id, gid);
        assert_eq!(decoded.event_id, eid);
        assert_eq!(decoded.display_name, "Salsa");
        assert!(verify_guest_jwt(&token, "different-secret-key-at-least-32-chars").is_none());
    }

    #[test]
    fn magic_bytes_validation() {
        assert_eq!(
            detect_image_mime_from_magic_bytes(b"RIFF\x12\x34\x56\x78WEBP"),
            Some("image/webp")
        );
        assert_eq!(
            detect_image_mime_from_magic_bytes(&[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10]),
            Some("image/jpeg")
        );
        assert_eq!(
            detect_image_mime_from_magic_bytes(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]),
            Some("image/png")
        );
        assert_eq!(detect_image_mime_from_magic_bytes(b"<html>fake</html>"), None);
    }
}
