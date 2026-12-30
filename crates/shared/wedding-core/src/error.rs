use axum::{
    response::{IntoResponse, Response},
    Json,
};
use http::StatusCode;
use serde::Serialize;
use serde_json::Value;

use crate::response::ApiMeta;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct AppError {
    pub code: &'static str,
    pub message: String,
    pub status: StatusCode,
    pub details: Option<Value>,
}

impl AppError {
    pub fn new(code: &'static str, message: impl Into<String>, status: StatusCode) -> Self {
        Self {
            code,
            message: message.into(),
            status,
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn validation(message: impl Into<String>) -> Self {
        Self::new("VALIDATION_ERROR", message, StatusCode::BAD_REQUEST)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new("UNAUTHORIZED", message, StatusCode::UNAUTHORIZED)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new("FORBIDDEN", message, StatusCode::FORBIDDEN)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new("EVENT_NOT_FOUND", message, StatusCode::NOT_FOUND)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new("CONFLICT", message, StatusCode::CONFLICT)
    }

    pub fn quota_exceeded(message: impl Into<String>) -> Self {
        Self::new("QUOTA_EXCEEDED", message, StatusCode::CONFLICT)
    }

    pub fn shot_limit_reached(message: impl Into<String>, details: Value) -> Self {
        Self::new("SHOT_LIMIT_REACHED", message, StatusCode::FORBIDDEN).with_details(details)
    }

    pub fn delayed_reveal_locked(message: impl Into<String>, details: Value) -> Self {
        Self::new("DELAYED_REVEAL_LOCKED", message, StatusCode::LOCKED).with_details(details)
    }

    pub fn too_many_requests(message: impl Into<String>) -> Self {
        Self::new("RATE_LIMITED", message, StatusCode::TOO_MANY_REQUESTS)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new("INTERNAL_ERROR", message, StatusCode::INTERNAL_SERVER_ERROR)
    }
}

impl From<sqlx::Error> for AppError {
    fn from(err: sqlx::Error) -> Self {
        match err {
            sqlx::Error::RowNotFound => Self::not_found("Data tidak ditemukan."),
            sqlx::Error::Database(db_err) => {
                if db_err.code().as_deref() == Some("23505") {
                    Self::conflict("Data duplikat terdeteksi.")
                } else {
                    Self::internal(format!("Database error: {}", db_err.message()))
                }
            }
            other => Self::internal(format!("Database error: {other}")),
        }
    }
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    message: &'a str,
    status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: &'a Option<Value>,
}

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    ok: bool,
    error: ErrorBody<'a>,
    meta: ApiMeta,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status_code = self.status;
        let payload = ErrorEnvelope {
            ok: false,
            error: ErrorBody {
                code: self.code,
                message: &self.message,
                status: status_code.as_u16(),
                details: &self.details,
            },
            meta: ApiMeta::new(),
        };
        (status_code, Json(payload)).into_response()
    }
}

pub type AppResult<T> = Result<T, AppError>;
