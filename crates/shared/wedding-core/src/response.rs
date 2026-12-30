use axum::Json;
use chrono::Utc;
use http::StatusCode;
use serde::Serialize;

use crate::ids::new_uuid_v7;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiMeta {
    pub request_id: String,
    pub timestamp: String,
}

impl ApiMeta {
    pub fn new() -> Self {
        Self {
            request_id: format!("req_{}", new_uuid_v7()),
            timestamp: Utc::now().to_rfc3339(),
        }
    }
}

impl Default for ApiMeta {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Serialize)]
pub struct ApiSuccess<T: Serialize> {
    pub ok: bool,
    pub data: T,
    pub meta: ApiMeta,
}

pub fn ok_json<T: Serialize>(data: T) -> Json<ApiSuccess<T>> {
    Json(ApiSuccess {
        ok: true,
        data,
        meta: ApiMeta::new(),
    })
}

pub fn ok_status<T: Serialize>(status: StatusCode, data: T) -> (StatusCode, Json<ApiSuccess<T>>) {
    (
        status,
        Json(ApiSuccess {
            ok: true,
            data,
            meta: ApiMeta::new(),
        }),
    )
}
