use uuid::Uuid;

use crate::error::{AppError, AppResult};

pub fn new_uuid_v7() -> Uuid {
    Uuid::now_v7()
}

pub fn parse_uuid(input: &str, label: &str) -> AppResult<Uuid> {
    Uuid::parse_str(input.trim())
        .map_err(|_| AppError::validation(format!("Format UUID {label} tidak valid.")))
}
