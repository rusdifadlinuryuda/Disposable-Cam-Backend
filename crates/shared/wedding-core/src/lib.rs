pub mod clock;
pub mod enums;
pub mod error;
pub mod ids;
pub mod response;
pub mod theme;

pub use clock::{Clock, SystemClock};
pub use enums::*;
pub use error::{AppError, AppResult};
pub use ids::{new_uuid_v7, parse_uuid};
pub use response::{ok_json, ok_status, ApiMeta, ApiSuccess};
pub use theme::EventThemeConfig;

pub mod upload_limits {
    pub const MAX_HD_BYTES: i64 = 2_621_440; // 2.5 MB
    pub const MAX_THUMB_BYTES: i64 = 163_840; // 160 KB
    pub const MAX_SINGLE_UPLOAD_BYTES: i64 = 10_485_760; // 10 MB
    pub const PRESIGN_TTL_SECONDS: u64 = 300;
    pub const GALLERY_SIGNED_GET_TTL_SECONDS: u64 = 1200;
    pub const EXPORT_SIGNED_GET_TTL_SECONDS: u64 = 1800;
    pub const MAX_IMAGE_DIMENSION: u32 = 6000;
}
