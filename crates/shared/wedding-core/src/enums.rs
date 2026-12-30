use serde::{Deserialize, Serialize};
use sqlx::Type;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_event_status", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventStatus {
    Draft,
    Active,
    Developing,
    Revealed,
    Archived,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_visibility_mode", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VisibilityMode {
    DelayedReveal,
    LiveAlbum,
    HostOnlyPrivate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_moderation_mode", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ModerationMode {
    AutoApprove,
    ManualApprove,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_film_preset")]
pub enum FilmPreset {
    #[sqlx(rename = "KODAK_PORTRA_400")]
    #[serde(rename = "KODAK_PORTRA_400")]
    KodakPortra400,
    #[sqlx(rename = "FUJI_SUPERIA_400")]
    #[serde(rename = "FUJI_SUPERIA_400")]
    FujiSuperia400,
    #[sqlx(rename = "ILFORD_HP5_BW")]
    #[serde(rename = "ILFORD_HP5_BW")]
    IlfordHp5Bw,
    #[sqlx(rename = "CINESTILL_800T")]
    #[serde(rename = "CINESTILL_800T")]
    Cinestill800t,
    #[sqlx(rename = "DISPO_WARM_98")]
    #[serde(rename = "DISPO_WARM_98")]
    DispoWarm98,
    #[sqlx(rename = "NATURAL_RAW")]
    #[serde(rename = "NATURAL_RAW")]
    NaturalRaw,
}

impl FilmPreset {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::KodakPortra400 => "KODAK_PORTRA_400",
            Self::FujiSuperia400 => "FUJI_SUPERIA_400",
            Self::IlfordHp5Bw => "ILFORD_HP5_BW",
            Self::Cinestill800t => "CINESTILL_800T",
            Self::DispoWarm98 => "DISPO_WARM_98",
            Self::NaturalRaw => "NATURAL_RAW",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_capture_status", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CaptureStatus {
    PendingUpload,
    Processing,
    Ready,
    Failed,
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_moderation_status", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ModerationStatus {
    PendingModeration,
    Approved,
    Rejected,
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_upload_intent_status", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UploadIntentStatus {
    Issued,
    Confirmed,
    Expired,
    Aborted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[sqlx(type_name = "vowroll_job_status", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobStatus {
    Pending,
    Running,
    Completed,
    DeadLetter,
}
