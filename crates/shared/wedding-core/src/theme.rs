use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventThemeConfig {
    pub primary_color: String,
    pub accent_color: String,
    pub camera_skin: String,
    pub show_date_stamp: bool,
    pub date_stamp_format: String,
    pub welcome_message: String,
}

impl Default for EventThemeConfig {
    fn default() -> Self {
        Self {
            primary_color: "#C85A32".to_string(),
            accent_color: "#F4EBD9".to_string(),
            camera_skin: "CLASSIC_YELLOW".to_string(),
            show_date_stamp: true,
            date_stamp_format: "YY_MM_DD".to_string(),
            welcome_message:
                "Selamat datang! Jepret momen candid terbaikmu selama acara berlangsung."
                    .to_string(),
        }
    }
}
