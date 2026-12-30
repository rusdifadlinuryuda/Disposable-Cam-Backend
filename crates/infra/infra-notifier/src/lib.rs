use anyhow::Result;
use qrcode::{render::svg, QrCode};
use reqwest::Client;
use wedding_config::ResendConfig;

#[derive(Clone)]
pub struct EmailNotifier {
    client: Client,
    config: Option<ResendConfig>,
}

impl EmailNotifier {
    pub fn new(config: Option<ResendConfig>) -> Self {
        Self {
            client: Client::new(),
            config,
        }
    }

    pub async fn send_reveal_email(
        &self,
        to_email: &str,
        event_title: &str,
        gallery_url: &str,
    ) -> Result<()> {
        let Some(cfg) = &self.config else {
            tracing::info!(
                to = %to_email,
                event = %event_title,
                url = %gallery_url,
                "RESEND_API_KEY unset; logging reveal notification instead of sending email"
            );
            return Ok(());
        };

        let body = serde_json::json!({
            "from": cfg.email_from,
            "to": [to_email],
            "subject": format!("Rol film \"{event_title}\" sudah terbuka!"),
            "html": format!(
                "<h2>Foto acara {event_title} sudah selesai dicuci</h2><p>Buka seluruh kenangan candid dari para tamu sekarang:</p><p><a href=\"{gallery_url}\">{gallery_url}</a></p>"
            ),
        });

        let res = self
            .client
            .post("https://api.resend.com/emails")
            .bearer_auth(&cfg.api_key)
            .json(&body)
            .send()
            .await?;

        if !res.status().is_success() {
            let status = res.status();
            let text = res.text().await.unwrap_or_default();
            tracing::warn!(status = %status, body = %text, "Resend API rejected email");
        }
        Ok(())
    }
}

/// Renders a crisp printable SVG QR code for wedding table cards.
pub fn render_qr_svg(data: &str) -> Result<String> {
    let code = QrCode::new(data.as_bytes())?;
    let image = code
        .render::<svg::Color<'_>>()
        .min_dimensions(320, 320)
        .dark_color(svg::Color("#171614"))
        .light_color(svg::Color("#FFFFFF"))
        .build();
    Ok(image)
}
