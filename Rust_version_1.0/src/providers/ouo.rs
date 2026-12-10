use crate::core::http::HttpClients;
use std::time::Duration;

/// Shortens any URL using the official Ouo.io Developer Quick API:
/// `GET https://ouo.io/api/{API_KEY}?s={URL_ENCODED}`
pub async fn shorten_url(clients: &HttpClients, api_key: &str, target_url: &str) -> anyhow::Result<String> {
    shorten_url_with_base(clients, "https://ouo.io", api_key, target_url).await
}

pub async fn shorten_url_with_base(
    clients: &HttpClients,
    base_url: &str,
    api_key: &str,
    target_url: &str,
) -> anyhow::Result<String> {
    let key = api_key.trim();
    if key.is_empty() {
        anyhow::bail!("API Key Ouo.io belum dikonfigurasi");
    }
    if target_url.contains("ouo.io/") {
        return Ok(target_url.to_string());
    }

    let encoded_url: String = url::form_urlencoded::byte_serialize(target_url.as_bytes()).collect();
    let endpoint = format!(
        "{}/api/{}?s={}",
        base_url.trim_end_matches('/'),
        key,
        encoded_url
    );

    let mut last_err = None;
    for attempt in 1..=6 {
        match clients
            .stateless
            .get(&endpoint)
            .header("User-Agent", "JinwooUploader/2.0")
            .header("Connection", "close")
            .timeout(Duration::from_secs(4))
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let trimmed = body.trim().to_string();
                if status.is_success() && (trimmed.starts_with("https://") || trimmed.starts_with("http://")) {
                    if let Some(rest) = trimmed.strip_prefix("http://ouo.io/") {
                        return Ok(format!("https://ouo.io/{}", rest));
                    }
                    return Ok(trimmed);
                }
                last_err = Some(anyhow::anyhow!(
                    "Ouo.io menolak request (HTTP {}): {}",
                    status,
                    trimmed
                ));
            }
            Err(e) => {
                last_err = Some(anyhow::anyhow!("Gagal menghubungi Ouo.io: {:#}", e));
            }
        }
        if attempt < 6 {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Gagal generate link Ouo.io")))
}
