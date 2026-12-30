use moka::future::Cache;
use serde::{de::DeserializeOwned, Serialize};
use std::{sync::Arc, time::Duration};

/// Memory-weighted Moka cache strictly capped to fit within free-tier RAM budgets (default 32 MB).
#[derive(Clone)]
pub struct MokaCacheStore {
    events_cache: Cache<String, Arc<Vec<u8>>>,
    signed_url_cache: Cache<String, String>,
}

impl MokaCacheStore {
    pub fn new(max_capacity_bytes: u64) -> Self {
        let events_cap = (max_capacity_bytes * 3) / 4;
        let events_cache = Cache::builder()
            .max_capacity(events_cap.max(1024 * 1024))
            .weigher(|k: &String, v: &Arc<Vec<u8>>| (k.len() + v.len()) as u32)
            .time_to_live(Duration::from_secs(30))
            .build();

        let signed_url_cache = Cache::builder()
            .max_capacity(10_000)
            .time_to_live(Duration::from_secs(600)) // 10m cache for 20m signed URLs
            .build();

        Self {
            events_cache,
            signed_url_cache,
        }
    }

    pub async fn get_json<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        let raw = self.events_cache.get(key).await?;
        serde_json::from_slice(&raw).ok()
    }

    pub async fn set_json<T: Serialize>(&self, key: String, value: &T) {
        if let Ok(encoded) = serde_json::to_vec(value) {
            self.events_cache.insert(key, Arc::new(encoded)).await;
        }
    }

    pub async fn invalidate(&self, key: &str) {
        self.events_cache.invalidate(key).await;
    }

    pub async fn get_signed_url(&self, object_key: &str) -> Option<String> {
        self.signed_url_cache.get(object_key).await
    }

    pub async fn set_signed_url(&self, object_key: String, url: String) {
        self.signed_url_cache.insert(object_key, url).await;
    }
}
