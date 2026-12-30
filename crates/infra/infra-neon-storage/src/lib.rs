use anyhow::Result;
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    config::{
        BehaviorVersion, Region, RequestChecksumCalculation, ResponseChecksumValidation,
    },
    presigning::PresigningConfig,
    primitives::ByteStream,
    types::{Delete, ObjectIdentifier},
    Client,
};
use bytes::Bytes;
use std::time::Duration;
use wedding_config::StorageConfig;
use wedding_core::{AppError, AppResult};

#[derive(Debug, Clone)]
pub struct ObjectHead {
    pub size: i64,
    pub content_type: Option<String>,
}

#[derive(Clone)]
pub struct NeonStorageClient {
    client: Client,
    bucket: String,
    presign_put_ttl: Duration,
    presign_get_ttl: Duration,
}

impl NeonStorageClient {
    /// Builds an S3 client tuned specifically for Neon Object Storage:
    /// - `force_path_style(true)` (mandatory for Neon bucket URLs)
    /// - `RequestChecksumCalculation::WhenRequired` (avoids unsupported CRC32 headers on browser PUT)
    /// - Never sends `x-amz-acl` (Neon handles access control at the bucket level)
    pub fn new(cfg: &StorageConfig) -> Result<Self> {
        let credentials = Credentials::new(
            cfg.access_key_id.clone(),
            cfg.secret_access_key.clone(),
            None,
            None,
            "neon-storage-static",
        );

        let s3_config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(cfg.region.clone()))
            .endpoint_url(cfg.endpoint_url.trim_end_matches('/'))
            .credentials_provider(credentials)
            .force_path_style(true)
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
            .build();

        Ok(Self {
            client: Client::from_conf(s3_config),
            bucket: cfg.bucket.clone(),
            presign_put_ttl: Duration::from_secs(cfg.presign_put_ttl_secs),
            presign_get_ttl: Duration::from_secs(cfg.presign_get_ttl_secs),
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub async fn presign_put(
        &self,
        key: &str,
        content_type: &str,
        content_length: i64,
        ttl_override_secs: Option<u64>,
    ) -> AppResult<String> {
        let ttl = ttl_override_secs
            .map(Duration::from_secs)
            .unwrap_or(self.presign_put_ttl);
        let presign_cfg = PresigningConfig::expires_in(ttl)
            .map_err(|_| AppError::internal("Invalid presign PUT TTL"))?;

        let req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type)
            .content_length(content_length)
            .presigned(presign_cfg)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, key = %key, "Failed to generate presigned PUT URL");
                AppError::internal("Gagal menyiapkan tautan unggah penyimpanan.")
            })?;

        Ok(req.uri().to_string())
    }

    pub async fn presign_get(
        &self,
        key: &str,
        ttl_override_secs: Option<u64>,
        download_filename: Option<&str>,
    ) -> AppResult<String> {
        let ttl = ttl_override_secs
            .map(Duration::from_secs)
            .unwrap_or(self.presign_get_ttl);
        let presign_cfg = PresigningConfig::expires_in(ttl)
            .map_err(|_| AppError::internal("Invalid presign GET TTL"))?;

        let mut builder = self.client.get_object().bucket(&self.bucket).key(key);

        if let Some(filename) = download_filename {
            let safe = filename.replace('"', "");
            builder =
                builder.response_content_disposition(format!("attachment; filename=\"{safe}\""));
        }

        let req = builder.presigned(presign_cfg).await.map_err(|e| {
            tracing::error!(error = %e, key = %key, "Failed to generate presigned GET URL");
            AppError::internal("Gagal membuat tautan akses foto.")
        })?;

        Ok(req.uri().to_string())
    }

    pub async fn head_object(&self, key: &str) -> AppResult<Option<ObjectHead>> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(out) => Ok(Some(ObjectHead {
                size: out.content_length().unwrap_or(0),
                content_type: out.content_type().map(|s| s.to_string()),
            })),
            Err(sdk_err) => {
                if let Some(service_err) = sdk_err.as_service_error() {
                    if service_err.is_not_found() {
                        return Ok(None);
                    }
                }
                if let Some(resp) = sdk_err.raw_response() {
                    if resp.status().as_u16() == 404 {
                        return Ok(None);
                    }
                }
                tracing::warn!(error = %sdk_err, key = %key, "HeadObject failed");
                Ok(None)
            }
        }
    }

    /// Reads the first `num_bytes` bytes using an HTTP Range GET for magic-byte validation.
    pub async fn read_head_bytes(&self, key: &str, num_bytes: usize) -> AppResult<Option<Vec<u8>>> {
        if num_bytes == 0 {
            return Ok(Some(Vec::new()));
        }
        let range = format!("bytes=0-{}", num_bytes - 1);
        match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(range)
            .send()
            .await
        {
            Ok(out) => {
                let collected = out
                    .body
                    .collect()
                    .await
                    .map_err(|e| AppError::internal(format!("Failed to read object range: {e}")))?;
                Ok(Some(collected.into_bytes().to_vec()))
            }
            Err(e) => {
                tracing::warn!(error = %e, key = %key, "Range GET failed");
                Ok(None)
            }
        }
    }

    pub async fn put_bytes(&self, key: &str, bytes: Vec<u8>, content_type: &str) -> AppResult<()> {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type)
            .cache_control("private, max-age=31536000, immutable")
            .body(ByteStream::from(bytes))
            .send()
            .await
            .map_err(|e| {
                tracing::error!(error = %e, key = %key, "PutObject failed");
                AppError::internal("Gagal menyimpan berkas ke object storage.")
            })?;
        Ok(())
    }

    pub async fn get_bytes(&self, key: &str) -> AppResult<Bytes> {
        let out = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| {
                tracing::error!(error = %e, key = %key, "GetObject failed");
                AppError::not_found("Berkas media tidak ditemukan.")
            })?;
        let collected = out
            .body
            .collect()
            .await
            .map_err(|e| AppError::internal(format!("Gagal membaca stream media: {e}")))?;
        Ok(collected.into_bytes())
    }

    pub async fn get_byte_stream(&self, key: &str) -> AppResult<ByteStream> {
        let out = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| {
                tracing::error!(error = %e, key = %key, "GetObject stream failed");
                AppError::not_found("Berkas media tidak ditemukan.")
            })?;
        Ok(out.body)
    }

    pub async fn delete_objects(&self, keys: &[String]) -> AppResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        for chunk in keys.chunks(1000) {
            let objects: Vec<ObjectIdentifier> = chunk
                .iter()
                .filter_map(|k| ObjectIdentifier::builder().key(k).build().ok())
                .collect();
            if objects.is_empty() {
                continue;
            }
            let delete = Delete::builder()
                .set_objects(Some(objects))
                .quiet(true)
                .build()
                .map_err(|_| AppError::internal("Failed to build delete batch"))?;
            if let Err(e) = self
                .client
                .delete_objects()
                .bucket(&self.bucket)
                .delete(delete)
                .send()
                .await
            {
                tracing::warn!(error = %e, "Batch DeleteObjects encountered error");
            }
        }
        Ok(())
    }

    pub async fn list_all_keys(&self, prefix: Option<&str>) -> AppResult<Vec<String>> {
        let mut keys = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let mut req = self.client.list_objects_v2().bucket(&self.bucket);
            if let Some(p) = prefix {
                req = req.prefix(p);
            }
            if let Some(token) = continuation.take() {
                req = req.continuation_token(token);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| AppError::internal(format!("ListObjectsV2 failed: {e}")))?;
            for obj in resp.contents() {
                if let Some(k) = obj.key() {
                    keys.push(k.to_string());
                }
            }
            if resp.is_truncated() == Some(true) {
                continuation = resp.next_continuation_token().map(|s| s.to_string());
                if continuation.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        Ok(keys)
    }

    pub async fn check_bucket_access(&self) -> bool {
        self.client
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .is_ok()
    }
}
