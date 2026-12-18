//! Object storage abstraction for the music locker.
//!
//! Two backends share one surface:
//! - [`LocalBlobStore`]: files under `LOCKER_DATA_DIR` for development and tests.
//! - [`S3BlobStore`]: S3/MinIO over path-style (or virtual-host) SigV4 requests.

use std::path::{Path, PathBuf};
use std::pin::Pin;

use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::stream::{self, Stream};
use hmac::{Hmac, Mac};
use reqwest::header::CONTENT_LENGTH;
use reqwest::{Client, Method, StatusCode};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use url::Url;
use uuid::Uuid;

use crate::config::{LockerConfig, LockerS3Config, LockerStorageBackend};

const CHUNK_SIZE: usize = 64 * 1024;
const MAX_KEY_LEN: usize = 1024;
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("invalid object key: {0}")]
    InvalidKey(String),
    #[error("object not found")]
    NotFound,
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("http error: {0}")]
    Http(String),
    #[error("unexpected storage response: {0}")]
    Unexpected(String),
}

pub type BlobStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, StorageError>> + Send>>;

/// Object keys are relative, slash-separated and restricted to URL-safe
/// characters so a key can never escape a local data directory.
pub fn validate_object_key(key: &str) -> Result<(), StorageError> {
    if key.is_empty() || key.len() > MAX_KEY_LEN {
        return Err(StorageError::InvalidKey(
            "key must be 1 to 1024 bytes".to_string(),
        ));
    }
    if key.starts_with('/') || key.ends_with('/') {
        return Err(StorageError::InvalidKey(
            "key must not start or end with '/'".to_string(),
        ));
    }
    for segment in key.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(StorageError::InvalidKey(format!(
                "invalid path segment in '{key}'"
            )));
        }
        if !segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(StorageError::InvalidKey(format!(
                "key contains unsupported characters: '{key}'"
            )));
        }
    }
    Ok(())
}

pub fn object_key_for_hash(hash: &str) -> String {
    format!("blobs/{}/{hash}", &hash[..2.min(hash.len())])
}

#[derive(Clone)]
pub enum BlobStore {
    Local(LocalBlobStore),
    S3(S3BlobStore),
}

impl BlobStore {
    /// Builds the configured backend, creating local directories at startup.
    pub fn from_config(cfg: &LockerConfig) -> Result<Self> {
        match cfg.backend {
            LockerStorageBackend::Local => {
                std::fs::create_dir_all(&cfg.data_dir)
                    .with_context(|| format!("failed to create {:?}", cfg.data_dir))?;
                std::fs::create_dir_all(&cfg.tmp_dir)
                    .with_context(|| format!("failed to create {:?}", cfg.tmp_dir))?;
                Ok(Self::Local(LocalBlobStore::new(cfg.data_dir.clone())))
            }
            LockerStorageBackend::S3 => {
                let s3 = cfg
                    .s3
                    .clone()
                    .context("S3 storage selected without S3 configuration")?;
                Ok(Self::S3(S3BlobStore::new(&s3)?))
            }
        }
    }

    pub async fn put_file(
        &self,
        key: &str,
        path: &Path,
        payload_sha256: &str,
    ) -> Result<(), StorageError> {
        match self {
            Self::Local(store) => store.put_file(key, path).await,
            Self::S3(store) => store.put_file(key, path, payload_sha256).await,
        }
    }

    pub async fn get_stream(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<BlobStream, StorageError> {
        match self {
            Self::Local(store) => store.get_stream(key, offset, length).await,
            Self::S3(store) => store.get_stream(key, offset, length).await,
        }
    }

    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        match self {
            Self::Local(store) => store.delete(key).await,
            Self::S3(store) => store.delete(key).await,
        }
    }

    pub async fn head(&self, key: &str) -> Result<Option<u64>, StorageError> {
        match self {
            Self::Local(store) => store.head(key).await,
            Self::S3(store) => store.head(key).await,
        }
    }
}

#[derive(Clone)]
pub struct LocalBlobStore {
    root: PathBuf,
}

impl LocalBlobStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    fn resolve(&self, key: &str) -> Result<PathBuf, StorageError> {
        validate_object_key(key)?;
        Ok(self.root.join(key))
    }

    pub async fn put_file(&self, key: &str, source: &Path) -> Result<(), StorageError> {
        let dest = self.resolve(key)?;
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let tmp = dest.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let copy = async {
            let mut input = tokio::fs::File::open(source).await?;
            let mut output = tokio::fs::File::create(&tmp).await?;
            tokio::io::copy(&mut input, &mut output).await?;
            output.flush().await?;
            Ok::<(), std::io::Error>(())
        }
        .await;
        if let Err(error) = copy {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(error.into());
        }
        if let Err(error) = tokio::fs::rename(&tmp, &dest).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(error.into());
        }
        Ok(())
    }

    pub async fn get_stream(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<BlobStream, StorageError> {
        let path = self.resolve(key)?;
        if length == 0 {
            return Ok(Box::pin(stream::empty()));
        }
        let mut file = tokio::fs::File::open(&path).await.map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                StorageError::NotFound
            } else {
                StorageError::Io(error)
            }
        })?;
        let size = file.metadata().await?.len();
        if offset > size {
            return Err(StorageError::Unexpected(format!(
                "offset {offset} is past object size {size}"
            )));
        }
        file.seek(std::io::SeekFrom::Start(offset)).await?;
        let stream = stream::unfold((file, length), |(mut file, remaining)| async move {
            if remaining == 0 {
                return None;
            }
            let to_read = remaining.min(CHUNK_SIZE as u64) as usize;
            let mut buf = vec![0u8; to_read];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((Ok(buf), (file, remaining - n as u64)))
                }
                Err(error) => Some((Err(StorageError::Io(error)), (file, 0))),
            }
        });
        Ok(Box::pin(stream))
    }

    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        let path = self.resolve(key)?;
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn head(&self, key: &str) -> Result<Option<u64>, StorageError> {
        let path = self.resolve(key)?;
        match tokio::fs::metadata(&path).await {
            Ok(meta) => Ok(Some(meta.len())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

#[derive(Clone)]
pub struct S3BlobStore {
    client: Client,
    endpoint: Url,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    path_style: bool,
}

impl S3BlobStore {
    pub fn new(cfg: &LockerS3Config) -> Result<Self> {
        let endpoint = Url::parse(&cfg.endpoint)
            .with_context(|| format!("invalid S3 endpoint '{}'", cfg.endpoint))?;
        if endpoint.host_str().is_none() {
            anyhow::bail!("S3 endpoint must include a host");
        }
        let client = Client::builder()
            .build()
            .context("failed to build S3 HTTP client")?;
        Ok(Self {
            client,
            endpoint,
            bucket: cfg.bucket.clone(),
            region: cfg.region.clone(),
            access_key: cfg.access_key.clone(),
            secret_key: cfg.secret_key.clone(),
            path_style: cfg.path_style,
        })
    }

    fn request_target(&self, key: &str) -> Result<(Url, String, String), StorageError> {
        validate_object_key(key)?;
        let host = self
            .endpoint
            .host_str()
            .ok_or_else(|| StorageError::InvalidKey("S3 endpoint has no host".to_string()))?;
        let host_header = match self.endpoint.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        let scheme = self.endpoint.scheme();
        let (authority, canonical_uri) = if self.path_style {
            (host_header.clone(), format!("/{}/{}", self.bucket, key))
        } else {
            (
                format!("{}.{}", self.bucket, host_header),
                format!("/{key}"),
            )
        };
        let url = Url::parse(&format!("{scheme}://{authority}{canonical_uri}"))
            .map_err(|e| StorageError::InvalidKey(e.to_string()))?;
        Ok((url, authority, canonical_uri))
    }

    fn signed_request(
        &self,
        method: Method,
        key: &str,
        payload_sha256: &str,
        extra_headers: &[(&str, String)],
    ) -> Result<reqwest::RequestBuilder, StorageError> {
        let (url, host, canonical_uri) = self.request_target(key)?;
        let amz_date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let mut headers = vec![
            ("host".to_string(), host),
            (
                "x-amz-content-sha256".to_string(),
                payload_sha256.to_string(),
            ),
            ("x-amz-date".to_string(), amz_date.clone()),
        ];
        headers.extend(
            extra_headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone())),
        );
        let auth = authorization_header_for(
            method.as_str(),
            &canonical_uri,
            headers,
            payload_sha256,
            &amz_date,
            &self.region,
            &self.access_key,
            &self.secret_key,
        );
        let mut builder = self
            .client
            .request(method, url)
            .header("x-amz-date", amz_date)
            .header("x-amz-content-sha256", payload_sha256)
            .header("authorization", auth);
        for (name, value) in extra_headers {
            builder = builder.header(*name, value);
        }
        Ok(builder)
    }

    pub async fn put_file(
        &self,
        key: &str,
        path: &Path,
        payload_sha256: &str,
    ) -> Result<(), StorageError> {
        let metadata = tokio::fs::metadata(path).await?;
        let size = metadata.len();
        let file = tokio::fs::File::open(path).await?;
        let body_stream = stream::unfold(file, |mut file| async move {
            let mut buf = vec![0u8; CHUNK_SIZE];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((Ok::<_, std::io::Error>(buf), file))
                }
                Err(error) => Some((Err(error), file)),
            }
        });
        let request = self
            .signed_request(Method::PUT, key, payload_sha256, &[])?
            .header(CONTENT_LENGTH, size)
            .body(reqwest::Body::wrap_stream(body_stream));
        let response = request
            .send()
            .await
            .map_err(|e| StorageError::Http(e.to_string()))?;
        if response.status().is_success() {
            Ok(())
        } else {
            let status = response.status();
            let detail = response.text().await.unwrap_or_default();
            Err(StorageError::Unexpected(format!(
                "S3 PUT failed with {status}: {detail}"
            )))
        }
    }

    pub async fn get_stream(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<BlobStream, StorageError> {
        if length == 0 {
            return Ok(Box::pin(stream::empty()));
        }
        let end = offset + length - 1;
        let range = format!("bytes={offset}-{end}");
        let request = self.signed_request(Method::GET, key, EMPTY_SHA256, &[("range", range)])?;
        let response = request
            .send()
            .await
            .map_err(|e| StorageError::Http(e.to_string()))?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Err(StorageError::NotFound);
        }
        if status != StatusCode::PARTIAL_CONTENT && !(status == StatusCode::OK && offset == 0) {
            return Err(StorageError::Unexpected(format!(
                "S3 GET failed with {status}"
            )));
        }
        let stream = stream::unfold((response, length), |(mut response, left)| async move {
            if left == 0 {
                return None;
            }
            match response.chunk().await {
                Ok(Some(bytes)) => {
                    let take = bytes.len().min(left as usize);
                    let mut data = bytes.to_vec();
                    data.truncate(take);
                    Some((Ok(data), (response, left - take as u64)))
                }
                Ok(None) => None,
                Err(error) => Some((Err(StorageError::Http(error.to_string())), (response, 0))),
            }
        });
        Ok(Box::pin(stream))
    }

    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        let response = self
            .signed_request(Method::DELETE, key, EMPTY_SHA256, &[])?
            .send()
            .await
            .map_err(|e| StorageError::Http(e.to_string()))?;
        let status = response.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(StorageError::Unexpected(format!(
                "S3 DELETE failed with {status}"
            )))
        }
    }

    pub async fn head(&self, key: &str) -> Result<Option<u64>, StorageError> {
        let response = self
            .signed_request(Method::HEAD, key, EMPTY_SHA256, &[])?
            .send()
            .await
            .map_err(|e| StorageError::Http(e.to_string()))?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(StorageError::Unexpected(format!(
                "S3 HEAD failed with {status}"
            )));
        }
        let length = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        Ok(Some(length))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub(crate) fn canonical_request(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    headers: &[(String, String)],
    payload_sha256: &str,
) -> String {
    let mut sorted: Vec<(String, String)> = headers
        .iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let canonical_headers: String = sorted
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let signed_headers = sorted
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");
    format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256}"
    )
}

pub(crate) fn derive_signing_key(secret_key: &str, date: &str, region: &str) -> Vec<u8> {
    let initial = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(initial.as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    hmac_sha256(&k_service, b"aws4_request")
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn authorization_header_for(
    method: &str,
    canonical_uri: &str,
    headers: Vec<(String, String)>,
    payload_sha256: &str,
    amz_date: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
) -> String {
    let date = &amz_date[..8.min(amz_date.len())];
    let scope = format!("{date}/{region}/s3/aws4_request");
    let mut sorted: Vec<(String, String)> = headers
        .iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let signed_headers = sorted
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical = canonical_request(method, canonical_uri, "", &headers, payload_sha256);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let signing_key = derive_signing_key(secret_key, date, region);
    let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) fn authorization_header(
    method: &str,
    host: &str,
    canonical_uri: &str,
    payload_sha256: &str,
    amz_date: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
) -> String {
    let headers = vec![
        ("host".to_string(), host.to_string()),
        (
            "x-amz-content-sha256".to_string(),
            payload_sha256.to_string(),
        ),
        ("x-amz-date".to_string(), amz_date.to_string()),
    ];
    authorization_header_for(
        method,
        canonical_uri,
        headers,
        payload_sha256,
        amz_date,
        region,
        access_key,
        secret_key,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[test]
    fn object_key_validation_rejects_traversal_and_odd_characters() {
        assert!(validate_object_key("blobs/ab/deadbeef").is_ok());
        assert!(validate_object_key("").is_err());
        assert!(validate_object_key("/etc/passwd").is_err());
        assert!(validate_object_key("blobs/../secret").is_err());
        assert!(validate_object_key("blobs/./file").is_err());
        assert!(validate_object_key("blobs//file").is_err());
        assert!(validate_object_key("blobs\\file").is_err());
        assert!(validate_object_key("blobs/ab/").is_err());
        assert!(validate_object_key("blobs/ab/file name").is_err());
        assert!(validate_object_key(&"a".repeat(1025)).is_err());
    }

    #[test]
    fn object_key_for_hash_is_sharded_and_safe() {
        let hash = "ab".repeat(32);
        let key = object_key_for_hash(&hash);
        assert_eq!(key, format!("blobs/ab/{hash}"));
        assert!(validate_object_key(&key).is_ok());
    }

    #[test]
    fn sigv4_matches_the_aws_s3_get_object_example() {
        let auth = authorization_header_for(
            "GET",
            "/test.txt",
            vec![
                (
                    "host".to_string(),
                    "examplebucket.s3.amazonaws.com".to_string(),
                ),
                ("range".to_string(), "bytes=0-9".to_string()),
                ("x-amz-content-sha256".to_string(), EMPTY_SHA256.to_string()),
                ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
            ],
            EMPTY_SHA256,
            "20130524T000000Z",
            "us-east-1",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        let without_range = authorization_header(
            "GET",
            "examplebucket.s3.amazonaws.com",
            "/test.txt",
            EMPTY_SHA256,
            "20130524T000000Z",
            "us-east-1",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        assert_eq!(
            without_range,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=df548e2ce037944d03f3e68682813b093763996d597cf890ca3d9037fd231eb4"
        );
    }

    #[test]
    fn canonical_request_sorts_headers_and_uses_lowercase_names() {
        let headers = vec![
            ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
            ("Host".to_string(), "example.com".to_string()),
        ];
        let canonical = canonical_request("GET", "/a", "", &headers, EMPTY_SHA256);
        assert_eq!(
            canonical,
            format!(
                "GET\n/a\n\nhost:example.com\nx-amz-date:20130524T000000Z\n\nhost;x-amz-date\n{EMPTY_SHA256}"
            )
        );
    }

    #[tokio::test]
    async fn local_backend_put_range_read_and_delete() {
        let root = std::env::temp_dir().join(format!("kopuzer-locker-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let store = BlobStore::Local(LocalBlobStore::new(root.clone()));
        let source = root.join("source.flac");
        let data: Vec<u8> = (0..(CHUNK_SIZE * 2 + 123))
            .map(|i| (i % 251) as u8)
            .collect();
        tokio::fs::write(&source, &data).await.unwrap();
        let key = "blobs/aa/test";
        let hash = sha256_hex(&data);

        store.put_file(key, &source, &hash).await.unwrap();
        assert_eq!(store.head(key).await.unwrap(), Some(data.len() as u64));

        let mut stream = store
            .get_stream(key, 100, (CHUNK_SIZE + 50) as u64)
            .await
            .unwrap();
        let mut received = Vec::new();
        while let Some(chunk) = stream.next().await {
            received.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(received, &data[100..100 + CHUNK_SIZE + 50]);

        store.delete(key).await.unwrap();
        assert_eq!(store.head(key).await.unwrap(), None);
        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
