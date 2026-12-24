//! Remote storage backends for tiered storage support.
//!
//! Provides a trait-based abstraction over cloud storage providers (S3, GCS, Azure, etc.)
//! and a registry to create clients from protobuf RemoteConf messages.

pub mod client_cache;
pub mod endpoint_guard;
pub mod s3;
pub mod s3_tier;

pub use client_cache::get_remote_storage_client;
pub use endpoint_guard::{
    GuardedPeerResolver, check_peer_redirect, guarded_http_client, guarded_tcp_connect,
    validate_remote_endpoint, validate_replica_target,
};

use crate::pb::remote_pb::{RemoteConf, RemoteStorageLocation};

/// Error type for remote storage operations.
#[derive(Debug, thiserror::Error)]
pub enum RemoteStorageError {
    #[error("remote storage type {0} not found")]
    TypeNotFound(String),
    #[error("remote object not found: {0}")]
    ObjectNotFound(String),
    #[error("remote object changed: {0}")]
    ObjectChanged(String),
    #[error("remote storage error: {0}")]
    Other(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Metadata about a remote file entry.
#[derive(Debug, Clone)]
pub struct RemoteEntry {
    pub size: i64,
    pub last_modified_at: i64, // Unix seconds
    pub e_tag: String,
    pub storage_name: String,
}

/// Trait for remote storage clients. Matches Go's RemoteStorageClient interface.
#[async_trait::async_trait]
pub trait RemoteStorageClient: Send + Sync {
    /// Read (part of) a file from remote storage.
    async fn read_file(
        &self,
        loc: &RemoteStorageLocation,
        offset: i64,
        size: i64,
    ) -> Result<Vec<u8>, RemoteStorageError>;

    /// Write a file to remote storage.
    async fn write_file(
        &self,
        loc: &RemoteStorageLocation,
        data: &[u8],
    ) -> Result<RemoteEntry, RemoteStorageError>;

    /// Get metadata for a file in remote storage.
    async fn stat_file(
        &self,
        loc: &RemoteStorageLocation,
    ) -> Result<RemoteEntry, RemoteStorageError>;

    /// Delete a file from remote storage.
    async fn delete_file(&self, loc: &RemoteStorageLocation) -> Result<(), RemoteStorageError>;

    /// List all buckets.
    async fn list_buckets(&self) -> Result<Vec<String>, RemoteStorageError>;

    /// The RemoteConf used to create this client.
    fn remote_conf(&self) -> &RemoteConf;
}

/// Create a new remote storage client from a RemoteConf. Unless
/// `allow_untrusted` is set, a client with a configured endpoint refuses to
/// connect to a blocked address. Mirrors Go's `BuildGuardedRemoteStorageClient`.
pub fn make_remote_storage_client(
    conf: &RemoteConf,
    allow_untrusted: bool,
) -> Result<Box<dyn RemoteStorageClient>, RemoteStorageError> {
    match conf.r#type.as_str() {
        // All S3-compatible backends use the same client with different credentials
        "s3" | "wasabi" | "backblaze" | "aliyun" | "tencent" | "baidu" | "filebase" | "storj"
        | "contabo" => {
            let (access_key, secret_key, endpoint, region) = extract_s3_credentials(conf);
            let http_client =
                (!allow_untrusted && !endpoint.is_empty()).then(|| guarded_http_client(&endpoint));
            Ok(Box::new(s3::S3RemoteStorageClient::new(
                conf.clone(),
                &access_key,
                &secret_key,
                &region,
                &endpoint,
                conf.s3_force_path_style,
                http_client,
            )))
        }
        other => Err(RemoteStorageError::TypeNotFound(other.to_string())),
    }
}

/// Endpoint URL that the volume server would dial directly for `conf`, or
/// `None` for non-S3-compatible backends. Every type handled here routes
/// through [`s3::S3RemoteStorageClient`] with a caller-supplied endpoint, so
/// the SSRF guard must validate each one. Keep this match in sync with
/// [`make_remote_storage_client`].
pub fn s3_compatible_endpoint(conf: &RemoteConf) -> Option<&str> {
    match conf.r#type.as_str() {
        "s3" => Some(&conf.s3_endpoint),
        "wasabi" => Some(&conf.wasabi_endpoint),
        "backblaze" => Some(&conf.backblaze_endpoint),
        "aliyun" => Some(&conf.aliyun_endpoint),
        "tencent" => Some(&conf.tencent_endpoint),
        "baidu" => Some(&conf.baidu_endpoint),
        "filebase" => Some(&conf.filebase_endpoint),
        "storj" => Some(&conf.storj_endpoint),
        "contabo" => Some(&conf.contabo_endpoint),
        _ => None,
    }
}

/// Extract S3-compatible credentials from a RemoteConf based on its type.
fn extract_s3_credentials(conf: &RemoteConf) -> (String, String, String, String) {
    match conf.r#type.as_str() {
        "s3" => (
            conf.s3_access_key.clone(),
            conf.s3_secret_key.clone(),
            conf.s3_endpoint.clone(),
            if conf.s3_region.is_empty() {
                "us-east-1".to_string()
            } else {
                conf.s3_region.clone()
            },
        ),
        "wasabi" => (
            conf.wasabi_access_key.clone(),
            conf.wasabi_secret_key.clone(),
            conf.wasabi_endpoint.clone(),
            conf.wasabi_region.clone(),
        ),
        "backblaze" => (
            conf.backblaze_key_id.clone(),
            conf.backblaze_application_key.clone(),
            conf.backblaze_endpoint.clone(),
            conf.backblaze_region.clone(),
        ),
        "aliyun" => (
            conf.aliyun_access_key.clone(),
            conf.aliyun_secret_key.clone(),
            conf.aliyun_endpoint.clone(),
            conf.aliyun_region.clone(),
        ),
        "tencent" => (
            conf.tencent_secret_id.clone(),
            conf.tencent_secret_key.clone(),
            conf.tencent_endpoint.clone(),
            String::new(),
        ),
        "baidu" => (
            conf.baidu_access_key.clone(),
            conf.baidu_secret_key.clone(),
            conf.baidu_endpoint.clone(),
            conf.baidu_region.clone(),
        ),
        "filebase" => (
            conf.filebase_access_key.clone(),
            conf.filebase_secret_key.clone(),
            conf.filebase_endpoint.clone(),
            String::new(),
        ),
        "storj" => (
            conf.storj_access_key.clone(),
            conf.storj_secret_key.clone(),
            conf.storj_endpoint.clone(),
            String::new(),
        ),
        "contabo" => (
            conf.contabo_access_key.clone(),
            conf.contabo_secret_key.clone(),
            conf.contabo_endpoint.clone(),
            conf.contabo_region.clone(),
        ),
        _ => (
            conf.s3_access_key.clone(),
            conf.s3_secret_key.clone(),
            conf.s3_endpoint.clone(),
            conf.s3_region.clone(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_compatible_endpoint_covers_all_s3_backends() {
        let s3 = RemoteConf {
            r#type: "s3".to_string(),
            s3_endpoint: "http://s3.internal".to_string(),
            ..Default::default()
        };
        assert_eq!(s3_compatible_endpoint(&s3), Some("http://s3.internal"));

        // A non-"s3" S3-compatible type still surfaces its own endpoint, so the
        // SSRF guard cannot be bypassed by picking a different alias.
        let wasabi = RemoteConf {
            r#type: "wasabi".to_string(),
            wasabi_endpoint: "http://wasabi.internal".to_string(),
            ..Default::default()
        };
        assert_eq!(
            s3_compatible_endpoint(&wasabi),
            Some("http://wasabi.internal")
        );

        // Non-S3 backends do not dial a caller-supplied URL directly.
        let gcs = RemoteConf {
            r#type: "gcs".to_string(),
            ..Default::default()
        };
        assert_eq!(s3_compatible_endpoint(&gcs), None);
    }

    #[test]
    fn azure_endpoint_has_no_ssrf_path() {
        // The Go volume server guards the caller-supplied azure endpoint against
        // SSRF. This server has no azure backend, so there is nothing to dial:
        // azure is not S3-compatible (the endpoint guard does not apply) and
        // make_remote_storage_client rejects the type before building a client.
        let azure = RemoteConf {
            r#type: "azure".to_string(),
            azure_endpoint: "https://169.254.169.254/".to_string(),
            ..Default::default()
        };
        assert_eq!(s3_compatible_endpoint(&azure), None);
        assert!(make_remote_storage_client(&azure, false).is_err());
    }

    #[test]
    fn gcs_credentials_have_no_ssrf_path() {
        // The Go volume server accepts only static-key gcs credentials and puts
        // their token endpoint behind the SSRF guard, because the SDK dials
        // whatever url, file or executable the credentials name. This server has
        // no gcs backend, so make_remote_storage_client rejects the type before
        // any credentials are parsed. Anyone adding one must carry both guards
        // over with it.
        let gcs = RemoteConf {
            r#type: "gcs".to_string(),
            gcs_google_application_credentials: r#"{"type":"external_account","credential_source":{"url":"http://169.254.169.254/"}}"#.to_string(),
            ..Default::default()
        };
        assert_eq!(s3_compatible_endpoint(&gcs), None);
        assert!(make_remote_storage_client(&gcs, false).is_err());
    }
}
