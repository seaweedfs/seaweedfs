//! S3-compatible tiered storage backend for volume .dat file upload/download.
//!
//! Provides multipart upload and concurrent download with progress callbacks,
//! matching the Go SeaweedFS S3 backend behavior.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::{DisplayErrorContext, SdkError};
use aws_sdk_s3::operation::get_object::GetObjectError;
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::operation::upload_part::UploadPartOutput;
use aws_sdk_s3::operation::upload_part::builders::UploadPartFluentBuilder;
use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Semaphore, watch};

/// Concurrency limit for multipart upload/download (matches Go's s3manager).
const CONCURRENCY: usize = 5;

/// A tier endpoint that drops packets or accepts connections without answering
/// must not hold a read, or a volume server's startup, for minutes per request.
/// Matches Go's s3ConnectTimeout and s3ReadTimeout. The SDK's stalled-stream
/// protection already fails a body that stops arriving.
const S3_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const S3_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// The SDK's read timeout runs from the start of the request, so on
/// upload_part it would also cap sending the part body. send_part bounds the
/// response wait instead, from when the body is written, like Go's
/// ResponseHeaderTimeout.
fn upload_part_config() -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::config::Builder::default().timeout_config(
        TimeoutConfig::builder()
            .connect_timeout(S3_CONNECT_TIMEOUT)
            .disable_read_timeout()
            .build(),
    )
}

/// A part goes to the connection in chunks this size, so its last chunk is
/// taken only once nearly all of the part has been written.
const UPLOAD_CHUNK_SIZE: usize = 64 * 1024;

/// The latest attempt to send a part, and whether its body has been sent.
type PartSent = Arc<watch::Sender<(u64, bool)>>;

struct PartBody {
    rest: Bytes,
    attempt: u64,
    sent: PartSent,
}

impl http_body::Body for PartBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        if self.rest.is_empty() {
            return Poll::Ready(None);
        }
        let n = self.rest.len().min(UPLOAD_CHUNK_SIZE);
        let chunk = self.rest.split_to(n);
        if self.rest.is_empty() {
            let attempt = self.attempt;
            self.sent.send_if_modified(|state| {
                let latest = state.0 == attempt;
                state.1 |= latest;
                latest
            });
        }
        Poll::Ready(Some(Ok(http_body::Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.rest.len() as u64)
    }
}

/// Sends one multipart part, giving up once `response_timeout` passes after
/// the whole part was handed to the connection without a response. A retry
/// rebuilds the body and restarts that clock. The body keeps its in-memory
/// contents, so signing and the checksum header are unchanged.
async fn send_part(
    request: UploadPartFluentBuilder,
    data: Bytes,
    response_timeout: Duration,
) -> Result<UploadPartOutput, String> {
    let sent: PartSent = Arc::new(watch::channel((0, false)).0);
    let body = {
        let sent = sent.clone();
        SdkBody::from(data.clone()).map_preserve_contents(move |_| {
            let mut attempt = 0;
            sent.send_modify(|state| {
                *state = (state.0 + 1, data.is_empty());
                attempt = state.0;
            });
            SdkBody::from_body_1_x(PartBody {
                rest: data.clone(),
                attempt,
                sent: sent.clone(),
            })
        })
    };
    tokio::select! {
        resp = request
            .body(ByteStream::new(body))
            .customize()
            .config_override(upload_part_config())
            .send() => resp.map_err(|e| DisplayErrorContext(&e).to_string()),
        () = wait_unanswered(sent, response_timeout) => Err(format!(
            "no response within {response_timeout:?} after sending the part"
        )),
    }
}

/// Completes once an attempt's body has been sent and `response_timeout`
/// passes before a later attempt starts.
async fn wait_unanswered(sent: PartSent, response_timeout: Duration) {
    let mut state = sent.subscribe();
    loop {
        let attempt = state
            .wait_for(|&(_, done)| done)
            .await
            .map_or(0, |state| state.0);
        if tokio::time::timeout(
            response_timeout,
            state.wait_for(|&(latest, _)| latest != attempt),
        )
        .await
        .is_err()
        {
            return;
        }
    }
}

/// A tier transfer failure. The variant is what callers match on; the
/// message is the operator-facing text.
#[derive(Debug, thiserror::Error)]
pub enum TierError {
    /// The remote object does not exist.
    #[error("{0}")]
    NotFound(String),
    /// An S3 request or a local file operation failed.
    #[error("{0}")]
    Io(String),
    /// The tier I/O runtime could not be built or dropped the task.
    #[error("{0}")]
    RuntimeUnavailable(String),
    /// The progress callback asked to stop.
    #[error("{0}")]
    Aborted(String),
}

/// Runs one transfer part once a permit is free. A part that gets its permit
/// after another part failed skips its work, as Go's s3manager stops handing
/// out chunks after the first error.
fn spawn_part<T, F>(
    semaphore: Arc<Semaphore>,
    failed: Arc<AtomicBool>,
    part: F,
) -> tokio::task::JoinHandle<Result<Option<T>, TierError>>
where
    T: Send + 'static,
    F: Future<Output = Result<T, TierError>> + Send + 'static,
{
    tokio::spawn(async move {
        let _permit = semaphore
            .acquire()
            .await
            .map_err(|e| TierError::Io(format!("semaphore error: {}", e)))?;
        if failed.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let result = part.await;
        if result.is_err() {
            failed.store(true, Ordering::Relaxed);
        }
        result.map(Some)
    })
}

/// Waits for every part before returning the first failure, so no part still
/// touches the file once the caller cleans up or a retry starts.
async fn join_parts<T>(
    handles: Vec<tokio::task::JoinHandle<Result<Option<T>, TierError>>>,
    failed: &AtomicBool,
    what: &str,
) -> Result<Vec<T>, TierError> {
    let mut parts = Vec::with_capacity(handles.len());
    let mut first_err = None;
    for handle in handles {
        match handle
            .await
            .unwrap_or_else(|e| Err(TierError::Io(format!("{} task panicked: {}", what, e))))
        {
            Ok(Some(part)) => parts.push(part),
            Ok(None) => {}
            Err(e) => {
                failed.store(true, Ordering::Relaxed);
                first_err.get_or_insert(e);
            }
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(parts),
    }
}

// Not-found rules as in remote_storage/s3.rs: HEAD by the raw 404 status,
// GET by the NoSuchKey code only.
/// Stays at 4 GiB, as S3 takes parts of 5 MiB to 5 GiB. It takes 10000 of them,
/// enough for the largest volume of 8 TiB. Mirrors uploadPartSize in Go.
fn upload_part_size(file_size: u64) -> u64 {
    let mut part_size: u64 = 64 << 20;
    while part_size * 1000 < file_size && part_size < 4 << 30 {
        part_size *= 4;
    }
    part_size
}

fn head_object_error(key: &str, e: SdkError<HeadObjectError, HttpResponse>) -> TierError {
    let message = format!("failed to head object {}: {}", key, DisplayErrorContext(&e));
    match e {
        SdkError::ServiceError(ref se) if se.raw().status().as_u16() == 404 => {
            TierError::NotFound(message)
        }
        _ => TierError::Io(message),
    }
}

fn get_object_error(
    key: &str,
    range: &str,
    e: SdkError<GetObjectError, HttpResponse>,
) -> TierError {
    let message = format!(
        "failed to get object {} range {}: {}",
        key,
        range,
        DisplayErrorContext(&e)
    );
    match e {
        SdkError::ServiceError(ref se) if se.err().is_no_such_key() => TierError::NotFound(message),
        _ => TierError::Io(message),
    }
}

/// Configuration for an S3 tier backend.
#[derive(Debug, Clone)]
pub struct S3TierConfig {
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    pub bucket: String,
    pub endpoint: String,
    pub storage_class: String,
    pub force_path_style: bool,
}

/// S3 tier backend for uploading/downloading volume .dat files.
pub struct S3TierBackend {
    client: Client,
    pub bucket: String,
    pub storage_class: String,
}

impl S3TierBackend {
    /// Create a new S3 tier backend from configuration.
    pub fn new(config: &S3TierConfig) -> Self {
        let region = if config.region.is_empty() {
            "us-east-1"
        } else {
            &config.region
        };

        let credentials = Credentials::new(
            &config.access_key,
            &config.secret_key,
            None,
            None,
            "seaweedfs-volume-tier",
        );

        let mut s3_config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(region.to_string()))
            .credentials_provider(credentials)
            .force_path_style(config.force_path_style)
            .timeout_config(
                TimeoutConfig::builder()
                    .connect_timeout(S3_CONNECT_TIMEOUT)
                    .read_timeout(S3_READ_TIMEOUT)
                    .build(),
            );

        if !config.endpoint.is_empty() {
            s3_config = s3_config.endpoint_url(&config.endpoint);
        }

        let client = Client::from_conf(s3_config.build());

        S3TierBackend {
            client,
            bucket: config.bucket.clone(),
            storage_class: if config.storage_class.is_empty() {
                "STANDARD_IA".to_string()
            } else {
                config.storage_class.clone()
            },
        }
    }

    /// Upload a local file to S3 using multipart upload with concurrent parts
    /// and progress reporting.
    ///
    /// Returns (s3_key, file_size) on success.
    /// The progress callback receives (bytes_uploaded, percentage).
    /// Uses 64MB part size and 5 concurrent uploads (matches Go s3manager).
    /// `progress_fn` returning `Err` aborts the upload, mirroring Go's
    /// `fn(progressed, percentage) error` in `s3_upload.go`, where the error
    /// surfaces out of `ReadAt` and fails the transfer. It is what lets a
    /// caller that has hung up stop the work it is no longer waiting for.
    pub async fn upload_file<F>(
        &self,
        file_path: &str,
        progress_fn: F,
    ) -> Result<(String, u64), TierError>
    where
        F: FnMut(i64, f32) -> Result<(), String> + Send + Sync + 'static,
    {
        let key = uuid::Uuid::new_v4().to_string();

        let metadata = tokio::fs::metadata(file_path)
            .await
            .map_err(|e| TierError::Io(format!("failed to stat file {}: {}", file_path, e)))?;
        let file_size = metadata.len();

        let part_size = upload_part_size(file_size);

        // Initiate multipart upload
        let create_resp = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .storage_class(
                self.storage_class
                    .parse()
                    .unwrap_or(aws_sdk_s3::types::StorageClass::StandardIa),
            )
            .send()
            .await
            .map_err(|e| {
                TierError::Io(format!(
                    "failed to create multipart upload: {}",
                    DisplayErrorContext(&e)
                ))
            })?;

        let upload_id = create_resp
            .upload_id()
            .ok_or_else(|| TierError::Io("no upload_id in multipart upload response".to_string()))?
            .to_string();

        // Build list of (part_number, offset, size) for all parts
        let mut parts_plan: Vec<(i32, u64, usize)> = Vec::new();
        let mut offset: u64 = 0;
        let mut part_number: i32 = 1;
        while offset < file_size {
            let remaining = file_size - offset;
            let this_part_size = std::cmp::min(part_size, remaining) as usize;
            parts_plan.push((part_number, offset, this_part_size));
            offset += this_part_size as u64;
            part_number += 1;
        }

        // Upload parts concurrently with a semaphore limiting to CONCURRENCY
        let semaphore = Arc::new(Semaphore::new(CONCURRENCY));
        let client = &self.client;
        let bucket = &self.bucket;
        let file_path_owned = file_path.to_string();
        let progress = Arc::new(std::sync::Mutex::new((0u64, progress_fn)));
        let failed = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::with_capacity(parts_plan.len());
        for (pn, off, size) in parts_plan {
            let client = client.clone();
            let bucket = bucket.clone();
            let key = key.clone();
            let upload_id = upload_id.clone();
            let fp = file_path_owned.clone();
            let progress = progress.clone();

            handles.push(spawn_part(semaphore.clone(), failed.clone(), async move {
                // Read this part's data from the file at the correct offset
                let mut file = tokio::fs::File::open(&fp)
                    .await
                    .map_err(|e| TierError::Io(format!("failed to open file {}: {}", fp, e)))?;
                file.seek(std::io::SeekFrom::Start(off))
                    .await
                    .map_err(|e| {
                        TierError::Io(format!("failed to seek to offset {}: {}", off, e))
                    })?;
                let mut buf = vec![0u8; size];
                file.read_exact(&mut buf).await.map_err(|e| {
                    TierError::Io(format!("failed to read file at offset {}: {}", off, e))
                })?;

                let upload_part_resp = send_part(
                    client
                        .upload_part()
                        .bucket(&bucket)
                        .key(&key)
                        .upload_id(&upload_id)
                        .part_number(pn),
                    buf.into(),
                    S3_READ_TIMEOUT,
                )
                .await
                .map_err(|e| {
                    TierError::Io(format!(
                        "failed to upload part {} at offset {}: {}",
                        pn, off, e
                    ))
                })?;

                let e_tag = upload_part_resp.e_tag().unwrap_or_default().to_string();

                // Report progress. The lock is released before the result is
                // propagated so an aborting callback cannot poison the mutex
                // for the other parts still in flight.
                let progress_result = {
                    let mut guard = progress.lock().unwrap();
                    guard.0 += size as u64;
                    let uploaded = guard.0;
                    let pct = if file_size > 0 {
                        (uploaded as f32 * 100.0) / file_size as f32
                    } else {
                        100.0
                    };
                    (guard.1)(uploaded as i64, pct)
                };
                progress_result.map_err(TierError::Aborted)?;

                Ok::<_, TierError>(
                    CompletedPart::builder()
                        .e_tag(e_tag)
                        .part_number(pn)
                        .build(),
                )
            }));
        }

        let finish = async {
            let completed_parts = join_parts(handles, &failed, "upload").await?;

            // Complete multipart upload
            let completed_upload = CompletedMultipartUpload::builder()
                .set_parts(Some(completed_parts))
                .build();

            self.client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(&upload_id)
                .multipart_upload(completed_upload)
                .send()
                .await
                .map_err(|e| {
                    TierError::Io(format!(
                        "failed to complete multipart upload: {}",
                        DisplayErrorContext(&e)
                    ))
                })?;

            Ok::<(), TierError>(())
        }
        .await;

        if let Err(e) = finish {
            // An abandoned multipart upload does not appear in an ordinary
            // object listing but still accrues storage charges until a
            // lifecycle rule reaps it. Now that a departing caller aborts the
            // transfer this is a routine path, not a rare one.
            if let Err(abort_err) = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(&upload_id)
                .send()
                .await
            {
                tracing::warn!(
                    "failed to abort multipart upload {} for key {}: {}",
                    upload_id,
                    key,
                    abort_err
                );
            }
            return Err(e);
        }

        Ok((key, file_size))
    }

    /// Download a file from S3 to a local path with concurrent range requests
    /// and progress reporting.
    ///
    /// Returns the file size on success.
    /// Uses 64MB part size and 5 concurrent downloads (matches Go s3manager).
    /// `progress_fn` returning `Err` aborts the download, mirroring Go's
    /// `fn(progressed, percentage) error` in `s3_download.go`.
    pub async fn download_file<F>(
        &self,
        dest_path: &str,
        key: &str,
        progress_fn: F,
    ) -> Result<u64, TierError>
    where
        F: FnMut(i64, f32) -> Result<(), String> + Send + Sync + 'static,
    {
        // Get file size first
        let head_resp = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| head_object_error(key, e))?;

        let file_size = head_resp
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .ok_or_else(|| TierError::Io(format!("head object {} returned no size", key)))?;

        // Pre-allocate file to full size so concurrent WriteAt-style writes work
        {
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(dest_path)
                .await
                .map_err(|e| {
                    TierError::Io(format!("failed to open dest file {}: {}", dest_path, e))
                })?;
            file.set_len(file_size)
                .await
                .map_err(|e| TierError::Io(format!("failed to set file length: {}", e)))?;
        }

        let part_size: u64 = 64 * 1024 * 1024;

        // Build list of (offset, size) for all parts
        let mut parts_plan: Vec<(u64, u64)> = Vec::new();
        let mut offset: u64 = 0;
        while offset < file_size {
            let remaining = file_size - offset;
            let this_part_size = std::cmp::min(part_size, remaining);
            parts_plan.push((offset, this_part_size));
            offset += this_part_size;
        }

        // Download parts concurrently with a semaphore limiting to CONCURRENCY
        let semaphore = Arc::new(Semaphore::new(CONCURRENCY));
        let client = &self.client;
        let bucket = &self.bucket;
        let dest_path_owned = dest_path.to_string();
        let key_owned = key.to_string();
        let progress = Arc::new(std::sync::Mutex::new((0u64, progress_fn)));
        let failed = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::with_capacity(parts_plan.len());
        for (off, size) in parts_plan {
            let client = client.clone();
            let bucket = bucket.clone();
            let key = key_owned.clone();
            let dp = dest_path_owned.clone();
            let progress = progress.clone();

            handles.push(spawn_part(semaphore.clone(), failed.clone(), async move {
                let end = off + size - 1;
                let range = format!("bytes={}-{}", off, end);

                let get_resp = client
                    .get_object()
                    .bucket(&bucket)
                    .key(&key)
                    .range(&range)
                    .send()
                    .await
                    .map_err(|e| get_object_error(&key, &range, e))?;

                let body = get_resp
                    .body
                    .collect()
                    .await
                    .map_err(|e| TierError::Io(format!("failed to read body: {}", e)))?;
                let bytes = body.into_bytes();
                // The file already has its full length, so missing bytes would stay zeros.
                if bytes.len() as u64 != size {
                    return Err(TierError::Io(format!(
                        "get object {} range {} returned {} bytes, expected {}",
                        key,
                        range,
                        bytes.len(),
                        size
                    )));
                }

                // Write at the correct offset (like Go's WriteAt)
                let mut file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&dp)
                    .await
                    .map_err(|e| {
                        TierError::Io(format!("failed to open dest file {}: {}", dp, e))
                    })?;
                file.seek(std::io::SeekFrom::Start(off))
                    .await
                    .map_err(|e| {
                        TierError::Io(format!("failed to seek to offset {}: {}", off, e))
                    })?;
                file.write_all(&bytes)
                    .await
                    .map_err(|e| TierError::Io(format!("failed to write to {}: {}", dp, e)))?;
                // tokio's write_all returns with its last write still queued;
                // flush waits for it and surfaces its error.
                file.flush()
                    .await
                    .map_err(|e| TierError::Io(format!("failed to write to {}: {}", dp, e)))?;

                // Report progress. The lock is released before the result is
                // propagated so an aborting callback cannot poison the mutex
                // for the other parts still in flight.
                let progress_result = {
                    let mut guard = progress.lock().unwrap();
                    guard.0 += bytes.len() as u64;
                    let downloaded = guard.0;
                    let pct = if file_size > 0 {
                        (downloaded as f32 * 100.0) / file_size as f32
                    } else {
                        100.0
                    };
                    (guard.1)(downloaded as i64, pct)
                };
                progress_result.map_err(TierError::Aborted)?;

                Ok::<_, TierError>(())
            }));
        }

        join_parts(handles, &failed, "download").await?;

        // fsync the file so its content is durable before the caller trims the .vif
        // and deletes the remote object (matches Go's DownloadFile f.Sync()).
        let synced = tokio::fs::OpenOptions::new()
            .write(true)
            .open(dest_path)
            .await
            .map_err(|e| TierError::Io(format!("failed to open {} for fsync: {}", dest_path, e)))?;
        synced
            .sync_all()
            .await
            .map_err(|e| TierError::Io(format!("failed to fsync {}: {}", dest_path, e)))?;

        Ok(file_size)
    }

    pub async fn read_range(
        &self,
        key: &str,
        offset: u64,
        size: usize,
    ) -> Result<Vec<u8>, TierError> {
        let end = offset + (size as u64).saturating_sub(1);
        let range = format!("bytes={}-{}", offset, end);
        let resp = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(&range)
            .send()
            .await
            .map_err(|e| get_object_error(key, &range, e))?;

        let body = resp
            .body
            .collect()
            .await
            .map_err(|e| TierError::Io(format!("failed to read object {} body: {}", key, e)))?;
        Ok(body.into_bytes().to_vec())
    }

    /// Delete a file from S3.
    pub async fn delete_file(&self, key: &str) -> Result<(), TierError> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| {
                TierError::Io(format!(
                    "failed to delete object {}: {}",
                    key,
                    DisplayErrorContext(&e)
                ))
            })?;
        Ok(())
    }

    pub fn delete_file_blocking(&self, key: &str) -> Result<(), TierError> {
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key = key.to_string();
        block_on_tier_future(async move {
            client
                .delete_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .map_err(|e| {
                    TierError::Io(format!(
                        "failed to delete object {}: {}",
                        key,
                        DisplayErrorContext(&e)
                    ))
                })?;
            Ok(())
        })
    }

    /// `read_range_blocking` that gives up once `timeout` passes, returning
    /// `Ok(None)`.
    pub fn read_range_blocking_within(
        self: &Arc<Self>,
        key: &str,
        offset: u64,
        size: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, TierError> {
        let backend = Arc::clone(self);
        let key = key.to_string();
        block_on_tier_future(async move {
            match tokio::time::timeout(timeout, backend.read_range(&key, offset, size)).await {
                Ok(read) => read.map(Some),
                Err(_) => Ok(None),
            }
        })
    }

    pub fn read_range_blocking(
        &self,
        key: &str,
        offset: u64,
        size: usize,
    ) -> Result<Vec<u8>, TierError> {
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key = key.to_string();
        block_on_tier_future(async move {
            let end = offset + (size as u64).saturating_sub(1);
            let range = format!("bytes={}-{}", offset, end);
            let resp = client
                .get_object()
                .bucket(&bucket)
                .key(&key)
                .range(&range)
                .send()
                .await
                .map_err(|e| get_object_error(&key, &range, e))?;

            let body =
                resp.body.collect().await.map_err(|e| {
                    TierError::Io(format!("failed to read object {} body: {}", key, e))
                })?;
            Ok(body.into_bytes().to_vec())
        })
    }
}

/// Parse a backend name like "s3" or "s3.default" into (backend_type, backend_id).
/// Matches Go's `BackendNameToTypeId`.
pub fn backend_name_to_type_id(backend_name: &str) -> (String, String) {
    let parts: Vec<&str> = backend_name.split('.').collect();
    match parts.len() {
        1 => (backend_name.to_string(), "default".to_string()),
        2 => (parts[0].to_string(), parts[1].to_string()),
        _ => (String::new(), String::new()),
    }
}

/// A registry of configured S3 tier backends, keyed by backend name (e.g., "s3.default").
#[derive(Default)]
pub struct S3TierRegistry {
    backends: HashMap<String, Arc<S3TierBackend>>,
}

impl S3TierRegistry {
    pub fn new() -> Self {
        Self {
            backends: HashMap::new(),
        }
    }

    /// Register a backend with the given name.
    pub fn register(&mut self, name: String, backend: S3TierBackend) {
        self.backends.insert(name, Arc::new(backend));
    }

    /// Look up a backend by name.
    pub fn get(&self, name: &str) -> Option<Arc<S3TierBackend>> {
        self.backends.get(name).cloned()
    }

    /// List all registered backend names.
    pub fn names(&self) -> Vec<String> {
        self.backends.keys().cloned().collect()
    }

    /// Remove a backend by name.
    pub fn remove(&mut self, name: &str) {
        self.backends.remove(name);
    }

    pub fn clear(&mut self) {
        self.backends.clear();
    }
}

static GLOBAL_S3_TIER_REGISTRY: OnceLock<RwLock<S3TierRegistry>> = OnceLock::new();

pub fn global_s3_tier_registry() -> &'static RwLock<S3TierRegistry> {
    GLOBAL_S3_TIER_REGISTRY.get_or_init(|| RwLock::new(S3TierRegistry::new()))
}

/// The one process-wide runtime for tiered-S3 I/O issued from synchronous
/// storage code. A per-call runtime tore down the SDK's pooled connections
/// after every 64 KiB chunk, re-dialing TLS per read; a long-lived runtime
/// keeps the pool warm.
///
/// Built on first use. A build failure is returned, not cached or panicked:
/// callers sit inside `Volume::destroy` and needle reads, whose own error
/// paths must run, and a later call may succeed.
static TIER_RUNTIME: std::sync::Mutex<Option<tokio::runtime::Runtime>> =
    std::sync::Mutex::new(None);

fn tier_handle() -> Result<tokio::runtime::Handle, TierError> {
    let mut slot = TIER_RUNTIME
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if slot.is_none() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("tier-io")
            .enable_all()
            .build()
            .map_err(|e| {
                TierError::RuntimeUnavailable(format!(
                    "failed to build the tier I/O tokio runtime: {}",
                    e
                ))
            })?;
        *slot = Some(runtime);
    }
    Ok(slot.as_ref().expect("just initialised").handle().clone())
}

/// Run `future` on the tier runtime and block the calling thread until it
/// finishes. The caller may be a worker of *another* tokio runtime, so this
/// waits on a channel rather than `Handle::block_on`, which panics when
/// called from inside any runtime context.
fn block_on_tier_future<F, T>(future: F) -> Result<T, TierError>
where
    F: Future<Output = Result<T, TierError>> + Send + 'static,
    T: Send + 'static,
{
    let handle = tier_handle()?;
    let task = handle.spawn(future);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    handle.spawn(async move {
        // The receiver only goes away if the caller was unwound; nothing to
        // report then.
        let _ = tx.send(task.await);
    });
    match rx.recv() {
        Ok(Ok(result)) => result,
        Ok(Err(join_error)) => Err(describe_join_error(join_error)),
        Err(_) => Err(TierError::RuntimeUnavailable(
            "tier I/O runtime dropped the task before it finished".to_string(),
        )),
    }
}

/// Turn a `JoinError` into a message that keeps the panic payload, so an
/// SDK panic surfaces as "boom" rather than a fixed "thread panicked".
fn describe_join_error(join_error: tokio::task::JoinError) -> TierError {
    if join_error.is_panic() {
        let payload = join_error.into_panic();
        let message = if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "non-string panic payload".to_string()
        };
        TierError::Io(format!("tier I/O task panicked: {}", message))
    } else {
        TierError::RuntimeUnavailable(format!("tier I/O task failed: {}", join_error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_storage::s3::tests::{CannedResponse, NO_SUCH_KEY};
    use aws_sdk_s3::config::http::HttpRequest;
    use aws_sdk_s3::config::{HttpClient, RuntimeComponents};
    use aws_smithy_runtime_api::client::http::{
        HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
    };
    use aws_smithy_runtime_api::http::StatusCode;
    use http_body::Body as _;
    use std::collections::HashSet;
    use tokio::runtime::Handle;

    fn probe() -> Result<(tokio::runtime::Id, Option<String>), TierError> {
        block_on_tier_future(async {
            Ok((
                Handle::current().id(),
                std::thread::current().name().map(str::to_string),
            ))
        })
    }

    #[test]
    fn upload_part_size_is_within_the_limits_of_s3() {
        for (file_size, want) in [
            (0u64, 64u64 << 20),
            (64_000 << 20, 64 << 20),
            ((64_000 << 20) + 1, 256 << 20),
            (1 << 40, 4 << 30),
            ((4000 << 30) + 1, 4 << 30),
            ((8 << 40) + (512 << 20), 4 << 30), // a volume with 5-byte offsets
        ] {
            let got = upload_part_size(file_size);
            assert_eq!(got, want, "{} bytes", file_size);
            assert!(got <= 5 << 30 && got * 10000 >= file_size);
        }
    }

    #[test]
    fn block_on_tier_future_reuses_one_runtime() {
        let (first_runtime, first_thread) = probe().expect("first call");
        let (second_runtime, second_thread) = probe().expect("second call");
        assert_eq!(
            first_runtime, second_runtime,
            "each call must run on the same long-lived tier runtime"
        );
        assert_eq!(first_thread.as_deref(), Some("tier-io"));
        assert_eq!(second_thread.as_deref(), Some("tier-io"));

        let mut runtimes = HashSet::new();
        for _ in 0..20 {
            let (id, _) = probe().expect("probe");
            runtimes.insert(id);
        }
        assert_eq!(runtimes.len(), 1);
    }

    #[test]
    fn block_on_tier_future_returns_the_value_and_the_error() {
        assert_eq!(block_on_tier_future(async { Ok(7u32) }).unwrap(), 7);
        let err = block_on_tier_future::<_, u32>(async { Err(TierError::NotFound("nope".into())) })
            .unwrap_err();
        assert!(
            matches!(&err, TierError::NotFound(m) if m == "nope"),
            "{err:?}"
        );
    }

    #[test]
    fn block_on_tier_future_works_from_a_std_thread() {
        let (id, _) = std::thread::spawn(probe)
            .join()
            .expect("probe thread")
            .expect("probe");
        assert_eq!(id, tier_handle().expect("tier runtime").id());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn block_on_tier_future_works_from_spawn_blocking() {
        let (id, _) = tokio::task::spawn_blocking(probe)
            .await
            .expect("spawn_blocking")
            .expect("probe");
        assert_eq!(id, tier_handle().expect("tier runtime").id());
        assert_ne!(id, Handle::current().id());
    }

    // Called straight from another runtime's async context: the case that
    // would panic with `Handle::block_on` ("Cannot start a runtime from
    // within a runtime").
    #[tokio::test]
    async fn block_on_tier_future_works_from_a_current_thread_runtime() {
        let (id, _) = probe().expect("probe");
        assert_eq!(id, tier_handle().expect("tier runtime").id());
        assert_ne!(id, Handle::current().id());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn block_on_tier_future_works_from_a_multi_thread_runtime_worker() {
        let (id, _) = probe().expect("probe");
        assert_eq!(id, tier_handle().expect("tier runtime").id());
        assert_ne!(id, Handle::current().id());
    }

    #[test]
    fn block_on_tier_future_reports_the_panic_payload() {
        let err = block_on_tier_future::<_, ()>(async {
            if std::hint::black_box(true) {
                panic!("boom {}", 42);
            }
            Ok(())
        })
        .expect_err("a panicking future must be an error");
        assert!(matches!(err, TierError::Io(_)), "got: {err:?}");
        assert!(err.to_string().contains("boom 42"), "got: {err}");
        assert!(err.to_string().contains("panicked"), "got: {err}");
    }

    #[test]
    fn block_on_tier_future_reports_a_str_panic_payload() {
        let err = block_on_tier_future::<_, ()>(async {
            if std::hint::black_box(true) {
                panic!("static boom");
            }
            Ok(())
        })
        .expect_err("a panicking future must be an error");
        assert!(err.to_string().contains("static boom"), "got: {err}");
    }

    fn backend_answering(status: u16, body: &'static str) -> S3TierBackend {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("AKIATEST", "secret", None, None, "test"))
            .endpoint_url("http://127.0.0.1:1")
            .force_path_style(true)
            .http_client(CannedResponse { status, body })
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        S3TierBackend {
            client: Client::from_conf(config),
            bucket: "bucket".to_string(),
            storage_class: "STANDARD".to_string(),
        }
    }

    #[tokio::test]
    async fn download_head_404_is_not_found() {
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("1.dat");
        let err = backend_answering(404, "")
            .download_file(dest.to_str().unwrap(), "missing", |_, _| Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, TierError::NotFound(_)), "{err:?}");
        assert!(
            err.to_string()
                .starts_with("failed to head object missing: "),
            "{err}"
        );
    }

    #[tokio::test]
    async fn download_head_403_is_io() {
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("1.dat");
        let err = backend_answering(403, "")
            .download_file(dest.to_str().unwrap(), "denied", |_, _| Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, TierError::Io(_)), "{err:?}");
    }

    /// Reports `head_size` for the object and answers every GET with "abc".
    #[derive(Debug, Clone)]
    struct ThreeBytes {
        head_size: Option<u64>,
    }

    impl HttpConnector for ThreeBytes {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let (body, size) = if request.method() == "HEAD" {
                (SdkBody::empty(), self.head_size)
            } else {
                (SdkBody::from("abc"), Some(3))
            };
            let mut response = HttpResponse::new(StatusCode::try_from(200).unwrap(), body);
            if let Some(size) = size {
                response
                    .headers_mut()
                    .insert("Content-Length", size.to_string());
            }
            HttpConnectorFuture::ready(Ok(response))
        }
    }

    impl HttpClient for ThreeBytes {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    #[tokio::test]
    async fn download_checks_the_size_of_the_object() {
        for (head_size, want_err) in [
            (Some(3), None),
            (Some(10), Some("returned 3 bytes, expected 10")),
            (Some(2), Some("returned 3 bytes, expected 2")),
            (None, Some("returned no size")),
        ] {
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("AKIATEST", "secret", None, None, "test"))
                .endpoint_url("http://127.0.0.1:1")
                .force_path_style(true)
                .http_client(ThreeBytes { head_size })
                .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
                .build();
            let backend = S3TierBackend {
                client: Client::from_conf(config),
                bucket: "bucket".to_string(),
                storage_class: "STANDARD".to_string(),
            };
            let tmp = tempfile::tempdir().unwrap();
            let dest = tmp.path().join("1.dat");
            let result = backend
                .download_file(dest.to_str().unwrap(), "key", |_, _| Ok(()))
                .await;
            match want_err {
                None => {
                    assert_eq!(result.unwrap(), 3);
                    assert_eq!(std::fs::read(&dest).unwrap(), b"abc");
                }
                Some(want) => {
                    let err = result.expect_err(want);
                    assert!(err.to_string().contains(want), "{head_size:?}: {err}");
                }
            }
        }
    }

    const SECOND_PART: u64 = 64 * 1024 * 1024;

    /// A two-part object whose first range GET is refused once the second
    /// has started, and whose second answers after `late`.
    #[derive(Debug, Clone)]
    struct FirstPartRefused {
        late: Duration,
        second_started: Arc<tokio::sync::Notify>,
    }

    impl HttpConnector for FirstPartRefused {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let late = self.late;
            let second_started = self.second_started.clone();
            let head = request.method() == "HEAD";
            let first = request
                .headers()
                .get("range")
                .is_some_and(|r| r.starts_with("bytes=0-"));
            HttpConnectorFuture::new(async move {
                let response = if head {
                    let mut r =
                        HttpResponse::new(StatusCode::try_from(200).unwrap(), SdkBody::empty());
                    r.headers_mut()
                        .insert("Content-Length", (SECOND_PART + 8).to_string());
                    r
                } else if first {
                    second_started.notified().await;
                    HttpResponse::new(StatusCode::try_from(403).unwrap(), SdkBody::empty())
                } else {
                    second_started.notify_one();
                    tokio::time::sleep(late).await;
                    let mut r = HttpResponse::new(
                        StatusCode::try_from(206).unwrap(),
                        SdkBody::from(vec![0xAB; 8]),
                    );
                    r.headers_mut().insert("Content-Length", "8");
                    r
                };
                Ok(response)
            })
        }
    }

    impl HttpClient for FirstPartRefused {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_failure_waits_for_the_other_parts() {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("AKIATEST", "secret", None, None, "test"))
            .endpoint_url("http://127.0.0.1:1")
            .force_path_style(true)
            .http_client(FirstPartRefused {
                late: Duration::from_millis(300),
                second_started: Arc::new(tokio::sync::Notify::new()),
            })
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        let backend = S3TierBackend {
            client: Client::from_conf(config),
            bucket: "bucket".to_string(),
            storage_class: "STANDARD".to_string(),
        };
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("1.dat");
        let err = backend
            .download_file(dest.to_str().unwrap(), "key", |_, _| Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, TierError::Io(_)), "{err:?}");

        // What a retry's download starts from: a fresh file at the same path.
        std::fs::remove_file(&dest).unwrap();
        std::fs::File::create(&dest)
            .unwrap()
            .set_len(SECOND_PART + 8)
            .unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        let mut tail = [0u8; 8];
        let mut file = std::fs::File::open(&dest).unwrap();
        std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(SECOND_PART)).unwrap();
        std::io::Read::read_exact(&mut file, &mut tail).unwrap();
        assert_eq!(
            tail, [0u8; 8],
            "a part of the failed download wrote after it returned"
        );
    }

    #[tokio::test]
    async fn read_range_no_such_key_is_not_found() {
        let err = backend_answering(404, NO_SUCH_KEY)
            .read_range("missing", 0, 8)
            .await
            .unwrap_err();
        assert!(matches!(err, TierError::NotFound(_)), "{err:?}");
        assert!(
            err.to_string()
                .starts_with("failed to get object missing range bytes=0-7: "),
            "{err}"
        );
    }

    #[tokio::test]
    async fn read_range_bare_404_is_io() {
        // As in Go, GET is not-found by the NoSuchKey code, not the status.
        let err = backend_answering(404, "")
            .read_range("missing", 0, 8)
            .await
            .unwrap_err();
        assert!(matches!(err, TierError::Io(_)), "{err:?}");
    }

    #[test]
    fn backend_bounds_connect_and_read_waits() {
        let (_listener, backend) = silent_backend();
        let timeouts = backend.client.config().timeout_config().unwrap();
        assert_eq!(timeouts.connect_timeout(), Some(S3_CONNECT_TIMEOUT));
        assert_eq!(timeouts.read_timeout(), Some(S3_READ_TIMEOUT));
    }

    #[derive(Debug)]
    struct CaptureTimeouts(Arc<std::sync::Mutex<Option<TimeoutConfig>>>);

    impl aws_sdk_s3::config::Intercept for CaptureTimeouts {
        fn name(&self) -> &'static str {
            "CaptureTimeouts"
        }

        fn read_before_transmit(
            &self,
            _context: &aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextRef<'_>,
            _runtime_components: &aws_sdk_s3::config::RuntimeComponents,
            cfg: &mut aws_sdk_s3::config::ConfigBag,
        ) -> Result<(), aws_sdk_s3::error::BoxError> {
            *self.0.lock().unwrap() = cfg.load::<TimeoutConfig>().cloned();
            Err("captured".into())
        }
    }

    #[tokio::test]
    async fn upload_part_keeps_the_connect_timeout_without_the_read_timeout() {
        let (_listener, backend) = silent_backend();
        let seen = Arc::new(std::sync::Mutex::new(None));
        let _ = backend
            .client
            .upload_part()
            .bucket("bucket")
            .key("key")
            .upload_id("upload")
            .part_number(1)
            .body(vec![0u8; 8].into())
            .customize()
            .config_override(upload_part_config().interceptor(CaptureTimeouts(seen.clone())))
            .send()
            .await;
        let timeouts = seen
            .lock()
            .unwrap()
            .clone()
            .expect("request never reached transmit");
        assert_eq!(timeouts.connect_timeout(), Some(S3_CONNECT_TIMEOUT));
        assert_eq!(timeouts.read_timeout(), None);
    }

    fn upload_part_request(backend: &S3TierBackend) -> UploadPartFluentBuilder {
        backend
            .client
            .upload_part()
            .bucket("bucket")
            .key("key")
            .upload_id("upload")
            .part_number(1)
    }

    #[tokio::test]
    async fn send_part_gives_up_when_no_response_follows_the_body() {
        let (_listener, backend) = silent_backend();
        let sent = tokio::time::timeout(
            Duration::from_secs(30),
            send_part(
                upload_part_request(&backend),
                Bytes::from_static(&[0u8; 8]),
                Duration::from_millis(200),
            ),
        )
        .await
        .expect("a part with no response did not give up");
        let err = sent.unwrap_err();
        assert!(err.starts_with("no response within 200ms"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_restarts_the_response_clock() {
        let sent: PartSent = Arc::new(watch::channel((1, true)).0);
        let mut unanswered =
            std::pin::pin!(wait_unanswered(sent.clone(), Duration::from_millis(200)));
        let wait = |ms| tokio::time::sleep(Duration::from_millis(ms));
        tokio::select! {
            () = unanswered.as_mut() => panic!("gave up early"),
            () = wait(150) => {}
        }
        // The retry starts and finishes sending before the waiter runs again.
        sent.send_replace((2, false));
        sent.send_replace((2, true));
        tokio::select! {
            () = unanswered.as_mut() => panic!("kept the first attempt's clock"),
            () = wait(150) => {}
        }
        tokio::select! {
            () = unanswered => {}
            () = wait(100) => panic!("the retry never timed out"),
        }
    }

    /// Takes the request body one chunk per `pause`, then answers at once.
    #[derive(Debug, Clone)]
    struct SlowReader {
        pause: Duration,
    }

    impl HttpConnector for SlowReader {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let pause = self.pause;
            HttpConnectorFuture::new(async move {
                let mut body = std::pin::pin!(request.into_body());
                loop {
                    tokio::time::sleep(pause).await;
                    let frame = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await;
                    if frame.is_none() || body.is_end_stream() {
                        break;
                    }
                }
                let mut response =
                    HttpResponse::new(StatusCode::try_from(200).unwrap(), SdkBody::empty());
                response.headers_mut().insert("ETag", "\"etag\"");
                Ok(response)
            })
        }
    }

    impl HttpClient for SlowReader {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    #[tokio::test]
    async fn send_part_does_not_cap_a_slow_body() {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("AKIATEST", "secret", None, None, "test"))
            .endpoint_url("http://127.0.0.1:1")
            .force_path_style(true)
            .http_client(SlowReader {
                pause: Duration::from_millis(300),
            })
            .build();
        let backend = S3TierBackend {
            client: Client::from_conf(config),
            bucket: "bucket".to_string(),
            storage_class: "STANDARD".to_string(),
        };
        let output = send_part(
            upload_part_request(&backend),
            Bytes::from(vec![0u8; 4 * UPLOAD_CHUNK_SIZE]),
            Duration::from_millis(200),
        )
        .await
        .expect("a part still being sent was cut short");
        assert_eq!(output.e_tag(), Some("\"etag\""));
    }

    #[test]
    fn read_range_blocking_within_gives_up_on_a_silent_endpoint() {
        let (_listener, backend) = silent_backend();
        let start = std::time::Instant::now();
        let got = backend
            .read_range_blocking_within("key", 0, 8, Duration::from_millis(200))
            .unwrap();
        assert!(got.is_none());
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn read_range_gives_up_when_the_body_stalls() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for mut conn in listener.incoming().flatten() {
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                while !request.ends_with(b"\r\n\r\n") {
                    match std::io::Read::read(&mut conn, &mut byte) {
                        Ok(1) => request.push(byte[0]),
                        _ => break,
                    }
                }
                let _ = std::io::Write::write_all(
                    &mut conn,
                    b"HTTP/1.1 206 Partial Content\r\nContent-Length: 8\r\nContent-Range: bytes 0-7/1024\r\n\r\n",
                );
                held.push(conn);
            }
        });
        let backend = S3TierBackend::new(&S3TierConfig {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            region: "us-east-1".to_string(),
            bucket: "bucket".to_string(),
            endpoint,
            storage_class: String::new(),
            force_path_style: true,
        });

        let read = tokio::time::timeout(Duration::from_secs(30), backend.read_range("key", 0, 8))
            .await
            .expect("a read whose body stalls did not give up");
        let err = read.unwrap_err();
        assert!(matches!(err, TierError::Io(_)), "{err:?}");
    }

    fn silent_backend() -> (std::net::TcpListener, Arc<S3TierBackend>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let backend = S3TierBackend::new(&S3TierConfig {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            region: "us-east-1".to_string(),
            bucket: "bucket".to_string(),
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            storage_class: String::new(),
            force_path_style: true,
        });
        (listener, Arc::new(backend))
    }

    #[test]
    fn read_range_blocking_no_such_key_is_not_found() {
        let err = backend_answering(404, NO_SUCH_KEY)
            .read_range_blocking("missing", 0, 8)
            .unwrap_err();
        assert!(matches!(err, TierError::NotFound(_)), "{err:?}");
    }

    #[test]
    fn backend_name_to_type_id_splits_on_dot() {
        assert_eq!(
            backend_name_to_type_id("s3"),
            ("s3".to_string(), "default".to_string())
        );
        assert_eq!(
            backend_name_to_type_id("s3.eu"),
            ("s3".to_string(), "eu".to_string())
        );
        assert_eq!(
            backend_name_to_type_id("s3.a.b"),
            (String::new(), String::new())
        );
    }
}
