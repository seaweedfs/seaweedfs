//! HTTP handlers for volume server operations.
//!
//! Implements GET/HEAD (read), POST/PUT (write), DELETE, /status, /healthz.
//! Matches Go's volume_server_handlers_read.go, volume_server_handlers_write.go,
//! volume_server_handlers_admin.go.

use std::collections::HashMap;
use std::future::Future;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use super::absolute_display_path;
use super::disk_io;
use super::grpc_client::{
    GrpcDialOptions, OutgoingGrpcTlsConfig, connect_channel, master_client, parse_grpc_address,
    volume_server_client,
};
use super::upload_pace::{self, UploadPace, UploadReceived};
use super::volume_server::{VolumeServerState, normalize_outgoing_http_url, to_http_address};
use crate::config::ReadMode;
use crate::memory_pressure;
use crate::metrics;
use crate::pb::{master_pb, volume_server_pb};
use crate::storage::disk_queue::{self, DiskQueue};
use crate::storage::needle::CRC;
use crate::storage::needle::needle::{FileId, Needle};
use crate::storage::types::*;
use crate::storage::volume::PendingWrite;

/// Slack added over the configured file-size limit when bounding the raw
/// request body, to allow for multipart/form-data framing overhead. The exact
/// per-file limit is still enforced on the parsed data after multipart parsing.
const UPLOAD_BODY_OVERHEAD: usize = 16 * 1024 * 1024; // 16 MiB

/// Upper bound on bytes we will materialize in memory for a single request when
/// expanding stored content (gzip decompression or chunk-manifest assembly).
/// Guards against gzip bombs and crafted/oversized manifest sizes OOM-killing
/// the server; legitimate large objects are read via client-side chunk fetches.
const MAX_EXPANSION_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB

/// Upper bound on the bytes one request reads and copies to expand a chunk
/// manifest, whose entries may name a large needle any number of times. The
/// largest range that is served copies `MAX_EXPANSION_BYTES`, and reads that and
/// the rest of the chunks at its two ends.
#[cfg(not(test))]
const MAX_MANIFEST_WORK_BYTES: u64 = 4 * MAX_EXPANSION_BYTES;
#[cfg(test)]
const MAX_MANIFEST_WORK_BYTES: u64 = 16 * 1024 * 1024;

/// What the smallest chunk read counts towards `MAX_MANIFEST_WORK_BYTES`.
const MIN_CHUNK_READ_WORK: u64 = 4096;

/// Upper bound on the chunks of a manifest times the ranges of a request, as
/// each chunk is compared with each range.
const MAX_MANIFEST_RANGE_CHECKS: usize = 1 << 24;

/// How many times its size deflated data can expand to.
const MAX_DEFLATE_RATIO: u64 = 1032;

/// Why `maybe_decompress_gzip` failed, so callers can distinguish a recoverable
/// "not valid gzip, use the raw bytes" from "the bomb cap was hit, reject it".
#[derive(Debug)]
pub(super) enum GunzipError {
    /// Input was not valid gzip / decode failed — callers may fall back to raw.
    Decode,
    /// Decompressed output would exceed the limit — must be rejected.
    TooLarge,
}

// ============================================================================
// Inflight Throttle Guard
// ============================================================================

/// An upload's charge on the inflight upload bytes, given back, the upload
/// pace told the upload finished and its waiters notified when the last
/// holder drops it: the handler, or the write task that carries the upload's
/// body on after the handler is gone. The upload's intake ticket is held the
/// same way.
pub(crate) struct UploadCharge {
    state: Arc<VolumeServerState>,
    bytes: i64,
    intake: std::sync::OnceLock<crate::server::upload_intake::UploadIntakeTicket>,
    /// Held like the intake ticket, and by the forwards to the replicas.
    turn: std::sync::OnceLock<crate::storage::volume::ReplicatedWriteTurn>,
    received: Arc<UploadReceived>,
}

impl Drop for UploadCharge {
    fn drop(&mut self) {
        let new_val = self
            .state
            .inflight_upload_bytes
            .fetch_sub(self.bytes, Ordering::Relaxed)
            .wrapping_sub(self.bytes);
        metrics::INFLIGHT_UPLOAD_SIZE.set(new_val);
        let pace = &self.state.upload_pace;
        let finished = self.received.finished(self.bytes);
        pace.finished(std::time::Instant::now(), finished, new_val);
        pace.record_queue(&self.state.inflight_upload_bytes);
        self.state.upload_notify.notify_waiters();
    }
}

/// An upload's body that records how much of it came.
struct ReceivedBody {
    body: Body,
    declared: Option<u64>,
    received: Arc<UploadReceived>,
}

impl http_body::Body for ReceivedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let frame = std::task::ready!(std::pin::Pin::new(&mut self.body).poll_frame(cx));
        let whole = match &frame {
            None => true,
            Some(Ok(frame)) => {
                let len = frame.data_ref().map_or(0, |data| data.len() as u64);
                let read = self.received.add(len);
                self.body.is_end_stream() || self.declared.is_some_and(|n| read >= n)
            }
            Some(Err(_)) => false,
        };
        if whole {
            self.received.set_whole();
        }
        std::task::Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

/// Body wrapper that tracks download inflight bytes and releases them when dropped.
struct TrackedBody {
    data: Vec<u8>,
    state: Arc<VolumeServerState>,
    bytes: i64,
}

impl http_body::Body for TrackedBody {
    type Data = bytes::Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if self.data.is_empty() {
            return std::task::Poll::Ready(None);
        }
        let data = std::mem::take(&mut self.data);
        std::task::Poll::Ready(Some(Ok(http_body::Frame::data(bytes::Bytes::from(data)))))
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.data.len() as u64)
    }
}

impl Drop for TrackedBody {
    fn drop(&mut self) {
        let new_val = self
            .state
            .inflight_download_bytes
            .fetch_sub(self.bytes, Ordering::Relaxed)
            - self.bytes;
        metrics::INFLIGHT_DOWNLOAD_SIZE.set(new_val);
        self.state.download_notify.notify_waiters();
    }
}

fn finalize_bytes_response(
    status: StatusCode,
    headers: HeaderMap,
    data: Vec<u8>,
    state: Option<Arc<VolumeServerState>>,
) -> Response {
    if let Some(state) = state {
        let data_len = data.len() as i64;
        let new_val = state
            .inflight_download_bytes
            .fetch_add(data_len, Ordering::Relaxed)
            + data_len;
        metrics::INFLIGHT_DOWNLOAD_SIZE.set(new_val);
        let tracked_body = TrackedBody {
            data,
            state,
            bytes: data_len,
        };
        let body = Body::new(tracked_body);
        let mut resp = Response::new(body);
        *resp.status_mut() = status;
        *resp.headers_mut() = headers;
        resp
    } else {
        (status, headers, data).into_response()
    }
}

/// A read's size, reserved in the inflight download bytes when the read was
/// admitted. Dropping it gives the bytes back and wakes the reads waiting for
/// budget (Go's releaseDownload).
struct DownloadReservation {
    state: Arc<VolumeServerState>,
    bytes: i64,
}

impl DownloadReservation {
    /// Grows the reservation to `bytes` when the read holds more than it
    /// reserved: the needle was rewritten with the same cookie after its size
    /// was looked up, or a gzip-stored payload is served decoded. Go's
    /// onReadSizeFn grows a reservation to the record it reads the same way.
    fn charge_up_to(&mut self, bytes: i64) {
        let excess = bytes - self.bytes;
        if excess <= 0 {
            return;
        }
        let new_val = self
            .state
            .inflight_download_bytes
            .fetch_add(excess, Ordering::AcqRel)
            + excess;
        metrics::INFLIGHT_DOWNLOAD_SIZE.set(new_val);
        self.bytes = bytes;
    }

    /// Holds the reservation until the reply body is dropped. Axum sends the
    /// body after the handler has returned, so the reservation must outlive
    /// the handler for as long as the bytes are being sent.
    fn hold_until_body_ends(mut self, response: Response) -> Response {
        // A buffered reply can be larger than the record: a multipart range
        // carries headers for every part.
        if let Some(len) = http_body::Body::size_hint(response.body()).exact() {
            self.charge_up_to(len as i64);
        }
        response.map(|body| {
            Body::new(ReservedBody {
                body,
                sent_data: false,
                _reservation: self,
            })
        })
    }
}

impl Drop for DownloadReservation {
    fn drop(&mut self) {
        let new_val = self
            .state
            .inflight_download_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel)
            - self.bytes;
        metrics::INFLIGHT_DOWNLOAD_SIZE.set(new_val);
        self.state.download_notify.notify_waiters();
    }
}

/// A reply body that holds its read's download reservation until it is dropped.
struct ReservedBody {
    body: Body,
    /// Whether a data frame has been handed to hyper.
    sent_data: bool,
    _reservation: DownloadReservation,
}

impl http_body::Body for ReservedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let frame = std::pin::Pin::new(&mut self.body).poll_frame(cx);
        if let std::task::Poll::Ready(Some(Ok(f))) = &frame
            && f.is_data()
        {
            self.sent_data = true;
        }
        frame
    }

    /// Once data has been handed over, the end is reported only by the next
    /// poll returning None. Hyper drops a body that reports its end with its
    /// last frame before that frame is flushed, which would give the
    /// reservation back while a buffered reply is still queued for the
    /// client; polled again, it first flushes what it cannot buffer. An empty
    /// reply still reports its end at once. TrackedBody defers it the same way.
    fn is_end_stream(&self) -> bool {
        !self.sent_data && self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

// ============================================================================
// Streaming Body for Large Files
// ============================================================================

/// Threshold in bytes above which we stream needle data instead of buffering.
const STREAMING_THRESHOLD: u32 = 1024 * 1024; // 1 MB

/// Default chunk size for streaming reads from the dat file.
const DEFAULT_STREAMING_CHUNK_SIZE: usize = 64 * 1024; // 64 KB

/// Whether a GET/HEAD can be answered from the needle meta and the data file.
#[derive(Clone, Copy)]
struct SourceReadRequest {
    is_head: bool,
    has_range: bool,
    has_image_ops: bool,
    /// No URL extension, but the stored name may still make it a transform.
    may_have_image_ops: bool,
    bypass_cm: bool,
}

impl SourceReadRequest {
    /// The payload can be served as stored.
    fn direct(&self, n: &Needle) -> bool {
        !n.is_compressed() && !(n.is_chunk_manifest() && !self.bypass_cm) && !self.has_image_ops
    }

    /// HEAD, a range, or a stream.
    fn served_from_source(&self, n: &Needle) -> bool {
        if self.is_head {
            // HEAD is meta-only unless the payload is needed to expand a
            // manifest or to answer a decoded or transformed length.
            return !self.has_image_ops
                && !n.is_compressed()
                && !(n.is_chunk_manifest() && !self.bypass_cm)
                // GET transforms a buffered needle by its stored name.
                && !(self.may_have_image_ops && n.data_size <= STREAMING_THRESHOLD);
        }
        self.direct(n) && (self.has_range || n.data_size > STREAMING_THRESHOLD)
    }

    /// Meta first only if the needle could be served from source; its data
    /// size is below its index size.
    fn try_meta_first(&self, size: Size) -> bool {
        if self.has_image_ops {
            return false;
        }
        // A HEAD or range that may need a transform reads a small needle whole, like Go.
        ((self.is_head || self.has_range) && !self.may_have_image_ops)
            || size.0 > STREAMING_THRESHOLD as i32
    }
}

/// Blocking part of a GET/HEAD: the store guard is dropped before any needle
/// I/O, so a slow or tiered read cannot park store writers. `Ok(None)` is a
/// cookie mismatch.
fn read_needle_for_get(
    state: &VolumeServerState,
    vid: VolumeId,
    needle_id: NeedleId,
    cookie: Cookie,
    read_deleted: bool,
    request: SourceReadRequest,
) -> Result<
    Option<(Needle, Option<crate::storage::volume::NeedleStreamInfo>)>,
    crate::storage::volume::VolumeError,
> {
    let mut plan =
        crate::storage::store::Store::needle_read_plan(&state.store, vid, needle_id, read_deleted)?;
    let blank = || Needle {
        id: needle_id,
        cookie,
        ..Needle::default()
    };
    let mut n = blank();
    if request.try_meta_first(plan.size()) {
        plan.read_meta(&mut n)?;
        if n.cookie != cookie {
            // The meta read answered the request.
            plan.note_meta_only_success();
            return Ok(None);
        }
        // Without data the record is damaged, which the full read reports.
        let no_data = plan.size().0 > 0 && n.data_size == 0;
        if request.served_from_source(&n) && (request.is_head || !no_data) {
            if request.is_head {
                // HEAD ends here; no payload read will record the success.
                plan.note_meta_only_success();
            }
            let info = plan.into_stream_info(&n);
            return Ok(Some((n, Some(info))));
        }
        // Compressed or a chunk manifest: the payload is needed after all.
        n = blank();
    }
    plan.read_full(&mut n)?;
    if n.cookie != cookie {
        return Ok(None);
    }
    Ok(Some((n, None)))
}

type PendingChunk = std::pin::Pin<
    Box<
        dyn Future<Output = std::io::Result<(bytes::BytesMut, std::io::Result<bytes::Bytes>)>>
            + Send,
    >,
>;

/// A body that streams needle data from the dat file in chunks using pread,
/// avoiding loading the entire payload into memory at once.
struct StreamingBody {
    /// Opened at plan time: it pins the inode the offset was resolved against,
    /// so a vacuum commit mid-stream moves nothing under it.
    source: Arc<crate::storage::volume::NeedleStreamSource>,
    data_offset: u64,
    data_size: u32,
    pos: usize,
    chunk_size: usize,
    data_file_access_control: Arc<crate::storage::volume::DataFileAccessControl>,
    hold_read_lock_for_stream: bool,
    _held_read_lease: Option<crate::storage::volume::DataFileReadLease>,
    io_unavailable: Arc<crate::storage::volume::IoUnavailable>,
    /// Chunk read failures feed the volume's io-error streak, and finishing
    /// the stream clears it — Go readNeedleDataInto parity.
    io_errors: Arc<crate::storage::io_error::IoErrorTracker>,
    /// Pending chunk read; it hands `buf` back with the result.
    pending: Option<PendingChunk>,
    disk: Option<Arc<DiskQueue>>,
    /// Chunk buffer, reclaimed once the previous frame has been written out.
    buf: bytes::BytesMut,
    /// For download throttling — released on drop.
    state: Option<Arc<VolumeServerState>>,
    tracked_bytes: i64,
    needle_id: crate::storage::types::NeedleId,
    /// Checksum stored in the needle tail.
    expected_checksum: u32,
    /// Running checksum over the emitted data.
    crc: CRC,
}

impl http_body::Body for StreamingBody {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        loop {
            // If we have a pending read, poll it
            if let Some(ref mut handle) = self.pending {
                match handle.as_mut().poll(cx) {
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                    std::task::Poll::Ready(result) => {
                        self.pending = None;
                        let result = result.map(|(buf, read)| {
                            self.buf = buf;
                            read
                        });
                        match result {
                            Ok(Ok(chunk)) => {
                                let len = chunk.len();
                                self.crc = self.crc.update(&chunk);
                                self.pos += len;
                                // The last frame is held back until the checksum verifies
                                // (Go parity: readNeedleDataInto). On a mismatch it is
                                // never emitted, so the response ends short of the declared
                                // Content-Length and the reader sees a failed transfer.
                                if self.pos >= self.data_size as usize {
                                    let ok = self.expected_checksum == self.crc.0
                                        || self.expected_checksum == self.crc.legacy_value();
                                    if !ok {
                                        metrics::HANDLER_COUNTER
                                            .with_label_values(&[metrics::ERROR_CRC])
                                            .inc();
                                        return std::task::Poll::Ready(Some(Err(
                                            std::io::Error::new(
                                                std::io::ErrorKind::InvalidData,
                                                format!(
                                                    "needle data checksum {} expected {} for needle {}",
                                                    self.crc.0,
                                                    self.expected_checksum,
                                                    self.needle_id
                                                ),
                                            ),
                                        )));
                                    }
                                    // Hyper may not poll again once Content-Length is
                                    // satisfied, so the read's success is recorded here.
                                    self.io_errors.check_read_write_error(None);
                                }
                                return std::task::Poll::Ready(Some(Ok(http_body::Frame::data(
                                    chunk,
                                ))));
                            }
                            Ok(Err(e)) => {
                                self.io_errors.check_read_write_error(Some(&e));
                                return std::task::Poll::Ready(Some(Err(e)));
                            }
                            Err(e) => {
                                return std::task::Poll::Ready(Some(Err(std::io::Error::other(e))));
                            }
                        }
                    }
                }
            }

            let total = self.data_size as usize;
            if self.pos >= total {
                self.io_errors.check_read_write_error(None);
                return std::task::Poll::Ready(None);
            }

            let chunk_len = std::cmp::min(self.chunk_size, total - self.pos);
            let file_offset = self.data_offset + self.pos as u64;
            let source = self.source.clone();
            let data_file_access_control = self.data_file_access_control.clone();
            let hold_read_lock_for_stream = self.hold_read_lock_for_stream;
            let io_unavailable = self.io_unavailable.clone();
            let mut buf = std::mem::take(&mut self.buf);

            let read = disk_io::run(self.disk.clone(), move || {
                let _lease = if hold_read_lock_for_stream {
                    None
                } else {
                    Some(data_file_access_control.read_lock_queued())
                };
                // Under the lease: a writer marks the volume holding the write lock.
                if let Some(e) = io_unavailable.error() {
                    return (buf, Err(std::io::Error::other(e)));
                }
                buf.resize(chunk_len, 0);
                let read = source
                    .read_exact_at(&mut buf, file_offset)
                    .map(|()| buf.split().freeze());
                (buf, read)
            });

            self.pending = Some(Box::pin(read));
            // Loop back to poll the newly created future
        }
    }
}

impl Drop for StreamingBody {
    fn drop(&mut self) {
        if let Some(ref st) = self.state {
            let new_val = st
                .inflight_download_bytes
                .fetch_sub(self.tracked_bytes, Ordering::Relaxed)
                - self.tracked_bytes;
            metrics::INFLIGHT_DOWNLOAD_SIZE.set(new_val);
            st.download_notify.notify_waiters();
        }
    }
}

// ============================================================================
// URL Parsing
// ============================================================================

/// The pieces a needle URL carries, as Go's `parseURLPath` splits them
/// (`weed/server/common.go:218-249`). Borrowed from the path so the callers
/// that only need one field do not allocate.
///
/// `fid` keeps any `_delta` suffix, exactly like Go: applying the delta is
/// `parse_needle_id_cookie`'s job (Go's `needle.ParsePath`), and the JWT check
/// strips it separately.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NeedlePath<'a> {
    pub vid: &'a str,
    pub fid: &'a str,
    /// Extension including the dot (`.jpg`), or "" when the URL has none.
    pub ext: &'a str,
    /// The trailing display name of the `vid/fid/filename.ext` form only.
    pub filename: Option<&'a str>,
}

/// The request path percent-decoded once, as Go's r.URL.Path. None for a
/// malformed escape, which Go answers 400.
fn decode_path(path: &str) -> Option<String> {
    let mut parts = path.split('%');
    let mut decoded = parts.next()?.as_bytes().to_vec();
    for part in parts {
        decoded.extend(hex::decode(part.get(..2)?).ok()?);
        decoded.extend_from_slice(&part.as_bytes()[2..]);
    }
    Some(String::from_utf8_lossy(&decoded).into_owned())
}

/// Split a needle URL path into volume id, file id, extension and filename.
///
/// Dispatches on the slash count like Go's `parseURLPath`, which is what
/// decides where the extension is taken from:
/// - `/vid/fid/filename.ext` (Go case 3): the filename carries the extension
///   and the fid is left intact.
/// - `/vid/fid.ext` (Go case 2): the extension is split off the fid.
/// - `/vid,fid.ext` (Go's default): the last path segment is split on its first
///   comma, then on its last dot.
///
/// The leading slash is optional, so chunk manifest entries ("3,01637037d6")
/// parse through the same function. Returns `None` for a path with no file id
/// at all — Go's `isVolumeIdOnly` case — since every caller here needs one.
pub(crate) fn parse_needle_path(path: &str) -> Option<NeedlePath<'_>> {
    // Go counts one more slash than this because it keeps the leading one.
    let trimmed = path.trim_start_matches('/');
    match trimmed.matches('/').count() {
        2 => {
            let mut parts = trimmed.splitn(3, '/');
            let vid = parts.next()?;
            let fid = parts.next()?;
            let filename = parts.next()?;
            // Go uses filepath.Ext here, which has no "dot at index 0" guard.
            let ext = filename.rfind('.').map_or("", |dot| &filename[dot..]);
            Some(NeedlePath {
                vid,
                fid,
                ext,
                filename: Some(filename),
            })
        }
        1 => {
            let (vid, fid) = trimmed.split_once('/')?;
            let (fid, ext) = split_extension(fid);
            Some(NeedlePath {
                vid,
                fid,
                ext,
                filename: None,
            })
        }
        _ => {
            // Go looks only after the last slash.
            let segment = trimmed.rsplit_once('/').map_or(trimmed, |(_, last)| last);
            let (vid, fid) = segment.split_once(',')?;
            let (fid, ext) = split_extension(fid);
            Some(NeedlePath {
                vid,
                fid,
                ext,
                filename: None,
            })
        }
    }
}

/// Split a trailing `.ext` off a file id. Go guards this with `dotIndex > 0`,
/// so a file id that is nothing but an extension keeps it and fails to parse
/// later instead of becoming empty here.
fn split_extension(fid: &str) -> (&str, &str) {
    match fid.rfind('.') {
        Some(dot) if dot > 0 => (&fid[..dot], &fid[dot..]),
        _ => (fid, ""),
    }
}

fn comma_file_id_matches(path: &str, needle_id: NeedleId, cookie: Cookie) -> bool {
    let Some((_, fid)) = path.rsplit_once(',') else {
        return false;
    };
    let fid = fid.rsplit_once('.').map_or(fid, |(fid, _)| fid);
    crate::storage::needle::needle::parse_needle_id_cookie(fid)
        .is_ok_and(|parsed| parsed == (needle_id, cookie))
}

/// Extract the file_id string (e.g., "3,01637037d6") from a URL path for JWT validation.
///
/// Go checks the token against `vid + "," + fid` for every URL form, so the comma
/// form is emitted here even when the request used slashes.
fn extract_file_id(path: &str) -> String {
    let Some(parsed) = parse_needle_path(path) else {
        return path.trim_start_matches('/').to_string();
    };
    format!("{},{}", parsed.vid, parsed.fid)
}

fn is_multipart_form_data(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| {
            media_type
                .trim()
                .eq_ignore_ascii_case("multipart/form-data")
        })
}

fn streaming_chunk_size(read_buffer_size_bytes: usize, data_size: usize) -> usize {
    std::cmp::min(
        read_buffer_size_bytes.max(DEFAULT_STREAMING_CHUNK_SIZE),
        data_size.max(1),
    )
}

fn parse_url_path(path: &str) -> Option<(VolumeId, NeedleId, Cookie)> {
    let parsed = parse_needle_path(path)?;
    let vid = VolumeId::parse(parsed.vid).ok()?;
    // parse_needle_id_cookie applies an `_delta` suffix itself (Go ParsePath).
    let (needle_id, cookie) =
        crate::storage::needle::needle::parse_needle_id_cookie(parsed.fid).ok()?;

    Some((vid, needle_id, cookie))
}

// ============================================================================
// Volume Lookup + Proxy/Redirect
// ============================================================================

/// A volume location returned by master lookup.
#[derive(Clone, Debug, Default)]
struct VolumeLocation {
    url: String,
    read_only: bool,
    read_only_can_delete: bool,
    public_url: String,
    grpc_port: u32,
}

impl VolumeLocation {
    fn public_or_url(&self) -> &str {
        if self.public_url.is_empty() {
            &self.url
        } else {
            &self.public_url
        }
    }
}

impl From<master_pb::Location> for VolumeLocation {
    fn from(loc: master_pb::Location) -> Self {
        Self {
            url: loc.url,
            read_only: loc.read_only,
            read_only_can_delete: loc.read_only_can_delete,
            public_url: loc.public_url,
            grpc_port: loc.grpc_port,
        }
    }
}

const LOOKUP_DIAL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Lookups share one master channel, like Go's pooled master connection.
static MASTER_LOOKUP_CHANNEL: std::sync::Mutex<Option<(String, tonic::transport::Channel)>> =
    std::sync::Mutex::new(None);

async fn master_lookup_once(
    channel: tonic::transport::Channel,
    volume_id: u32,
) -> Result<master_pb::LookupVolumeResponse, tonic::Status> {
    master_client(channel)
        .lookup_volume(master_pb::LookupVolumeRequest {
            volume_or_file_ids: vec![volume_id.to_string()],
            ..Default::default()
        })
        .await
        .map(tonic::Response::into_inner)
}

/// Look up volume locations over the master's gRPC port, like Go's
/// operation.LookupVolumeIds: the master's HTTP port need not speak the
/// `[https.client]` scheme. Also returns the master's min_writable_copies
/// (0 unless the volume was grown degraded).
async fn lookup_volume(
    tls: Option<&OutgoingGrpcTlsConfig>,
    master_url: &str,
    volume_id: u32,
) -> Result<(Vec<VolumeLocation>, u32), String> {
    let grpc_addr = parse_grpc_address(master_url)?;
    let cached = MASTER_LOOKUP_CHANNEL
        .lock()
        .unwrap()
        .as_ref()
        .filter(|(addr, _)| *addr == grpc_addr)
        .map(|(_, channel)| channel.clone());
    let cached_result = match cached {
        Some(channel) => Some(master_lookup_once(channel, volume_id).await),
        None => None,
    };
    let resp = match cached_result {
        Some(Ok(resp)) => resp,
        _ => {
            // connect_channel bounds only the TCP connect; a master that
            // stalls in the TLS handshake would hold the request forever.
            let channel = tokio::time::timeout(
                LOOKUP_DIAL_TIMEOUT,
                connect_channel(&grpc_addr, tls, GrpcDialOptions::unary()),
            )
            .await
            .map_err(|_| {
                format!(
                    "lookup connect to master {}: connection timeout",
                    master_url
                )
            })?
            .map_err(|e| format!("lookup connect to master {}: {}", master_url, e))?;
            *MASTER_LOOKUP_CHANNEL.lock().unwrap() = Some((grpc_addr, channel.clone()));
            master_lookup_once(channel, volume_id)
                .await
                .map_err(|e| format!("lookup request failed: {}", e.message()))?
        }
    };
    let mut locations = Vec::new();
    let mut min_writable_copies = 0;
    for found in resp.volume_id_locations {
        // Mirror Go: a per-volume error in an answered lookup (e.g. a missing
        // volume) means "no locations"; only a failed call is an error.
        if !found.error.is_empty() {
            tracing::debug!("volume {} lookup: {}", volume_id, found.error);
        }
        min_writable_copies = min_writable_copies.max(found.min_writable_copies);
        locations.extend(found.locations.into_iter().map(VolumeLocation::from));
    }
    Ok((locations, min_writable_copies))
}

fn grpc_address_for_location(location: &VolumeLocation) -> Result<String, String> {
    let raw = location
        .url
        .trim_start_matches("http://")
        .trim_start_matches("https://");

    if location.grpc_port > 0 {
        let (host, _) = raw
            .rsplit_once(':')
            .ok_or_else(|| format!("cannot parse address: {}", location.url))?;
        return Ok(format!("{}:{}", host, location.grpc_port));
    }

    if let Some(colon_idx) = raw.rfind(':') {
        let port_part = &raw[colon_idx + 1..];
        if let Some(dot_idx) = port_part.rfind('.') {
            let host = &raw[..colon_idx];
            let grpc_port = &port_part[dot_idx + 1..];
            grpc_port
                .parse::<u16>()
                .map_err(|e| format!("invalid grpc port: {}", e))?;
            return Ok(format!("{}:{}", host, grpc_port));
        }

        let port: u16 = port_part
            .parse()
            .map_err(|e| format!("invalid port: {}", e))?;
        let host = &raw[..colon_idx];
        return Ok(format!("{}:{}", host, port as u32 + 10000));
    }

    Err(format!("cannot parse address: {}", location.url))
}

async fn batch_delete_file_ids(
    state: &VolumeServerState,
    file_ids: &[String],
) -> Result<(), String> {
    let mut lookup_cache: HashMap<u32, Vec<VolumeLocation>> = HashMap::new();
    let mut server_to_file_ids: HashMap<String, Vec<String>> = HashMap::new();

    for file_id in file_ids {
        let parsed = crate::storage::needle::needle::FileId::parse(file_id)
            .map_err(|e| format!("chunk delete {}: {}", file_id, e))?;
        let volume_id = parsed.volume_id.0;

        let locations = if let Some(locations) = lookup_cache.get(&volume_id) {
            locations.clone()
        } else {
            let (locations, _) = lookup_volume(
                state.outgoing_grpc_tls.as_ref(),
                &state.current_master().await,
                volume_id,
            )
            .await
            .map_err(|e| format!("chunk delete {}: {}", file_id, e))?;
            if locations.is_empty() {
                return Err(format!("chunk delete {}: file not found", file_id));
            }
            lookup_cache.insert(volume_id, locations.clone());
            locations
        };

        for location in locations {
            let grpc_addr = grpc_address_for_location(&location)
                .map_err(|e| format!("chunk delete {}: {}", file_id, e))?;
            server_to_file_ids
                .entry(grpc_addr)
                .or_default()
                .push(file_id.clone());
        }
    }

    for (grpc_addr, batch) in server_to_file_ids {
        // BatchDelete is unary, but `stream()` is still right: this fan-out has
        // no per-request deadline today, and `unary()` would add a 10 s one.
        let channel = connect_channel(
            &grpc_addr,
            state.outgoing_grpc_tls.as_ref(),
            GrpcDialOptions::stream(),
        )
        .await
        .map_err(|e| format!("batch delete {}: {}", grpc_addr, e))?;
        let mut client = volume_server_client(channel);

        let response = client
            .batch_delete(volume_server_pb::BatchDeleteRequest {
                file_ids: batch.clone(),
                skip_cookie_check: true,
                fsync: false,
                skip_replica_check: false,
                appended_by_ns: 0,
            })
            .await
            .map_err(|e| format!("batch delete {}: {}", grpc_addr, e))?
            .into_inner();

        for result in response.results {
            if !result.error.is_empty() {
                return Err(format!("chunk delete {}: {}", result.file_id, result.error));
            }
            if result.status >= 400 {
                return Err(format!(
                    "chunk delete {}: status {}",
                    result.file_id, result.status
                ));
            }
        }
    }

    Ok(())
}

/// Mirrors Go's checkDeleteReplicas: refuses a delete the master cannot route
/// to every replica, as the HTTP delete path does, so an offline replica does
/// not keep the needle once it returns.
pub(crate) async fn check_delete_replicas(
    state: &VolumeServerState,
    vid: u32,
) -> Result<(), String> {
    let copy_count = {
        let store = state.store.read().unwrap();
        match store.find_volume(VolumeId(vid)) {
            Some((_, v)) => v.super_block().replica_placement.get_copy_count() as u32,
            None => return Ok(()),
        }
    };
    if copy_count <= 1 {
        return Ok(());
    }
    let (locations, min_writable_copies) = lookup_volume(
        state.outgoing_grpc_tls.as_ref(),
        &state.current_master().await,
        vid,
    )
    .await
    .map_err(|e| format!("replicating lookup failed for {}: {}", vid, e))?;
    let copy_count = match min_writable_copies {
        n if n > 0 && n < copy_count => n,
        _ => copy_count,
    };
    let deletable = locations
        .iter()
        .filter(|loc| !loc.read_only || loc.read_only_can_delete)
        .count();
    if deletable < copy_count as usize {
        return Err(format!(
            "replication locations [{}] is less than volume {} replication copy count [{}]",
            deletable, vid, copy_count
        ));
    }
    Ok(())
}

/// `query` with the fields named in `overrides` replaced by their values.
fn override_query_fields(
    query: &str,
    overrides: &[(&str, String)],
    removed: &[&str],
) -> Result<String, String> {
    let mut fields = Vec::new();
    for field in query.split('&').filter(|field| !field.is_empty()) {
        let decoded: Vec<(String, String)> = serde_urlencoded::from_str(field)
            .map_err(|e| format!("parse replication query: {e}"))?;
        if !decoded.iter().any(|(name, _)| {
            overrides.iter().any(|(o, _)| o == name) || removed.contains(&name.as_str())
        }) {
            fields.push(field);
        }
    }
    let encoded = serde_urlencoded::to_string(overrides)
        .map_err(|e| format!("encode replication query: {e}"))?;
    if !encoded.is_empty() {
        fields.push(&encoded);
    }
    Ok(fields.join("&"))
}

/// Bound on one replica forward, from connecting until its response arrives.
/// Without it a silently partitioned peer (packets dropped, no reset) holds the
/// write until TCP gives up, minutes later; with it the forward fails and the
/// writer gets "replication failed" (500). It bounds each forward after the
/// master lookup, not the whole write: the lookup has only the client's connect
/// bound. A forward with a body gets more time, see replica_request_timeout.
pub(crate) const REPLICA_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The slowest link a replica forward's body may cross within its bound, so a
/// large write is not cut off on a link that is merely slower than a LAN.
const REPLICA_MIN_BYTES_PER_SEC: u64 = 1 << 20;

fn replica_request_timeout(body_len: usize) -> std::time::Duration {
    REPLICA_REQUEST_TIMEOUT
        + std::time::Duration::from_millis(
            (body_len as u64).saturating_mul(1000) / REPLICA_MIN_BYTES_PER_SEC,
        )
}

/// How a pooled connection the peer has closed fails a request, depending on
/// when its close reached this side. Mirrors Go's inner resend in
/// `upload_content`.
fn is_stale_connection_error(err: &reqwest::Error) -> bool {
    let mut source = std::error::Error::source(err);
    while let Some(e) = source {
        if let Some(io) = e.downcast_ref::<std::io::Error>()
            && matches!(
                io.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            )
        {
            return true;
        }
        // The close came as an end of the stream: Go's transport calls it EOF.
        if let Some(http) = e.downcast_ref::<hyper::Error>()
            && http.is_incomplete_message()
        {
            return true;
        }
        source = e.source();
    }
    false
}

/// Sends a replica forward, once more on a new connection when the first
/// attempt rode a pooled connection the peer had closed.
async fn send_replica_request(
    request: reqwest::RequestBuilder,
) -> reqwest::Result<reqwest::Response> {
    let resend = request.try_clone();
    let sent = request.send().await;
    match resend {
        Some(resend) if sent.as_ref().is_err_and(is_stale_connection_error) => {
            tracing::debug!("resend replica request: {:?}", sent.err());
            resend.send().await
        }
        _ => sent,
    }
}

fn replica_request(
    client: &reqwest::Client,
    method: axum::http::Method,
    url: &str,
    body_len: usize,
) -> reqwest::RequestBuilder {
    client
        .request(method, url)
        .timeout(replica_request_timeout(body_len))
}

/// The key and file id a write signs each replica forward's JWT with. Reading
/// the body can outlast the incoming JWT, so every forward gets a fresh one for
/// the file id the request was already authorized for. Mirrors Go's
/// `VolumeServer.replicaJwt`.
struct ReplicaJwt {
    signing_key: crate::security::SigningKey,
    expires_after_sec: i64,
    file_id: String,
    chunk_manifest: bool,
}

/// `query` without its `removed` fields. Go decodes a name before it compares.
fn without_query_field(query: &str, removed: &str) -> String {
    query
        .split('&')
        .filter(|field| {
            !serde_urlencoded::from_str::<Vec<(String, String)>>(field)
                .is_ok_and(|decoded| decoded.iter().any(|(name, _)| name == removed))
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// Go's url.Values.Get: the first `name` field, decoded. Go's ParseQuery skips
/// a field holding a ';' or a bad % escape.
fn first_query_value(query: &str, name: &str) -> Option<String> {
    query
        .split('&')
        .filter(|field| {
            !field.contains(';')
                && field.split('%').skip(1).all(|escape| {
                    escape
                        .as_bytes()
                        .get(..2)
                        .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
                })
        })
        .filter_map(|field| serde_urlencoded::from_str::<Vec<(String, String)>>(field).ok())
        .flatten()
        .find_map(|(key, value)| (key == name).then_some(value))
}

/// The headers and query of a delete forward, as Go's `ReplicatedDelete` sends
/// them: the JWT the delete was authorized with is the bearer, also when the
/// client sent it in the query or the `AT` cookie, and replaces the query's.
fn delete_forward(headers: &HeaderMap, query: &str, jwt: Option<&str>) -> (HeaderMap, String) {
    let mut forward = headers.clone();
    forward.remove(header::AUTHORIZATION);
    let Some(value) =
        jwt.and_then(|jwt| header::HeaderValue::from_str(&format!("Bearer {jwt}")).ok())
    else {
        return (forward, query.to_string());
    };
    forward.insert(header::AUTHORIZATION, value);
    (forward, without_query_field(query, "jwt"))
}

/// Go's `ReplicatedDelete` sends a client's JWT to the replicas only over
/// verified HTTPS, and this client verifies every HTTPS peer.
fn delete_authorization_refusal(
    state: &VolumeServerState,
    headers: &HeaderMap,
    replicas: &[VolumeLocation],
) -> Option<String> {
    let replica = replicas.first()?;
    (headers.contains_key(header::AUTHORIZATION) && state.outgoing_http_scheme != "https").then(
        || {
            format!(
                "refusing to forward delete authorization to {} without HTTPS",
                replica.url
            )
        },
    )
}

/// Why a replicated request failed: the peers' errors, and whether a peer
/// refused its forward for lack of upload budget (429 or 503, Go's
/// operation.IsUploadOverloaded), which a write answers with 503.
#[derive(Debug)]
struct ReplicationError {
    message: String,
    overloaded: bool,
    reason: ReplicationFailure,
}

/// The `reason` of a failed replication, as Go's `classifyReplicationError`
/// names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplicationFailure {
    Timeout,
    ConnectionRefused,
    ServerError,
}

impl ReplicationFailure {
    fn of(err: &reqwest::Error) -> Self {
        if err.is_timeout() {
            return Self::Timeout;
        }
        let mut source = std::error::Error::source(err);
        while let Some(e) = source {
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionRefused)
            {
                return Self::ConnectionRefused;
            }
            source = e.source();
        }
        Self::ServerError
    }

    fn label(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::ConnectionRefused => "connection_refused",
            Self::ServerError => "server_error",
        }
    }
}

impl std::fmt::Display for ReplicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<String> for ReplicationError {
    fn from(message: String) -> Self {
        Self {
            message,
            overloaded: false,
            reason: ReplicationFailure::ServerError,
        }
    }
}

/// The other servers a write (or, with `allow_delete`, a delete) of volume
/// `vid` goes to, as the master places it; an error when fewer servers can
/// take it than the volume's copy count.
async fn replica_locations(
    state: &VolumeServerState,
    vid: u32,
    allow_delete: bool,
) -> Result<Vec<VolumeLocation>, String> {
    let (locations, min_writable_copies) = lookup_volume(
        state.outgoing_grpc_tls.as_ref(),
        &state.current_master().await,
        vid,
    )
    .await
    .map_err(|e| format!("lookup volume failed: {}", e))?;

    let copy_count = {
        let store = state.store.read().unwrap();
        store.find_volume(VolumeId(vid)).map_or(1, |(_, v)| {
            v.super_block().replica_placement.get_copy_count() as u32
        })
    };
    // A degraded volume is writable with fewer copies, like Go's
    // getRemoteReplications.
    let copy_count = match min_writable_copies {
        n if n > 0 && n < copy_count => n,
        _ => copy_count,
    };
    let eligible_locations: Vec<_> = locations
        .into_iter()
        .filter(|loc| {
            (!loc.read_only && allow_delete)
                || (!loc.read_only && !allow_delete)
                || (allow_delete && loc.read_only_can_delete)
        })
        .collect();
    if eligible_locations.len() < copy_count as usize {
        return Err(format!(
            "replicating operations [{}] is less than volume {} replication copy count [{}]",
            eligible_locations.len(),
            vid,
            copy_count
        ));
    }

    let self_http = to_http_address(&state.self_url);
    Ok(eligible_locations
        .into_iter()
        .filter(|loc| {
            if (!allow_delete && loc.read_only)
                || (allow_delete && loc.read_only && !loc.read_only_can_delete)
            {
                return false;
            }
            to_http_address(&loc.url) != self_http
                && to_http_address(loc.public_or_url()) != self_http
        })
        .collect())
}

/// The replicas a write was admitted to, which are the ones it is sent to, and
/// the probes it is of those that are silent.
struct AdmittedReplicas {
    locations: Vec<VolumeLocation>,
    probes: Vec<upload_pace::ReplicaProbe>,
}

/// Helper to synchronously replicate a request to peer volume servers. They are
/// looked up here unless the write was admitted to them already. The
/// replication time is observed from `started` when it is given.
async fn do_replicated_request(
    state: &VolumeServerState,
    vid: u32,
    method: axum::http::Method,
    path: &str,
    query: &str,
    headers: &axum::http::HeaderMap,
    body: Option<bytes::Bytes>,
    replica_jwt: Option<&ReplicaJwt>,
    admitted: Option<AdmittedReplicas>,
    started: Option<std::time::Instant>,
) -> Result<(), ReplicationError> {
    let allow_delete = method == axum::http::Method::DELETE;
    let AdmittedReplicas {
        locations: remote_locations,
        probes,
    } = match admitted {
        Some(admitted) => admitted,
        None => AdmittedReplicas {
            locations: replica_locations(state, vid, allow_delete).await?,
            probes: Vec::new(),
        },
    };
    metrics::REPLICATION_TARGETS.observe(remote_locations.len() as f64);
    if remote_locations.is_empty() {
        return Ok(());
    }
    let start = std::time::Instant::now();
    let sent = forward_to_replicas(
        state,
        method,
        path,
        query,
        headers,
        body,
        replica_jwt,
        remote_locations,
        &probes,
    )
    .await;
    let elapsed = start.elapsed().as_secs_f64();
    let operation = if allow_delete { "delete" } else { "write" };
    if let Some(started) = started {
        metrics::REPLICATION_SECONDS
            .with_label_values(&[operation])
            .observe(started.elapsed().as_secs_f64());
    }
    let result = if sent.is_ok() { "success" } else { "failure" };
    metrics::REPLICATION_OPERATIONS
        .with_label_values(&[operation, result])
        .inc();
    if let Err(e) = &sent {
        metrics::REPLICATION_FAILURES
            .with_label_values(&[operation, e.reason.label()])
            .inc();
    }
    if !allow_delete {
        metrics::REQUEST_DURATION
            .with_label_values(&[metrics::WRITE_TO_REPLICAS])
            .observe(elapsed);
        if sent.is_err() {
            metrics::HANDLER_COUNTER
                .with_label_values(&[metrics::ERROR_WRITE_TO_REPLICAS])
                .inc();
        }
    }
    sent
}

/// Sends the request to every one of `remote_locations` and waits for all.
async fn forward_to_replicas(
    state: &VolumeServerState,
    method: axum::http::Method,
    path: &str,
    query: &str,
    headers: &axum::http::HeaderMap,
    body: Option<bytes::Bytes>,
    replica_jwt: Option<&ReplicaJwt>,
    remote_locations: Vec<VolumeLocation>,
    probes: &[upload_pace::ReplicaProbe],
) -> Result<(), ReplicationError> {
    let allow_delete = method == axum::http::Method::DELETE;
    if allow_delete
        && let Some(message) = delete_authorization_refusal(state, headers, &remote_locations)
    {
        return Err(message.into());
    }

    let new_query = override_query_fields(query, &[("type", "replicate".to_string())], &["src"])?;

    let mut futures = Vec::new();
    for loc in remote_locations {
        // Defensively strip a `.grpcPort` suffix in case loc.url carries it
        // (e.g. from an older master); see lookup_volume for the same fix.
        let peer_http = to_http_address(&loc.url);
        let url = normalize_outgoing_http_url(
            &state.outgoing_http_scheme,
            &format!("{}{}?{}", peer_http, path, new_query),
        )?;
        let client = state.http_client.clone();

        let body_len = body.as_ref().map_or(0, |b| b.len());
        let mut req_builder = replica_request(&client, method.clone(), &url, body_len);

        // Forward relevant headers
        if let Some(ct) = headers.get(axum::http::header::CONTENT_TYPE) {
            req_builder = req_builder.header(axum::http::header::CONTENT_TYPE, ct);
        }
        if let Some(ce) = headers.get(axum::http::header::CONTENT_ENCODING) {
            req_builder = req_builder.header(axum::http::header::CONTENT_ENCODING, ce);
        }
        if let Some(md5) = headers.get("Content-MD5") {
            req_builder = req_builder.header("Content-MD5", md5);
        }
        if let Some(crc) = headers.get(CONTENT_CRC32C_HEADER) {
            req_builder = req_builder.header(CONTENT_CRC32C_HEADER, crc);
        }
        if let Some(jwt) = replica_jwt {
            let gen_jwt = if jwt.chunk_manifest {
                crate::security::gen_chunk_manifest_jwt
            } else {
                crate::security::gen_jwt
            };
            let token = gen_jwt(&jwt.signing_key, jwt.expires_after_sec, &jwt.file_id)
                .map_err(|e| format!("sign replica jwt: {}", e))?;
            req_builder = req_builder.bearer_auth(token);
        } else if let Some(auth) = headers.get(axum::http::header::AUTHORIZATION) {
            req_builder = req_builder.header(axum::http::header::AUTHORIZATION, auth);
        }
        for (name, value) in headers
            .iter()
            .filter(|(name, _)| name.as_str().starts_with("seaweed-"))
        {
            req_builder = req_builder.header(name, value);
        }

        if let Some(ref b) = body {
            req_builder = req_builder.body(b.clone());
        }

        futures.push(async move {
            let sent = send_replica_request(req_builder).await;
            // Remember how far behind the replica said it is, so the next
            // client writes for its volumes are refused before anything is
            // appended, or that it did not answer within the forward's bound
            // (Go's noteReplicaAnswer and noteReplicaSilent). A connection that
            // failed says nothing about how fast it is.
            if !allow_delete {
                let now = std::time::Instant::now();
                match &sent {
                    Ok(r) => {
                        let state = r.headers().get(upload_pace::REPLICA_STATE_HEADER);
                        let behind = state
                            .and_then(|v| v.to_str().ok())
                            .map_or(std::time::Duration::ZERO, upload_pace::parse_replica_behind);
                        upload_pace::note_replica_answer(&loc.url, now, behind);
                    }
                    Err(e) if e.is_timeout() && !e.is_connect() && state.upload_pace.enabled() => {
                        let probe = probes.iter().find(|p| p.url() == loc.url);
                        upload_pace::note_replica_silent(&loc.url, now, probe);
                    }
                    Err(_) => {}
                }
            }
            match sent {
                Ok(r)
                    if r.status().is_success()
                        || (allow_delete && r.status() == StatusCode::NOT_FOUND) =>
                {
                    Ok(())
                }
                Ok(r) => {
                    crate::metrics::UPLOAD_ERROR_COUNTER
                        .with_label_values(&[&r.status().as_u16().to_string()])
                        .inc();
                    let overloaded = r.status() == StatusCode::TOO_MANY_REQUESTS
                        || r.status() == StatusCode::SERVICE_UNAVAILABLE;
                    Err(ReplicationError {
                        message: peer_refusal(&url, r).await,
                        overloaded,
                        reason: ReplicationFailure::ServerError,
                    })
                }
                Err(e) => {
                    crate::metrics::UPLOAD_ERROR_COUNTER
                        .with_label_values(&["0"])
                        .inc();
                    Err(ReplicationError {
                        message: format!("{} failed: {}", url, e),
                        overloaded: false,
                        reason: ReplicationFailure::of(&e),
                    })
                }
            }
        });
    }

    use futures::StreamExt;
    let failed: Vec<ReplicationError> = futures::stream::FuturesUnordered::from_iter(futures)
        .filter_map(|sent| async move { sent.err() })
        .collect()
        .await;
    // Go's DistributedOperation fails fast, so its reason is the first failure's.
    let Some(reason) = failed.first().map(|e| e.reason) else {
        return Ok(());
    };
    Err(ReplicationError {
        overloaded: failed.iter().any(|e| e.overloaded),
        reason,
        message: failed
            .into_iter()
            .map(|e| e.message)
            .collect::<Vec<_>>()
            .join(", "),
    })
}

/// A peer's refusal as Go's uploader reports it: with the error of its JSON
/// answer, read within a size and time bound so a stalled peer cannot hold the
/// forward. Callers read the cause there, such as a file id that another
/// needle has.
pub(crate) async fn peer_refusal(url: &str, mut resp: reqwest::Response) -> String {
    const MAX_REFUSAL_BYTES: usize = 64 * 1024;
    const REFUSAL_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
    let status = resp.status();
    let deadline = tokio::time::Instant::now() + REFUSAL_READ_TIMEOUT;
    let mut body = Vec::new();
    while body.len() < MAX_REFUSAL_BYTES {
        match tokio::time::timeout_at(deadline, resp.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                let room = MAX_REFUSAL_BYTES - body.len();
                body.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            _ => break,
        }
    }
    let said = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
        .unwrap_or_default();
    if said.is_empty() {
        format!("{} returned status {}", url, status)
    } else {
        format!("{} returned status {}: {}", url, status, said)
    }
}

/// Extracted request info needed for proxy/redirect (avoids borrowing Request across await).
struct ProxyRequestInfo {
    method: Method,
    original_headers: HeaderMap,
    original_query: String,
    path: String,
}

fn build_proxy_request_info(
    path: &str,
    headers: &HeaderMap,
    query_string: &str,
    method: &Method,
) -> Option<ProxyRequestInfo> {
    parse_needle_path(&decode_path(path)?)?;

    Some(ProxyRequestInfo {
        method: method.clone(),
        original_headers: headers.clone(),
        original_query: query_string.to_string(),
        path: path.to_string(),
    })
}

/// Answers a failed read 404, like Go's `NotFound`.
fn read_not_found() -> Response {
    metrics::FILE_READ_FAILURES.inc();
    metrics::HANDLER_COUNTER
        .with_label_values(&[metrics::ERROR_GET_NOT_FOUND])
        .inc();
    StatusCode::NOT_FOUND.into_response()
}

/// The 404 for a needle or a volume that is not here.
fn read_invalid_needle() -> Response {
    metrics::FILE_READ_INVALID_NEEDLES.inc();
    read_not_found()
}

/// Answers a failed read 500, like Go's `InternalError`.
fn read_internal_error(body: impl IntoResponse) -> Response {
    metrics::FILE_READ_FAILURES.inc();
    metrics::HANDLER_COUNTER
        .with_label_values(&[metrics::ERROR_GET_INTERNAL])
        .inc();
    (StatusCode::INTERNAL_SERVER_ERROR, body).into_response()
}

/// Tells a server that forwarded a read here that this one does not have the
/// volume, like Go's respVolumeNotLocal: the 404 says nothing about the file.
const VOLUME_NOT_LOCAL: &str = "x-volume-not-local";

/// The 404 of a server that does not have the volume.
fn read_volume_not_local() -> Response {
    let mut resp = read_invalid_needle();
    resp.headers_mut()
        .insert(VOLUME_NOT_LOCAL, header::HeaderValue::from_static("true"));
    resp
}

/// The 404 for a volume the master has no other location for.
fn read_volume_no_location() -> Response {
    let mut resp = read_invalid_needle();
    resp.headers_mut().insert(
        VOLUME_NOT_LOCAL,
        header::HeaderValue::from_static("no-location"),
    );
    resp
}

/// Why no other server answered a forwarded read.
enum NotForwarded {
    /// The master listed no other usable server for the volume.
    NoLocation,
    /// Listed servers were exhausted with marked 404s.
    NotLocal,
    /// The lookup failed, or a listed server could not be reached.
    Failed,
}

/// Handle proxy or redirect for a non-local volume read.
async fn proxy_or_redirect_to_target(
    state: &VolumeServerState,
    info: ProxyRequestInfo,
    vid: VolumeId,
) -> Response {
    match forward_read(state, &info, vid).await {
        Ok(resp) => resp,
        // Go: master lookup failure is 500 in proxy mode, 404 for redirect
        Err(NotForwarded::Failed) if state.read_mode == ReadMode::Proxy => read_internal_error(()),
        Err(NotForwarded::NoLocation) => {
            // Go re-checks local presence: the volume can be mounted after
            // the read handler found it absent, and then it is not missing
            // anywhere.
            let held_here = {
                let store = state.store.read().unwrap();
                store.has_volume(vid) || store.has_ec_volume(vid)
            };
            if held_here {
                read_volume_not_local()
            } else {
                read_volume_no_location()
            }
        }
        Err(NotForwarded::Failed) | Err(NotForwarded::NotLocal) => read_volume_not_local(),
    }
}

/// Lets another server that has the volume answer the read, by proxy or redirect.
async fn forward_read(
    state: &VolumeServerState,
    info: &ProxyRequestInfo,
    vid: VolumeId,
) -> Result<Response, NotForwarded> {
    // Look up volume locations from master
    let locations = match lookup_volume(
        state.outgoing_grpc_tls.as_ref(),
        &state.current_master().await,
        vid.0,
    )
    .await
    {
        Ok((locs, _)) => locs,
        Err(e) => {
            tracing::warn!("volume lookup failed for {}: {}", vid.0, e);
            return Err(NotForwarded::Failed);
        }
    };

    // Filter out self, then shuffle remaining
    let mut candidates: Vec<&VolumeLocation> = locations
        .iter()
        .filter(|loc| to_http_address(&loc.url) != to_http_address(&state.self_url))
        .filter(|loc| has_target_host(&state.outgoing_http_scheme, &loc.url))
        .collect();

    let count = |kind| metrics::HANDLER_COUNTER.with_label_values(&[kind]).inc();
    if candidates.is_empty() {
        if !locations.is_empty() {
            count(metrics::EMPTY_READ_PROXY_LOC);
        }
        return Err(NotForwarded::NoLocation);
    }

    // Shuffle for load balancing
    if candidates.len() >= 2 {
        use rand::seq::SliceRandom;
        let mut rng = rand::rng();
        candidates.shuffle(&mut rng);
    }

    if state.read_mode == ReadMode::Redirect {
        count(metrics::READ_REDIRECT_REQ);
        return Ok(redirect_request(
            info,
            candidates[0],
            &state.outgoing_http_scheme,
        ));
    }

    count(metrics::READ_PROXY_REQ);
    // Ask the next server when one is down or does not have the volume.
    let mut failed = false;
    for target in candidates {
        match proxy_request(state, info, target).await {
            Some(resp)
                if resp.status() == StatusCode::NOT_FOUND
                    && resp.headers().contains_key(VOLUME_NOT_LOCAL) => {}
            Some(resp) => return Ok(resp),
            None => failed = true,
        }
    }
    Err(if failed {
        NotForwarded::Failed
    } else {
        NotForwarded::NotLocal
    })
}

/// An empty or malformed peer location cannot be proxied to; skip it so the
/// read falls back to another replica, or 404s when none is usable.
fn has_target_host(scheme: &str, url: &str) -> bool {
    normalize_outgoing_http_url(scheme, &to_http_address(url))
        .ok()
        .and_then(|u| reqwest::Url::parse(&u).ok())
        .is_some_and(|u| u.host_str().is_some_and(|h| !h.is_empty()))
}

/// Hop-by-hop field names that must not be relayed: the fixed set plus every
/// field the header's own Connection values nominate (RFC 9110 7.6.1).
fn hop_by_hop_names(headers: &HeaderMap, extra: &[&str]) -> std::collections::HashSet<String> {
    let mut names: std::collections::HashSet<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|token| token.trim().to_ascii_lowercase())
        .filter(|token| !token.is_empty())
        .collect();
    for fixed in [
        "connection",
        "keep-alive",
        "te",
        "trailer",
        "upgrade",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
    ] {
        names.insert(fixed.to_string());
    }
    for name in extra {
        names.insert(name.to_string());
    }
    names
}

/// The client's query marked proxied=true. Go's query.Set replaces any proxied
/// params the client sent, so a stale proxied=false cannot outrank the marker
/// this hop adds.
fn proxied_query(original_query: &str) -> String {
    let mut query = without_query_field(original_query, "proxied");
    if !query.is_empty() {
        query.push('&');
    }
    query + "proxied=true"
}

/// How long a server may take to start its answer to a forwarded read, as in the
/// Go server: one that is reachable but silent must not hold the read.
const PROXY_RESPONSE_HEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Proxy the request to the target volume server. `None` when it cannot be sent.
async fn proxy_request(
    state: &VolumeServerState,
    info: &ProxyRequestInfo,
    target: &VolumeLocation,
) -> Option<Response> {
    let path = info.path.trim_start_matches('/');
    // Defensively strip a `.grpcPort` suffix in case target.url carries it.
    let target_http = to_http_address(&target.url);

    let raw_target = format!(
        "{}/{}?{}",
        target_http,
        path,
        proxied_query(&info.original_query)
    );
    let target_url = match normalize_outgoing_http_url(&state.outgoing_http_scheme, &raw_target) {
        Ok(url) => url,
        Err(e) => {
            tracing::warn!("proxy target url {} invalid: {}", raw_target, e);
            return None;
        }
    };

    // Build the proxy request, preserving the inbound method (Go parity:
    // a client HEAD must not turn into a GET download at the replica).
    let mut req_builder = state.http_client.request(info.method.clone(), &target_url);

    // Forward the original headers, as Go does — minus hop-by-hop fields.
    // The proxied request carries no body, so this hop's Host and framing
    // must not reach the replica either.
    let hop_by_hop = hop_by_hop_names(
        &info.original_headers,
        &["host", "content-length", "transfer-encoding"],
    );
    for (name, value) in &info.original_headers {
        if hop_by_hop.contains(name.as_str()) {
            continue;
        }
        req_builder = req_builder.header(name.clone(), value.clone());
    }

    let sent = tokio::time::timeout(PROXY_RESPONSE_HEADER_TIMEOUT, req_builder.send())
        .await
        .map_err(|_| format!("no answer within {PROXY_RESPONSE_HEADER_TIMEOUT:?}"))
        .and_then(|sent| sent.map_err(|e| e.to_string()));
    let resp = match sent {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("proxy request to {} failed: {}", target_url, e);
            metrics::HANDLER_COUNTER
                .with_label_values(&[metrics::FAILED_READ_PROXY_REQ])
                .inc();
            return None;
        }
    };

    // Build response, copying headers and body from remote. Hop-by-hop
    // response fields describe the replica hop, not ours — Content-Length
    // stays because it still describes the relayed body.
    let status =
        StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let resp_hop_by_hop = hop_by_hop_names(resp.headers(), &[]);
    let mut response_headers = HeaderMap::new();
    for (name, value) in resp.headers() {
        if name.as_str().eq_ignore_ascii_case("server") || resp_hop_by_hop.contains(name.as_str()) {
            continue;
        }
        response_headers.append(name.clone(), value.clone());
    }

    // Stream the proxy response body instead of buffering it entirely
    let byte_stream = resp.bytes_stream();
    let body = Body::from_stream(byte_stream);

    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    Some(response)
}

/// Return a redirect response to the target volume server.
fn redirect_request(info: &ProxyRequestInfo, target: &VolumeLocation, scheme: &str) -> Response {
    // Defensively strip a `.grpcPort` suffix in case target.url carries it.
    let target_http = to_http_address(&target.url);
    // The client keeps its path and query, jwt and resizing included.
    let raw_target = format!(
        "{}/{}?{}",
        target_http,
        info.path.trim_start_matches('/'),
        proxied_query(&info.original_query)
    );
    let location = match normalize_outgoing_http_url(scheme, &raw_target) {
        Ok(url) => url,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };

    Response::builder()
        .status(StatusCode::MOVED_PERMANENTLY)
        .header("Location", &location)
        .header("Content-Type", "text/html; charset=utf-8")
        .body(Body::from(format!(
            "<a href=\"{}\">Moved Permanently</a>.\n\n",
            location
        )))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

// ============================================================================
// Query parameters
// ============================================================================

#[derive(Deserialize, Default)]
pub struct ReadQueryParams {
    #[serde(rename = "response-content-type")]
    pub response_content_type: Option<String>,
    #[serde(rename = "response-cache-control")]
    pub response_cache_control: Option<String>,
    pub dl: Option<String>,
    #[serde(rename = "readDeleted")]
    pub read_deleted: Option<String>,
    /// cm=false disables chunk manifest expansion (returns raw manifest JSON).
    pub cm: Option<String>,
    /// Image resize width
    pub width: Option<u32>,
    /// Image resize height
    pub height: Option<u32>,
    /// Image resize mode: "fit" or "fill"
    pub mode: Option<String>,
    /// Image crop parameters
    pub crop_x1: Option<u32>,
    pub crop_y1: Option<u32>,
    pub crop_x2: Option<u32>,
    pub crop_y2: Option<u32>,
    /// S3 response passthrough headers
    #[serde(rename = "response-content-encoding")]
    pub response_content_encoding: Option<String>,
    #[serde(rename = "response-expires")]
    pub response_expires: Option<String>,
    #[serde(rename = "response-content-language")]
    pub response_content_language: Option<String>,
    #[serde(rename = "response-content-disposition")]
    pub response_content_disposition: Option<String>,
    /// Pretty print JSON response
    pub pretty: Option<String>,
}

// ============================================================================
// Read Handler (GET/HEAD)
// ============================================================================

/// Called from the method-dispatching store handler with a full Request.
pub async fn get_or_head_handler_from_request(
    State(state): State<Arc<VolumeServerState>>,
    request: Request<Body>,
) -> Response {
    let uri = request.uri().clone();
    let headers = request.headers().clone();

    // Parse query params manually from URI
    let query_params: ReadQueryParams = uri
        .query()
        .and_then(|q| serde_urlencoded::from_str(q).ok())
        .unwrap_or_default();

    get_or_head_handler_inner(state, headers, query_params, request).await
}

pub async fn get_or_head_handler(
    State(state): State<Arc<VolumeServerState>>,
    headers: HeaderMap,
    query: Query<ReadQueryParams>,
    request: Request<Body>,
) -> Response {
    get_or_head_handler_inner(state, headers, query.0, request).await
}

async fn get_or_head_handler_inner(
    state: Arc<VolumeServerState>,
    headers: HeaderMap,
    query: ReadQueryParams,
    request: Request<Body>,
) -> Response {
    // Memory pressure may hold a read and refuse it, so the read JWT is
    // checked before it: a request without a valid one gets the 401
    // read_and_respond would give it, at once. It is checked whenever the
    // monitor runs, not only while it refuses: refusals can start between
    // this check and the one below. read_and_respond checks it again.
    // Mirrors Go's handleGetRequest.
    if state.memory_pressure.monitored() {
        let Some(path) = decode_path(request.uri().path()) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if let Some(resp) = reject_read_jwt(&state, &headers, request.uri(), &path) {
            return resp;
        }
    }
    if let Some(resp) = refuse_for_memory_pressure(
        &state,
        request.method(),
        request.version(),
        declared_body_length(&request),
        request.uri().query(),
        memory_pressure::KIND_READ,
    )
    .await
    {
        if resp.headers().contains_key(header::CONNECTION) {
            hold_unread_body(request);
        }
        return resp;
    }

    let mut reservation = None;
    let response = read_and_respond(state, headers, query, request, &mut reservation).await;
    match reservation {
        Some(reservation) => reservation.hold_until_body_ends(response),
        None => response,
    }
}

/// Answers a GET/HEAD. A read admitted by reserving its size leaves the
/// reservation in `reservation`, for the caller to tie to the reply body.
async fn read_and_respond(
    state: Arc<VolumeServerState>,
    headers: HeaderMap,
    query: ReadQueryParams,
    request: Request<Body>,
    reservation: &mut Option<DownloadReservation>,
) -> Response {
    // `path` is read here; `raw_path` goes on to another server.
    let raw_path = request.uri().path().to_string();
    let Some(path) = decode_path(&raw_path) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let method = request.method().clone();

    if let Some(resp) = reject_read_jwt(&state, &headers, request.uri(), &path) {
        return resp;
    }

    let (vid, needle_id, cookie) = match parse_url_path(&path) {
        Some(parsed) => parsed,
        None => return StatusCode::BAD_REQUEST.into_response(),
    };

    // The RwLockReadGuard must drop before any .await to keep the future Send.
    let has_volume = state.store.read().unwrap().has_volume(vid);
    let has_ec_volume = state.store.read().unwrap().has_ec_volume(vid);

    if !has_volume && !has_ec_volume {
        return proxy_missing_volume(
            &state,
            request.uri(),
            request.headers(),
            &raw_path,
            vid,
            &method,
        )
        .await;
    }

    let reserved = match download_size_to_reserve(&state, vid, needle_id, &method).await {
        Some(size) => match reserve_download(
            &state,
            request.uri(),
            request.headers(),
            &raw_path,
            vid,
            &method,
            size,
        )
        .await
        {
            ControlFlow::Continue(admitted) => {
                *reservation = Some(admitted);
                true
            }
            ControlFlow::Break(resp) => return resp,
        },
        None => false,
    };
    // A reserved read is counted already, so its reply must not count it again.
    let mut track_download = if reserved {
        false
    } else {
        match check_download_limit(
            &state,
            request.uri(),
            request.headers(),
            &raw_path,
            vid,
            &method,
        )
        .await
        {
            ControlFlow::Continue(track_download) => track_download,
            ControlFlow::Break(resp) => return resp,
        }
    };

    let read_deleted = query.read_deleted.as_deref() == Some("true");
    // Go reads Range once and ignores an empty value; a non-UTF-8 byte fails its parse.
    let range = headers
        .get(header::RANGE)
        .map(|v| String::from_utf8_lossy(v.as_bytes()))
        .filter(|r| !r.is_empty());
    let (ext, request_kind) = parse_read_request(&path, range.is_some(), &query, &method);

    // EC volumes always do a full read (no streaming/meta-only).
    let plan = if has_ec_volume && !has_volume {
        read_ec_shard_needle(&state, vid, needle_id, cookie).await
    } else {
        let plan = read_volume_needle(
            &state,
            vid,
            needle_id,
            cookie,
            read_deleted,
            request_kind,
            reservation,
        )
        .await;
        match plan {
            ControlFlow::Continue(plan) => ControlFlow::Continue(plan),
            ControlFlow::Break(Some(resp)) => ControlFlow::Break(resp),
            // ec.encode leaves the shards here or on other servers.
            ControlFlow::Break(None) => {
                // A disk that refuses a read drops its reservation.
                if reserved && reservation.is_none() {
                    track_download = true;
                }
                let has_ec_volume = state.store.read().unwrap().has_ec_volume(vid);
                if !has_ec_volume {
                    return proxy_missing_volume(
                        &state,
                        request.uri(),
                        request.headers(),
                        &raw_path,
                        vid,
                        &method,
                    )
                    .await;
                }
                read_ec_shard_needle(&state, vid, needle_id, cookie).await
            }
        }
    };
    let ReadPlan {
        needle: n,
        strategy,
    } = match plan {
        ControlFlow::Continue(plan) => plan,
        ControlFlow::Break(resp) => return resp,
    };
    // The read serves the record it found, which is larger than the one
    // reserved if the needle was rewritten while the read waited for budget.
    if let Some(reservation) = reservation.as_mut() {
        reservation.charge_up_to(i64::from(n.size.0));
    }
    if has_volume && method == Method::GET {
        if let Some((_, vol)) = state.store.read().unwrap().find_volume(vid) {
            vol.note_client_read();
        }
    }

    let (etag, last_modified_str) = etag_and_last_modified(&n);
    // A Range whose If-Range no longer matches is ignored and the whole
    // content is sent, so a resumed download restarts instead of mixing
    // two versions.
    let range = range.filter(|_| if_range_matches(&headers, &etag, &last_modified_str));
    if let Some(resp) = not_modified_response(&n, &headers, &etag, &last_modified_str) {
        // A request that ends here was answered by the meta read alone.
        if let Some(io_errors) = strategy.io_errors() {
            io_errors.check_read_write_error(None);
        }
        return resp;
    }

    // Chunk manifest expansion needs the full data.
    if n.is_chunk_manifest() && !request_kind.bypass_cm {
        // As in Go, the manifest's reservation is given back before its chunks
        // are read: a chunk on a peer waits for budget there, and two manifests
        // holding the budget each other's chunks need would both time out. The
        // reply is counted by its tracker instead.
        if reservation.take().is_some() {
            track_download = true;
        }
        if let Some(expanded) = try_expand_chunk_manifest(
            &state,
            &n,
            &path,
            &query,
            range.as_deref().filter(|_| method == Method::GET),
            &method,
            track_download,
        )
        .await
        {
            // HEAD, and a Range the manifest path did not answer, apply to the assembled object.
            return match expanded {
                ControlFlow::Continue((data, response_headers)) => buffered_response(
                    &state,
                    range.as_deref(),
                    &method,
                    data,
                    response_headers,
                    track_download,
                ),
                ControlFlow::Break(resp) => resp,
            };
        }
    }
    // If manifest expansion fails (invalid JSON etc.), fall through to raw data

    let (mut response_headers, ext) =
        read_response_headers(&n, &path, &query, &etag, &last_modified_str, ext);

    match strategy {
        ReadStrategy::Stream(info) => {
            return stream_response(&state, info, response_headers, track_download);
        }
        ReadStrategy::HeadFromMeta(info) => {
            return head_from_meta_response(&info, response_headers);
        }
        ReadStrategy::RangeFromSource(info) => {
            let total = info.data_size as i64;
            return match range.as_deref().filter(|r| !ignores_range(r, total)) {
                Some(range) => {
                    range_from_source_response(
                        &state,
                        range,
                        info,
                        response_headers,
                        track_download,
                    )
                    .await
                }
                // The range is dropped or ignored; serve the whole content.
                None => stream_response(&state, info, response_headers, track_download),
            };
        }
        ReadStrategy::Buffered => {}
    }

    let data = match buffered_payload(
        n,
        &headers,
        &query,
        &ext,
        request_kind.has_image_ops,
        request_kind.has_range,
        &mut response_headers,
    )
    .await
    {
        ControlFlow::Continue(data) => data,
        ControlFlow::Break(resp) => return resp,
    };
    // A gzip-stored payload served decoded is held at its decoded length,
    // which is what an unreserved reply counts.
    if let Some(reservation) = reservation.as_mut() {
        reservation.charge_up_to(data.len() as i64);
    }
    buffered_response(
        &state,
        range.as_deref(),
        &method,
        data,
        response_headers,
        track_download,
    )
}

/// How a GET/HEAD reply is produced once the needle is read.
enum ReadStrategy {
    /// Large, served as stored, no range: streamed from the data file.
    Stream(crate::storage::volume::NeedleStreamInfo),
    /// HEAD: answered from the needle meta.
    HeadFromMeta(crate::storage::volume::NeedleStreamInfo),
    /// A range over a payload served as stored: read from the data file.
    RangeFromSource(crate::storage::volume::NeedleStreamInfo),
    /// Everything else, from the needle data in memory.
    Buffered,
}

/// The needle a GET/HEAD resolved to, and how its reply is produced.
struct ReadPlan {
    needle: Needle,
    strategy: ReadStrategy,
}

impl ReadStrategy {
    /// The tracker a terminal meta read reports success to, when the reply
    /// is served from the data file.
    fn io_errors(&self) -> Option<&Arc<crate::storage::io_error::IoErrorTracker>> {
        match self {
            ReadStrategy::Stream(info)
            | ReadStrategy::HeadFromMeta(info)
            | ReadStrategy::RangeFromSource(info) => Some(&info.io_errors),
            ReadStrategy::Buffered => None,
        }
    }
}

/// The 401 reply for a bad read JWT; Go checks it before NewVolumeId, so a
/// bad path with JWT enabled is a 401, not a 400.
fn reject_read_jwt(
    state: &VolumeServerState,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
    path: &str,
) -> Option<Response> {
    let file_id = extract_file_id(path);
    let token = extract_jwt(headers, uri);
    if state
        .guard
        .read()
        .unwrap()
        .check_jwt_for_file(token.as_deref(), &file_id, false)
        .is_err()
    {
        let body = serde_json::json!({"error": "wrong jwt"});
        return Some(
            Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_string(&body).unwrap()))
                .unwrap(),
        );
    }
    None
}

/// The volume is not here: 404, or proxy/redirect to a holder per read_mode.
async fn proxy_missing_volume(
    state: &Arc<VolumeServerState>,
    uri: &axum::http::Uri,
    request_headers: &HeaderMap,
    path: &str,
    vid: VolumeId,
    method: &Method,
) -> Response {
    let query_string = uri.query().unwrap_or("").to_string();
    if is_proxied_query(&query_string)
        || state.read_mode == ReadMode::Local
        || state.current_master().await.is_empty()
    {
        return read_volume_not_local();
    }

    let info = match build_proxy_request_info(path, request_headers, &query_string, method) {
        Some(info) => info,
        None => return read_invalid_needle(),
    };

    proxy_or_redirect_to_target(state, info, vid).await
}

/// Go's `proxied` query param check (loop prevention).
fn is_proxied_query(query_string: &str) -> bool {
    query_string.split('&').any(|kv| kv == "proxied=true")
}

/// Download throttling — Go's checkDownloadLimit + waitForDownloadSlot. Over
/// the limit a GET without its needle's cookie is answered 404
/// (`read_cookie_matches`).
/// `Continue(true)` when the reply must count toward the inflight download bytes.
async fn check_download_limit(
    state: &Arc<VolumeServerState>,
    uri: &axum::http::Uri,
    request_headers: &HeaderMap,
    path: &str,
    vid: VolumeId,
    method: &Method,
) -> ControlFlow<Response, bool> {
    if state.concurrent_download_limit <= 0 {
        return ControlFlow::Continue(false);
    }
    let timeout = state.inflight_download_data_timeout;
    let deadline = tokio::time::Instant::now() + timeout;

    let current = state.inflight_download_bytes.load(Ordering::Relaxed);
    if current > state.concurrent_download_limit {
        if method == Method::GET && !read_cookie_matches(state, uri).await {
            return ControlFlow::Break(read_not_found());
        }
        metrics::HANDLER_COUNTER
            .with_label_values(&[metrics::DOWNLOAD_LIMIT_COND])
            .inc();

        // Go tries proxy to replica once before the wait loop
        // (checkDownloadLimit); it does not retry on each wakeup.
        if let Some(resp) =
            proxy_read_to_replica(state, uri, request_headers, path, vid, method).await
        {
            return ControlFlow::Break(resp);
        }

        // Blocking wait loop (Go's waitForDownloadSlot)
        loop {
            let notified = state.download_notify.notified();
            if state.inflight_download_bytes.load(Ordering::Relaxed)
                <= state.concurrent_download_limit
            {
                break;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return ControlFlow::Break(json_error_with_query(
                    StatusCode::TOO_MANY_REQUESTS,
                    "download limit exceeded",
                    uri.query(),
                ));
            }
        }
    }
    ControlFlow::Continue(true)
}

/// Go's tryProxyToReplica: a read over the download limit is sent to a
/// replica when the read mode allows it, the request was not proxied already
/// and the volume is replicated. `None` when the read stays here, also when no
/// replica answers it.
async fn proxy_read_to_replica(
    state: &Arc<VolumeServerState>,
    uri: &axum::http::Uri,
    request_headers: &HeaderMap,
    path: &str,
    vid: VolumeId,
    method: &Method,
) -> Option<Response> {
    let query_string = uri.query().unwrap_or("");
    let should_try_replica = state.read_mode != ReadMode::Local
        && !is_proxied_query(query_string)
        && !state.current_master().await.is_empty()
        && {
            let store = state.store.read().unwrap();
            store
                .find_volume(vid)
                .is_some_and(|(_, vol)| vol.super_block().replica_placement.has_replication())
        };
    if !should_try_replica {
        return None;
    }
    let info = build_proxy_request_info(path, request_headers, query_string, method)?;
    forward_read(state, &info, vid).await.ok()
}

/// Go's downloadSizeToReserve: the needle map size a GET will hold, when it
/// is known before the read: a download limit is set and the needle is in a
/// local volume. Everything else (HEAD, EC volumes, a volume this server does
/// not hold, a missing or deleted needle) takes the unreserved path, which
/// answers it as before.
async fn download_size_to_reserve(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
    method: &Method,
) -> Option<i64> {
    if state.concurrent_download_limit <= 0 || method != Method::GET {
        return None;
    }
    let (_, volume) = state.store.read().unwrap().find_volume(vid)?;
    // The lookup takes the data file's read lock, so like the read itself it
    // runs off the async workers.
    let size = disk_io::run(volume.disk(), move || volume.lookup_needle(needle_id))
        .await
        .ok()?
        .ok()??;
    (size.0 > 0).then_some(i64::from(size.0))
}

/// Go's reserveDownload: adds `size` to the inflight download bytes once the
/// budget admits it (`upload_admits`), in the same atomic update that checks
/// it, so reads arriving together cannot all pass a check none of them is
/// counted in yet. Over budget a read without its needle's cookie is answered
/// 404 (`read_cookie_matches`); any other is sent to a replica once when there
/// is one, else it waits up to -inflightDownloadDataTimeout and is answered
/// 429, as `check_download_limit` does.
async fn reserve_download(
    state: &Arc<VolumeServerState>,
    uri: &axum::http::Uri,
    request_headers: &HeaderMap,
    path: &str,
    vid: VolumeId,
    method: &Method,
    size: i64,
) -> ControlFlow<Response, DownloadReservation> {
    let limit = state.concurrent_download_limit;
    let deadline = tokio::time::Instant::now() + state.inflight_download_data_timeout;
    let mut waited = false;
    loop {
        // Created before the check, so a release in between still wakes it.
        let notified = state.download_notify.notified();
        let mut in_flight = state.inflight_download_bytes.load(Ordering::Acquire);
        // upload_admits admits only a sum within the limit, or any size when
        // nothing is in flight, so the addition cannot overflow.
        while upload_admits(in_flight, size, limit) {
            match state.inflight_download_bytes.compare_exchange_weak(
                in_flight,
                in_flight + size,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    metrics::INFLIGHT_DOWNLOAD_SIZE.set(in_flight + size);
                    return ControlFlow::Continue(DownloadReservation {
                        state: state.clone(),
                        bytes: size,
                    });
                }
                Err(actual) => in_flight = actual,
            }
        }
        metrics::INFLIGHT_DOWNLOAD_SIZE.set(in_flight);
        if !waited {
            waited = true;
            if !read_cookie_matches(state, uri).await {
                return ControlFlow::Break(read_not_found());
            }
            metrics::HANDLER_COUNTER
                .with_label_values(&[metrics::DOWNLOAD_LIMIT_COND])
                .inc();
            if let Some(resp) =
                proxy_read_to_replica(state, uri, request_headers, path, vid, method).await
            {
                return ControlFlow::Break(resp);
            }
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return ControlFlow::Break(json_error_with_query(
                StatusCode::TOO_MANY_REQUESTS,
                "download limit exceeded",
                uri.query(),
            ));
        }
    }
}

/// Go's readCookieMatches: reads the needle's header and reports whether
/// `uri` names it with its cookie. A read the budget refuses checks this
/// first, so a request without the cookie is answered 404 as an admitted one
/// is, and its status does not tell it that the needle exists or whether its
/// size fits. Only the header is read, since the payload has no room in the
/// budget. A missing needle reports false, also a 404; a request it cannot
/// tell, a malformed path or a volume this server does not hold, reports true.
async fn read_cookie_matches(state: &Arc<VolumeServerState>, uri: &axum::http::Uri) -> bool {
    let Some((vid, needle_id, cookie)) = decode_path(uri.path()).and_then(|p| parse_url_path(&p))
    else {
        return true;
    };
    let Some((_, volume)) = state.store.read().unwrap().find_volume(vid) else {
        return true;
    };
    let read_deleted = uri
        .query()
        .and_then(|q| serde_urlencoded::from_str::<ReadQueryParams>(q).ok())
        .and_then(|q| q.read_deleted)
        .as_deref()
        == Some("true");
    match disk_io::run(volume.disk(), move || {
        volume.read_needle_header(needle_id, read_deleted)
    })
    .await
    {
        Ok(Ok(n)) => n.cookie == cookie,
        Ok(Err(
            crate::storage::volume::VolumeError::NotFound
            | crate::storage::volume::VolumeError::Deleted,
        )) => false,
        _ => true,
    }
}

/// The URL extension, and how the reply may be served.
fn parse_read_request(
    path: &str,
    has_range: bool,
    query: &ReadQueryParams,
    method: &Method,
) -> (String, SourceReadRequest) {
    let ext = extract_extension_from_path(path);
    // Go checks resize and crop extensions separately: resize supports .webp, crop does not.
    let request_kind = SourceReadRequest {
        is_head: method == Method::HEAD,
        has_range,
        has_image_ops: has_image_ops(&ext, query),
        may_have_image_ops: ext.is_empty() && has_image_ops(".jpg", query),
        bypass_cm: query.cm.as_deref() == Some("false"),
    };
    (ext, request_kind)
}

/// Full read from an EC volume; there is no streaming for EC.
async fn read_ec_shard_needle(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
    cookie: Cookie,
) -> ControlFlow<Response, ReadPlan> {
    // The distributed read does a local-first pass in its Snapshot phase, so
    // calling it directly covers both the all-local fast case and the
    // peer-fetch + reconstruct case without reading local intervals twice.
    let read = crate::server::store_ec::read_ec_shard_needle_or_miss(state, vid, needle_id).await;
    let n = match read {
        Ok(Ok(ec_needle)) => ec_needle,
        Ok(Err(crate::server::store_ec::EcMiss::Deleted)) => {
            return ControlFlow::Break(read_not_found());
        }
        Ok(Err(crate::server::store_ec::EcMiss::VolumeNotFound)) => {
            return ControlFlow::Break(read_volume_not_local());
        }
        Ok(Err(_)) => return ControlFlow::Break(read_invalid_needle()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return ControlFlow::Break(read_invalid_needle());
        }
        Err(e) => return ControlFlow::Break(read_internal_error(format!("ec read: {}", e))),
    };

    // Validate cookie (matches Go behavior after ReadEcShardNeedle)
    if n.cookie != cookie {
        return ControlFlow::Break(read_not_found());
    }
    ControlFlow::Continue(ReadPlan {
        needle: n,
        strategy: ReadStrategy::Buffered,
    })
}

/// Reads a regular volume's needle off the store lock, meta-only when the
/// reply can be served from the data file. The read holds `reservation`
/// until it ends, also when the client leaves first, as Go's handler does.
async fn read_volume_needle(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
    cookie: Cookie,
    read_deleted: bool,
    request_kind: SourceReadRequest,
    reservation: &mut Option<DownloadReservation>,
) -> ControlFlow<Option<Response>, ReadPlan> {
    let has_range = request_kind.has_range;
    let is_head = request_kind.is_head;

    let read_state = state.clone();
    let held = reservation.take();
    let volume = state.store.read().unwrap().find_volume(vid);
    let disk = volume.and_then(|(_, volume)| volume.disk());
    let read = disk_io::run(disk, move || {
        let read = read_needle_for_get(
            &read_state,
            vid,
            needle_id,
            cookie,
            read_deleted,
            request_kind,
        );
        (read, held)
    })
    .await
    .map(|(read, held)| {
        *reservation = held;
        read
    });
    let (n, stream_info) = match read {
        Ok(Ok(Some(found))) => found,
        // Cookie mismatch
        Ok(Ok(None)) => return ControlFlow::Break(Some(read_not_found())),
        Ok(Err(_)) | Err(_) if !state.store.read().unwrap().has_volume(vid) => {
            return ControlFlow::Break(None);
        }
        Ok(Err(crate::storage::volume::VolumeError::NotFound)) => {
            return ControlFlow::Break(Some(read_invalid_needle()));
        }
        Ok(Err(crate::storage::volume::VolumeError::Deleted)) => {
            return ControlFlow::Break(Some(read_not_found()));
        }
        Ok(Err(e)) => {
            return ControlFlow::Break(Some(read_internal_error(format!("read error: {}", e))));
        }
        Err(e) => {
            return ControlFlow::Break(Some(read_internal_error(format!("read error: {}", e))));
        }
    };

    // Stream info is only returned for a reply served from the data file.
    let can_direct_source_read = stream_info.is_some() && request_kind.direct(&n);

    let can_stream =
        can_direct_source_read && n.data_size > STREAMING_THRESHOLD && !has_range && !is_head;
    // HEAD is meta-only when served_from_source loaded no payload. A compressed
    // needle, or a chunk manifest without cm=false, is read in full.
    let can_handle_head_from_meta = stream_info.is_some() && is_head;
    let can_handle_range_from_source = can_direct_source_read && has_range;

    let strategy = match stream_info {
        Some(info) if can_stream => ReadStrategy::Stream(info),
        Some(info) if can_handle_head_from_meta => ReadStrategy::HeadFromMeta(info),
        Some(info) if can_handle_range_from_source => ReadStrategy::RangeFromSource(info),
        _ => ReadStrategy::Buffered,
    };
    ControlFlow::Continue(ReadPlan {
        needle: n,
        strategy,
    })
}

/// The ETag, and Last-Modified in RFC 1123 format.
fn etag_and_last_modified(n: &Needle) -> (String, Option<String>) {
    let etag = format!("\"{}\"", n.etag());
    let last_modified_str = if n.last_modified > 0 {
        use chrono::{TimeZone, Utc};
        Utc.timestamp_opt(n.last_modified as i64, 0)
            .single()
            .map(|dt| dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string())
    } else {
        None
    };
    (etag, last_modified_str)
}

/// The 304 reply, if a conditional header matches.
fn not_modified_response(
    n: &Needle,
    headers: &HeaderMap,
    etag: &str,
    last_modified_str: &Option<String>,
) -> Option<Response> {
    let not_modified = || {
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut()
            .insert(header::ETAG, etag.parse().unwrap());
        if let Some(lm) = last_modified_str {
            resp.headers_mut()
                .insert(header::LAST_MODIFIED, lm.parse().unwrap());
        }
        resp
    };

    // If-Modified-Since applies only when there is no If-None-Match (RFC 9110 13.2.2).
    if headers.contains_key(header::IF_NONE_MATCH) {
        let inm = headers
            .get_all(header::IF_NONE_MATCH)
            .iter()
            .map(|v| v.to_str().unwrap_or(""))
            .collect::<Vec<_>>()
            .join(",");
        return etag_list_matches(&inm, etag).then(not_modified);
    }

    if n.last_modified > 0
        && let Some(ims_str) = headers
            .get(header::IF_MODIFIED_SINCE)
            .and_then(|v| v.to_str().ok())
    {
        // Parse HTTP date format: "Mon, 02 Jan 2006 15:04:05 GMT"
        if let Ok(ims_time) =
            chrono::NaiveDateTime::parse_from_str(ims_str, "%a, %d %b %Y %H:%M:%S GMT")
            && (n.last_modified as i64) <= ims_time.and_utc().timestamp()
        {
            return Some(not_modified());
        }
    }
    None
}

/// If-Range (RFC 9110 13.1.5): an entity-tag by strong comparison, or a date
/// equal to Last-Modified. The response etag here is always a strong tag.
fn if_range_matches(headers: &HeaderMap, etag: &str, last_modified_str: &Option<String>) -> bool {
    let Some(raw) = headers.get(header::IF_RANGE) else {
        return true;
    };
    let Ok(if_range) = raw.to_str() else {
        return false;
    };
    let if_range = if_range.trim();
    if if_range.is_empty() {
        return true;
    }
    if if_range.starts_with('"') || if_range.starts_with("W/") {
        return if_range == etag;
    }
    let Ok(date) = httpdate::parse_http_date(if_range) else {
        return false;
    };
    last_modified_str
        .as_deref()
        .and_then(|lm| httpdate::parse_http_date(lm).ok())
        .is_some_and(|lm| date == lm)
}

/// Weak comparison against "*" or a comma-separated entity-tag list (RFC 9110 13.1.2).
fn etag_list_matches(header: &str, etag: &str) -> bool {
    if header.trim() == "*" {
        return true;
    }
    let etag = etag.trim_matches('"');
    split_etag_list(header).into_iter().any(|tag| {
        let tag = tag.trim();
        let tag = tag.strip_prefix("W/").unwrap_or(tag);
        // Empty list elements are ignored, so padding like a trailing
        // comma cannot match an empty opaque tag.
        !tag.is_empty() && tag.trim_matches('"') == etag
    })
}

/// Splits an entity-tag list on the commas between tags; a comma inside a
/// quoted opaque tag does not split.
fn split_etag_list(header: &str) -> Vec<&str> {
    let mut tags = Vec::new();
    let (mut start, mut quoted) = (0, false);
    for (i, b) in header.bytes().enumerate() {
        match b {
            b'"' => quoted = !quoted,
            b',' if !quoted => {
                tags.push(&header[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    tags.push(&header[start..]);
    tags
}

/// Whether a pair, named without `Seaweed-`, would frame the reply or control
/// its connection. Such a pair is neither stored nor returned.
fn is_framing_pair(name: &str) -> bool {
    static NAMES: std::sync::LazyLock<std::collections::HashSet<String>> =
        std::sync::LazyLock::new(|| {
            hop_by_hop_names(
                &HeaderMap::new(),
                &["content-length", "content-range", "transfer-encoding"],
            )
        });
    NAMES.contains(&name.to_ascii_lowercase())
}

fn insert_pair_headers(n: &Needle, response_headers: &mut HeaderMap) {
    if n.has_pairs()
        && !n.pairs.is_empty()
        && let Ok(pair_map) =
            serde_json::from_slice::<std::collections::HashMap<String, String>>(&n.pairs)
    {
        for (k, v) in &pair_map {
            if let (Ok(hname), Ok(hval)) = (
                axum::http::HeaderName::from_bytes(k.as_bytes()),
                axum::http::HeaderValue::from_str(v),
            ) && !is_framing_pair(hname.as_str())
            {
                response_headers.insert(hname, hval);
            }
        }
    }
}

/// The 200 reply headers, and the extension, which falls back to the stored name's.
fn read_response_headers(
    n: &Needle,
    path: &str,
    query: &ReadQueryParams,
    etag: &str,
    last_modified_str: &Option<String>,
    ext: String,
) -> (HeaderMap, String) {
    let mut response_headers = HeaderMap::new();
    response_headers.insert(header::ETAG, etag.parse().unwrap());

    // H1: Emit pairs as response headers
    insert_pair_headers(n, &mut response_headers);

    // H8: Use needle stored name when URL path has no filename (only vid,fid)
    let mut filename = extract_filename_from_path(path);
    let mut ext = ext;
    if n.name_size > 0 && filename.is_empty() {
        filename = String::from_utf8_lossy(&n.name).to_string();
        if ext.is_empty()
            && let Some(dot_pos) = filename.rfind('.')
        {
            ext = filename[dot_pos..].to_lowercase();
        }
    }

    // H6: Determine Content-Type: filter application/octet-stream, use mime_guess
    // For chunk manifests, skip extension-based MIME override — use stored MIME as-is (Go parity)
    let content_type = if n.is_chunk_manifest() {
        // Chunk manifests: use stored MIME but filter application/octet-stream (Go L334)
        if !n.mime.is_empty() {
            let mt = String::from_utf8_lossy(&n.mime).to_string();
            if mt.starts_with("application/octet-stream") {
                None
            } else {
                Some(mt)
            }
        } else {
            None
        }
    } else {
        // Get MIME from needle, but filter out application/octet-stream
        let needle_mime = if !n.mime.is_empty() {
            let mt = String::from_utf8_lossy(&n.mime).to_string();
            if mt.starts_with("application/octet-stream") {
                String::new()
            } else {
                mt
            }
        } else {
            String::new()
        };

        if !needle_mime.is_empty() {
            Some(needle_mime)
        } else {
            // Fall through to extension-based detection
            let detect_ext = if !ext.is_empty() {
                ext.clone()
            } else if !filename.is_empty() {
                if let Some(dot_pos) = filename.rfind('.') {
                    filename[dot_pos..].to_lowercase()
                } else {
                    String::new()
                }
            } else {
                String::new()
            };
            if !detect_ext.is_empty() {
                mime_guess::from_ext(detect_ext.trim_start_matches('.'))
                    .first()
                    .map(|m| m.to_string())
            } else {
                None // Omit Content-Type entirely
            }
        }
    };
    // Every value below can come straight from the query string, so none of
    // them may be unwrapped: `?response-cache-control=%0Aevil` decodes to a
    // value with a newline, `HeaderValue::from_str` rejects it, and the unwrap
    // would panic the connection task. An invalid `response-content-type`
    // falls back to the needle MIME rather than dropping Content-Type.
    if let Some(hval) = query
        .response_content_type
        .as_ref()
        .and_then(|ct| ct.parse::<header::HeaderValue>().ok())
    {
        response_headers.insert(header::CONTENT_TYPE, hval);
    } else if let Some(ref ct) = content_type
        && let Ok(hval) = ct.parse()
    {
        response_headers.insert(header::CONTENT_TYPE, hval);
    }

    // Cache-Control override from query param
    if let Some(ref cc) = query.response_cache_control
        && let Ok(hval) = cc.parse()
    {
        response_headers.insert(header::CACHE_CONTROL, hval);
    }

    // S3 response passthrough headers
    if let Some(ref ce) = query.response_content_encoding
        && let Ok(hval) = ce.parse()
    {
        response_headers.insert(header::CONTENT_ENCODING, hval);
    }
    if let Some(ref exp) = query.response_expires
        && let Ok(hval) = exp.parse()
    {
        response_headers.insert(header::EXPIRES, hval);
    }
    if let Some(ref cl) = query.response_content_language
        && let Ok(hval) = cl.parse()
    {
        response_headers.insert("Content-Language", hval);
    }
    if let Some(ref cd) = query.response_content_disposition
        && let Ok(hval) = cd.parse()
    {
        response_headers.insert(header::CONTENT_DISPOSITION, hval);
    }

    // Last-Modified
    if let Some(lm) = last_modified_str {
        response_headers.insert(header::LAST_MODIFIED, lm.parse().unwrap());
    }

    // H7: Content-Disposition — inline by default, attachment only when dl is truthy
    // Only set if not already set by response-content-disposition query param
    if !response_headers.contains_key(header::CONTENT_DISPOSITION) && !filename.is_empty() {
        let disposition_type = if let Some(ref dl_val) = query.dl {
            if parse_go_bool(dl_val).unwrap_or(false) {
                "attachment"
            } else {
                "inline"
            }
        } else {
            "inline"
        };
        let disposition = format_content_disposition(disposition_type, &filename);
        if let Ok(hval) = disposition.parse() {
            response_headers.insert(header::CONTENT_DISPOSITION, hval);
        }
    }
    (response_headers, ext)
}

/// Streaming path: large uncompressed files.
fn stream_response(
    state: &Arc<VolumeServerState>,
    info: crate::storage::volume::NeedleStreamInfo,
    mut response_headers: HeaderMap,
    track_download: bool,
) -> Response {
    response_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    response_headers.insert(
        header::CONTENT_LENGTH,
        info.data_size.to_string().parse().unwrap(),
    );

    let tracked_bytes = info.data_size as i64;
    let tracking_state = if track_download {
        let new_val = state
            .inflight_download_bytes
            .fetch_add(tracked_bytes, Ordering::Relaxed)
            + tracked_bytes;
        metrics::INFLIGHT_DOWNLOAD_SIZE.set(new_val);
        Some(state.clone())
    } else {
        None
    };

    let streaming = StreamingBody {
        source: Arc::new(info.source),
        data_offset: info.data_file_offset,
        data_size: info.data_size,
        pos: 0,
        chunk_size: streaming_chunk_size(state.read_buffer_size_bytes, info.data_size as usize),
        _held_read_lease: if state.has_slow_read {
            None
        } else {
            Some(info.data_file_access_control.read_lock())
        },
        data_file_access_control: info.data_file_access_control,
        hold_read_lock_for_stream: !state.has_slow_read,
        io_unavailable: info.io_unavailable,
        io_errors: info.io_errors,
        pending: None,
        disk: match info.disk {
            Some(disk) if !state.has_slow_read => Some(disk.of_locked_reads()),
            disk => disk,
        },
        buf: bytes::BytesMut::new(),
        state: tracking_state,
        tracked_bytes,
        needle_id: info.needle_id,
        expected_checksum: info.checksum,
        crc: CRC(0),
    };

    let body = Body::new(streaming);
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    *resp.headers_mut() = response_headers;
    resp
}

/// HEAD from the needle meta: Content-Length is the stored data size.
fn head_from_meta_response(
    info: &crate::storage::volume::NeedleStreamInfo,
    mut response_headers: HeaderMap,
) -> Response {
    response_headers.insert(
        header::CONTENT_LENGTH,
        info.data_size.to_string().parse().unwrap(),
    );
    (StatusCode::OK, response_headers).into_response()
}

/// A range over a payload served as stored, read from the data file.
async fn range_from_source_response(
    state: &Arc<VolumeServerState>,
    range_str: &str,
    info: crate::storage::volume::NeedleStreamInfo,
    response_headers: HeaderMap,
    track_download: bool,
) -> Response {
    let range_str = range_str.to_string();
    let tracking = track_download.then(|| state.clone());
    let chunk_size = streaming_chunk_size(state.read_buffer_size_bytes, info.data_size as usize);
    disk_io::run(info.disk.clone(), move || {
        handle_range_request_from_source(&range_str, info, response_headers, tracking, chunk_size)
    })
    .await
    .unwrap_or_else(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("range read error: {}", e),
        )
            .into_response()
    })
}

/// The needle data, decompressed and image-processed as the request needs.
async fn buffered_payload(
    n: Needle,
    headers: &HeaderMap,
    query: &ReadQueryParams,
    ext: &str,
    needs_image_ops: bool,
    has_range: bool,
    response_headers: &mut HeaderMap,
) -> ControlFlow<Response, Vec<u8>> {
    // Handle compressed data: if needle is compressed, either pass through or decompress
    let is_compressed = n.is_compressed();
    let mut data = n.data;

    // Image operations must decompress first regardless of Accept-Encoding.
    if is_compressed {
        if needs_image_ops {
            // Always decompress for image operations (Go decompresses before resize/crop)
            match maybe_decompress_gzip(&data) {
                Ok(decompressed) => data = decompressed,
                Err(GunzipError::TooLarge) => {
                    return ControlFlow::Break(
                        (
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "compressed object exceeds decompression limit",
                        )
                            .into_response(),
                    );
                }
                Err(GunzipError::Decode) => {} // not valid gzip; keep raw bytes
            }
        } else {
            let accept_encoding = headers
                .get(header::ACCEPT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            // A range is over the decoded bytes, so only a whole read passes gzip through.
            if !has_range
                && accept_encoding.contains("gzip")
                && data.len() >= 2
                && data[0] == 0x1f
                && data[1] == 0x8b
            {
                // Go checks IsGzippedContent (magic bytes 0x1f 0x8b) before
                // setting Content-Encoding: gzip
                response_headers.insert(header::CONTENT_ENCODING, "gzip".parse().unwrap());
            } else {
                // Decompress for client
                match maybe_decompress_gzip(&data) {
                    Ok(decompressed) => data = decompressed,
                    Err(GunzipError::TooLarge) => {
                        return ControlFlow::Break(
                            (
                                StatusCode::PAYLOAD_TOO_LARGE,
                                "compressed object exceeds decompression limit",
                            )
                                .into_response(),
                        );
                    }
                    Err(GunzipError::Decode) => {} // not valid gzip; keep raw bytes
                }
            }
        }
    }

    // Image crop and resize — Go checks extensions separately per operation.
    // Crop: .png .jpg .jpeg .gif (no .webp). Resize: .png .jpg .jpeg .gif .webp.
    if is_image_crop_ext(ext) {
        data = maybe_crop_image(&data, ext, query).await;
    }
    if is_image_resize_ext(ext) {
        data = maybe_resize_image(&data, ext, query).await;
    }
    ControlFlow::Continue(data)
}

/// The buffered reply over the payload, whole or a range.
fn buffered_response(
    state: &Arc<VolumeServerState>,
    range: Option<&str>,
    method: &Method,
    data: Vec<u8>,
    mut response_headers: HeaderMap,
    track_download: bool,
) -> Response {
    response_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());

    // HEAD before Range (Go's writeResponseContent order).
    if method == Method::HEAD {
        response_headers.insert(
            header::CONTENT_LENGTH,
            data.len().to_string().parse().unwrap(),
        );
        return (StatusCode::OK, response_headers).into_response();
    }

    if let Some(range) = range.filter(|r| !ignores_range(r, data.len() as i64)) {
        return handle_range_request(
            range,
            &data,
            response_headers,
            track_download.then(|| state.clone()),
        );
    }

    finalize_bytes_response(
        StatusCode::OK,
        response_headers,
        data,
        track_download.then(|| state.clone()),
    )
}

/// Handle HTTP Range requests. Returns 206 Partial Content or 416 Range Not Satisfiable.
#[derive(Clone, Copy, Debug)]
struct HttpRange {
    start: i64,
    length: i64,
}

// Returned when the first-byte-pos of every byte-range-spec is at or past the content size.
const RANGE_NO_OVERLAP: &str = "invalid range: failed to overlap";

fn parse_range_header(s: &str, size: i64) -> Result<Vec<HttpRange>, &'static str> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    const PREFIX: &str = "bytes=";
    if !s.starts_with(PREFIX) {
        return Err("invalid range");
    }
    let mut ranges = Vec::new();
    let mut no_overlap = false;
    for part in s[PREFIX.len()..].split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some(pos) = part.find('-') else {
            return Err("invalid range");
        };
        let start_str = part[..pos].trim();
        let end_str = part[pos + 1..].trim();
        let mut r = HttpRange {
            start: 0,
            length: 0,
        };
        if start_str.is_empty() {
            // suffix-length must be a non-negative integer (RFC 7233 Section 2.1)
            if end_str.is_empty() || end_str.starts_with('-') {
                return Err("invalid range");
            }
            let mut i = end_str.parse::<i64>().map_err(|_| "invalid range")?;
            if i < 0 {
                return Err("invalid range");
            }
            if i > size {
                i = size;
            }
            r.start = size - i;
            if r.start >= size {
                // a zero-length suffix selects no bytes, so it does not overlap
                no_overlap = true;
                continue;
            }
            r.length = size - r.start;
        } else {
            let i = start_str.parse::<i64>().map_err(|_| "invalid range")?;
            if i < 0 {
                return Err("invalid range");
            }
            if i >= size {
                no_overlap = true;
                continue;
            }
            r.start = i;
            if end_str.is_empty() {
                r.length = size - r.start;
            } else {
                let mut i = end_str.parse::<i64>().map_err(|_| "invalid range")?;
                if r.start > i {
                    return Err("invalid range");
                }
                if i >= size {
                    i = size - 1;
                }
                r.length = i - r.start + 1;
            }
        }
        ranges.push(r);
    }
    if no_overlap && ranges.is_empty() {
        return Err(RANGE_NO_OVERLAP);
    }
    Ok(ranges)
}

fn sum_ranges_size(ranges: &[HttpRange]) -> i64 {
    ranges.iter().fold(0i64, |acc, r| {
        if r.length > 0 {
            acc.saturating_add(r.length)
        } else {
            acc
        }
    })
}

/// Whether the whole content answers this Range, as in Go's ProcessRangeRequest:
/// it names no range, or ranges with more bytes in total than the content.
fn ignores_range(range_str: &str, total: i64) -> bool {
    parse_range_header(range_str, total)
        .is_ok_and(|ranges| ranges.is_empty() || sum_ranges_size(&ranges) > total)
}

fn range_content_range(r: HttpRange, total: i64) -> String {
    format!("bytes {}-{}/{}", r.start, r.start + r.length - 1, total)
}

/// The Content-Type of every part of a multipart/byteranges reply. The reply is
/// built in memory, so a type longer than a needle can store, from the request
/// or a chunk manifest, is not repeated for each range.
fn byteranges_part_content_type(headers: &HeaderMap) -> &str {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|v| v.len() < 256)
        .unwrap_or("application/octet-stream")
}

fn range_error_response(mut headers: HeaderMap, msg: &str) -> Response {
    // net/http.Error resets Content-Type and sets nosniff even when a
    // caller already set the object's MIME type.
    headers.insert(
        header::CONTENT_TYPE,
        "text/plain; charset=utf-8".parse().unwrap(),
    );
    headers.insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    let mut response = Response::new(Body::from(msg.to_string()));
    *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
    *response.headers_mut() = headers;
    response
}

fn handle_range_request(
    range_str: &str,
    data: &[u8],
    headers: HeaderMap,
    state: Option<Arc<VolumeServerState>>,
) -> Response {
    handle_range_request_with(
        range_str,
        data.len() as i64,
        |buf, start, end| buf.extend_from_slice(&data[start..end]),
        headers,
        state,
    )
}

/// Range reply over an object of `total` bytes; `read` appends `[start, end)`
/// of it and is called only for the ranges actually served. The caller serves
/// a Range that `ignores_range` itself.
fn handle_range_request_with(
    range_str: &str,
    total: i64,
    read: impl Fn(&mut Vec<u8>, usize, usize),
    mut headers: HeaderMap,
    state: Option<Arc<VolumeServerState>>,
) -> Response {
    let ranges = match parse_range_header(range_str, total) {
        Ok(r) => r,
        Err(msg) => {
            if msg == RANGE_NO_OVERLAP {
                headers.insert(
                    "Content-Range",
                    format!("bytes */{}", total).parse().unwrap(),
                );
            }
            return range_error_response(headers, msg);
        }
    };

    if ranges.len() == 1 {
        let r = ranges[0];
        headers.insert(
            "Content-Range",
            range_content_range(r, total).parse().unwrap(),
        );
        headers.insert(
            header::CONTENT_LENGTH,
            r.length.max(0).to_string().parse().unwrap(),
        );
        if r.length <= 0 {
            return (StatusCode::PARTIAL_CONTENT, headers).into_response();
        }
        let mut slice = Vec::with_capacity(r.length as usize);
        read(&mut slice, r.start as usize, (r.start + r.length) as usize);
        finalize_bytes_response(StatusCode::PARTIAL_CONTENT, headers, slice, state)
    } else {
        // Multi-range: build multipart/byteranges response
        let boundary = "SeaweedFSBoundary";
        let content_type = byteranges_part_content_type(&headers).to_string();

        let mut body = Vec::new();
        for (i, r) in ranges.iter().enumerate() {
            // First boundary has no leading CRLF per RFC 2046
            if i == 0 {
                body.extend_from_slice(format!("--{}\r\n", boundary).as_bytes());
            } else {
                body.extend_from_slice(format!("\r\n--{}\r\n", boundary).as_bytes());
            }
            body.extend_from_slice(format!("Content-Type: {}\r\n", content_type).as_bytes());
            body.extend_from_slice(
                format!("Content-Range: {}\r\n\r\n", range_content_range(*r, total)).as_bytes(),
            );
            if r.length > 0 {
                read(&mut body, r.start as usize, (r.start + r.length) as usize);
            }
        }
        body.extend_from_slice(format!("\r\n--{}--\r\n", boundary).as_bytes());

        headers.insert(
            header::CONTENT_TYPE,
            format!("multipart/byteranges; boundary={}", boundary)
                .parse()
                .unwrap(),
        );
        if !headers.contains_key(header::CONTENT_ENCODING) {
            headers.insert(
                header::CONTENT_LENGTH,
                body.len().to_string().parse().unwrap(),
            );
        }
        finalize_bytes_response(StatusCode::PARTIAL_CONTENT, headers, body, state)
    }
}

fn handle_range_request_from_source(
    range_str: &str,
    info: crate::storage::volume::NeedleStreamInfo,
    mut headers: HeaderMap,
    state: Option<Arc<VolumeServerState>>,
    chunk_size: usize,
) -> Response {
    let total = info.data_size as i64;
    let ranges = match parse_range_header(range_str, total) {
        Ok(r) => r,
        Err(msg) => {
            if msg == RANGE_NO_OVERLAP {
                headers.insert(
                    "Content-Range",
                    format!("bytes */{}", total).parse().unwrap(),
                );
            }
            return range_error_response(headers, msg);
        }
    };

    let block_crcs = if ranges.iter().any(|r| r.start != 0 || r.length != total) {
        match info.verify_checksum(chunk_size) {
            Ok(crcs) => Some(crcs),
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("range read error: {}", err),
                )
                    .into_response();
            }
        }
    } else {
        None
    };

    let read_slice = |start: i64, length: i64| -> Result<Vec<u8>, std::io::Error> {
        if length <= 0 {
            return Ok(Vec::new());
        }
        let read = match &block_crcs {
            Some(crcs) if length != total => {
                info.read_checked_range(crcs, start as u64, length as u64)
            }
            _ => {
                let mut buf = vec![0u8; length as usize];
                info.source
                    .read_exact_at(&mut buf, info.data_file_offset + start as u64)
                    .map(|()| buf)
            }
        };
        match read {
            Ok(buf) if length == total && !info.checksum_matches(&buf) => {
                metrics::HANDLER_COUNTER
                    .with_label_values(&[metrics::ERROR_CRC])
                    .inc();
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "needle data checksum mismatch for needle {}",
                        info.needle_id
                    ),
                ))
            }
            // A finished range read clears the streak a failed meta read
            // counted, like readNeedleDataInto's terminal report.
            Ok(buf) => {
                info.io_errors.check_read_write_error(None);
                Ok(buf)
            }
            // A block that fails its CRC leaves the streak alone, as Go's.
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => Err(e),
            Err(e) => {
                info.io_errors.check_read_write_error(Some(&e));
                Err(e)
            }
        }
    };

    if ranges.len() == 1 {
        let r = ranges[0];
        let slice = match read_slice(r.start, r.length) {
            Ok(slice) => slice,
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("range read error: {}", err),
                )
                    .into_response();
            }
        };
        headers.insert(
            "Content-Range",
            range_content_range(r, total).parse().unwrap(),
        );
        headers.insert(
            header::CONTENT_LENGTH,
            slice.len().to_string().parse().unwrap(),
        );
        return finalize_bytes_response(StatusCode::PARTIAL_CONTENT, headers, slice, state);
    }

    let boundary = "SeaweedFSBoundary";
    let content_type = byteranges_part_content_type(&headers).to_string();

    let mut body = Vec::new();
    for (i, r) in ranges.iter().enumerate() {
        let slice = match read_slice(r.start, r.length) {
            Ok(slice) => slice,
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("range read error: {}", err),
                )
                    .into_response();
            }
        };
        if i == 0 {
            body.extend_from_slice(format!("--{}\r\n", boundary).as_bytes());
        } else {
            body.extend_from_slice(format!("\r\n--{}\r\n", boundary).as_bytes());
        }
        body.extend_from_slice(format!("Content-Type: {}\r\n", content_type).as_bytes());
        body.extend_from_slice(
            format!("Content-Range: {}\r\n\r\n", range_content_range(*r, total)).as_bytes(),
        );
        body.extend_from_slice(&slice);
    }
    body.extend_from_slice(format!("\r\n--{}--\r\n", boundary).as_bytes());

    headers.insert(
        header::CONTENT_TYPE,
        format!("multipart/byteranges; boundary={}", boundary)
            .parse()
            .unwrap(),
    );
    if !headers.contains_key(header::CONTENT_ENCODING) {
        headers.insert(
            header::CONTENT_LENGTH,
            body.len().to_string().parse().unwrap(),
        );
    }
    finalize_bytes_response(StatusCode::PARTIAL_CONTENT, headers, body, state)
}

/// Extract filename from URL path like "/vid/fid/filename.ext"
fn extract_filename_from_path(path: &str) -> String {
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    if parts.len() >= 3 {
        parts[2].to_string()
    } else {
        String::new()
    }
}

fn has_image_ops(ext: &str, query: &ReadQueryParams) -> bool {
    let resize =
        is_image_resize_ext(ext) && (query.width.unwrap_or(0) > 0 || query.height.unwrap_or(0) > 0);
    let crop = is_image_crop_ext(ext) && {
        let x1 = query.crop_x1.unwrap_or(0);
        let y1 = query.crop_y1.unwrap_or(0);
        let x2 = query.crop_x2.unwrap_or(0);
        let y2 = query.crop_y2.unwrap_or(0);
        x2 > x1 && y2 > y1
    };
    resize || crop
}

fn path_base(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    trimmed
        .rsplit('/')
        .find(|s| !s.is_empty())
        .unwrap_or("")
        .to_string()
}

fn parse_go_bool(value: &str) -> Option<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "True" | "true" => Some(true),
        "0" | "f" | "F" | "FALSE" | "False" | "false" => Some(false),
        _ => None,
    }
}

/// Format Content-Disposition header value per RFC 6266.
///
/// Matches Go's `mime.FormatMediaType(dispositionType, map[string]string{"filename": filename})`:
/// - Simple ASCII names (alphanumeric, hyphen, underscore, dot): `attachment; filename=file.txt`
/// - ASCII names with spaces/special chars: `attachment; filename="my file.txt"`
/// - Names with non-ASCII or control characters:
///   `attachment; filename*=utf-8''percent-encoded-name`
fn format_content_disposition(disposition_type: &str, filename: &str) -> String {
    let is_printable = filename.bytes().all(|b| matches!(b, b' '..=b'~' | b'\t'));
    if is_printable {
        // Check if the filename is a simple "token" (no quoting needed).
        // RFC 2616 token chars: any CHAR except CTLs or separators.
        // Go's mime.FormatMediaType uses needsQuoting which checks for non-token chars.
        let is_token = !filename.is_empty()
            && filename.bytes().all(|b| {
                b > 0x20
                    && b < 0x7f
                    && !matches!(
                        b,
                        b'(' | b')'
                            | b'<'
                            | b'>'
                            | b'@'
                            | b','
                            | b';'
                            | b':'
                            | b'\\'
                            | b'"'
                            | b'/'
                            | b'['
                            | b']'
                            | b'?'
                            | b'='
                            | b' '
                    )
            });
        if is_token {
            format!("{}; filename={}", disposition_type, filename)
        } else {
            // Quote the filename, escaping backslashes and quotes
            let escaped = filename.replace('\\', "\\\\").replace('"', "\\\"");
            format!("{}; filename=\"{}\"", disposition_type, escaped)
        }
    } else {
        // RFC 2231 encoding with filename* parameter
        let encoded = percent_encode_rfc2231(filename);
        format!("{}; filename*=utf-8''{}", disposition_type, encoded)
    }
}

/// Percent-encode a string for RFC 2231 filename* parameter.
/// Encodes all bytes except unreserved chars (ALPHA / DIGIT / "-" / "." / "_" / "~").
fn percent_encode_rfc2231(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 3);
    for byte in s.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(char::from(HEX_UPPER[byte as usize >> 4]));
            out.push(char::from(HEX_UPPER[byte as usize & 0x0f]));
        }
    }
    out
}

const HEX_UPPER: [u8; 16] = *b"0123456789ABCDEF";

// ============================================================================
// Image processing helpers
// ============================================================================

fn is_image_resize_ext(ext: &str) -> bool {
    matches!(ext, ".png" | ".jpg" | ".jpeg" | ".gif" | ".webp")
}

/// Go's shouldCropImages only supports these four formats (no .webp).
fn is_image_crop_ext(ext: &str) -> bool {
    matches!(ext, ".png" | ".jpg" | ".jpeg" | ".gif")
}

fn extract_extension_from_path(path: &str) -> String {
    parse_needle_path(path).map_or_else(String::new, |parsed| parsed.ext.to_lowercase())
}

async fn maybe_resize_image(data: &[u8], ext: &str, query: &ReadQueryParams) -> Vec<u8> {
    let width = query.width.unwrap_or(0);
    let height = query.height.unwrap_or(0);
    if width == 0 && height == 0 {
        return data.to_vec();
    }

    let (img, _turn) = match crate::images::decode_image(data, None).await {
        Ok(decoded) => decoded,
        Err(_) => return data.to_vec(),
    };

    let (src_w, src_h) = (img.width(), img.height());
    // Only resize if source is larger than target
    if (width == 0 || src_w <= width) && (height == 0 || src_h <= height) {
        return data.to_vec();
    }

    let mode = query.mode.as_deref().unwrap_or("");
    let resized = match mode {
        // One side makes no box to fit or fill: the other is left free, and
        // scales with it.
        _ if width == 0 || height == 0 => {
            let free = |side: u32| if side == 0 { u32::MAX } else { side };
            img.resize(
                free(width),
                free(height),
                image::imageops::FilterType::Lanczos3,
            )
        }
        "fit" => img.resize(width, height, image::imageops::FilterType::Lanczos3),
        "fill" => fill_image(&img, width, height),
        _ => {
            if width > 0 && height > 0 && width == height && src_w != src_h {
                fill_image(&img, width, height)
            } else {
                img.resize_exact(
                    width.min(src_w),
                    height.min(src_h),
                    image::imageops::FilterType::Lanczos3,
                )
            }
        }
    };

    encode_image(&resized, ext).unwrap_or_else(|| data.to_vec())
}

/// Crops the center of `img` to the box's aspect ratio and scales the crop down
/// to the box, never up, so no step is larger than the source.
fn fill_image(img: &image::DynamicImage, width: u32, height: u32) -> image::DynamicImage {
    let (src_w, src_h) = (img.width(), img.height());
    let (mut crop_w, mut crop_h) = (src_w, src_h);
    if f64::from(src_w) * f64::from(height) < f64::from(src_h) * f64::from(width) {
        crop_h = ((f64::from(src_w) * f64::from(height) / f64::from(width)).round() as u32).max(1);
    } else {
        crop_w = ((f64::from(src_h) * f64::from(width) / f64::from(height)).round() as u32).max(1);
    }
    let cropped = img.crop_imm((src_w - crop_w) / 2, (src_h - crop_h) / 2, crop_w, crop_h);
    if crop_w <= width && crop_h <= height {
        return cropped;
    }
    cropped.resize_exact(width, height, image::imageops::FilterType::Lanczos3)
}

async fn maybe_crop_image(data: &[u8], ext: &str, query: &ReadQueryParams) -> Vec<u8> {
    let (x1, y1, x2, y2) = match (query.crop_x2, query.crop_y2) {
        (Some(x2), Some(y2)) => {
            let x1 = query.crop_x1.unwrap_or(0);
            let y1 = query.crop_y1.unwrap_or(0);
            if x2 > x1 && y2 > y1 {
                (x1, y1, x2, y2)
            } else {
                return data.to_vec();
            }
        }
        _ => return data.to_vec(),
    };

    let (img, _turn) = match crate::images::decode_image(data, None).await {
        Ok(decoded) => decoded,
        Err(_) => return data.to_vec(),
    };

    let (src_w, src_h) = (img.width(), img.height());
    if x2 > src_w || y2 > src_h {
        return data.to_vec();
    }

    let cropped = img.crop_imm(x1, y1, x2 - x1, y2 - y1);
    encode_image(&cropped, ext).unwrap_or_else(|| data.to_vec())
}

fn encode_image(img: &image::DynamicImage, ext: &str) -> Option<Vec<u8>> {
    use std::io::Cursor;
    let mut buf = Cursor::new(Vec::new());
    let format = match ext {
        ".png" => image::ImageFormat::Png,
        ".jpg" | ".jpeg" => image::ImageFormat::Jpeg,
        ".gif" => image::ImageFormat::Gif,
        ".webp" => image::ImageFormat::WebP,
        _ => return None,
    };
    img.write_to(&mut buf, format).ok()?;
    Some(buf.into_inner())
}

// ============================================================================
// Write Handler (POST/PUT)
// ============================================================================

#[derive(Serialize)]
struct UploadResult {
    #[serde(skip_serializing_if = "String::is_empty")]
    name: String,
    size: u32,
    #[serde(rename = "eTag", skip_serializing_if = "String::is_empty")]
    etag: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    mime: String,
    #[serde(rename = "contentMd5", skip_serializing_if = "Option::is_none")]
    content_md5: Option<String>,
}

/// Bounds how long a client write waits for upload budget, whatever
/// -inflightUploadDataTimeout says; Go's volumeClientUploadWaitCap. It stays
/// below the uploading gateway's 10s body deadline floor, so the client gets
/// a 503 before its deadline cuts the request off as a stall.
const VOLUME_CLIENT_UPLOAD_WAIT_CAP: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a client write waits for upload budget: the configured timeout,
/// at most VOLUME_CLIENT_UPLOAD_WAIT_CAP (also when the timeout is 0).
fn client_upload_wait(configured: std::time::Duration) -> std::time::Duration {
    if configured.is_zero() {
        return VOLUME_CLIENT_UPLOAD_WAIT_CAP;
    }
    configured.min(VOLUME_CLIENT_UPLOAD_WAIT_CAP)
}

/// Go's util.UploadAdmits: a limit of 0 admits, an idle server admits any
/// single upload, otherwise in_flight + size must stay within limit.
fn upload_admits(in_flight: i64, size: i64, limit: i64) -> bool {
    limit == 0 || in_flight == 0 || in_flight.saturating_add(size) <= limit
}

/// Go's VolumeServer.uploadCharge: a known length is charged once for each
/// of `copies`, but no more than the larger of the length and the limit (Go's
/// UploadSizeForCopies); an unknown one (chunked transfer) counts as one
/// file, at most half the limit and at least 1 byte, so it is still admitted
/// while half the budget is in use.
///
/// `copies` is the local volume's copy count for a client write, which this
/// server forwards to the other copies, and 1 for anything else (Go's
/// uploadCopies). A replica admits a forward without waiting while its
/// uploads in flight are within the limit, so the primary reserves budget for
/// the copies it forwards.
fn upload_charge(
    content_length: Option<u64>,
    copies: u32,
    file_size_limit: i64,
    limit: i64,
) -> i64 {
    if let Some(len) = content_length {
        let size = i64::try_from(len).unwrap_or(i64::MAX);
        let copies = i64::from(copies);
        if copies <= 1 || size <= 0 {
            return size;
        }
        let ceiling = size.max(limit);
        return if size > ceiling / copies {
            ceiling
        } else {
            size * copies
        };
    }
    let half = (limit / 2).max(1);
    match (file_size_limit > 0, limit > 0) {
        (true, true) => file_size_limit.min(half),
        (true, false) => file_size_limit,
        (false, true) => half,
        (false, false) => 0,
    }
}

/// The request body's length: Content-Length, or the body's exact size hint;
/// `None` when it is unknown (chunked transfer).
fn declared_body_length(request: &Request<Body>) -> Option<u64> {
    request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| http_body::Body::size_hint(request.body()).exact())
}

/// Go's errMemoryPressure.
const MEMORY_PRESSURE_REFUSED: &str = "refused: container memory is near its limit, retry later";

/// How long a needle read waits for memory pressure to lift; Go's
/// memoryPressureReadWait. Pressure caused by a burst of writes lifts within a
/// few samples once new writes are refused.
const MEMORY_PRESSURE_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Go's refuseForMemoryPressure: the 503 with Retry-After for a data request
/// while the container is near its memory limit (-memoryRefusePercent), or
/// `None` to serve it. Only requests that carry data come here: needle reads
/// and client writes. Deletes, status and metrics are never refused, and HEAD
/// is let through as well: it reads no needle data.
///
/// The body of a refused upload is not read; as with the upload budget, an
/// HTTP/1 connection carrying one is closed rather than drained.
///
/// A read waits up to MEMORY_PRESSURE_READ_WAIT for the pressure to lift
/// before it is refused. A refused write costs its client one retry, but a
/// refused read is often one chunk in the middle of a download that a gateway
/// has already begun to send, and refusing it cuts that download short. A
/// waiting read holds no needle data. A client that goes away drops the wait
/// with the rest of the request.
///
/// Takes the request's parts rather than the request: a reference to its body
/// held across the wait would keep the handler future from being Send.
async fn refuse_for_memory_pressure(
    state: &VolumeServerState,
    method: &Method,
    version: axum::http::Version,
    declared_length: Option<u64>,
    query: Option<&str>,
    kind: &'static str,
) -> Option<Response> {
    let pressure = &state.memory_pressure;
    if method == Method::HEAD || pressure.admit() {
        return None;
    }
    if kind == memory_pressure::KIND_READ
        && pressure
            .wait_until_admitting(MEMORY_PRESSURE_READ_WAIT)
            .await
    {
        return None;
    }
    memory_pressure::MemoryPressure::refused(kind);
    let mut response = json_error_with_query(
        StatusCode::SERVICE_UNAVAILABLE,
        MEMORY_PRESSURE_REFUSED,
        query,
    );
    response.headers_mut().insert(
        header::RETRY_AFTER,
        header::HeaderValue::from_static(memory_pressure::RETRY_AFTER_SECONDS),
    );
    if version < axum::http::Version::HTTP_2 && declared_length != Some(0) {
        response.headers_mut().insert(
            header::CONNECTION,
            header::HeaderValue::from_static("close"),
        );
    }
    Some(response)
}

/// Go's rstAvoidanceDelay: how long a connection closed over an unread body
/// stays open after the reply, so the client reads the reply before the reset
/// that closing over unread data sends, which on Windows discards it.
const RST_AVOIDANCE_DELAY: std::time::Duration = std::time::Duration::from_millis(500);

/// Holds a refused request, its body unread, for RST_AVOIDANCE_DELAY before
/// its connection closes.
fn hold_unread_body(request: Request<Body>) {
    tokio::spawn(async move {
        tokio::time::sleep(RST_AVOIDANCE_DELAY).await;
        drop(request);
    });
}

/// The 503 for an upload that gets no budget. Go's uploadRejectCloseThreshold:
/// a large or unknown-length HTTP/1 body is cheaper to drop with the
/// connection than to drain. The body is held unread for RST_AVOIDANCE_DELAY
/// first, as Go's closeWriteAndWait does.
fn upload_limit_exceeded(
    query: &str,
    request: Request<Body>,
    declared_length: Option<u64>,
) -> Response {
    upload_refused(
        query,
        request,
        declared_length,
        "upload limit exceeded",
        upload_pace::UPLOAD_RETRY_AFTER_MIN.as_secs(),
    )
}

/// The 503 for a client upload that would finish beyond UPLOAD_QUEUE_TARGET
/// behind the `held` bytes: Retry-After is how far beyond it the upload would
/// have finished.
fn upload_queue_refused(
    pace: &UploadPace,
    query: &str,
    request: Request<Body>,
    declared_length: Option<u64>,
    held: i64,
    charged: i64,
) -> Response {
    metrics::HANDLER_COUNTER
        .with_label_values(&[metrics::UPLOAD_QUEUE_REFUSED])
        .inc();
    let total = held.saturating_add(charged);
    let message = format!(
        "reject because inflight upload data {} + {} takes {:.3}s at the measured rate, beyond {:?}",
        held,
        charged,
        pace.queue_time(total).as_secs_f64(),
        upload_pace::UPLOAD_QUEUE_TARGET
    );
    tracing::debug!("too many requests: {}", message);
    let retry_after = upload_pace::retry_after_seconds(pace.excess(total));
    upload_refused(query, request, declared_length, message, retry_after)
}

fn upload_refused(
    query: &str,
    request: Request<Body>,
    declared_length: Option<u64>,
    message: impl Into<String>,
    retry_after: u64,
) -> Response {
    let mut response = json_error_with_query(StatusCode::SERVICE_UNAVAILABLE, message, Some(query));
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from(retry_after));
    leave_body_unread(response, request, declared_length)
}

/// Answers a request without reading its body.
fn leave_body_unread(
    mut response: Response,
    request: Request<Body>,
    declared_length: Option<u64>,
) -> Response {
    if request.version() < axum::http::Version::HTTP_2
        && declared_length.is_none_or(|len| len > 256 << 10)
    {
        response.headers_mut().insert(
            header::CONNECTION,
            header::HeaderValue::from_static("close"),
        );
        hold_unread_body(request);
    }
    response
}

/// Go's maxEagerPreGrow: the most of an upload's announced length reserved
/// before any of its data has arrived.
const MAX_EAGER_UPLOAD_PREALLOC: usize = 4 * 1024 * 1024;

/// An empty buffer for upload data announced to be `expect` bytes long (0 when
/// it is not known), reserving up front what Go's eagerPreGrow does.
fn upload_buffer(expect: usize) -> Vec<u8> {
    Vec::with_capacity(expect.min(MAX_EAGER_UPLOAD_PREALLOC))
}

/// Appends `chunk` to upload data, growing the buffer as Go's util.ReadUpTo
/// does: by doubling, but not past `expect` while the data is within it, so
/// data as long as announced ends in a buffer of that length.
fn extend_upload_data(data: &mut Vec<u8>, chunk: &[u8], expect: usize) {
    let needed = data.len() + chunk.len();
    if needed > data.capacity() {
        let mut capacity = needed.max(data.capacity().saturating_mul(2));
        if expect >= needed {
            capacity = capacity.min(expect);
        }
        data.reserve_exact(capacity - data.len());
    }
    data.extend_from_slice(chunk);
}

/// Reads a write's body as it arrives into one buffer of its announced length,
/// refusing a body over `limit` bytes. axum's to_bytes held every piece of the
/// body until the last one came and then copied them all into a new buffer.
async fn read_upload_body(body: Body, limit: usize, expect: usize) -> Result<Vec<u8>, String> {
    use futures::StreamExt;
    let mut data = upload_buffer(expect);
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        if chunk.len() > limit - data.len() {
            return Err("length limit exceeded".to_string());
        }
        extend_upload_data(&mut data, &chunk, expect);
    }
    Ok(data)
}

/// Reads the rest of a write's body without keeping it, refusing more than
/// `limit` bytes.
async fn discard_upload_body<S>(stream: &mut S, mut limit: usize) -> Result<(), String>
where
    S: futures::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin,
{
    use futures::StreamExt;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        if chunk.len() > limit {
            return Err("length limit exceeded".to_string());
        }
        limit -= chunk.len();
    }
    Ok(())
}

/// Reads one multipart part's data as it arrives, into Go's eager buffer when
/// the part can become the needle's data.
async fn read_upload_part(
    field: &mut multer::Field<'_>,
    expect: usize,
    eager: bool,
) -> Result<Vec<u8>, multer::Error> {
    let mut data = if eager {
        upload_buffer(expect)
    } else {
        Vec::new()
    };
    while let Some(chunk) = field.chunk().await? {
        extend_upload_data(&mut data, &chunk, expect);
    }
    Ok(data)
}

/// The failure to read the request body inside a multipart error, as opposed
/// to a malformed form.
fn multipart_body_error(e: &multer::Error) -> Option<String> {
    match e {
        multer::Error::StreamSizeExceeded { .. } => Some("length limit exceeded".to_string()),
        multer::Error::StreamReadFailed(e) => Some(e.to_string()),
        _ => None,
    }
}

/// Store an uploaded needle on the local volume — durable (fsync) uploads
/// through the per-volume write queue, the rest synchronously — and then
/// replicate it if the volume's placement calls for more copies.
pub async fn post_handler(
    State(state): State<Arc<VolumeServerState>>,
    request: Request<Body>,
) -> Response {
    let mut forward_admitted = false;
    let mut response = store_upload(state.clone(), request, &mut forward_admitted).await;
    // Go's uploadQueueMarker: a replica tells the primary that forwarded the
    // write how far it is beyond UPLOAD_QUEUE_TARGET, whatever the answer. It is
    // measured now, with what the server holds besides the forward (whose
    // charge the handler has dropped): the uploads held when the forward was
    // admitted were written while it waited, and the primary dates the report
    // when the answer comes.
    let queue_excess = if forward_admitted {
        state
            .upload_pace
            .excess(state.inflight_upload_bytes.load(Ordering::Acquire))
    } else {
        std::time::Duration::ZERO
    };
    if !queue_excess.is_zero() {
        mark_replica_behind(&mut response, queue_excess);
    }
    response
}

fn mark_replica_behind(response: &mut Response, wait: std::time::Duration) {
    if let Ok(value) = header::HeaderValue::from_str(&upload_pace::format_replica_behind(wait)) {
        response
            .headers_mut()
            .insert(upload_pace::REPLICA_STATE_HEADER, value);
    }
}

/// post_handler after the arguments are taken apart; sets `forward_admitted`
/// for a replica forward admitted while the upload pace is enabled.
async fn store_upload(
    state: Arc<VolumeServerState>,
    request: Request<Body>,
    forward_admitted: &mut bool,
) -> Response {
    let raw_path = request.uri().path().to_string();
    let query = request.uri().query().unwrap_or("").to_string();
    let method = request.method().clone();
    let headers = request.headers().clone();
    let query_fields: Vec<(String, String)> = match serde_urlencoded::from_str(&query) {
        Ok(fields) => fields,
        Err(e) => {
            // Go's r.ParseForm() returns 400 on malformed query strings
            return json_error_with_query(
                StatusCode::BAD_REQUEST,
                format!("form parse error: {}", e),
                Some(&query),
            );
        }
    };

    let is_replicate = query_fields
        .iter()
        .find(|(name, _)| name == "type")
        .is_some_and(|(_, value)| value == "replicate");
    // Go's operation.IsReplicaForward: a gateway's fan-out write to each
    // holder (src=client) is client traffic, not a primary-to-replica forward.
    let is_replica_forward = is_replicate
        && !query_fields
            .iter()
            .find(|(name, _)| name == "src")
            .is_some_and(|(_, value)| value == "client");
    let path = decode_path(&raw_path).unwrap_or_default();
    let (vid, needle_id, cookie) = match parse_url_path(&path) {
        Some(parsed) => parsed,
        None => {
            return write_failure(StatusCode::BAD_REQUEST, "invalid URL path", Some(&query));
        }
    };

    // JWT check for writes
    let file_id = extract_file_id(&path);
    let token = extract_jwt(&headers, request.uri());
    let (expired_jwt, allows_chunk_manifest, replica_jwt) = {
        let guard = state.guard.read().unwrap();
        let checked = guard.check_jwt_for_file(token.as_deref(), &file_id, true);
        // Go's Guard.ChunkManifestKeys: with no write key the read key decides,
        // since a read of the manifest also reads the chunks it lists.
        let allows_chunk_manifest = if guard.signing_key.is_empty() {
            matches!(
                guard.check_jwt_for_file(token.as_deref(), &file_id, false),
                Ok(true)
            )
        } else {
            matches!(checked, Ok(true))
        };
        let (signing_key, expires_after_sec) =
            if guard.signing_key.is_empty() && allows_chunk_manifest {
                (&guard.read_signing_key, guard.read_expires_after_sec)
            } else {
                (&guard.signing_key, guard.expires_after_sec)
            };
        let replica_jwt = (!signing_key.is_empty()).then(|| ReplicaJwt {
            signing_key: signing_key.clone(),
            expires_after_sec,
            file_id: file_id.clone(),
            chunk_manifest: allows_chunk_manifest,
        });
        let expired_jwt = match checked {
            Ok(_) => None,
            Err(_) => Some(
                is_multipart_form_data(&headers)
                    && token.as_deref().is_some_and(|token| {
                        crate::security::is_expired_volume_jwt(
                            &guard.signing_key,
                            token,
                            &file_id,
                            &[&guard.previous_signing_key],
                        )
                    }),
            ),
        };
        (expired_jwt, allows_chunk_manifest, replica_jwt)
    };
    if let Some(expired_jwt) = expired_jwt {
        let mut response =
            json_error_with_query(StatusCode::UNAUTHORIZED, "wrong jwt", Some(&query));
        if expired_jwt {
            response.headers_mut().insert(
                "x-seaweed-write-outcome",
                header::HeaderValue::from_static("expired-jwt-before-append"),
            );
        }
        return response;
    }

    // Checked after the JWT, as in Go, so a request without a valid one gets
    // the 401, and before the write is tracked or charged: a refused write
    // holds nothing. A primary-to-replica forward is let through: the primary
    // has already written, and refusing here would only fail a write that is
    // half done.
    if !is_replica_forward
        && let Some(resp) = refuse_for_memory_pressure(
            &state,
            &method,
            request.version(),
            declared_body_length(&request),
            Some(&query),
            memory_pressure::KIND_WRITE,
        )
        .await
    {
        if resp.headers().contains_key(header::CONNECTION) {
            hold_unread_body(request);
        }
        return resp;
    }

    // Go's CreateNeedleFromRequest takes the file id after the last comma, and
    // its PostHandler refuses one that is not the file id parsed above, so a
    // vid/fid path is no upload there and a Go replica could not commit it.
    if !comma_file_id_matches(&path, needle_id, cookie) {
        let refusal = write_failure(
            StatusCode::BAD_REQUEST,
            format!("ambiguous file id in path {path}"),
            Some(&query),
        );
        let declared_length = declared_body_length(&request);
        return leave_body_unread(refusal, request, declared_length);
    }

    // Tracked before the upload waits for budget or its body is read, so a
    // delete that comes in between cancels it. The copy count is read in the
    // same lookup.
    let (pending, local_copies) = {
        let store = state.store.read().unwrap();
        match store.find_volume(vid) {
            Some((_, vol)) => (
                vol.track_incoming_write(&Needle {
                    id: needle_id,
                    cookie,
                    ..Needle::default()
                }),
                u32::from(vol.super_block().replica_placement.get_copy_count()),
            ),
            // Only a mounted volume takes the write, and one mounted from now on
            // would not know of it.
            None => {
                let refusal = write_failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    crate::storage::volume::VolumeError::NotFound.to_string(),
                    Some(&query),
                );
                let declared_length = declared_body_length(&request);
                return leave_body_unread(refusal, request, declared_length);
            }
        }
    };

    // Upload throttling: check inflight bytes against limit
    let limit = state.concurrent_upload_limit;
    let pace = &state.upload_pace;
    let declared_length = declared_body_length(&request);
    // A replicate write is one copy: a primary's forward is not forwarded
    // again, and a gateway's fan-out write is sent to every holder by the
    // gateway, so each holder charges its own copy.
    let copies = if is_replicate { 1 } else { local_copies };
    let charged = upload_charge(declared_length, copies, state.file_size_limit_bytes, limit);
    if !is_replica_forward && limit > 0 {
        let wait = client_upload_wait(state.inflight_upload_data_timeout);
        let deadline = tokio::time::Instant::now() + wait;
        let mut waited = false;
        loop {
            // Created before the check, so a release in between still wakes it.
            let notified = state.upload_notify.notified();
            // What the check saw: the bytes held, and whether the upload
            // would finish within UPLOAD_QUEUE_TARGET behind them.
            let mut held = 0;
            let mut on_time = true;
            // try_update needs 1.95; rust-version is 1.91.1.
            #[allow(deprecated)]
            let admitted = state.inflight_upload_bytes.fetch_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |in_flight| {
                    held = in_flight;
                    on_time = pace.admits(in_flight, charged);
                    if on_time && upload_admits(in_flight, charged, limit) {
                        in_flight.checked_add(charged)
                    } else {
                        None
                    }
                },
            );
            if let Ok(prev) = admitted {
                metrics::INFLIGHT_UPLOAD_SIZE.set(prev + charged);
                pace.record_queue(&state.inflight_upload_bytes);
                break;
            }
            if !waited {
                // When the queue can drain neither far enough nor empty, when
                // anything is admitted, within the wait, answer now, so the
                // client goes elsewhere instead of holding its request (and a
                // gateway's upload slot) here for nothing.
                if !on_time
                    && pace.excess(held.saturating_add(charged)) > wait
                    && pace.queue_time(held) > wait
                {
                    return upload_queue_refused(
                        pace,
                        &query,
                        request,
                        declared_length,
                        held,
                        charged,
                    );
                }
                waited = true;
                metrics::HANDLER_COUNTER
                    .with_label_values(&[metrics::UPLOAD_LIMIT_COND])
                    .inc();
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                if !on_time {
                    return upload_queue_refused(
                        pace,
                        &query,
                        request,
                        declared_length,
                        held,
                        charged,
                    );
                }
                return upload_limit_exceeded(&query, request, declared_length);
            }
        }
    } else if limit > 0 {
        // A forward never waits, as a forward that waited could leave
        // primaries waiting on each other. It is admitted while the uploads in
        // flight are within the limit, even when its own size takes them past
        // it, and refused at once when they are already over it (or the
        // counter cannot hold its size); the primary then fails the write with
        // 503. Client writes, which must also fit their own size, are held
        // back before forwards are. Go's waitForUploadSlot.
        #[allow(deprecated)]
        let reserved = state.inflight_upload_bytes.fetch_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |in_flight| {
                if in_flight > limit {
                    None
                } else {
                    in_flight.checked_add(charged)
                }
            },
        );
        match reserved {
            Ok(prev) => {
                metrics::INFLIGHT_UPLOAD_SIZE.set(prev + charged);
                pace.record_queue(&state.inflight_upload_bytes);
                *forward_admitted = pace.enabled();
            }
            Err(in_flight) => {
                let mut refused = upload_limit_exceeded(&query, request, declared_length);
                if in_flight > limit {
                    metrics::HANDLER_COUNTER
                        .with_label_values(&[metrics::UPLOAD_LIMIT_COND])
                        .inc();
                    // The primary may have written its copy already. Told that
                    // this server is behind, it refuses the next writes for the
                    // volumes replicated here before it writes them.
                    mark_replica_behind(&mut refused, upload_pace::UPLOAD_RETRY_AFTER_MIN);
                }
                return refused;
            }
        }
    } else {
        let new_val = state
            .inflight_upload_bytes
            .fetch_add(charged, Ordering::Relaxed)
            .wrapping_add(charged);
        metrics::INFLIGHT_UPLOAD_SIZE.set(new_val);
    }
    let upload_charge = Arc::new(UploadCharge {
        state: state.clone(),
        bytes: charged,
        intake: Default::default(),
        turn: Default::default(),
        received: Arc::default(),
    });

    // A primary that forwards to replicas writes for as long as its slowest
    // replica takes, which says nothing about its own append. An upload limit
    // already bounds the bodies held, and a body waiting at the gate would
    // keep its share of the limit from other uploads.
    let expects_continue = headers
        .get(header::EXPECT)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"100-continue"));
    let gated = expects_continue && limit == 0 && (is_replicate || local_copies == 1);
    if gated {
        let ticket = state
            .upload_intakes
            .enter(vid, |v| state.store.read().unwrap().has_volume(v))
            .await;
        let _ = upload_charge.intake.set(ticket);
    }
    // Memory may have run short while the upload waited.
    if gated
        && !is_replica_forward
        && let Some(resp) = refuse_for_memory_pressure(
            &state,
            &method,
            request.version(),
            declared_length,
            Some(&query),
            memory_pressure::KIND_WRITE,
        )
        .await
    {
        if resp.headers().contains_key(header::CONNECTION) {
            hold_unread_body(request);
        }
        return resp;
    }

    let content_type_str = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    // Go only parses multipart form-data for POST requests with form-data content type.
    let should_parse_multipart = method == Method::POST && content_type_str.contains("form-data");

    // Validate multipart/form-data has a boundary
    if should_parse_multipart && !content_type_str.contains("boundary=") {
        return write_failure(
            StatusCode::BAD_REQUEST,
            "no multipart boundary param in Content-Type",
            Some(&query),
        );
    }

    let content_md5 = headers
        .get("Content-MD5")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    // Go reads it with r.Header.Get, where an empty value means none.
    let content_crc32c = headers
        .get(CONTENT_CRC32C_HEADER)
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
        .filter(|s| !s.is_empty());

    // Read body, bounded by the configured file-size limit so a single upload
    // cannot buffer unbounded memory and OOM-kill the server (mirrors Go's
    // io.LimitReader(r.Body, sizeLimit+1)). A margin covers multipart framing;
    // the exact per-file limit is still enforced on the parsed data below.
    let body_limit = if state.file_size_limit_bytes > 0 {
        // try_from (not `as usize`) so a >usize::MAX limit on 32-bit caps at
        // usize::MAX instead of silently truncating/wrapping to a tiny value.
        usize::try_from(state.file_size_limit_bytes)
            .unwrap_or(usize::MAX)
            .saturating_add(UPLOAD_BODY_OVERHEAD)
    } else {
        usize::MAX
    };
    let body_read_error = |e: String| {
        // With a limit configured, an error here means the body exceeded it
        // before we buffered the whole thing; report it like the size check.
        let msg = if state.file_size_limit_bytes > 0 {
            format!(
                "file over the limited {} bytes",
                state.file_size_limit_bytes
            )
        } else {
            format!("read body: {}", e)
        };
        write_failure(StatusCode::BAD_REQUEST, msg, Some(&query))
    };
    // The data is read into a buffer that grows to the announced length but
    // not past it, as the upload limit charges the write that length.
    let expect = declared_length
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0)
        .min(body_limit);
    let body = Body::new(ReceivedBody {
        body: request.into_body(),
        declared: declared_length,
        received: upload_charge.received.clone(),
    });

    // H5: Multipart form-data parsing
    let (
        body_data_raw,
        parsed_filename,
        parsed_content_type,
        parsed_content_encoding,
        parsed_content_md5,
        multipart_form_fields,
    ) = if should_parse_multipart {
        // Extract boundary from Content-Type
        let boundary = content_type_str
            .split(';')
            .find_map(|part| {
                let part = part.trim();
                part.strip_prefix("boundary=")
                    .map(|val| val.trim_matches('"').to_string())
            })
            .unwrap_or_default();

        // The parts are read off the request as it arrives, so the only copy
        // of the file data is the buffer it is read into. How much of the body
        // they took is counted for the rest of it.
        use futures::StreamExt;
        let mut read = 0usize;
        let mut stream = body.into_data_stream().fuse();
        // multer 3.1.0 refuses a form whose first boundary comes in the same
        // poll as the end of the body, so the end comes a poll later.
        let end = futures::stream::once(tokio::task::yield_now())
            .filter_map(|()| futures::future::ready(None));
        let mut multipart = multer::Multipart::with_constraints(
            (&mut stream)
                .inspect(|chunk| {
                    if let Ok(chunk) = chunk {
                        read += chunk.len();
                    }
                })
                .chain(end),
            boundary,
            multer::Constraints::new().size_limit(
                multer::SizeLimit::new()
                    .whole_stream(u64::try_from(body_limit).unwrap_or(u64::MAX)),
            ),
        );

        let mut file_data: Option<Vec<u8>> = None;
        let mut first_part: Option<(Vec<u8>, Option<String>, Option<String>, Option<String>)> =
            None;
        let mut seen_part = false;
        // Whether the last part read is the needle's data as it stands.
        let mut last_candidate = false;
        let mut file_name: Option<String> = None;
        let mut file_content_type: Option<String> = None;
        let mut file_content_encoding: Option<String> = None;
        let mut file_content_md5: Option<String> = None;
        let mut form_fields = std::collections::HashMap::new();

        let form_error = |e: String| {
            write_failure(
                StatusCode::BAD_REQUEST,
                format!("read form: {e}"),
                Some(&query),
            )
        };
        loop {
            // A body that could not be read fails the write, as it did when the
            // body was read first. A malformed form ends the parts, but as in
            // Go it needs a first one.
            let next = multipart.next_field().await;
            if let Err(e) = &next
                && let Some(e) = multipart_body_error(e)
            {
                return body_read_error(e);
            }
            let mut field = match next {
                Ok(Some(field)) => field,
                // multer ends a part at "\r\n--boundary" whatever follows it,
                // and reports a delimiter line it cannot read on as an
                // incomplete stream. Go takes the delimiter only before "--",
                // white space or the end of the body, and else reads the part
                // on: to the end of the body, where it fails, or to a later
                // delimiter, its data then holding the bytes between. Right
                // after the needle's data the write is refused, as the data
                // may be cut short; Go stores it when the body ends at the
                // delimiter or in the next part's headers. Other malformed
                // parts end the parts, as in Go.
                Err(e @ multer::Error::IncompleteStream) if last_candidate => {
                    return form_error(e.to_string());
                }
                _ if seen_part => break,
                Ok(None) => return form_error("no part".to_string()),
                Err(e) => return form_error(e.to_string()),
            };
            let field_name = field.name().map(|s| s.to_string());
            // A replica keeps the name the primary stored.
            let fname = part_file_name(&field).map(|name| {
                if is_replicate {
                    name
                } else {
                    clean_windows_path_base(&name)
                }
            });
            let field_headers = field.headers().clone();
            let fct = field_headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());
            let fce = field_headers
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let fmd5 = field_headers
                .get("Content-MD5")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());

            // Only a file part is given Go's eager buffer: a form field read
            // before it would hold a second one.
            let candidate = file_data.is_none() && (fname.is_some() || !seen_part);
            last_candidate = candidate;
            let eager = file_data.is_none() && fname.is_some();
            let data = match read_upload_part(&mut field, expect, eager).await {
                Ok(data) => data,
                Err(e) => match multipart_body_error(&e) {
                    Some(e) => return body_read_error(e),
                    // The needle's data is cut short.
                    None if candidate => return form_error(e.to_string()),
                    None => continue,
                },
            };
            // Go reads the first part's data unconditionally, then looks for
            // a part with a filename. If no part has a filename, Go uses the
            // first part's data (with empty filename) and headers.
            if file_data.is_none() && fname.is_some() {
                // Found a file field — use this part's data
                first_part = None;
                file_data = Some(data);
                file_name = fname;
                file_content_type = fct;
                file_content_encoding = fce;
                file_content_md5 = fmd5;
            } else {
                if let Some(name) = field_name {
                    form_fields
                        .entry(name)
                        .or_insert_with(|| String::from_utf8_lossy(&data).to_string());
                }
                if !seen_part {
                    first_part = Some((data, fct, fce, fmd5));
                }
            }
            seen_part = true;
        }
        // The rest of the body, past the parts, is read without keeping or
        // parsing it, so a body that cannot be read or runs past the limit
        // fails the write, as it did when the body was read first. Go does not
        // read past the parts: it stores the write and leaves the rest to the
        // connection.
        drop(multipart);
        if let Err(e) = discard_upload_body(&mut stream, body_limit.saturating_sub(read)).await {
            return body_read_error(e);
        }

        if let Some(data) = file_data {
            (
                data,
                file_name.unwrap_or_default(),
                file_content_type,
                file_content_encoding,
                file_content_md5,
                form_fields,
            )
        } else if let Some((data, content_type, content_encoding, content_md5)) = first_part {
            // No file field found, use first part's data (matching Go behavior)
            (
                data,
                String::new(),
                content_type,
                content_encoding,
                content_md5,
                form_fields,
            )
        } else {
            // No parts at all
            (Vec::new(), String::new(), None, None, None, form_fields)
        }
    } else {
        match read_upload_body(body, body_limit, expect).await {
            Ok(data) => (
                data,
                String::new(),
                None,
                None,
                None,
                std::collections::HashMap::new(),
            ),
            Err(e) => return body_read_error(e),
        }
    };

    if let Some(intake) = upload_charge.intake.get() {
        intake.body_read();
    }

    let form_value = |name: &str| {
        query_fields
            .iter()
            .find_map(|(k, v)| if k == name { Some(v.clone()) } else { None })
            .or_else(|| multipart_form_fields.get(name).cloned())
    };

    let is_replicate = form_value("type").as_deref() == Some("replicate");

    // Check for chunk manifest flag.
    // Go uses r.FormValue("cm"), which falls back to multipart fields when present.
    let is_chunk_manifest = matches!(
        form_value("cm").as_deref(),
        Some("1" | "t" | "T" | "TRUE" | "True" | "true")
    );
    if is_chunk_manifest && !allows_chunk_manifest {
        return write_failure(
            StatusCode::UNAUTHORIZED,
            "jwt does not allow a chunk manifest",
            Some(&query),
        );
    }

    // Check file size limit (matches Go: "file over the limited %d bytes")
    if state.file_size_limit_bytes > 0 && body_data_raw.len() as i64 > state.file_size_limit_bytes {
        return write_failure(
            StatusCode::BAD_REQUEST,
            format!(
                "file over the limited {} bytes",
                state.file_size_limit_bytes
            ),
            Some(&query),
        );
    }

    // Check if upload is pre-compressed
    let is_gzipped = if should_parse_multipart {
        parsed_content_encoding.as_deref() == Some("gzip")
    } else {
        headers
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .map(|s| s == "gzip")
            .unwrap_or(false)
    };

    // Only compute and validate Content-MD5 when the client provided one
    // (Go only computes MD5 when Content-MD5 header/field is present).
    // Under fips.mode strict no MD5 is computed, and a CRC32C covers the
    // same bytes: the client's value is kept unchecked, as Go does.
    let content_md5 = content_md5.or(parsed_content_md5);
    let new_digest = || {
        UploadDigest::new(
            content_md5.is_some() && content_crc32c.is_none() && !strict_fips_mode(),
            content_crc32c.is_some(),
        )
    };
    let mut digest = new_digest();
    let gunzip_limit = match state.file_size_limit_bytes {
        limit if limit > 0 => (limit as u64).min(MAX_EXPANSION_BYTES),
        _ => MAX_EXPANSION_BYTES,
    };
    let gunzipped = if is_gzipped {
        gunzip_to(&body_data_raw, &mut digest, gunzip_limit)
    } else {
        Err(GunzipError::Decode)
    };
    match gunzipped {
        Ok(_) => {}
        Err(GunzipError::TooLarge) => {
            return write_failure(
                StatusCode::BAD_REQUEST,
                format!("file over the limited {gunzip_limit} bytes"),
                Some(&query),
            );
        }
        Err(GunzipError::Decode) => {
            digest = new_digest();
            digest.update(&body_data_raw);
        }
    }
    let original_data_size = digest.size as u32;

    let actual_md5 = digest.md5.map(encode_content_md5);
    if let (Some(expected_md5), Some(actual_md5)) = (&content_md5, &actual_md5)
        && expected_md5 != actual_md5
    {
        return write_failure(
            StatusCode::BAD_REQUEST,
            format!(
                "Content-MD5 did not match md5 of file data expected [{}] received [{}] size {}",
                expected_md5, actual_md5, original_data_size
            ),
            Some(&query),
        );
    }
    let original_content_md5 = content_md5;
    if let (Some(expected_crc32c), Some(actual_crc32c)) = (&content_crc32c, digest.crc32c)
        && let Err(msg) = check_content_crc32c(expected_crc32c, actual_crc32c, digest.size)
    {
        return write_failure(StatusCode::BAD_REQUEST, msg, Some(&query));
    }

    // A version 1 record has no flag to tell that its data is compressed.
    let is_version1 = {
        let store = state.store.read().unwrap();
        store
            .find_volume(vid)
            .is_some_and(|(_, v)| v.version() == VERSION_1)
    };
    let (body_data_raw, is_gzipped) = if is_gzipped && is_version1 {
        let Ok(data) = gunzipped.and_then(|_| maybe_decompress_gzip(&body_data_raw)) else {
            return write_failure(
                StatusCode::BAD_REQUEST,
                format!("decompress needle {needle_id}: not valid gzip data"),
                Some(&query),
            );
        };
        (data, false)
    } else {
        (body_data_raw, is_gzipped)
    };

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let last_modified = form_value("ts")
        .and_then(|ts| ts.parse::<u64>().ok())
        .filter(|&ts| ts != 0)
        .unwrap_or(now);

    // Prefer the multipart filename before deriving MIME and other metadata.
    let filename = if !parsed_filename.is_empty() {
        parsed_filename
    } else if !should_parse_multipart {
        headers
            .get(header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_disposition_filename)
            .unwrap_or_else(|| path_base(&path))
    } else {
        extract_filename_from_path(&path)
    };

    // Extract MIME type: prefer multipart-parsed content type, else from Content-Type header
    let mime_type = if let Some(ref pct) = parsed_content_type {
        pct.clone()
    } else {
        let multipart_fallback = if should_parse_multipart
            && !filename.is_empty()
            && !is_chunk_manifest
            && !is_replicate
        {
            mime_guess::from_path(&filename)
                .first()
                .map(|m| m.to_string())
                .unwrap_or_default()
        } else {
            String::new()
        };
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|ct| {
                if should_parse_multipart && ct.starts_with("multipart/") {
                    multipart_fallback.clone()
                } else {
                    ct.to_string()
                }
            })
            .unwrap_or(multipart_fallback)
    };

    // Parse TTL from query param (matches Go's r.FormValue("ttl"))
    let ttl_str = form_value("ttl").unwrap_or_default();
    let ttl = if !ttl_str.is_empty() {
        crate::storage::needle::TTL::read(&ttl_str).ok()
    } else {
        None
    };

    // Extract Seaweed-* custom metadata headers (pairs)
    // Go's net/http canonicalizes header names to Title-Case, so after stripping
    // the "Seaweed-" prefix, keys are Title-Case (e.g., "Foo-Bar"). Rust's http
    // crate lowercases all header names, so we must convert the stripped key to
    // Title-Case to match Go's behavior.
    fn to_title_case(s: &str) -> String {
        let mut result = String::with_capacity(s.len());
        let mut capitalize_next = true;
        for c in s.chars() {
            if c == '-' {
                result.push('-');
                capitalize_next = true;
            } else if capitalize_next {
                for uc in c.to_uppercase() {
                    result.push(uc);
                }
                capitalize_next = false;
            } else {
                result.push(c);
            }
        }
        result
    }
    let pair_map: std::collections::HashMap<String, String> = headers
        .iter()
        .filter_map(|(k, v)| {
            let key = k.as_str();
            if key.len() > 8
                && key[..8].eq_ignore_ascii_case("seaweed-")
                && !is_framing_pair(&key[8..])
            {
                if let Ok(val) = v.to_str() {
                    // Store with the prefix stripped and Title-Cased (matching Go's trimmedPairMap)
                    Some((to_title_case(&key[8..]), val.to_string()))
                } else {
                    None
                }
            } else {
                None
            }
        })
        .collect();

    // Fix JPEG orientation from EXIF data before storing (matches Go behavior).
    let (body_data, body_rewritten) =
        if state.fix_jpg_orientation && crate::images::is_jpeg(&mime_type, &filename) {
            let fixed = crate::images::fix_jpg_orientation(&body_data_raw).await;
            let rewritten = fixed != body_data_raw;
            (fixed, rewritten)
        } else {
            (body_data_raw, false)
        };

    // Auto-compress compressible file types (matches Go's IsCompressableFileType).
    // Only compress if not already gzipped and compression saves >10%.
    // A replica keeps the compression state the primary stored.
    let (final_data, final_is_gzipped) = if !is_gzipped
        && !is_chunk_manifest
        && !is_replicate
        && !is_version1
    {
        let ext = filename
            .rfind('.')
            .map(|p| &filename[p..])
            .unwrap_or_default();
        if is_compressible_file_type(ext, &mime_type) {
            if let Some(compressed) = try_gzip_data(&body_data) {
                if compressed.len() * 10 < body_data.len() * 9 {
                    (compressed, true)
                } else {
                    (body_data, false)
                }
            } else {
                (body_data, false)
            }
        } else {
            (body_data, false)
        }
    } else {
        (body_data, is_gzipped)
    };

    let mut n = Needle {
        id: needle_id,
        cookie,
        data_size: final_data.len() as u32,
        data: final_data,
        last_modified,
        ..Needle::default()
    };
    if let Err(e) = crate::storage::needle::needle::check_needle_data_size(&n) {
        return write_failure(StatusCode::BAD_REQUEST, e, Some(&query));
    }
    n.set_has_last_modified_date();
    if is_chunk_manifest {
        n.set_is_chunk_manifest();
    }
    if final_is_gzipped {
        n.set_is_compressed();
    }

    // Go sets HasMime even for empty MIME types: if len(pu.MimeType) < 256
    if mime_type.len() < 256 {
        n.mime = mime_type.as_bytes().to_vec();
        n.set_has_mime();
    }

    // Set TTL on needle
    if let Some(ref t) = ttl
        && !t.is_empty()
    {
        n.ttl = Some(*t);
        n.set_has_ttl();
    }

    // Set pairs on needle
    if !pair_map.is_empty()
        && let Ok(pairs_json) = serde_json::to_vec(&pair_map)
        && pairs_json.len() < 65536
    {
        n.pairs_size = pairs_json.len() as u16;
        n.pairs = pairs_json;
        n.set_has_pairs();
    }

    // Set filename on needle (matches Go: if len(pu.FileName) < 256)
    // Go sets HasName even for empty filenames
    if filename.len() < 256 {
        n.name = filename.as_bytes().to_vec();
        n.name_size = filename.len() as u8;
        n.set_has_name();
    }

    // A durable write flushes before it is acked. Read it the way Go's
    // r.FormValue does, off the decoded fields, so a percent-encoded value is
    // honored here too. ReplicatedWrite forwards the parameter, so a replica
    // sees it the same way the primary did.
    let fsync = form_value("fsync").as_deref() == Some("true");

    // Go computes the checksum while building the needle (CreateNeedleFromRequest).
    // The write queue takes the needle away, so the response fields that come
    // from it are read here, before the write, rather than from a copy.
    n.checksum = crate::storage::needle::crc::CRC::new(&n.data);
    let needle_etag = n.etag();
    let needle_has_name = n.has_name();

    // Replicate to remote volume servers if this volume has replicas.
    // Matches Go's GetWritableRemoteReplications: skip if copy_count == 1.
    let replicated_volume = if is_replicate {
        None
    } else {
        let store = state.store.read().unwrap();
        store
            .find_volume(vid)
            .map(|(_, v)| v)
            .filter(|v| v.super_block().replica_placement.get_copy_count() > 1)
    };
    let needs_replication = replicated_volume.is_some();
    if let Some(v) = replicated_volume {
        let _ = upload_charge.turn.set(v.replicated_write_turn(n.id).await);
    }

    // A local volume that already refuses writes is refused before the
    // fan-out, so no replica keeps a needle nothing references. So is a write
    // whose needle was deleted while its body came in.
    let refused_locally = || {
        let vol = state.store.read().unwrap().writable_volume(vid);
        vol.and_then(|v| {
            v.check_writable()?;
            if pending.is_cancelled() {
                Err(crate::storage::volume::VolumeError::Deleted)
            } else if v.tracks_pending_write(&pending) {
                Ok(())
            } else {
                Err(crate::storage::volume::VolumeError::NotFound)
            }
        })
        .err()
    };
    let mut local_refusal = needs_replication.then(&refused_locally).flatten();

    // A replica that is behind would hold this write past the client's own
    // deadline: refuse it before anything is appended, like Go's
    // admitToReplicas. A replica decides itself when it reports being behind,
    // so this holds whatever this server's own flags; it marks a silent replica
    // only with its own -concurrentUploadLimitMB. The fan-out looks its replicas
    // up concurrently with the local write, so they are looked up ahead of it
    // only while a replica is behind; the write then goes to those it was
    // admitted to, and one that cannot look them up fails before it is stored.
    let mut admitted = None;
    if needs_replication
        && local_refusal.is_none()
        && upload_pace::replicas_behind(std::time::Instant::now())
    {
        let locations = match replica_locations(&state, vid.0, false).await {
            Ok(locations) => locations,
            Err(e) => {
                tracing::error!("replicated write failed: {}", e);
                return write_failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("replication failed: {}", e),
                    Some(&query),
                );
            }
        };
        let urls = locations.iter().map(|location| location.url.as_str());
        let probes = match upload_pace::admit_to_replicas(urls, std::time::Instant::now()) {
            Ok(probes) => probes,
            Err((replica, wait)) => return replica_queue_refused(&query, vid, replica, wait),
        };
        // The volume can have stopped taking writes during the lookup.
        local_refusal = refused_locally();
        admitted = Some(AdmittedReplicas { locations, probes });
    }

    // The fan-out runs concurrently with the local needle write, like Go's
    // ReplicatedWrite: replicas get the stored bytes with their compression
    // state, so they keep it instead of re-deriving it. The ack waits for both.
    let replication_started = std::time::Instant::now();
    let replication = if needs_replication && local_refusal.is_none() {
        let state_clone = state.clone();
        let path_clone = raw_path.clone();
        let query_clone = match replica_jwt {
            // Replicas read a query jwt before the Authorization header.
            Some(_) => without_query_field(&query, "jwt"),
            None => query.clone(),
        };
        let mut overrides = vec![("ts", n.last_modified.to_string())];
        if let Some(t) = ttl.filter(|t| !t.is_empty()) {
            overrides.push(("ttl", t.to_string()));
        }
        if is_chunk_manifest {
            overrides.push(("cm", "true".to_string()));
        }
        if fsync {
            overrides.push(("fsync", "true".to_string()));
        }
        let mut replica_headers = HeaderMap::new();
        if let Some(auth) = headers.get(header::AUTHORIZATION) {
            replica_headers.insert(header::AUTHORIZATION, auth.clone());
        }
        // Go's replicaContentCrc32c: once the orientation fix rewrote the
        // bytes, the replica checks their CRC32C instead of the client's.
        let replica_crc32c = content_crc32c.as_ref().and_then(|crc| {
            if !body_rewritten {
                Some(crc.clone())
            } else if n.is_compressed() {
                None
            } else {
                Some(encode_content_crc32c(crc32c::crc32c(&n.data)))
            }
        });
        if let Some(value) = replica_crc32c.and_then(|crc| header::HeaderValue::from_str(&crc).ok())
        {
            replica_headers.insert(CONTENT_CRC32C_HEADER, value);
        }
        if n.has_pairs() {
            for (key, value) in &pair_map {
                if let (Ok(name), Ok(value)) = (
                    header::HeaderName::try_from(format!("seaweed-{key}")),
                    header::HeaderValue::from_str(value),
                ) {
                    replica_headers.insert(name, value);
                }
            }
        }
        let (content_type, replica_body) = replica_upload_body(
            &filename,
            &mime_type,
            n.is_compressed().then_some("gzip"),
            original_content_md5.as_deref().filter(|_| !body_rewritten),
            &n.data,
        );
        if let Ok(value) = header::HeaderValue::from_str(&content_type) {
            replica_headers.insert(header::CONTENT_TYPE, value);
        }
        // The forwards hold the body until they are answered, also when the
        // handler is gone.
        let charge = upload_charge.clone();
        Some(tokio::spawn(async move {
            let _charge = charge;
            let query = override_query_fields(&query_clone, &overrides, &[])?;
            let admitted = match admitted {
                Some(admitted) => admitted,
                None => AdmittedReplicas {
                    locations: replica_locations(&state_clone, vid.0, false).await?,
                    probes: Vec::new(),
                },
            };
            let forwarded = !admitted.locations.is_empty();
            let sent = do_replicated_request(
                &state_clone,
                vid.0,
                Method::POST,
                &path_clone,
                &query,
                &replica_headers,
                Some(replica_body),
                replica_jwt.as_ref(),
                Some(admitted),
                None,
            )
            .await;
            Ok::<_, ReplicationError>((forwarded, sent))
        }))
    } else {
        None
    };

    let (write_result, refused_before_append) = match local_refusal {
        Some(refused) => (Err(refused), true),
        None => {
            match write_upload_needle(&state, vid, n, fsync, pending, upload_charge.clone()).await {
                Ok(Ok(written)) => (Ok(written), false),
                Ok(Err(refused)) => (Err(refused), true),
                Err(error) => (Err(error), false),
            }
        }
    };
    if replication.is_none() && !refused_before_append {
        metrics::REPLICATION_TARGETS.observe(0.0);
    }

    // No leader-known gate: when the lookup cannot run, the write must fail
    // rather than be acknowledged on fewer copies than required. The local
    // write result takes precedence, matching Go's error ordering. The time
    // covers the local write as well, like Go's ReplicatedWrite.
    let replication_result = match replication {
        Some(task) => Some(
            task.await
                .map_err(|e| ReplicationError::from(format!("replication task failed: {}", e)))
                .flatten()
                .and_then(|(forwarded, sent)| {
                    if forwarded {
                        metrics::REPLICATION_SECONDS
                            .with_label_values(&["write"])
                            .observe(replication_started.elapsed().as_secs_f64());
                    }
                    sent
                }),
        ),
        None => None,
    };
    if write_result.is_ok()
        && let Some(Err(e)) = replication_result
    {
        tracing::error!("replicated write failed: {}", e);
        // A replica refused its forward for lack of upload budget: the client
        // gets the same 503 a refusal here would give it, so it backs off and
        // retries on a fresh assignment instead of taking a server fault. The
        // local copy has landed, so no write outcome header is set.
        let status = if e.overloaded {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        let mut response =
            write_failure(status, format!("replication failed: {}", e), Some(&query));
        if e.overloaded {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        return response;
    }

    let resp = match write_result {
        Ok((_offset, _size, is_unchanged)) => {
            if is_unchanged {
                let etag = format!("\"{}\"", needle_etag);
                (StatusCode::NO_CONTENT, [(header::ETAG, etag)]).into_response()
            } else {
                // Go only includes contentMd5 when the client provided Content-MD5
                let result = UploadResult {
                    name: if needle_has_name {
                        filename.clone()
                    } else {
                        String::new()
                    },
                    size: original_data_size, // H3: use original size, not compressed
                    etag: needle_etag.clone(),
                    mime: mime_type.clone(),
                    content_md5: original_content_md5.clone(),
                };
                let etag = needle_etag;
                let etag_header = if etag.starts_with('"') {
                    etag.clone()
                } else {
                    format!("\"{}\"", etag)
                };
                let mut resp = json_result_with_query(StatusCode::CREATED, &result, &query);
                resp.headers_mut()
                    .insert(header::ETAG, etag_header.parse().unwrap());
                if let Some(ref md5_value) = original_content_md5 {
                    resp.headers_mut()
                        .insert("Content-MD5", md5_value.parse().unwrap());
                }
                resp
            }
        }
        Err(e) => {
            metrics::HANDLER_COUNTER
                .with_label_values(&[metrics::ERROR_WRITE_TO_LOCAL_DISK])
                .inc();
            let read_only = matches!(e, crate::storage::volume::VolumeError::ReadOnly(_));
            let status = if read_only {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            let mut response = write_failure(status, format!("{}", e), Some(&query));
            // Replication or a failed append can leave another copy written.
            if read_only && refused_before_append && !fsync && !needs_replication && !is_replicate {
                response.headers_mut().insert(
                    "x-seaweed-write-outcome",
                    header::HeaderValue::from_static("refused-before-append"),
                );
            }
            response
        }
    };

    // The handler's hold on upload_charge drops here; a write task still
    // carrying the body keeps the bytes charged until it is done.
    drop(upload_charge);
    resp
}

/// The error of a failed write or delete, which counts as one.
fn write_failure(status: StatusCode, message: impl Into<String>, query: Option<&str>) -> Response {
    metrics::FILE_WRITE_FAILURES.inc();
    json_error_with_query(status, message, query)
}

/// The 503 for a client write to a volume whose replica is behind: nothing was
/// appended, and Retry-After is how long the replica said it needs, or how long
/// until a silent one is probed.
fn replica_queue_refused(
    query: &str,
    vid: VolumeId,
    replica: &str,
    wait: std::time::Duration,
) -> Response {
    metrics::HANDLER_COUNTER
        .with_label_values(&[metrics::REPLICA_QUEUE_REFUSED])
        .inc();
    let message = format!(
        "replica {} is behind on writes for {:.3}s more",
        replica,
        wait.as_secs_f64()
    );
    tracing::debug!("refuse write to volume {}: {}", vid.0, message);
    let mut response = write_failure(StatusCode::SERVICE_UNAVAILABLE, message, Some(query));
    response.headers_mut().insert(
        header::RETRY_AFTER,
        header::HeaderValue::from(upload_pace::retry_after_seconds(wait)),
    );
    response.headers_mut().insert(
        "x-seaweed-write-outcome",
        header::HeaderValue::from_static("refused-before-append"),
    );
    response
}

/// Durable uploads use the batching worker unless the server is stopping.
/// Only an inner error proves refusal before append. `charge` stays held by the
/// write for as long as it carries the body, also after the handler is gone.
async fn write_upload_needle(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    mut n: Needle,
    fsync: bool,
    pending: PendingWrite,
    charge: Arc<UploadCharge>,
) -> Result<
    Result<(u64, Size, bool), crate::storage::volume::VolumeError>,
    crate::storage::volume::VolumeError,
> {
    let queued = fsync && !*state.is_stopping.read().unwrap();
    if queued && let Some(wq) = state.write_queue.get() {
        return match wq.submit(vid, n, fsync, Some(pending), charge).await {
            Err(e) if e.is_refused() => Ok(Err(e)),
            written => written.map(Ok),
        };
    }
    let vol = {
        let store = state.store.read().unwrap();
        store.writable_volume(vid)
    };
    let vol = match vol {
        Ok(vol) => vol,
        Err(refused) => return Ok(Err(refused)),
    };
    // A delete reaching a remounted volume cannot cancel a write tracked on
    // the old one.
    if !vol.tracks_pending_write(&pending) {
        return Ok(Err(crate::storage::volume::VolumeError::NotFound));
    }
    // The wait for earlier writes, the comparison and the write run in a
    // task of their own: a handler dropped during the wait (a client that
    // disconnected while its replicas are being written) still has its write
    // land, as it did when nothing came before the write. The write enters
    // before the task is spawned, so a later upload of the same id that
    // enters first still waits for it, and the task keeps the body charged.
    let mut pending = pending;
    pending.enter();
    tokio::spawn(async move {
        let _charge = charge;
        pending.wait_for_earlier_writes().await;
        let disk = vol.disk();
        let write = move || {
            // compared before the locks
            vol.check_rewrite(&n, &mut pending);
            if fsync {
                vol.write_pending_needles(&mut [(n, true)], &[Some(pending)])
                    .pop()
                    .unwrap_or(Err(crate::storage::volume::VolumeError::NotFound))
                    .map(Ok)
            } else {
                vol.write_pending_needle_unsynced(&mut n, Some(&pending))
            }
        };
        if fsync {
            disk_io::run(disk, write).await
        } else {
            disk_io::append(disk, write).await
        }
    })
    .await
    .unwrap_or_else(|e| Err(std::io::Error::other(e)))
    .unwrap_or_else(|e| {
        if disk_queue::is_refused(&e) {
            return Ok(Err(e.into()));
        }
        Err(crate::storage::volume::VolumeError::Io(
            std::io::Error::other(format!("upload write task failed: {e}")),
        ))
    })
}

// ============================================================================
// Delete Handler
// ============================================================================

#[derive(Serialize)]
struct DeleteResult {
    size: i64,
}

/// Read option for deletes: read only the needle's header and trailer.
///
/// A delete needs to know that the needle exists, what its cookie is, and
/// whether it is a chunk manifest. None of that requires the payload. If the
/// needle turns out to be a chunk manifest, the read loads its data as well,
/// because the delete needs the manifest to delete the chunks.
pub(crate) fn delete_read_option() -> ReadOption {
    ReadOption {
        attempt_meta_only: true,
        must_meta_only: true,
        ..ReadOption::default()
    }
}

/// Reads what a delete needs to know of a needle into `n`. Before that, it cancels
/// the writes of `undo` in flight, unless the disk refuses the read.
pub(crate) async fn read_for_delete(
    vol: Option<&Arc<crate::storage::volume::Volume>>,
    n: &mut Needle,
    undo: Option<(NeedleId, Cookie)>,
) -> Result<(), crate::storage::volume::VolumeError> {
    let vol = vol
        .ok_or(crate::storage::volume::VolumeError::NotFound)?
        .clone();
    let mut read = n.clone();
    let (found, read) = disk_io::run(vol.disk(), move || {
        if let Some((id, cookie)) = undo {
            vol.cancel_pending_writes(id, cookie);
            read.id = id; // a failed read can have found another needle
        }
        let found = vol.read_needle_with_option(&mut read, &mut delete_read_option());
        (found.map(|_| ()), read)
    })
    .await?;
    *n = read;
    found
}

/// Appends the tombstone of a needle, unless it was appended after a nonzero
/// `appended_by_ns`.
pub(crate) async fn delete_needle(
    vol: Arc<crate::storage::volume::Volume>,
    mut n: Needle,
    appended_by_ns: u64,
    fsync: bool,
) -> Result<Size, crate::storage::volume::VolumeError> {
    let disk = vol.disk();
    let delete = move || vol.delete_needle_appended_by(&mut n, appended_by_ns, fsync);
    if fsync {
        disk_io::run(disk, delete).await?
    } else {
        disk_io::append(disk, delete).await?
    }
}

/// Delete the chunks of a chunk manifest needle and return the file size it
/// records, or `None` for any other needle. `Err` is the response to answer.
async fn delete_manifest_chunks(
    state: &Arc<VolumeServerState>,
    n: &Needle,
    del_query: &str,
) -> Result<Option<i64>, Response> {
    if !n.is_chunk_manifest() {
        return Ok(None);
    }
    let manifest_data = if n.is_compressed() {
        match maybe_decompress_gzip(&n.data) {
            Ok(d) => d,
            Err(GunzipError::TooLarge) => {
                return Err(write_failure(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "compressed manifest exceeds decompression limit",
                    Some(del_query),
                ));
            }
            Err(GunzipError::Decode) => n.data.clone(),
        }
    } else {
        n.data.clone()
    };

    let manifest = match serde_json::from_slice::<ChunkManifest>(&manifest_data) {
        Ok(manifest) => manifest,
        Err(e) => {
            return Err(write_failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Load chunks manifest error: {}", e),
                Some(del_query),
            ));
        }
    };

    let child_fids: Vec<String> = manifest
        .chunks
        .iter()
        .map(|chunk| chunk.fid.clone())
        .collect();
    if let Err(e) = batch_delete_file_ids(state, &child_fids).await {
        return Err(write_failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Delete chunks error: {}", e),
            Some(del_query),
        ));
    }
    Ok(Some(manifest.size as i64))
}

/// The delete goes on when the client disconnects, as in Go: a replica must not
/// keep what is gone here.
pub async fn delete_handler(
    State(state): State<Arc<VolumeServerState>>,
    request: Request<Body>,
) -> Response {
    let delete = delete_needle_and_replicas(state, request);
    let task = super::request_id::spawn_with_request_id(delete);
    task.await.unwrap_or_else(|e| {
        write_failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Deletion Failed: {}", e),
            None,
        )
    })
}

async fn delete_needle_and_replicas(
    state: Arc<VolumeServerState>,
    request: Request<Body>,
) -> Response {
    let raw_path = request.uri().path().to_string();
    let path = decode_path(&raw_path).unwrap_or_default();
    let del_query = request.uri().query().unwrap_or("").to_string();
    let del_params: ReadQueryParams = serde_urlencoded::from_str(&del_query).unwrap_or_default();
    let headers = request.headers().clone();

    let (vid, needle_id, cookie) = match parse_url_path(&path) {
        Some(parsed) => parsed,
        None => {
            return json_error_with_query(
                StatusCode::BAD_REQUEST,
                "invalid URL path",
                Some(&del_query),
            );
        }
    };

    // JWT check for writes (deletes use write key)
    let file_id = extract_file_id(&path);
    let token = extract_jwt(&headers, request.uri());
    if state
        .guard
        .read()
        .unwrap()
        .check_jwt_for_file(token.as_deref(), &file_id, true)
        .is_err()
    {
        return json_error_with_query(StatusCode::UNAUTHORIZED, "wrong jwt", Some(&del_query));
    }

    // Check for EC volume first (Go checks hasEcVolume before regular volume in DeleteHandler).
    // Go's flow: FindEcVolume -> DeleteEcShardNeedle -> writeDeleteResult
    // DeleteEcShardNeedle: reads needle, checks cookie and manifest, journals delete.
    {
        let has_ec = state.store.read().unwrap().has_ec_volume(vid);
        if has_ec {
            // Step 1: Read the EC needle to get its size and validate cookie.
            //
            // This must go through the *distributed* reader, as the GET path
            // does. The local-only `EcVolume::read_ec_shard_needle` errors
            // "ec shard N not available locally" for any interval that lives on
            // a peer, so on a standard 10+4 spread every HTTP DELETE of an EC
            // needle failed 500 and never appended to `.ecj`. The distributed
            // reader does a local-first pass in its snapshot phase, so the
            // all-shards-local case costs the same as before.
            //
            // No store guard is held across this call: the reader takes and
            // releases its own, and `RwLockReadGuard` is `!Send`.
            let ec_read_result =
                crate::server::store_ec::read_ec_shard_needle_distributed(&state, vid, needle_id)
                    .await;
            match ec_read_result {
                Ok(Some(ec_needle)) => {
                    // Step 2: check the cookie, and delete a manifest's chunks.
                    if ec_needle.cookie != cookie {
                        return json_error_with_query(
                            StatusCode::BAD_REQUEST,
                            "File Random Cookie does not match.",
                            Some(&del_query),
                        );
                    }
                    let count = match delete_manifest_chunks(&state, &ec_needle, &del_query).await {
                        Ok(manifest_size) => manifest_size.unwrap_or(ec_needle.size.0 as i64),
                        Err(response) => return response,
                    };
                    // Step 3: Journal the delete on a holder of the needle's
                    // primary data shard — Go's DeleteEcShardNeedle forwards a
                    // VolumeEcBlobDelete there rather than journaling locally,
                    // so exactly one node carries the tombstone and
                    // delete_count stays consistent across replicas.
                    match crate::server::store_ec::delete_ec_shard_needle_distributed(
                        &state, vid, needle_id,
                    )
                    .await
                    {
                        Ok(()) => {
                            let result = DeleteResult { size: count };
                            return json_response_with_params(
                                StatusCode::ACCEPTED,
                                &result,
                                Some(&del_params),
                            );
                        }
                        // Unmounted between the read and the append, or the
                        // needle went away in the same window: nothing was
                        // journalled, so answering 202 would lose the delete
                        // while reporting success.
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            let result = DeleteResult { size: 0 };
                            return json_response_with_params(
                                StatusCode::NOT_FOUND,
                                &result,
                                Some(&del_params),
                            );
                        }
                        Err(e) => {
                            return write_failure(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                format!("Deletion Failed: {}", e),
                                Some(&del_query),
                            );
                        }
                    }
                }
                Ok(None) => {
                    // Needle not in the EC index, or the volume disappeared
                    // between the `has_ec` check and the snapshot — the
                    // distributed reader reports both as `Ok(None)`, and both
                    // mean the same thing to a deleter.
                    if let Err(e) = crate::server::store_ec::forward_ec_delete_of_deleted_needle(
                        &state, vid, needle_id,
                    )
                    .await
                    {
                        return write_failure(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!("Deletion Failed: {}", e),
                            Some(&del_query),
                        );
                    }
                    let result = DeleteResult { size: 0 };
                    return json_response_with_params(
                        StatusCode::NOT_FOUND,
                        &result,
                        Some(&del_params),
                    );
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // A shard or interval the read needed is gone rather than
                    // merely remote. The GET path answers 404 here; answering
                    // 500 (as this handler did for every error) told callers to
                    // retry a delete that can never succeed.
                    let result = DeleteResult { size: 0 };
                    return json_response_with_params(
                        StatusCode::NOT_FOUND,
                        &result,
                        Some(&del_params),
                    );
                }
                Err(e) => {
                    return write_failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Deletion Failed: {}", e),
                        Some(&del_query),
                    );
                }
            }
        }
    }

    // H9: Parse custom timestamp from query param; default to now (not 0)
    let del_ts_str = del_query
        .split('&')
        .find_map(|p| p.strip_prefix("ts="))
        .unwrap_or("");
    let del_last_modified = if !del_ts_str.is_empty() {
        del_ts_str.parse::<u64>().unwrap_or_else(|_| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        })
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    };

    let mut n = Needle {
        id: needle_id,
        cookie,
        ..Needle::default()
    };

    // Read needle first to validate cookie (matching Go behavior)
    let original_cookie = cookie;
    let del_fields =
        serde_urlencoded::from_str::<Vec<(String, String)>>(&del_query).unwrap_or_default();
    let del_field = |key: &str| {
        del_fields
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    };
    let is_replicate = del_field("type") == Some("replicate");
    let fsync = del_field("fsync") == Some("true");
    let (replica_headers, replica_query) = delete_forward(&headers, &del_query, token.as_deref());
    let replication_failed = |e: String| {
        tracing::error!("replicated delete failed: {}", e);
        write_failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("replication failed: {}", e),
            Some(&del_query),
        )
    };
    let replicated = {
        let store = state.store.read().unwrap();
        store
            .find_volume(vid)
            .is_some_and(|(_, v)| v.super_block().replica_placement.get_copy_count() > 1)
    };
    // Looked up before the delete cancels or deletes anything, as Go's
    // DeleteHandler does, so a failed lookup or a refused forward leaves every
    // copy as it was.
    let replicas = if !is_replicate && replicated {
        let locations = match replica_locations(&state, vid.0, true).await {
            Ok(locations) => locations,
            Err(e) => return replication_failed(e),
        };
        if let Some(e) = delete_authorization_refusal(&state, &replica_headers, &locations) {
            return replication_failed(e);
        }
        Some(AdmittedReplicas {
            locations,
            probes: Vec::new(),
        })
    } else {
        None
    };
    {
        let vol = {
            let store = state.store.read().unwrap();
            store.find_volume(vid).map(|(_, vol)| vol)
        };
        let replicated = vol
            .as_ref()
            .is_some_and(|v| v.super_block().replica_placement.get_copy_count() > 1);
        let mut found = read_for_delete(vol.as_ref(), &mut n, None).await;
        if matches!(&found, Err(e) if !e.is_refused())
            && (is_replicate || replicated)
            && let Some(vol) = &vol
        {
            // the write this delete undoes can still be queued here
            let undo = Some((needle_id, original_cookie));
            found = read_for_delete(Some(vol), &mut n, undo).await;
        }
        match found {
            Ok(_) => {}
            Err(e) => {
                // 404 tells the forwarding replica the needle is gone here, so a
                // read that failed for any other reason must not answer it
                if !matches!(
                    e,
                    crate::storage::volume::VolumeError::NotFound
                        | crate::storage::volume::VolumeError::Deleted
                ) {
                    return write_failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Deletion Failed: {}", e),
                        Some(&del_query),
                    );
                }
                // a retry of a delete whose replica fan-out failed finds nothing
                // here, but the other replicas may still hold the needle
                if replicas.is_some()
                    && let Err(e) = do_replicated_request(
                        &state,
                        vid.0,
                        Method::DELETE,
                        &raw_path,
                        &replica_query,
                        &replica_headers,
                        None,
                        None,
                        replicas,
                        Some(std::time::Instant::now()),
                    )
                    .await
                {
                    return replication_failed(e.to_string());
                }
                let result = DeleteResult { size: 0 };
                return json_response_with_params(
                    StatusCode::NOT_FOUND,
                    &result,
                    Some(&del_params),
                );
            }
        }
    }
    if n.cookie != original_cookie {
        return json_error_with_query(
            StatusCode::BAD_REQUEST,
            "File Random Cookie does not match.",
            Some(&del_query),
        );
    }

    // Apply custom timestamp (always set — defaults to now per H9)
    n.last_modified = del_last_modified;
    n.set_has_last_modified_date();

    // If this is a chunk manifest, delete child chunks first
    let delete_size_override = match delete_manifest_chunks(&state, &n, &del_query).await {
        Ok(manifest_size) => manifest_size,
        Err(response) => return response,
    };
    // Deleting the chunks takes a while: a replica published meanwhile gets
    // the delete too. When the replicas cannot be looked up again, or the JWT
    // may not reach them, the delete fails after the rest, so a retry asks them.
    let mut unreached = None;
    let replicas = match replicas {
        Some(found) if delete_size_override.is_some() => Some(
            match replica_locations(&state, vid.0, true)
                .await
                .and_then(|locations| {
                    match delete_authorization_refusal(&state, &replica_headers, &locations) {
                        Some(e) => Err(e),
                        None => Ok(locations),
                    }
                }) {
                Ok(locations) => AdmittedReplicas {
                    locations,
                    probes: Vec::new(),
                },
                Err(e) => {
                    unreached = Some(e);
                    found
                }
            },
        ),
        replicas => replicas,
    };

    let delete_started = std::time::Instant::now();
    let delete_result = {
        let vol = {
            let store = state.store.read().unwrap();
            store
                .find_volume(vid)
                .map(|(_, vol)| vol)
                .ok_or(crate::storage::volume::VolumeError::NotFound)
        };
        match vol {
            Err(e) => Err(e),
            // Matches Store::delete_volume_needle: noWriteOrDelete rejects first.
            Ok(vol) if vol.is_no_write_or_delete() => {
                Err(crate::storage::volume::VolumeError::ReadOnly(vid))
            }
            Ok(vol) => delete_needle(vol, n, 0, fsync).await,
        }
    };

    if delete_result.is_ok() && replicas.is_none() {
        metrics::REPLICATION_TARGETS.observe(0.0);
    }
    if delete_result.is_ok()
        && replicas.is_some()
        && let Err(e) = do_replicated_request(
            &state,
            vid.0,
            Method::DELETE,
            &raw_path,
            &replica_query,
            &replica_headers,
            None,
            None,
            replicas,
            Some(delete_started),
        )
        .await
    {
        return replication_failed(e.to_string());
    }
    if delete_result.is_ok()
        && let Some(e) = unreached
    {
        return replication_failed(e);
    }

    match delete_result {
        Ok(size) => {
            let result = DeleteResult {
                size: delete_size_override.unwrap_or(size.0 as i64),
            };
            json_response_with_params(StatusCode::ACCEPTED, &result, Some(&del_params))
        }
        Err(crate::storage::volume::VolumeError::NotFound) => {
            let result = DeleteResult { size: 0 };
            json_response_with_params(StatusCode::NOT_FOUND, &result, Some(&del_params))
        }
        Err(e) => write_failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Deletion Failed: {}", e),
            Some(&del_query),
        ),
    }
}

// ============================================================================
// Status Handler
// ============================================================================

pub async fn status_handler(
    Query(params): Query<ReadQueryParams>,
    State(state): State<Arc<VolumeServerState>>,
) -> Response {
    let store = state.store.read().unwrap();
    let mut volumes = Vec::new();

    for loc in &store.locations {
        for (_vid, vol) in loc.iter_volumes() {
            // without waiting for a write, whose disk may be slow or hang
            let status = vol.collect_status().unwrap_or_default();
            let mut vol_info = serde_json::Map::new();
            vol_info.insert("Id".to_string(), serde_json::Value::from(vol.id.0));
            vol_info.insert(
                "Collection".to_string(),
                serde_json::Value::from(vol.collection.clone()),
            );
            vol_info.insert(
                "Size".to_string(),
                serde_json::Value::from(status.content_size),
            );
            vol_info.insert(
                "FileCount".to_string(),
                serde_json::Value::from(status.file_count),
            );
            vol_info.insert(
                "DeleteCount".to_string(),
                serde_json::Value::from(status.deleted_count),
            );
            vol_info.insert(
                "DeletedByteCount".to_string(),
                serde_json::Value::from(status.deleted_size),
            );
            vol_info.insert(
                "ReadOnly".to_string(),
                serde_json::Value::from(vol.is_read_only()),
            );
            vol_info.insert(
                "Version".to_string(),
                serde_json::Value::from(vol.version().0),
            );
            vol_info.insert(
                "CompactRevision".to_string(),
                serde_json::Value::from(vol.super_block().compaction_revision),
            );
            vol_info.insert(
                "ModifiedAtSecond".to_string(),
                serde_json::Value::from(vol.last_modified_ts()),
            );
            vol_info.insert(
                "DiskType".to_string(),
                serde_json::Value::from(loc.disk_type.to_string()),
            );

            let replica = &vol.super_block().replica_placement;
            let mut replica_value = serde_json::Map::new();
            if replica.diff_data_center_count > 0 {
                replica_value.insert(
                    "dc".to_string(),
                    serde_json::Value::from(replica.diff_data_center_count),
                );
            }
            if replica.diff_rack_count > 0 {
                replica_value.insert(
                    "rack".to_string(),
                    serde_json::Value::from(replica.diff_rack_count),
                );
            }
            if replica.same_rack_count > 0 {
                replica_value.insert(
                    "node".to_string(),
                    serde_json::Value::from(replica.same_rack_count),
                );
            }
            vol_info.insert(
                "ReplicaPlacement".to_string(),
                serde_json::Value::Object(replica_value),
            );

            let ttl = vol.super_block().ttl;
            let mut ttl_value = serde_json::Map::new();
            if ttl.count > 0 {
                ttl_value.insert("Count".to_string(), serde_json::Value::from(ttl.count));
            }
            if ttl.unit > 0 {
                ttl_value.insert("Unit".to_string(), serde_json::Value::from(ttl.unit));
            }
            vol_info.insert("Ttl".to_string(), serde_json::Value::Object(ttl_value));

            let (remote_storage_name, remote_storage_key) = vol.remote_storage_name_key();
            vol_info.insert(
                "RemoteStorageName".to_string(),
                serde_json::Value::from(remote_storage_name),
            );
            vol_info.insert(
                "RemoteStorageKey".to_string(),
                serde_json::Value::from(remote_storage_key),
            );
            volumes.push(serde_json::Value::Object(vol_info));
        }
    }
    volumes.sort_by(|a, b| {
        let left = a.get("Id").and_then(|v| v.as_u64()).unwrap_or_default();
        let right = b.get("Id").and_then(|v| v.as_u64()).unwrap_or_default();
        left.cmp(&right)
    });

    let mut m = serde_json::Map::new();
    m.insert(
        "Version".to_string(),
        serde_json::Value::from(crate::version::version()),
    );
    m.insert("Volumes".to_string(), serde_json::Value::Array(volumes));
    m.insert(
        "DiskStatuses".to_string(),
        serde_json::Value::Array(build_disk_statuses(&store)),
    );
    json_response_with_params(StatusCode::OK, &serde_json::Value::Object(m), Some(&params))
}

// ============================================================================
// Health Check Handler
// ============================================================================

pub async fn healthz_handler(State(state): State<Arc<VolumeServerState>>) -> Response {
    // Go's healthzHandler returns only status codes with no body text.
    let is_stopping = *state.is_stopping.read().unwrap();
    if is_stopping {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    // If not heartbeating, return 503 (matches Go health check behavior)
    if !state.is_heartbeating.load(Ordering::Relaxed) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    // A server with quarantined local replicas has faulty storage media;
    // report degraded so a load balancer can drain it.
    if state.store.read().unwrap().has_io_quarantine() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    StatusCode::OK.into_response()
}

// ============================================================================
// Metrics Handler
// ============================================================================

pub async fn metrics_handler() -> Response {
    let body = metrics::gather_metrics();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

// ============================================================================
// Stats Handlers
// ============================================================================

pub async fn stats_counter_handler(Query(params): Query<ReadQueryParams>) -> Response {
    let payload = serde_json::json!({
        "Version": crate::version::version(),
        "Counters": super::server_stats::snapshot(),
    });
    json_response_with_params(StatusCode::OK, &payload, Some(&params))
}

pub async fn stats_memory_handler(Query(params): Query<ReadQueryParams>) -> Response {
    let mem = super::memory_status::collect_mem_status();
    let payload = serde_json::json!({
        "Version": crate::version::version(),
        "Memory": {
            "goroutines": mem.goroutines,
            "all": mem.all,
            "used": mem.used,
            "free": mem.free,
            "self": mem.self_,
            "heap": mem.heap,
            "stack": mem.stack,
        },
    });
    json_response_with_params(StatusCode::OK, &payload, Some(&params))
}

pub async fn stats_disk_handler(
    Query(params): Query<ReadQueryParams>,
    State(state): State<Arc<VolumeServerState>>,
) -> Response {
    let store = state.store.read().unwrap();
    let payload = serde_json::json!({
        "Version": crate::version::version(),
        "DiskStatuses": build_disk_statuses(&store),
    });
    json_response_with_params(StatusCode::OK, &payload, Some(&params))
}

// ============================================================================
// Static Asset Handlers
// ============================================================================

pub async fn favicon_handler() -> Response {
    let asset = super::ui::favicon_asset();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, asset.content_type)],
        asset.bytes,
    )
        .into_response()
}

pub async fn static_asset_handler(Path(path): Path<String>) -> Response {
    match super::ui::lookup_static_asset(&path) {
        Some(asset) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, asset.content_type)],
            asset.bytes,
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

pub async fn ui_handler(State(state): State<Arc<VolumeServerState>>) -> Response {
    let html = super::ui::render_volume_server_html(&state);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html,
    )
        .into_response()
}

// ============================================================================
// Chunk Manifest
// ============================================================================

#[derive(Deserialize)]
struct ChunkManifest {
    #[serde(default)]
    name: String,
    #[serde(default)]
    mime: String,
    #[serde(default)]
    size: i64,
    #[serde(default)]
    chunks: Vec<ChunkInfo>,
}

#[derive(Deserialize)]
struct ChunkInfo {
    fid: String,
    offset: i64,
    size: i64,
}

fn manifest_filename(path: &str, manifest_name: &str) -> String {
    let mut filename = extract_filename_from_path(path);
    if filename.is_empty() && !manifest_name.is_empty() {
        filename = manifest_name.to_string();
    }
    filename
}

fn extension_of(filename: &str) -> String {
    filename
        .rfind('.')
        .map(|dot| filename[dot..].to_lowercase())
        .unwrap_or_default()
}

fn reject_bad_chunks(chunks: &[ChunkInfo]) -> Option<ControlFlow<Response, (Vec<u8>, HeaderMap)>> {
    for chunk in chunks {
        if chunk.offset < 0 || chunk.size < 0 {
            return Some(ControlFlow::Break(
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("invalid negative chunk offset/size in {}", chunk.fid),
                )
                    .into_response(),
            ));
        }
    }
    None
}

/// `None` is a u64 overflow or a sum that does not fit in i64.
fn sum_chunk_sizes(chunks: &[ChunkInfo]) -> Option<i64> {
    let mut sum: u64 = 0;
    for chunk in chunks {
        if chunk.size < 0 {
            return None;
        }
        sum = sum.checked_add(chunk.size as u64)?;
    }
    if sum > i64::MAX as u64 {
        return None;
    }
    Some(sum as i64)
}

fn exceeds_expansion_limit(buffered: u64) -> bool {
    buffered > MAX_EXPANSION_BYTES
}

fn manifest_too_large() -> ControlFlow<Response, (Vec<u8>, HeaderMap)> {
    ControlFlow::Break(
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            "chunk manifest exceeds expansion limit",
        )
            .into_response(),
    )
}

fn chunk_manifest_response_headers(
    n: &Needle,
    query: &ReadQueryParams,
    etag: &str,
    last_modified_str: &Option<String>,
    filename: &str,
    manifest_mime: &str,
) -> HeaderMap {
    let content_type = {
        if !manifest_mime.is_empty() && !manifest_mime.starts_with("application/octet-stream") {
            manifest_mime.to_string()
        } else {
            let ext = extension_of(filename);
            if !ext.is_empty() {
                mime_guess::from_ext(ext.trim_start_matches('.'))
                    .first()
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| "application/octet-stream".to_string())
            } else if !manifest_mime.is_empty() {
                manifest_mime.to_string()
            } else {
                "application/octet-stream".to_string()
            }
        }
    };

    let mut response_headers = HeaderMap::new();
    if let Ok(etag_val) = etag.parse() {
        response_headers.insert(header::ETAG, etag_val);
    }
    // `mime` is stored JSON; fall back when it is not a legal header value.
    let content_type_value = content_type
        .parse()
        .unwrap_or_else(|_| header::HeaderValue::from_static("application/octet-stream"));
    response_headers.insert(header::CONTENT_TYPE, content_type_value);
    response_headers.insert("X-File-Store", "chunked".parse().unwrap());

    if let Some(lm) = last_modified_str
        && let Ok(hval) = lm.parse()
    {
        response_headers.insert(header::LAST_MODIFIED, hval);
    }

    insert_pair_headers(n, &mut response_headers);

    if let Some(ref cc) = query.response_cache_control
        && let Ok(hval) = cc.parse()
    {
        response_headers.insert(header::CACHE_CONTROL, hval);
    }
    if let Some(ref ce) = query.response_content_encoding
        && let Ok(hval) = ce.parse()
    {
        response_headers.insert(header::CONTENT_ENCODING, hval);
    }
    if let Some(ref exp) = query.response_expires
        && let Ok(hval) = exp.parse()
    {
        response_headers.insert(header::EXPIRES, hval);
    }
    if let Some(ref cl) = query.response_content_language
        && let Ok(hval) = cl.parse()
    {
        response_headers.insert("Content-Language", hval);
    }
    if let Some(ref cd) = query.response_content_disposition
        && let Ok(hval) = cd.parse()
    {
        response_headers.insert(header::CONTENT_DISPOSITION, hval);
    }

    if !filename.is_empty() {
        let disposition_type = if let Some(ref dl_val) = query.dl {
            if parse_go_bool(dl_val).unwrap_or(false) {
                "attachment"
            } else {
                "inline"
            }
        } else {
            "inline"
        };
        let disposition = format_content_disposition(disposition_type, filename);
        if let Ok(hval) = disposition.parse() {
            response_headers.insert(header::CONTENT_DISPOSITION, hval);
        }
    }
    response_headers
}

/// Try to expand a chunk manifest needle into its assembled body and reply
/// headers. The Range of a GET (`get_range`) is answered here from only the
/// chunks it overlaps. Returns None if manifest can't be parsed.
async fn try_expand_chunk_manifest(
    state: &Arc<VolumeServerState>,
    n: &Needle,
    path: &str,
    query: &ReadQueryParams,
    get_range: Option<&str>,
    method: &Method,
    track_download: bool,
) -> Option<ControlFlow<Response, (Vec<u8>, HeaderMap)>> {
    let (data, compressed) = (n.data.clone(), n.is_compressed());
    let parsed = disk_io::run(None, move || {
        let data = if compressed {
            maybe_decompress_gzip(&data)?
        } else {
            data
        };
        serde_json::from_slice::<ChunkManifest>(&data).map_err(|_| GunzipError::Decode)
    })
    .await;
    let manifest = match parsed {
        Ok(Ok(m)) => m,
        Ok(Err(GunzipError::TooLarge)) => {
            return Some(ControlFlow::Break(
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "compressed manifest exceeds decompression limit",
                )
                    .into_response(),
            ));
        }
        Ok(Err(GunzipError::Decode)) => return None,
        Err(e) => {
            return Some(ControlFlow::Break(read_internal_error(format!(
                "read manifest: {e}"
            ))));
        }
    };

    if let Some(flow) = reject_bad_chunks(&manifest.chunks) {
        return Some(flow);
    }

    let Some(sum) = sum_chunk_sizes(&manifest.chunks) else {
        return Some(manifest_too_large());
    };

    // Go's tryHandleChunkedFile: ext comes from the URL (including a fid
    // suffix like /vid,fid.png) and falls back to the resolved filename's.
    let filename = manifest_filename(path, &manifest.name);
    let url_ext = extract_extension_from_path(path);
    let cm_ext = if url_ext.is_empty() {
        extension_of(&filename)
    } else {
        url_ext
    };
    let transforms_image = has_image_ops(&cm_ext, query);
    let (etag, last_modified_str) = etag_and_last_modified(n);
    let mut response_headers = chunk_manifest_response_headers(
        n,
        query,
        &etag,
        &last_modified_str,
        &filename,
        &manifest.mime,
    );
    if *method == Method::HEAD && !transforms_image {
        response_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
        response_headers.insert(header::CONTENT_LENGTH, sum.to_string().parse().unwrap());
        return Some(ControlFlow::Break(
            (StatusCode::OK, response_headers).into_response(),
        ));
    }

    let mut wanted: Option<(&str, Vec<HttpRange>)> = None;
    if transforms_image {
        if exceeds_expansion_limit(sum as u64) {
            return Some(manifest_too_large());
        }
    } else if let Some(range) = get_range.filter(|r| !ignores_range(r, sum)) {
        let parsed = parse_range_header(range, sum);
        let fetch = match &parsed {
            Err(_) => false,
            Ok(ranges) => {
                let covered = sum_ranges_size(ranges);
                if covered > 0 && exceeds_expansion_limit(covered as u64) {
                    return Some(manifest_too_large());
                }
                if manifest.chunks.len().saturating_mul(ranges.len()) > MAX_MANIFEST_RANGE_CHECKS {
                    return Some(manifest_too_large());
                }
                if buffered_span_exceeds_limit(&manifest.chunks, sum, ranges) {
                    return Some(manifest_too_large());
                }
                true
            }
        };
        if !fetch {
            response_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
            return Some(ControlFlow::Break(handle_range_request_with(
                range,
                sum,
                |_buf: &mut Vec<u8>, _, _| {},
                response_headers,
                None,
            )));
        }
        wanted = Some((range, parsed.unwrap()));
    } else if exceeds_expansion_limit(sum as u64) {
        return Some(manifest_too_large());
    }

    let size = sum as usize;
    // The bytes of each range, which later chunks overwrite as in `result`.
    let mut parts: HashMap<(usize, usize), Vec<u8>> = HashMap::new();
    let mut work: u64 = 0;
    let mut exceeds_work = |bytes: u64| {
        work += bytes;
        work > MAX_MANIFEST_WORK_BYTES
    };
    let mut result = if wanted.is_some() {
        Vec::new()
    } else {
        vec![0u8; size]
    };
    for chunk in &manifest.chunks {
        let Some(window) = chunk_window(chunk.offset, chunk.size, sum) else {
            continue;
        };
        let ranges = wanted.as_ref().map(|(_, ranges)| ranges.as_slice());
        let Some(how) = remote_read_for(chunk.offset, window, ranges) else {
            continue;
        };
        let fetched = match read_chunk_needle(state, &chunk.fid, how).await {
            Ok(d) => d,
            Err(e) => {
                return Some(ControlFlow::Break(
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("read chunk {}: {}", chunk.fid, e),
                    )
                        .into_response(),
                ));
            }
        };
        if exceeds_work(fetched.read.max(MIN_CHUNK_READ_WORK)) {
            return Some(manifest_too_large());
        }
        let offset = chunk.offset as usize;
        let file_lo = offset + fetched.origin;
        if file_lo >= size {
            continue;
        }
        let window_end = offset + window as usize;
        let copy_len = fetched
            .data
            .len()
            .min(window_end.saturating_sub(file_lo))
            .min(size - file_lo);
        if let Some((_, ranges)) = &wanted {
            let file_hi = file_lo + copy_len;
            let key = |r: &HttpRange| (r.start as usize, (r.start + r.length) as usize);
            for r in ranges {
                if r.length <= 0 {
                    continue;
                }
                let rs = r.start as usize;
                let re = rs + r.length as usize;
                let lo = rs.max(file_lo);
                let hi = re.min(file_hi);
                if lo < hi {
                    if exceeds_work((hi - lo) as u64) {
                        return Some(manifest_too_large());
                    }
                    parts.entry(key(r)).or_insert_with(|| vec![0; re - rs])[lo - rs..hi - rs]
                        .copy_from_slice(&fetched.data[lo - file_lo..hi - file_lo]);
                }
            }
        } else {
            if exceeds_work(copy_len as u64) {
                return Some(manifest_too_large());
            }
            result[file_lo..file_lo + copy_len].copy_from_slice(&fetched.data[..copy_len]);
        }
    }

    if let Some((range, _)) = wanted {
        response_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
        let read = |buf: &mut Vec<u8>, start: usize, end: usize| match parts.get(&(start, end)) {
            Some(data) => buf.extend_from_slice(data),
            None => buf.resize(buf.len() + end - start, 0),
        };
        return Some(ControlFlow::Break(handle_range_request_with(
            range,
            sum,
            read,
            response_headers,
            track_download.then(|| state.clone()),
        )));
    }

    if is_image_crop_ext(&cm_ext) {
        result = maybe_crop_image(&result, &cm_ext, query).await;
    }
    if is_image_resize_ext(&cm_ext) {
        result = maybe_resize_image(&result, &cm_ext, query).await;
    }
    Some(ControlFlow::Continue((result, response_headers)))
}

#[derive(Clone, Copy)]
enum RemoteRead {
    /// GET with no Range. Keep at most `cap` bytes. Origin 0.
    Whole { cap: u64 },
    /// `Range: bytes={lo}-{hi-1}`. The returned bytes start at chunk offset `lo`.
    Range { lo: u64, hi: u64 },
}

struct ChunkBytes {
    /// Chunk offset of `data[0]`.
    origin: usize,
    data: Vec<u8>,
    /// The bytes read or decompressed for `data`, which can be far more.
    read: u64,
}

fn chunk_window(offset: i64, size: i64, sum: i64) -> Option<i64> {
    if size <= 0 || offset >= sum {
        return None;
    }
    Some(size.min(sum - offset))
}

/// Overlap of `[offset, offset+window)` with `ranges`, as chunk-relative `[lo, hi)`.
fn overlap_span(offset: i64, window: i64, ranges: &[HttpRange]) -> Option<(i64, i64)> {
    let file_hi = offset + window;
    let mut lo = i64::MAX;
    let mut hi = i64::MIN;
    for r in ranges {
        if r.length <= 0 {
            continue;
        }
        let start = r.start.max(offset);
        let end = (r.start + r.length).min(file_hi);
        if start < end {
            lo = lo.min(start);
            hi = hi.max(end);
        }
    }
    if lo < hi {
        Some((lo - offset, hi - offset))
    } else {
        None
    }
}

/// One fetched span over `MAX_EXPANSION_BYTES`. The covered-length check does
/// not see the gap between two ranges on the same chunk.
fn buffered_span_exceeds_limit(chunks: &[ChunkInfo], sum: i64, ranges: &[HttpRange]) -> bool {
    chunks.iter().any(|chunk| {
        let Some(window) = chunk_window(chunk.offset, chunk.size, sum) else {
            return false;
        };
        let Some((lo, hi)) = overlap_span(chunk.offset, window, ranges) else {
            return false;
        };
        exceeds_expansion_limit((hi - lo) as u64)
    })
}

fn remote_read_for(offset: i64, window: i64, ranges: Option<&[HttpRange]>) -> Option<RemoteRead> {
    let (lo, hi) = match ranges {
        None => (0, window),
        Some(ranges) => overlap_span(offset, window, ranges)?,
    };
    if lo == 0 && hi == window {
        Some(RemoteRead::Whole { cap: window as u64 })
    } else {
        Some(RemoteRead::Range {
            lo: lo as u64,
            hi: hi as u64,
        })
    }
}

fn content_range_first_byte(headers: &HeaderMap) -> Option<u64> {
    let values: Vec<_> = headers.get_all(header::CONTENT_RANGE).iter().collect();
    if values.len() != 1 {
        return None;
    }
    let value = values[0].to_str().ok()?;
    let rest = value.trim().strip_prefix("bytes ")?;
    let (start_end, _) = rest.split_once('/')?;
    let (start, end) = start_end.split_once('-')?;
    if start.trim().is_empty() || start.trim() == "*" || end.trim().is_empty() {
        return None;
    }
    start.trim().parse().ok()
}

async fn read_limited_body(resp: &mut reqwest::Response, cap: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while out.len() < cap {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let room = cap - out.len();
                if chunk.len() <= room {
                    out.extend_from_slice(&chunk);
                } else {
                    out.extend_from_slice(&chunk[..room]);
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => return Err(format!("read body: {e}")),
        }
    }
    Ok(out)
}

/// Read one chunk-manifest chunk's final (decompressed) content bytes from
/// wherever it lives: a local regular volume, a local EC volume
/// (reconstruct-on-read from surviving shards), or a peer resolved via the
/// master. Mirrors Go's ChunkedFileReader, which looks every chunk up through
/// the master instead of assuming a local regular needle.
async fn read_chunk_needle(
    state: &Arc<VolumeServerState>,
    fid: &str,
    how: RemoteRead,
) -> Result<ChunkBytes, String> {
    let (vid, nid, cookie) =
        parse_url_path(fid).ok_or_else(|| format!("invalid chunk fid: {}", fid))?;

    // Decide where the chunk lives under one store read lock; drop it before any
    // await (the EC and remote paths are async).
    enum Placement {
        Ec,
        Remote,
        Local(std::sync::Arc<crate::storage::volume::Volume>),
    }
    let placement = {
        let store = state.store.read().unwrap();
        if let Some((_, vol)) = store.find_volume(vid) {
            Placement::Local(vol)
        } else if store.find_ec_volume(vid).is_some() {
            Placement::Ec
        } else {
            Placement::Remote
        }
    };

    match placement {
        Placement::Local(vol) => {
            let volume = vol.clone();
            let n = disk_io::run(vol.disk(), move || {
                let mut n = Needle {
                    id: nid,
                    cookie,
                    ..Needle::default()
                };
                volume.read_needle(&mut n).map(|_| n)
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
            let chunk = cookie_checked_chunk(n, cookie).await?;
            // The Go server fetches every chunk with an HTTP GET, which
            // counts as a client read of the chunk's volume.
            vol.note_client_read();
            Ok(chunk)
        }
        Placement::Ec => {
            match crate::server::store_ec::read_ec_shard_needle_distributed(state, vid, nid).await {
                Ok(Some(n)) => cookie_checked_chunk(n, cookie).await,
                Ok(None) => Err("not found".to_string()),
                Err(e) => Err(format!("{}", e)),
            }
        }
        // The peer serves through its own GET handler, which validates the cookie.
        Placement::Remote => {
            read_remote_chunk_needle(state, &FileId::new(vid, nid, cookie), how).await
        }
    }
}

/// Validate a locally-read chunk's cookie against the one in its fid, then return
/// its content bytes. The main GET paths check the cookie after a read; a chunk
/// read must do the same so a stale/guessed id can't serve another needle's data.
async fn cookie_checked_chunk(n: Needle, cookie: Cookie) -> Result<ChunkBytes, String> {
    if n.cookie != cookie {
        return Err("not found".to_string());
    }
    if !n.is_compressed() {
        return decompress_chunk(n);
    }
    disk_io::run(None, move || decompress_chunk(n))
        .await
        .map_err(|e| e.to_string())?
}

/// Return a needle's content bytes, decompressing gzip payloads the way the read
/// handler does for a client that did not ask for gzip.
fn decompress_chunk(n: Needle) -> Result<ChunkBytes, String> {
    let compressed = n.is_compressed();
    let mut data = n.data;
    let mut read = data.len();
    if compressed {
        let mut decompressed = Vec::new();
        let gunzipped = gunzip_to_vec(&data, &mut decompressed);
        read = read.max(decompressed.len());
        match gunzipped {
            Ok(_) => data = decompressed,
            Err(GunzipError::TooLarge) => {
                return Err("compressed chunk exceeds decompression limit".to_string());
            }
            // Not valid gzip; keep the raw bytes, matching the prior fallback.
            Err(GunzipError::Decode) => {}
        }
    }
    Ok(ChunkBytes {
        origin: 0,
        data,
        read: read as u64,
    })
}

/// Fetch a chunk that is not hosted locally from a peer volume server. The peer
/// serves the final (decompressed) bytes whether the chunk is on a regular or EC
/// volume, so a chunk whose EC shards live elsewhere is still reconstructed on
/// the holder's side. A chunk that is a manifest is read as stored, like a local
/// one: expanding it could go on without end. Mirrors Go's
/// ChunkedFileReader.readChunk.
async fn read_remote_chunk_needle(
    state: &Arc<VolumeServerState>,
    fid: &FileId,
    how: RemoteRead,
) -> Result<ChunkBytes, String> {
    let (locations, _) = lookup_volume(
        state.outgoing_grpc_tls.as_ref(),
        &state.current_master().await,
        fid.volume_id.0,
    )
    .await?;
    if locations.is_empty() {
        return Err("not found".to_string());
    }

    let mut last_err = String::new();
    for loc in &locations {
        // Skip self: the local paths already ruled this server out.
        if loc.url.contains(&state.self_url) {
            continue;
        }
        let target_http = to_http_address(&loc.url);
        let url = match normalize_outgoing_http_url(
            &state.outgoing_http_scheme,
            &format!("{}/{}?proxied=true&cm=false", target_http, fid),
        ) {
            Ok(u) => u,
            Err(e) => {
                last_err = e;
                continue;
            }
        };
        let mut req = state.http_client.get(&url);
        // Signed per chunk for a peer that has jwt.signing.read set, as Go's
        // tryHandleChunkedFile does; the caller's request was authorized for
        // the manifest.
        let token = {
            let guard = state.guard.read().unwrap();
            crate::security::gen_jwt(
                &guard.read_signing_key,
                guard.read_expires_after_sec,
                &extract_file_id(&format!("/{fid}")),
            )
            .ok()
        };
        if let Some(token) = token {
            req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let (origin, cap) = match how {
            RemoteRead::Whole { cap } => (0usize, cap as usize),
            RemoteRead::Range { lo, hi } => {
                req = req.header(header::RANGE, format!("bytes={lo}-{}", hi - 1));
                (lo as usize, (hi - lo) as usize)
            }
        };
        match req.send().await {
            Ok(mut resp) => {
                let status = resp.status();
                let err = match how {
                    RemoteRead::Whole { .. } if status.is_success() => None,
                    RemoteRead::Range { lo, .. }
                        if status.as_u16() == StatusCode::PARTIAL_CONTENT.as_u16() =>
                    {
                        match content_range_first_byte(resp.headers()) {
                            Some(start) if start == lo => None,
                            _ => Some(format!("{url} Content-Range does not start at {lo}")),
                        }
                    }
                    _ => Some(format!("{url} returned {status}")),
                };
                if let Some(err) = err {
                    last_err = err;
                    continue;
                }
                match read_limited_body(&mut resp, cap).await {
                    Ok(data) => {
                        let read = data.len() as u64;
                        return Ok(ChunkBytes { origin, data, read });
                    }
                    Err(e) => last_err = format!("read body from {url}: {e}"),
                }
            }
            Err(e) => last_err = format!("request to {url} failed: {e}"),
        }
    }
    Err(if last_err.is_empty() {
        "not found".to_string()
    } else {
        last_err
    })
}

// ============================================================================
// Helpers
// ============================================================================

fn build_disk_statuses(store: &crate::storage::store::Store) -> Vec<serde_json::Value> {
    let mut disk_statuses = Vec::new();
    for loc in &store.locations {
        let resolved_dir = absolute_display_path(&loc.directory);
        let (all, free) = crate::storage::disk_location::get_disk_stats(&resolved_dir);
        let used = all.saturating_sub(free);
        let percent_free = if all > 0 {
            (free as f64 / all as f64) * 100.0
        } else {
            0.0
        };
        let percent_used = if all > 0 {
            (used as f64 / all as f64) * 100.0
        } else {
            0.0
        };

        // Match Go encoding/json on protobuf struct (snake_case json tags)
        disk_statuses.push(serde_json::json!({
            "dir": resolved_dir,
            "all": all,
            "used": used,
            "free": free,
            "percent_free": percent_free,
            "percent_used": percent_used,
            "disk_type": loc.disk_type.to_string(),
        }));
    }
    disk_statuses
}

/// Serialize to JSON with 1-space indent (matches Go's `json.MarshalIndent(obj, "", " ")`).
fn to_pretty_json<T: Serialize>(value: &T) -> String {
    let mut buf = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b" ");
    let mut ser = serde_json::Serializer::with_formatter(&mut buf, formatter);
    value.serialize(&mut ser).unwrap();
    String::from_utf8(buf).unwrap()
}

fn json_response_with_params<T: Serialize>(
    status: StatusCode,
    body: &T,
    params: Option<&ReadQueryParams>,
) -> Response {
    let is_pretty = params
        .and_then(|params| params.pretty.as_ref())
        .is_some_and(|value| !value.is_empty());

    let json_body = if is_pretty {
        to_pretty_json(body)
    } else {
        serde_json::to_string(body).unwrap()
    };

    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Content-Type-Options", "nosniff")
        .body(Body::from(json_body))
        .unwrap()
}

/// Return a JSON error response, honoring `?pretty=<any non-empty value>` for pretty-printed JSON.
pub(super) fn json_error_with_query(
    status: StatusCode,
    msg: impl Into<String>,
    query: Option<&str>,
) -> Response {
    let body = serde_json::json!({"error": msg.into()});

    let is_pretty = query.is_some_and(|q| {
        q.split('&')
            .any(|p| p.starts_with("pretty=") && p.len() > "pretty=".len())
    });

    let json_body = if is_pretty {
        to_pretty_json(&body)
    } else {
        serde_json::to_string(&body).unwrap()
    };

    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Content-Type-Options", "nosniff")
        .body(Body::from(json_body))
        .unwrap()
}

/// Return a JSON response honoring `?pretty=<any non-empty value>` from a raw query string.
fn json_result_with_query<T: Serialize>(status: StatusCode, body: &T, query: &str) -> Response {
    let is_pretty = query
        .split('&')
        .any(|p| p.starts_with("pretty=") && p.len() > "pretty=".len());

    let json_body = if is_pretty {
        to_pretty_json(body)
    } else {
        serde_json::to_string(body).unwrap()
    };

    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Content-Type-Options", "nosniff")
        .body(Body::from(json_body))
        .unwrap()
}

/// Extract JWT token from query param, Authorization header, or Cookie.
/// Query param takes precedence over header, header over cookie.
fn extract_jwt(headers: &HeaderMap, uri: &axum::http::Uri) -> Option<String> {
    // 1. Go's r.URL.Query().Get("jwt"); an empty value falls through
    if let Some(value) = uri
        .query()
        .and_then(|query| first_query_value(query, "jwt"))
        .filter(|value| !value.is_empty())
    {
        return Some(value);
    }

    // 2. Check Authorization: Bearer <token> (case-insensitive prefix)
    if let Some(auth) = headers.get(header::AUTHORIZATION)
        && let Ok(auth_str) = auth.to_str()
        && auth_str.len() > 7
        && auth_str[..7].eq_ignore_ascii_case("bearer ")
    {
        return Some(auth_str[7..].to_string());
    }

    // 3. Check Cookie
    if let Some(cookie_header) = headers.get(header::COOKIE)
        && let Ok(cookie_str) = cookie_header.to_str()
    {
        for cookie in cookie_str.split(';') {
            let cookie = cookie.trim();
            if let Some(value) = cookie.strip_prefix("AT=")
                && !value.is_empty()
            {
                return Some(value.to_string());
            }
        }
    }

    None
}

// ============================================================================
// Auto-compression helpers (matches Go's util.IsCompressableFileType)
// ============================================================================

/// Check if a file type should be compressed based on extension and MIME type.
/// Returns true only when we are sure the type is compressible.
fn is_compressible_file_type(ext: &str, mtype: &str) -> bool {
    let ext = ext.to_ascii_lowercase();
    let ext = ext.as_str();
    let mtype = mtype
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let mtype = mtype.as_str();
    // text/*
    if mtype.starts_with("text/") {
        return true;
    }
    // Compressible image/audio formats
    match ext {
        ".svg" | ".bmp" | ".wav" => return true,
        _ => {}
    }
    // Most image/* formats are already compressed
    if mtype.starts_with("image/") {
        return false;
    }
    // By file extension
    match ext {
        ".zip" | ".rar" | ".gz" | ".bz2" | ".xz" | ".zst" | ".br" => return false,
        ".pdf" | ".txt" | ".html" | ".htm" | ".css" | ".js" | ".json" => return true,
        ".php" | ".java" | ".go" | ".rb" | ".c" | ".cpp" | ".h" | ".hpp" => return true,
        ".png" | ".jpg" | ".jpeg" => return false,
        _ => {}
    }
    // By MIME type
    if mtype.starts_with("application/") {
        if mtype.ends_with("zstd") {
            return false;
        }
        if mtype.ends_with("xml") {
            return true;
        }
        if mtype.ends_with("script") {
            return true;
        }
        if mtype.ends_with("json") || mtype.ends_with("json-seq") {
            return true;
        }
        if mtype.ends_with("vnd.rar") {
            return false;
        }
    }
    if mtype.starts_with("audio/") {
        let sub = mtype.strip_prefix("audio/").unwrap_or("");
        if matches!(sub, "wave" | "wav" | "x-wav" | "x-pn-wav") {
            return true;
        }
    }
    false
}

/// One-part multipart upload of a stored needle, the form Go's upload_content
/// sends: the bytes as stored, labeled with their content encoding.
fn replica_upload_body(
    filename: &str,
    mime: &str,
    content_encoding: Option<&str>,
    content_md5: Option<&str>,
    data: &[u8],
) -> (String, bytes::Bytes) {
    let boundary = uuid::Uuid::new_v4().simple().to_string();
    let mut head = format!(
        "--{boundary}\r\nContent-Disposition: {}\r\n",
        format_content_disposition("form-data; name=\"file\"", filename)
    );
    if !mime.is_empty() {
        head.push_str(&format!("Content-Type: {mime}\r\n"));
    }
    if let Some(encoding) = content_encoding {
        head.push_str(&format!("Content-Encoding: {encoding}\r\n"));
    }
    if let Some(md5) = content_md5 {
        head.push_str(&format!("Content-MD5: {md5}\r\n"));
    }
    head.push_str("\r\n");
    let tail = format!("\r\n--{boundary}--\r\n");
    let mut body = Vec::with_capacity(head.len() + data.len() + tail.len());
    body.extend_from_slice(head.as_bytes());
    body.extend_from_slice(data);
    body.extend_from_slice(tail.as_bytes());
    (
        format!("multipart/form-data; boundary={boundary}"),
        body.into(),
    )
}

/// Try to gzip data. Returns None on error.
fn try_gzip_data(data: &[u8]) -> Option<Vec<u8>> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data).ok()?;
    encoder.finish().ok()
}

pub(super) fn maybe_decompress_gzip(data: &[u8]) -> Result<Vec<u8>, GunzipError> {
    let mut decompressed = Vec::new();
    gunzip_to_vec(data, &mut decompressed)?;
    Ok(decompressed)
}

/// On a decode error `out` holds what came before it.
fn gunzip_to_vec(data: &[u8], out: &mut Vec<u8>) -> Result<u64, GunzipError> {
    // Data that can be over the limit is measured before any of it is kept.
    if data.len() as u64 > MAX_EXPANSION_BYTES / MAX_DEFLATE_RATIO {
        match gunzip_to(data, &mut std::io::sink(), MAX_EXPANSION_BYTES) {
            Ok(size) => out.reserve_exact(size as usize),
            Err(GunzipError::TooLarge) => return Err(GunzipError::TooLarge),
            Err(GunzipError::Decode) => {}
        }
    }
    gunzip_to(data, out, MAX_EXPANSION_BYTES)
}

fn gunzip_to(
    data: &[u8],
    out: &mut impl std::io::Write,
    limit: u64,
) -> Result<u64, GunzipError> {
    use flate2::read::MultiGzDecoder;
    use std::io::Read;
    // Cap the output so a crafted, highly-compressible (gzip-bomb) needle cannot
    // OOM the server when decompressed on read. take(limit+1) lets us
    // tell "exactly at the limit" apart from "over it", which we reject as
    // TooLarge so callers fail the request instead of silently using raw bytes.
    let mut decoder = MultiGzDecoder::new(data).take(limit + 1);
    let n = std::io::copy(&mut decoder, out).map_err(|_| GunzipError::Decode)?;
    if n > limit {
        return Err(GunzipError::TooLarge);
    }
    Ok(n)
}

/// The size and checksum of an upload's uncompressed bytes, taken without
/// holding them: a small gzipped body can expand to the file size limit.
struct UploadDigest {
    size: u64,
    md5: Option<md5::Md5>,
    crc32c: Option<CRC>,
}

impl UploadDigest {
    fn new(with_md5: bool, with_crc32c: bool) -> Self {
        UploadDigest {
            size: 0,
            md5: with_md5.then(md5::Md5::default),
            crc32c: with_crc32c.then(CRC::default),
        }
    }

    fn update(&mut self, data: &[u8]) {
        self.size += data.len() as u64;
        if let Some(md5) = &mut self.md5 {
            md5::Digest::update(md5, data);
        }
        self.crc32c = self.crc32c.map(|crc| crc.update(data));
    }
}

impl std::io::Write for UploadDigest {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.update(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Go's needle.ContentCrc32cHeader: the CRC32C of the file data an upload
/// carries, over the bytes Content-MD5 covers (after undoing gzip), as the
/// standard base64 of the big-endian checksum.
const CONTENT_CRC32C_HEADER: &str = "X-Seaweed-Content-Crc32c";

fn encode_content_crc32c(crc: u32) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes())
}

/// Go's checkContentCrc32c (weed/storage/needle/content_crc32c.go): refuse a
/// value that is not a base64 CRC32C or that differs from the data's.
fn check_content_crc32c(expected: &str, actual: CRC, size: u64) -> Result<(), String> {
    use base64::Engine;
    let want = base64::engine::general_purpose::STANDARD
        .decode(expected)
        .ok()
        .and_then(|b| <[u8; 4]>::try_from(b.as_slice()).ok())
        .map(u32::from_be_bytes)
        .ok_or_else(|| {
            format!(
                "{} [{}] is not the base64 of a 4-byte crc32c",
                CONTENT_CRC32C_HEADER, expected
            )
        })?;
    if want != actual.0 {
        return Err(format!(
            "{} did not match crc32c of file data expected [{}] received [{}] size {}",
            CONTENT_CRC32C_HEADER,
            expected,
            encode_content_crc32c(actual.0),
            size
        ));
    }
    Ok(())
}

/// Whether this process runs under `fips.mode = strict`, where it computes no
/// MD5.
fn strict_fips_mode() -> bool {
    seaweed_common::fips::process_mode() == seaweed_common::fips::FipsMode::Strict
}

fn encode_content_md5(md5: md5::Md5) -> String {
    use base64::Engine;
    use md5::Digest;
    base64::engine::general_purpose::STANDARD.encode(md5.finalize())
}

#[cfg(test)]
fn compute_md5_base64(data: &[u8]) -> String {
    use md5::Digest;
    encode_content_md5(md5::Md5::new_with_prefix(data))
}

fn clean_windows_path_base(value: &str) -> String {
    let cleaned = value.replace('\\', "/");
    cleaned.rsplit('/').next().unwrap_or(&cleaned).to_string()
}

/// Go's multipart Part.FileName(): the RFC 2231 `filename*` that
/// mime.FormatMediaType writes for a non-ASCII name wins over `filename`,
/// whose quoted form is unescaped as Go's mime.ParseMediaType does.
fn part_file_name(field: &multer::Field<'_>) -> Option<String> {
    let disposition = field
        .headers()
        .get(header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok());
    disposition
        .and_then(extended_file_name)
        .or_else(|| {
            let value = disposition_param(disposition?, "filename")?;
            match value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
                Some(quoted) => {
                    // Go unescapes a backslash only before a tspecial, so
                    // a Windows path keeps its separators.
                    let tspecial = |c: char| "()<>@,;:\\\"/[]?=".contains(c);
                    let mut name = String::with_capacity(quoted.len());
                    let mut chars = quoted.chars().peekable();
                    while let Some(c) = chars.next() {
                        match chars.peek() {
                            Some(&next) if c == '\\' && tspecial(next) => {
                                name.push(next);
                                chars.next();
                            }
                            _ => name.push(c),
                        }
                    }
                    Some(name)
                }
                None => Some(value.to_string()),
            }
        })
        .filter(|name| !name.is_empty())
        .or_else(|| field.file_name().map(str::to_string))
}

/// The raw value of a Content-Disposition parameter, splitting on `;` outside
/// quoted strings.
fn disposition_param<'a>(disposition: &'a str, name: &str) -> Option<&'a str> {
    let mut params = Vec::new();
    let (mut start, mut quoted, mut escaped) = (0, false, false);
    for (i, c) in disposition.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            ';' if !quoted => {
                params.push(&disposition[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    params.push(&disposition[start..]);
    params.into_iter().skip(1).find_map(|param| {
        let (key, value) = param.split_once('=')?;
        key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// Go's decode2231Enc for `filename*=charset'lang'percent-encoded`.
fn extended_file_name(disposition: &str) -> Option<String> {
    let value = disposition_param(disposition, "filename*")?;
    let mut fields = value.splitn(3, '\'');
    let (charset, _language, encoded) = (fields.next()?, fields.next()?, fields.next()?);
    if !charset.eq_ignore_ascii_case("utf-8") && !charset.eq_ignore_ascii_case("us-ascii") {
        return None;
    }
    let bytes = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            decoded.push(bytes[i]);
            i += 1;
            continue;
        }
        let hex = bytes.get(i + 1..i + 3)?;
        if !hex.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        decoded.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
        i += 3;
    }
    String::from_utf8(decoded)
        .ok()
        .filter(|name| !name.is_empty())
}

fn parse_content_disposition_filename(value: &str) -> Option<String> {
    let mut filename: Option<String> = None;
    let mut name: Option<String> = None;

    for segment in value.split(';') {
        let segment = segment.trim();
        if segment.is_empty() {
            continue;
        }
        let lower = segment.to_ascii_lowercase();
        if lower.starts_with("filename=") {
            let raw = segment[9..].trim();
            let trimmed = raw
                .strip_prefix('\"')
                .and_then(|s| s.strip_suffix('\"'))
                .unwrap_or(raw);
            filename = Some(clean_windows_path_base(trimmed));
        } else if lower.starts_with("name=") {
            let raw = segment[5..].trim();
            let trimmed = raw
                .strip_prefix('\"')
                .and_then(|s| s.strip_suffix('\"'))
                .unwrap_or(raw);
            name = Some(clean_windows_path_base(trimmed));
        }
    }

    let candidate = filename.or(name);
    candidate.filter(|s| !s.is_empty())
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn upload_result_includes_zero_size() {
        let result = UploadResult {
            name: String::new(),
            size: 0,
            etag: "00000000".into(),
            mime: String::new(),
            content_md5: None,
        };
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            serde_json::json!({"size": 0, "eTag": "00000000"})
        );
    }

    #[tokio::test]
    async fn test_an_image_over_the_bound_is_served_as_stored() {
        let data = crate::images::tests::png_declaring(8193, 8192);
        let query = ReadQueryParams {
            width: Some(1),
            crop_x2: Some(1),
            crop_y2: Some(1),
            ..Default::default()
        };
        assert!(maybe_crop_image(&data, ".png", &query).await == data);
        assert!(maybe_resize_image(&data, ".png", &query).await == data);
    }

    #[tokio::test]
    async fn test_resize_image_by_one_side_keeps_the_ratio() {
        let mut src = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(200, 100)
            .write_to(&mut src, image::ImageFormat::Png)
            .unwrap();
        for (width, height, want) in [
            (Some(50), None, (50, 25)),
            (None, Some(50), (100, 50)),
            (Some(300), None, (200, 100)),
        ] {
            for mode in [None, Some("fit"), Some("fill")] {
                let query = ReadQueryParams {
                    width,
                    height,
                    mode: mode.map(str::to_string),
                    ..Default::default()
                };
                let resized = maybe_resize_image(src.get_ref(), ".png", &query).await;
                let img = image::load_from_memory(&resized).unwrap();
                assert_eq!(
                    (img.width(), img.height()),
                    want,
                    "width={width:?} height={height:?} mode={mode:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_resize_image_by_both_sides_stays_within_the_source() {
        let mut src = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(200, 100)
            .write_to(&mut src, image::ImageFormat::Png)
            .unwrap();
        for (width, height, mode, want) in [
            (150, 150, None, (100, 100)),
            (150, 150, Some("fill"), (100, 100)),
            (150, 150, Some("fit"), (150, 75)),
            (100, 80, None, (100, 80)),
            (100, 80, Some("fill"), (100, 80)),
            (100, 80, Some("fit"), (100, 50)),
            (199, 200, None, (199, 100)),
            (100000, 99, None, (200, 99)),
            (100000, 99, Some("fill"), (200, 1)),
            (100000, 99, Some("fit"), (198, 99)),
            (99, 100000, None, (99, 100)),
            (99, 100000, Some("fill"), (1, 100)),
        ] {
            let query = ReadQueryParams {
                width: Some(width),
                height: Some(height),
                mode: mode.map(str::to_string),
                ..Default::default()
            };
            let resized = maybe_resize_image(src.get_ref(), ".png", &query).await;
            let img = image::load_from_memory(&resized).unwrap();
            assert_eq!(
                (img.width(), img.height()),
                want,
                "width={width} height={height} mode={mode:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_resize_image_from_a_narrow_source() {
        let mut src = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(10000, 10)
            .write_to(&mut src, image::ImageFormat::Png)
            .unwrap();
        for (width, height, mode, want) in [
            (100, 100, Some("fill"), (10, 10)),
            (9999, 10000, None, (9999, 10)),
        ] {
            let query = ReadQueryParams {
                width: Some(width),
                height: Some(height),
                mode: mode.map(str::to_string),
                ..Default::default()
            };
            let resized = maybe_resize_image(src.get_ref(), ".png", &query).await;
            let img = image::load_from_memory(&resized).unwrap();
            assert_eq!(
                (img.width(), img.height()),
                want,
                "width={width} height={height} mode={mode:?}"
            );
        }
    }

    /// A replica that reads the forward and never answers. Each request's
    /// first line is sent on the returned channel.
    async fn spawn_silent_replica() -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (received, receipts) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let received = received.clone();
                tokio::spawn(async move {
                    let mut request = vec![0u8; 4096];
                    let n = socket.read(&mut request).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&request[..n]).into_owned();
                    let _ = received.send(text.lines().next().unwrap_or("").to_string());
                    std::future::pending::<()>().await;
                });
            }
        });
        (addr, receipts)
    }

    /// A replica that no longer holds the needle answers a forwarded delete
    /// with 404, which means it is gone there too.
    #[tokio::test]
    async fn test_replicated_delete_takes_a_replica_404_as_done() {
        let tmp = tempfile::TempDir::new().unwrap();
        let app = axum::Router::new().fallback(|| async { StatusCode::NOT_FOUND });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        for (method, done) in [
            (axum::http::Method::DELETE, true),
            (axum::http::Method::POST, false),
        ] {
            let sent = do_replicated_request(
                &state,
                1,
                method.clone(),
                "/1,01ab",
                "",
                &axum::http::HeaderMap::new(),
                None,
                None,
                None,
                None,
            )
            .await;
            assert_eq!(sent.is_ok(), done, "{method}: {sent:?}");
        }
    }

    /// A volume grown degraded keeps its placement's copy count in the super
    /// block; the master's min_writable_copies lets it write with fewer.
    #[tokio::test]
    async fn http_replicated_write_uses_the_master_min_writable_copies() {
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let app = axum::Router::new().fallback(|| async { StatusCode::CREATED });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for (min_writable_copies, written) in [(0, false), (2, true), (3, false)] {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
            state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1
                .set_replica_placement(ReplicaPlacement::from_string("200").unwrap())
                .unwrap();
            *state.current_master_url.write().await = spawn_lookup_master(move |vid| {
                let location = |url: String| master_pb::Location {
                    url,
                    ..Default::default()
                };
                let mut answer = lookup_answer(
                    vid,
                    vec![
                        location("127.0.0.1:8080".to_string()),
                        location(peer.to_string()),
                    ],
                    "",
                );
                answer.volume_id_locations[0].min_writable_copies = min_writable_copies;
                Ok(answer)
            })
            .await;

            let response = super::super::volume_server::build_admin_router(state)
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c04u64))
                        .body(Body::from("x"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status() == StatusCode::CREATED,
                written,
                "{min_writable_copies}: {}",
                response.status()
            );
        }
    }

    /// A write forward carries a JWT signed for it, not the incoming one, which
    /// can expire while the body streams in.
    #[tokio::test]
    async fn test_replicated_write_forwards_a_fresh_jwt() {
        use crate::security::{SigningKey, decode_jwt};
        let tmp = tempfile::TempDir::new().unwrap();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().fallback(move |request: Request<Body>| {
            let auths: Vec<String> = request
                .headers()
                .get_all(header::AUTHORIZATION)
                .iter()
                .map(|v| v.to_str().unwrap().to_string())
                .collect();
            let _ = sent.send((request.uri().query().unwrap_or("").to_string(), auths));
            async { StatusCode::CREATED }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        let key = SigningKey(b"replica-forward-key".to_vec());
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer stale".parse().unwrap());
        do_replicated_request(
            &state,
            1,
            Method::POST,
            "/1,01ab_1",
            "ts=1",
            &headers,
            Some(bytes::Bytes::from_static(b"x")),
            Some(&ReplicaJwt {
                signing_key: key.clone(),
                expires_after_sec: 10,
                file_id: "1,01ab".to_string(),
                chunk_manifest: true,
            }),
            None,
            None,
        )
        .await
        .unwrap();
        let (query, auths) = received.try_recv().expect("no forward");
        assert_eq!(query, "ts=1&type=replicate");
        assert_eq!(auths.len(), 1, "{auths:?}");
        let token = auths[0].strip_prefix("Bearer ").unwrap();
        let claims = decode_jwt(&key, token, &[]).unwrap();
        assert_eq!(claims.fid.as_deref(), Some("1,01ab"));
        assert!(claims.exp.is_some());
        assert!(claims.cm);
        assert_eq!(
            without_query_field("jwt=stale&%6Awt=x&ts=1&xjwt=y", "jwt"),
            "ts=1&xjwt=y"
        );
    }

    /// The whole replicated write path, not only the request builder: the
    /// replica receives the forward, never answers, and the write fails at
    /// the bound for its body with an error naming that replica.
    #[tokio::test]
    async fn test_replicated_write_fails_at_the_bound_when_a_peer_never_answers() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (peer, mut receipts) = spawn_silent_replica().await;
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        let body = bytes::Bytes::from(vec![0u8; REPLICA_MIN_BYTES_PER_SEC as usize]);
        let bound = replica_request_timeout(body.len());
        let started = std::time::Instant::now();
        let sent = do_replicated_request(
            &state,
            1,
            axum::http::Method::POST,
            "/1,01ab",
            "",
            &axum::http::HeaderMap::new(),
            Some(body),
            None,
            None,
            None,
        )
        .await;
        let took = started.elapsed();
        let forwarded = receipts
            .try_recv()
            .expect("the replica never received the forward");
        assert!(
            forwarded.starts_with("POST /1,01ab?") && forwarded.contains("type=replicate"),
            "{forwarded}"
        );
        let error = sent.expect_err("a silent replica cannot ack the write");
        assert!(!error.overloaded, "{error}");
        assert_eq!(error.reason, ReplicationFailure::Timeout, "{error}");
        assert!(error.to_string().contains(&peer.to_string()), "{error}");
        assert!(
            took >= bound && took < bound + std::time::Duration::from_secs(5),
            "{took:?}"
        );
        assert_eq!(
            upload_pace::replica_wait(&peer.to_string(), std::time::Instant::now()),
            std::time::Duration::ZERO,
            "without an upload limit a silent replica is not marked"
        );
    }

    /// A replica that resets the connection mid-body, as one closing a
    /// pooled connection at its idle timeout does, gets the forward once more.
    #[tokio::test]
    async fn test_replicated_write_resends_after_a_connection_reset() {
        use tokio::io::AsyncReadExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let (received, mut receipts) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = vec![0u8; 1024];
            let _ = socket.read(&mut head).await;
            socket.set_zero_linger().unwrap();
            drop(socket);
            let app = axum::Router::new()
                .fallback(move |body: bytes::Bytes| {
                    let _ = received.send(body.len());
                    async { StatusCode::CREATED }
                })
                .layer(axum::extract::DefaultBodyLimit::disable());
            axum::serve(listener, app).await.unwrap();
        });
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        let body = bytes::Bytes::from(vec![7u8; 8 << 20]);
        let sent = do_replicated_request(
            &state,
            1,
            axum::http::Method::POST,
            "/1,01ab",
            "",
            &axum::http::HeaderMap::new(),
            Some(body.clone()),
            None,
            None,
            None,
        )
        .await;
        sent.expect("the resend reaches the replica on a new connection");
        assert_eq!(receipts.try_recv(), Ok(body.len()));
    }

    /// A replica that closes a pooled connection as the forward comes in on it,
    /// at its idle timeout, ends the stream without a reset.
    #[tokio::test]
    async fn test_replicated_write_resends_after_an_idle_close() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let tmp = tempfile::TempDir::new().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let (accepted, mut accepts) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            for first in [true, false] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = accepted.send(());
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut served = 0;
                    loop {
                        // Each request ends with its body of three bytes. It is read
                        // to its end: closing with bytes unread resets the connection.
                        while !request.ends_with(b"\r\n\r\nabc") {
                            let mut part = [0u8; 1024];
                            match socket.read(&mut part).await {
                                Ok(n) if n > 0 => request.extend_from_slice(&part[..n]),
                                _ => return,
                            }
                        }
                        request.clear();
                        if first && served == 1 {
                            return;
                        }
                        served += 1;
                        let created = b"HTTP/1.1 201 Created\r\ncontent-length: 0\r\n\r\n";
                        socket.write_all(created).await.unwrap();
                    }
                });
            }
        });
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        for write in 1..=2 {
            let sent = do_replicated_request(
                &state,
                1,
                axum::http::Method::POST,
                "/1,01ab",
                "",
                &axum::http::HeaderMap::new(),
                Some(bytes::Bytes::from_static(b"abc")),
                None,
                None,
                None,
            )
            .await;
            assert!(
                sent.is_ok(),
                "write {}: {}",
                write,
                sent.unwrap_err().message
            );
        }
        assert_eq!(accepts.try_recv(), Ok(()));
        assert_eq!(accepts.try_recv(), Ok(()), "sent again on a new connection");
    }

    #[tokio::test]
    async fn test_peer_refusal_reads_at_most_64_kib() {
        for (len, reported) in [(64 * 1024, true), (64 * 1024 + 1, false)] {
            let said = "x".repeat(len - r#"{"error":""}"#.len());
            let body = format!(r#"{{"error":"{said}"}}"#);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/1,01ab", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let app = axum::Router::new().fallback(move || {
                    let body = body.clone();
                    async move { (StatusCode::INTERNAL_SERVER_ERROR, body) }
                });
                axum::serve(listener, app).await.unwrap();
            });
            let resp = reqwest::get(&url).await.unwrap();
            let err = peer_refusal(&url, resp).await;
            assert_eq!(err.ends_with(&said), reported, "{len}: {}", err.len());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_peer_refusal_does_not_wait_for_a_stalled_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/1,01ab", listener.local_addr().unwrap());
        let _held = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = conn.read(&mut buf).await.unwrap();
            conn.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\n{")
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });
        let resp = reqwest::get(&url).await.unwrap();
        let started = tokio::time::Instant::now();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            peer_refusal(&url, resp),
        )
        .await
        .expect("the refusal is reported without its body");
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(
            err.ends_with("returned status 500 Internal Server Error"),
            "{err}"
        );
    }

    /// A replica that refuses the write says why, as a Go one does through its
    /// uploader, so the uploader can tell a file id another needle has.
    #[tokio::test]
    async fn test_replicated_write_reports_what_the_replica_said() {
        let tmp = tempfile::TempDir::new().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let app = axum::Router::new().fallback(|| async {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"error":"cookie mismatch: 0x2b"}"#,
                )
            });
            axum::serve(listener, app).await.unwrap();
        });
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        let err = do_replicated_request(
            &state,
            1,
            axum::http::Method::POST,
            "/1,01ab",
            "",
            &axum::http::HeaderMap::new(),
            Some(bytes::Bytes::from_static(b"abc")),
            None,
            None,
            None,
        )
        .await
        .expect_err("the replica refused");
        assert!(
            err.message.ends_with("cookie mismatch: 0x2b"),
            "{}",
            err.message
        );
        assert_eq!(err.reason, ReplicationFailure::ServerError);
    }

    /// An address that refuses connections. It is bound but not listening, so
    /// no other server gets the port while the socket is kept.
    fn refusing_addr() -> (tokio::net::TcpSocket, std::net::SocketAddr) {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = socket.local_addr().unwrap();
        (socket, addr)
    }

    /// Tests run in parallel, so a counter can only be checked to have moved.
    #[tokio::test]
    async fn test_replications_are_counted() {
        let app = axum::Router::new().fallback(|| async { StatusCode::CREATED });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (_down_socket, down) = refusing_addr();

        for (peer, method, operation, result) in [
            (up, Method::POST, "write", "success"),
            (up, Method::DELETE, "delete", "success"),
            (down, Method::POST, "write", "failure"),
            (down, Method::DELETE, "delete", "failure"),
        ] {
            let operations =
                metrics::REPLICATION_OPERATIONS.with_label_values(&[operation, result]);
            let failures =
                metrics::REPLICATION_FAILURES.with_label_values(&[operation, "connection_refused"]);
            let seconds = metrics::REPLICATION_SECONDS.with_label_values(&[operation]);
            let targets = &*metrics::REPLICATION_TARGETS;
            let counted = || {
                [
                    operations.get(),
                    seconds.get_sample_count(),
                    targets.get_sample_count(),
                    failures.get(),
                ]
            };
            let before = counted();
            let tmp = tempfile::TempDir::new().unwrap();
            let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
            let sent = do_replicated_request(
                &state,
                1,
                method,
                "/1,01ab",
                "",
                &HeaderMap::new(),
                None,
                None,
                None,
                Some(std::time::Instant::now()),
            )
            .await;
            assert_eq!(sent.is_ok(), result == "success", "{operation}: {sent:?}");
            let after = counted();
            let moved = if result == "failure" { 4 } else { 3 };
            for (before, after) in before.iter().zip(after).take(moved) {
                assert!(after > *before, "{operation} {result}: {before} {after}");
            }
        }
    }

    /// A peer that accepts the connection but never answers (a silent
    /// partition after connect) must fail the forward at the bound, not hold
    /// the write until TCP gives up.
    #[tokio::test(start_paused = true)]
    async fn test_replica_request_times_out_on_a_silent_peer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _held = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
            drop(socket);
        });
        let client = reqwest::Client::new();
        let url = format!("http://{}/3,01ab?type=replicate", addr);
        let body = vec![0u8; 1 << 20];
        let bound = replica_request_timeout(body.len());
        let started = tokio::time::Instant::now();
        let sent = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            replica_request(&client, axum::http::Method::POST, &url, body.len())
                .body(body)
                .send(),
        )
        .await
        .expect("replica forward must not outlive its bound");
        let err = sent.expect_err("a silent peer cannot ack the replica");
        assert!(err.is_timeout(), "{err}");
        assert!(started.elapsed() >= bound && started.elapsed() < bound * 2);
    }

    /// A forward's bound grows with its body at REPLICA_MIN_BYTES_PER_SEC, so
    /// a write near the file size limit is not cut off at the bodiless bound.
    #[test]
    fn test_replica_request_bound_grows_with_the_body() {
        assert_eq!(replica_request_timeout(0), REPLICA_REQUEST_TIMEOUT);
        let mib = REPLICA_MIN_BYTES_PER_SEC as usize;
        assert_eq!(
            replica_request_timeout(256 * mib),
            REPLICA_REQUEST_TIMEOUT + std::time::Duration::from_secs(256)
        );
        assert_eq!(
            replica_request_timeout(mib / 2),
            REPLICA_REQUEST_TIMEOUT + std::time::Duration::from_millis(500)
        );
        let request = replica_request(
            &reqwest::Client::new(),
            axum::http::Method::POST,
            "http://127.0.0.1:1/3,01ab?type=replicate",
            64 * mib,
        )
        .build()
        .unwrap();
        assert_eq!(
            request.timeout(),
            Some(&(REPLICA_REQUEST_TIMEOUT + std::time::Duration::from_secs(64)))
        );
    }

    /// The upload handler reads fsync off the decoded query fields rather than
    /// matching the raw string, because Go's r.FormValue decodes and a raw
    /// match would silently drop a percent-encoded value.
    #[test]
    fn test_encoded_query_field_decodes() {
        let raw = "fsync=%74rue";
        assert!(
            !raw.split('&').any(|p| p == "fsync=true"),
            "a raw match is exactly what misses this"
        );
        let fields: Vec<(String, String)> = serde_urlencoded::from_str(raw).unwrap();
        assert_eq!(
            fields
                .iter()
                .find(|(k, _)| k == "fsync")
                .map(|(_, v)| v.as_str()),
            Some("true")
        );
    }

    #[test]
    fn test_override_query_fields_removes_src() {
        let q = override_query_fields(
            "%73rc=client&fsync=true&type=x",
            &[("type", "replicate".to_string())],
            &["src"],
        )
        .unwrap();
        assert_eq!(q, "fsync=true&type=replicate");
    }

    /// Every URL form the volume server accepts, against what Go's
    /// `parseURLPath` returns for it (`weed/server/common.go:218-249`):
    /// the `vid/fid/filename` form leaves the fid alone and takes the
    /// extension off the filename, the other two take it off the fid, and
    /// none of them touch an `_delta` suffix.
    #[test]
    fn test_parse_needle_path_every_form() {
        let cases: &[(&str, &str, &str, &str, Option<&str>)] = &[
            // "vid,fid" — Go's default branch.
            ("/3,01637037d6", "3", "01637037d6", "", None),
            ("/3,01637037d6.jpg", "3", "01637037d6", ".jpg", None),
            ("/3,01637037d6_1", "3", "01637037d6_1", "", None),
            ("/3,01637037d6_1.jpg", "3", "01637037d6_1", ".jpg", None),
            ("/3,01637037d6.tar,gz", "3", "01637037d6", ".tar,gz", None),
            ("/a/b/c/3,01637037d6", "3", "01637037d6", "", None),
            ("/a/b/c/3,01637037d6.jpg", "3", "01637037d6", ".jpg", None),
            ("/a/b/c.jpg/3,01637037d6.tar,gz", "3", "01637037d6", ".tar,gz", None),
            // "vid/fid" — Go's case 2.
            ("/3/01637037d6", "3", "01637037d6", "", None),
            ("/3/01637037d6.jpg", "3", "01637037d6", ".jpg", None),
            ("/3/01637037d6_1", "3", "01637037d6_1", "", None),
            ("/3/01637037d6_1.jpg", "3", "01637037d6_1", ".jpg", None),
            // "vid/fid/filename" — Go's case 3: the fid stays whole.
            (
                "/3/01637037d6/report",
                "3",
                "01637037d6",
                "",
                Some("report"),
            ),
            (
                "/3/01637037d6/report.txt",
                "3",
                "01637037d6",
                ".txt",
                Some("report.txt"),
            ),
            (
                "/3/01637037d6_1/report",
                "3",
                "01637037d6_1",
                "",
                Some("report"),
            ),
            (
                "/3/01637037d6_1/report.txt",
                "3",
                "01637037d6_1",
                ".txt",
                Some("report.txt"),
            ),
            // Mixed forms: the slash count decides, so a comma with a trailing
            // segment is read as "vid/fid" (Go case 2, and the volume id then
            // fails to parse) and a comma inside a filename is just part of
            // the filename (Go case 3).
            (
                "/3,01637037d6/name.txt",
                "3,01637037d6",
                "name",
                ".txt",
                None,
            ),
            (
                "/3/01637037d6/my,file.jpg",
                "3",
                "01637037d6",
                ".jpg",
                Some("my,file.jpg"),
            ),
            // Go's case 2 guards the extension split with `dotIndex > 0`, so a
            // file id that is nothing but an extension keeps it and fails to
            // parse later; filepath.Ext in case 3 has no such guard.
            ("/3/.jpg", "3", ".jpg", "", None),
            (
                "/3/01637037d6/.jpg",
                "3",
                "01637037d6",
                ".jpg",
                Some(".jpg"),
            ),
        ];

        for &(path, vid, fid, ext, filename) in cases {
            assert_eq!(
                parse_needle_path(path),
                Some(NeedlePath {
                    vid,
                    fid,
                    ext,
                    filename
                }),
                "path {}",
                path
            );
            // Chunk manifest entries arrive without the leading slash.
            let unrooted = path.trim_start_matches('/');
            assert_eq!(
                parse_needle_path(unrooted),
                parse_needle_path(path),
                "path {}",
                unrooted
            );
            assert_eq!(extract_extension_from_path(path), ext, "path {}", path);
        }
    }

    /// A path with no file id at all is Go's `isVolumeIdOnly` case; every
    /// caller here needs a file id, so it has to come back as `None`.
    #[test]
    fn test_parse_needle_path_rejects_paths_without_a_file_id() {
        for path in ["", "/", "/3", "/invalid", "/not/a/valid/volume/path"] {
            assert_eq!(parse_needle_path(path), None, "path {}", path);
        }
    }

    /// Go's `maybeCheckJwtAuthorization` checks the token against
    /// `vid + "," + fid` whatever form the URL used, so the slash form has to
    /// produce the comma form too or a JWT-protected read of `/3/01637037d6`
    /// can never match its own token.
    #[test]
    fn test_extract_file_id_normalizes_every_url_form() {
        for (path, want) in [
            ("/3,01637037d6", "3,01637037d6"),
            ("/3,01637037d6.jpg", "3,01637037d6"),
            ("/3,01637037d6_1", "3,01637037d6_1"),
            ("/3/01637037d6", "3,01637037d6"),
            ("/3/01637037d6.jpg", "3,01637037d6"),
            ("/3/01637037d6_1.jpg", "3,01637037d6_1"),
            ("/3/01637037d6/report.txt", "3,01637037d6"),
            ("/3/01637037d6_1/report.txt", "3,01637037d6_1"),
        ] {
            assert_eq!(extract_file_id(path), want, "path {}", path);
        }
    }

    /// Go checks the JWT before it parses the volume id
    /// (volume_server_handlers_read.go:142-156), and so does
    /// get_or_head_handler_inner, which is why an unparsable path still has to
    /// produce a comparison string: it decides 401 before parse_url_path gets
    /// to decide 400.
    #[test]
    fn test_extract_file_id_falls_back_for_unparsable_paths() {
        assert_eq!(extract_file_id("/invalid"), "invalid");
        assert_eq!(extract_file_id("/3"), "3");
        assert_eq!(
            extract_file_id("/not/a/valid/volume/path"),
            "not/a/valid/volume/path"
        );
    }

    #[test]
    fn test_parse_url_path_comma() {
        let (vid, nid, cookie) = parse_url_path("/3,01637037d6").unwrap();
        assert_eq!(vid, VolumeId(3));
        assert_eq!(nid, NeedleId(0x01));
        assert_eq!(cookie, Cookie(0x637037d6));
    }

    #[test]
    fn test_parse_url_path_with_ext() {
        let (vid, _, _) = parse_url_path("/3,01637037d6.jpg").unwrap();
        assert_eq!(vid, VolumeId(3));
    }

    #[test]
    fn test_parse_url_path_slash() {
        let result = parse_url_path("3/01637037d6");
        assert!(result.is_some());
    }

    #[test]
    fn test_parse_url_path_slash_with_filename() {
        // A comma in the filename is part of the filename: the slash count
        // already decided the form, as in Go's case 3.
        for path in ["3/01637037d6/report.txt", "3/01637037d6/my,file.jpg"] {
            let (vid, nid, cookie) = parse_url_path(path).unwrap();
            assert_eq!(vid, VolumeId(3), "path {}", path);
            assert_eq!(nid, NeedleId(0x01), "path {}", path);
            assert_eq!(cookie, Cookie(0x637037d6), "path {}", path);
        }
    }

    /// The `_delta` suffix stays on the fid through the path split and is
    /// applied by parse_needle_id_cookie, as Go's ParsePath does.
    #[test]
    fn test_parse_url_path_applies_delta_suffix() {
        for path in [
            "/3,01637037d6_1",
            "/3/01637037d6_1",
            "/3/01637037d6_1/a.txt",
        ] {
            let (vid, nid, cookie) = parse_url_path(path).unwrap();
            assert_eq!(vid, VolumeId(3), "path {}", path);
            assert_eq!(nid, NeedleId(0x02), "path {}", path);
            assert_eq!(cookie, Cookie(0x637037d6), "path {}", path);
        }
    }

    #[test]
    fn test_parse_url_path_invalid() {
        assert!(parse_url_path("/invalid").is_none());
        assert!(parse_url_path("").is_none());
        // Go reads this as case 2 with vid = "3,01637037d6", which NewVolumeId
        // rejects, so the comma-with-a-trailing-segment form is a 400 here too.
        assert!(parse_url_path("/3,01637037d6/name.txt").is_none());
        // Go's `dotIndex > 0` guard leaves ".jpg" as the file id, which then
        // fails to parse as a needle id.
        assert!(parse_url_path("/3/.jpg").is_none());
    }

    #[test]
    fn test_parse_range_header_no_overlap() {
        assert_eq!(
            parse_range_header("bytes=10-", 10).unwrap_err(),
            RANGE_NO_OVERLAP
        );
        assert_eq!(
            parse_range_header("bytes=100-", 10).unwrap_err(),
            RANGE_NO_OVERLAP
        );
        // a zero-length suffix selects no bytes; same unsatisfiable class
        assert_eq!(
            parse_range_header("bytes=-0", 10).unwrap_err(),
            RANGE_NO_OVERLAP
        );
        // 416 only when every range fails to overlap
        let ranges = parse_range_header("bytes=10-,0-1", 10).unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!((ranges[0].start, ranges[0].length), (0, 2));
        let ranges = parse_range_header("bytes=-0,0-1", 10).unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!((ranges[0].start, ranges[0].length), (0, 2));
        // an end past the size is clamped, still satisfiable
        let ranges = parse_range_header("bytes=5-100", 10).unwrap();
        assert_eq!((ranges[0].start, ranges[0].length), (5, 5));
    }

    #[test]
    fn test_parse_range_header_rejects_negative_suffix() {
        // a suffix-length is a non-negative integer; "--5" must not become
        // the range {start: 15, length: -5}
        for spec in ["bytes=--5", "bytes=--0", "bytes=-"] {
            assert_eq!(parse_range_header(spec, 10).unwrap_err(), "invalid range");
        }
        let ranges = parse_range_header("bytes=-3", 10).unwrap();
        assert_eq!((ranges[0].start, ranges[0].length), (7, 3));
    }

    #[test]
    fn test_extract_jwt_bearer() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer abc123".parse().unwrap());
        let uri: axum::http::Uri = "/test".parse().unwrap();
        assert_eq!(extract_jwt(&headers, &uri), Some("abc123".to_string()));
    }

    #[test]
    fn test_extract_jwt_query_param() {
        let headers = HeaderMap::new();
        let uri: axum::http::Uri = "/test?jwt=mytoken".parse().unwrap();
        assert_eq!(extract_jwt(&headers, &uri), Some("mytoken".to_string()));
    }

    #[test]
    fn test_extract_jwt_decodes_the_query_value() {
        let headers = HeaderMap::new();
        let uri: axum::http::Uri = "/test?ts=1&jwt=a%2Eb.c&jwt=other".parse().unwrap();
        assert_eq!(extract_jwt(&headers, &uri), Some("a.b.c".to_string()));
    }

    #[test]
    fn test_extract_jwt_query_over_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            "Bearer header_token".parse().unwrap(),
        );
        let uri: axum::http::Uri = "/test?jwt=query_token".parse().unwrap();
        assert_eq!(extract_jwt(&headers, &uri), Some("query_token".to_string()));
        // a redirect keeps the client's query, and Go's holder decodes names
        // and takes the first jwt value
        for (query, want) in [
            ("%6Awt=stale", "stale"),
            ("jwt=first&jwt=second", "first"),
            ("jwt=&jwt=second", "header_token"),
            ("%6Awt=bad;field&jwt=second", "second"),
            ("jwt=bad%zz&jwt=second", "second"),
        ] {
            let uri: axum::http::Uri = format!("/test?{query}").parse().unwrap();
            assert_eq!(
                extract_jwt(&headers, &uri).as_deref(),
                Some(want),
                "{query}"
            );
        }
    }

    #[test]
    fn test_extract_jwt_none() {
        let headers = HeaderMap::new();
        let uri: axum::http::Uri = "/test".parse().unwrap();
        assert_eq!(extract_jwt(&headers, &uri), None);
    }

    #[tokio::test]
    async fn http_expired_write_jwt_is_marked_before_append() {
        use crate::security::SigningKey;
        use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
        use tower::ServiceExt;

        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let key = SigningKey(b"write-secret".to_vec());
        state.guard.write().unwrap().signing_key = key.clone();
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let before = volume.dat_file_size().unwrap();
        let fid = format!("1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c09u64);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let sign = |key: &[u8]| {
            encode(
                &Header::new(Algorithm::HS256),
                &serde_json::json!({"fid": fid, "exp": now - 10}),
                &EncodingKey::from_secret(key),
            )
            .unwrap()
        };
        let boundary = "expiredjwtboundary";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a\"\r\n\r\nexpired-bytes\r\n--{boundary}--\r\n"
        );
        for (token, content_type, marked) in [
            (
                sign(&key.0),
                format!("multipart/form-data; boundary={boundary}"),
                true,
            ),
            (
                sign(b"other-secret"),
                format!("multipart/form-data; boundary={boundary}"),
                false,
            ),
            (sign(&key.0), "application/octet-stream".to_string(), false),
        ] {
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/{fid}"))
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .header(header::CONTENT_TYPE, &content_type)
                        .body(Body::from(body.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "{content_type}"
            );
            assert_eq!(
                response
                    .headers()
                    .get("x-seaweed-write-outcome")
                    .map(|value| value.to_str().unwrap()),
                marked.then_some("expired-jwt-before-append"),
                "{content_type}"
            );
        }
        assert_eq!(volume.dat_file_size().unwrap(), before);
    }

    #[test]
    fn test_handle_range_single() {
        let data = b"hello world";
        let headers = HeaderMap::new();
        let resp = handle_range_request("bytes=0-4", data, headers, None);
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    }

    #[test]
    fn test_handle_range_invalid() {
        let data = b"hello";
        let headers = HeaderMap::new();
        let resp = handle_range_request("bytes=999-1000", data, headers, None);
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let resp = handle_range_request("bytes=-0", data, HeaderMap::new(), None);
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    }

    #[tokio::test]
    async fn test_stats_memory_handler_matches_go_memstatus_shape() {
        let response = stats_memory_handler(Query(ReadQueryParams::default())).await;
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let memory = payload.get("Memory").unwrap();

        for key in ["goroutines", "all", "used", "free", "self", "heap", "stack"] {
            assert!(memory.get(key).is_some(), "missing key {}", key);
        }
    }

    #[tokio::test]
    async fn test_stats_counter_handler_matches_go_json_shape() {
        super::super::server_stats::reset_for_tests();
        super::super::server_stats::record_read_request();

        let response = stats_counter_handler(Query(ReadQueryParams::default())).await;
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(
            payload.get("Version").and_then(|value| value.as_str()),
            Some(crate::version::version())
        );
        let counters = payload.get("Counters").unwrap();
        assert!(counters.get("ReadRequests").is_some());
        assert!(counters.get("Requests").is_some());
    }

    #[test]
    fn test_is_compressible_file_type() {
        // Text types
        assert!(is_compressible_file_type("", "text/html"));
        assert!(is_compressible_file_type("", "text/plain"));
        assert!(is_compressible_file_type("", "text/css"));

        // Compressible by extension
        assert!(is_compressible_file_type(".svg", ""));
        assert!(is_compressible_file_type(".bmp", ""));
        assert!(is_compressible_file_type(".js", ""));
        assert!(is_compressible_file_type(".json", ""));
        assert!(is_compressible_file_type(".html", ""));
        assert!(is_compressible_file_type(".css", ""));
        assert!(is_compressible_file_type(".c", ""));
        assert!(is_compressible_file_type(".go", ""));

        // Already compressed — should NOT compress
        assert!(!is_compressible_file_type(".zip", ""));
        assert!(!is_compressible_file_type(".gz", ""));
        assert!(!is_compressible_file_type(".jpg", ""));
        assert!(!is_compressible_file_type(".png", ""));
        assert!(!is_compressible_file_type("", "image/jpeg"));
        assert!(!is_compressible_file_type("", "image/png"));

        // Application subtypes
        assert!(is_compressible_file_type("", "application/xml"));
        assert!(is_compressible_file_type("", "application/javascript"));
        assert!(!is_compressible_file_type("", "application/zstd"));
        assert!(!is_compressible_file_type("", "application/vnd.rar"));
        assert!(is_compressible_file_type("", "application/json"));
        assert!(is_compressible_file_type(
            "",
            "application/json; charset=utf-8"
        ));
        assert!(is_compressible_file_type("", "Application/JSON"));
        assert!(is_compressible_file_type("", "application/ld+json"));
        assert!(is_compressible_file_type("", "application/x-ndjson"));
        assert!(is_compressible_file_type("", "application/json-seq"));
        assert!(is_compressible_file_type("", "text/plain; charset=utf-8"));
        assert!(is_compressible_file_type(".JSON", ""));
        assert!(!is_compressible_file_type(".gz", "application/json"));

        // Audio
        assert!(is_compressible_file_type(".wav", "audio/wav"));
        assert!(!is_compressible_file_type("", "audio/mpeg"));

        // Unknown
        assert!(!is_compressible_file_type(
            ".xyz",
            "application/octet-stream"
        ));
    }

    #[test]
    fn test_try_gzip_data() {
        let data = b"hello world hello world hello world";
        let compressed = try_gzip_data(data);
        assert!(compressed.is_some());
        let compressed = compressed.unwrap();
        // Compressed data should be different from original
        assert!(!compressed.is_empty());

        // Verify we can decompress it
        use flate2::read::GzDecoder;
        use std::io::Read;
        let mut decoder = GzDecoder::new(&compressed[..]);
        let mut decompressed = Vec::new();
        decoder.read_to_end(&mut decompressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_maybe_decompress_gzip() {
        let data = b"gzip me";
        let compressed = try_gzip_data(data).unwrap();
        let decompressed = maybe_decompress_gzip(&compressed).unwrap();
        assert_eq!(decompressed, data);
        // Non-gzip input is reported as a decode error (callers fall back to raw).
        assert!(matches!(
            maybe_decompress_gzip(data),
            Err(GunzipError::Decode)
        ));
    }

    #[tokio::test]
    async fn http_upload_limits_what_a_gzipped_body_expands_to() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().file_size_limit_bytes = 1 << 20;
        for (id, size, stored) in [
            (0x6e7a_0c50u64, 1 << 20, true),
            (0x6e7a_0c51, (1 << 20) + 1, false),
            (0x6e7a_0c52, 16 << 20, false),
        ] {
            let data = vec![0u8; size];
            for md5 in [None, Some(compute_md5_base64(&data))] {
                let mut request = Request::builder()
                    .method(Method::POST)
                    .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                    .header(header::CONTENT_TYPE, "application/octet-stream")
                    .header(header::CONTENT_ENCODING, "gzip");
                if let Some(md5) = &md5 {
                    request = request.header("Content-MD5", md5.as_str());
                }
                let body = Body::from(try_gzip_data(&data).unwrap());
                let response = super::super::volume_server::build_admin_router(state.clone())
                    .oneshot(request.body(body).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let body = String::from_utf8_lossy(&body);
                if stored {
                    assert!(status.is_success(), "{size} bytes: {status} {body}");
                } else {
                    assert_eq!(status, StatusCode::BAD_REQUEST, "{size} bytes: {body}");
                    assert!(
                        body.contains("file over the limited 1048576 bytes"),
                        "{size} bytes: {body}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn http_upload_checks_the_content_md5_of_a_gzipped_body() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = "chunk bytes from the uploader ".repeat(2000);
        let payload = payload.as_bytes();
        let gzipped = try_gzip_data(payload).unwrap();
        let truncated = &gzipped[..gzipped.len() - 8];
        for (id, body, md5_of, want_size) in [
            (0x6e7a_0d20u64, &gzipped[..], payload, Some(payload.len())),
            (0x6e7a_0d21, &gzipped[..], &b"other bytes"[..], None),
            (0x6e7a_0d22, payload, payload, Some(payload.len())),
            (0x6e7a_0d23, truncated, truncated, Some(truncated.len())),
            (0x6e7a_0d24, truncated, payload, None),
        ] {
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                        .header(header::CONTENT_TYPE, "application/octet-stream")
                        .header(header::CONTENT_ENCODING, "gzip")
                        .header("Content-MD5", compute_md5_base64(md5_of))
                        .body(Body::from(body.to_vec()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let text = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let text = String::from_utf8_lossy(&text);
            let Some(size) = want_size else {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{id:x}");
                assert!(text.contains("Content-MD5 did not match"), "{text}");
                continue;
            };
            assert_eq!(status, StatusCode::CREATED, "{id:x} {text}");
            assert!(text.contains(&format!("\"size\":{size}")), "{text}");
        }
    }

    #[test]
    fn test_parse_content_disposition_filename() {
        assert_eq!(
            parse_content_disposition_filename("attachment; filename=\"report.txt\""),
            Some("report.txt".to_string())
        );
        assert_eq!(
            parse_content_disposition_filename("inline; name=\"hello.txt\""),
            Some("hello.txt".to_string())
        );
        assert_eq!(
            parse_content_disposition_filename("name=foo.txt"),
            Some("foo.txt".to_string())
        );
        assert_eq!(
            parse_content_disposition_filename("attachment; filename=\"C:\\\\path\\\\file.jpg\""),
            Some("file.jpg".to_string())
        );
        assert_eq!(parse_content_disposition_filename("inline"), None);
    }

    #[test]
    fn test_streaming_chunk_size_respects_configured_read_buffer() {
        assert_eq!(
            streaming_chunk_size(4 * 1024 * 1024, 8 * 1024 * 1024),
            4 * 1024 * 1024
        );
        assert_eq!(
            streaming_chunk_size(32 * 1024, 512 * 1024),
            DEFAULT_STREAMING_CHUNK_SIZE
        );
        assert_eq!(
            streaming_chunk_size(8 * 1024 * 1024, 128 * 1024),
            128 * 1024
        );
    }

    #[test]
    fn test_normalize_outgoing_http_url_rewrites_scheme() {
        let url = normalize_outgoing_http_url(
            "https",
            "http://master.example.com:9333/dir/lookup?volumeId=7",
        )
        .unwrap();
        assert_eq!(url, "https://master.example.com:9333/dir/lookup?volumeId=7");
    }

    #[test]
    fn test_redirect_request_uses_outgoing_http_scheme() {
        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers: HeaderMap::new(),
            original_query: "collection=photos&readDeleted=true".to_string(),
            path: "/3,01637037d6".to_string(),
        };
        let target = VolumeLocation {
            url: "volume.internal:8080".to_string(),
            public_url: "volume.public:8080".to_string(),
            grpc_port: 18080,
            read_only: false,
            read_only_can_delete: false,
        };

        let response = redirect_request(&info, &target, "https");
        assert_eq!(response.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            response.headers().get(header::LOCATION).unwrap(),
            "https://volume.internal:8080/3,01637037d6?collection=photos&readDeleted=true&proxied=true"
        );
    }

    /// Go's TestProxyReqToTargetServerSkipsInvalidLocation: only a location
    /// with a host is a proxy or redirect target.
    #[test]
    fn test_has_target_host_skips_invalid_locations() {
        assert!(has_target_host("http", "volume.internal:8080"));
        assert!(has_target_host("https", "volume.internal:8080.18080"));
        assert!(has_target_host("http", "http://[::1]:8080"));
        assert!(!has_target_host("http", ""));
        assert!(!has_target_host("http", "http://"));
        assert!(!has_target_host("http", "http://[::1"));
    }

    /// Defensive coverage for peer-to-peer redirects: if a master ever returns
    /// `Location.url` already encoded in `host:httpPort.grpcPort` form,
    /// `redirect_request` must still emit a valid HTTP Location header.
    #[test]
    fn test_redirect_request_strips_grpc_port_from_target_url() {
        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers: HeaderMap::new(),
            original_query: String::new(),
            path: "/3,01637037d6".to_string(),
        };
        let target = VolumeLocation {
            url: "volume.internal:8080.18080".to_string(),
            public_url: "volume.public:8080.18080".to_string(),
            grpc_port: 18080,
            read_only: false,
            read_only_can_delete: false,
        };

        let response = redirect_request(&info, &target, "http");
        assert_eq!(response.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            response.headers().get(header::LOCATION).unwrap(),
            "http://volume.internal:8080/3,01637037d6?proxied=true"
        );
    }

    /// Go's TestRedirectKeepsPathAndQuery: the redirect asks the holder for
    /// what the client asked, proxied=true stopping a second hop.
    #[test]
    fn test_redirect_location_keeps_path_and_query() {
        let target = VolumeLocation {
            url: "volume.internal:8080".to_string(),
            public_url: "volume.public:8080".to_string(),
            grpc_port: 18080,
            read_only: false,
            read_only_can_delete: false,
        };
        for (path, query, location) in [
            (
                "/3,01637037d6.jpg",
                "jwt=a.b.c&width=50&proxied=false",
                "/3,01637037d6.jpg?jwt=a.b.c&width=50&proxied=true",
            ),
            (
                "/3/01637037d6/my%20photo.jpg",
                "dl=true",
                "/3/01637037d6/my%20photo.jpg?dl=true&proxied=true",
            ),
            (
                "/3,01637037d6",
                "%70roxied=false&w%69dth=50",
                "/3,01637037d6?w%69dth=50&proxied=true",
            ),
        ] {
            let info = build_proxy_request_info(path, &HeaderMap::new(), query, &Method::GET)
                .expect("parses");
            let response = redirect_request(&info, &target, "http");
            assert_eq!(response.status(), StatusCode::MOVED_PERMANENTLY);
            assert_eq!(
                response.headers().get(header::LOCATION).unwrap(),
                &format!("http://volume.internal:8080{location}")
            );
        }
    }

    type LookupAnswer =
        dyn Fn(&str) -> Result<master_pb::LookupVolumeResponse, tonic::Status> + Send + Sync;

    /// A master that answers only LookupVolume and LookupEcVolume.
    #[derive(Clone)]
    struct LookupMaster(
        Arc<LookupAnswer>,
        Arc<Vec<master_pb::lookup_ec_volume_response::EcShardIdLocation>>,
    );

    impl tonic::server::NamedService for LookupMaster {
        const NAME: &'static str = "master_pb.Seaweed";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for LookupMaster {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
            let svc = self.clone();
            Box::pin(async move {
                match req.uri().path() {
                    "/master_pb.Seaweed/LookupVolume" => {
                        let codec = tonic_prost::ProstCodec::default();
                        Ok(tonic::server::Grpc::new(codec).unary(svc, req).await)
                    }
                    "/master_pb.Seaweed/LookupEcVolume" => {
                        let codec = tonic_prost::ProstCodec::default();
                        Ok(tonic::server::Grpc::new(codec)
                            .unary(EcLookup(svc), req)
                            .await)
                    }
                    _ => Ok(tonic::Status::unimplemented("").into_http()),
                }
            })
        }
    }

    struct EcLookup(LookupMaster);

    impl tonic::server::UnaryService<master_pb::LookupEcVolumeRequest> for EcLookup {
        type Response = master_pb::LookupEcVolumeResponse;
        type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

        fn call(
            &mut self,
            request: tonic::Request<master_pb::LookupEcVolumeRequest>,
        ) -> Self::Future {
            let answer = master_pb::LookupEcVolumeResponse {
                volume_id: request.into_inner().volume_id,
                shard_id_locations: self.0.1.to_vec(),
                ..Default::default()
            };
            Box::pin(async move { Ok(tonic::Response::new(answer)) })
        }
    }

    impl tonic::server::UnaryService<master_pb::LookupVolumeRequest> for LookupMaster {
        type Response = master_pb::LookupVolumeResponse;
        type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

        fn call(
            &mut self,
            request: tonic::Request<master_pb::LookupVolumeRequest>,
        ) -> Self::Future {
            let ids = request.into_inner().volume_or_file_ids;
            let answer = (self.0)(&ids.join(","));
            Box::pin(async move { answer.map(tonic::Response::new) })
        }
    }

    /// Serve `answer` as the master's gRPC LookupVolume. The returned address
    /// carries an unused HTTP port, so a lookup over HTTP would fail.
    pub(crate) async fn spawn_lookup_master(
        answer: impl Fn(&str) -> Result<master_pb::LookupVolumeResponse, tonic::Status>
        + Send
        + Sync
        + 'static,
    ) -> String {
        spawn_master(LookupMaster(Arc::new(answer), Arc::default())).await
    }

    /// A master that places the EC shards of every volume on `holders`.
    pub(crate) async fn spawn_ec_lookup_master(
        holders: Vec<master_pb::lookup_ec_volume_response::EcShardIdLocation>,
    ) -> String {
        let no_volumes = |_: &str| Err(tonic::Status::not_found(""));
        spawn_master(LookupMaster(Arc::new(no_volumes), Arc::new(holders))).await
    }

    async fn spawn_master(master: LookupMaster) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(master)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        format!("127.0.0.1:1.{}", port)
    }

    pub(crate) fn lookup_answer(
        volume_id: &str,
        locations: Vec<master_pb::Location>,
        error: &str,
    ) -> master_pb::LookupVolumeResponse {
        master_pb::LookupVolumeResponse {
            volume_id_locations: vec![master_pb::lookup_volume_response::VolumeIdLocation {
                volume_or_file_id: volume_id.to_string(),
                locations,
                error: error.to_string(),
                ..Default::default()
            }],
        }
    }

    /// A master that places every volume on this server and `peer`.
    /// Serves `app` over TLS, and returns its address and a client that
    /// accepts the test certificate.
    async fn spawn_https(app: axum::Router) -> (std::net::SocketAddr, reqwest::Client) {
        use crate::server::grpc_client::tests::{TEST_CERT_PEM, TEST_KEY_PEM};
        struct TlsListener(tokio::net::TcpListener, tokio_rustls::TlsAcceptor);
        impl axum::serve::Listener for TlsListener {
            type Io = tokio_rustls::server::TlsStream<tokio::net::TcpStream>;
            type Addr = std::net::SocketAddr;
            async fn accept(&mut self) -> (Self::Io, Self::Addr) {
                loop {
                    if let Ok((tcp, addr)) = self.0.accept().await
                        && let Ok(tls) = self.1.accept(tcp).await
                    {
                        return (tls, addr);
                    }
                }
            }
            fn local_addr(&self) -> std::io::Result<Self::Addr> {
                self.0.local_addr()
            }
        }
        crate::security::tls::install_default_crypto_provider();
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                rustls_pemfile::certs(&mut TEST_CERT_PEM.as_bytes())
                    .map(Result::unwrap)
                    .collect(),
                rustls_pemfile::private_key(&mut TEST_KEY_PEM.as_bytes())
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tls = TlsListener(listener, tokio_rustls::TlsAcceptor::from(Arc::new(config)));
        tokio::spawn(async move { axum::serve(tls, app).await.unwrap() });
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        (addr, client)
    }

    async fn spawn_replica_master(peer: std::net::SocketAddr) -> String {
        spawn_lookup_master(move |vid| {
            let location = |url: String| master_pb::Location {
                url,
                ..Default::default()
            };
            Ok(lookup_answer(
                vid,
                vec![
                    location("127.0.0.1:8080".to_string()),
                    location(peer.to_string()),
                ],
                "",
            ))
        })
        .await
    }

    /// Lookups go to the master's gRPC port, like Go, so they work whatever
    /// scheme the master's HTTP port speaks.
    #[tokio::test]
    async fn test_lookup_volume_asks_master_over_grpc() {
        let master_url = spawn_lookup_master(|vid| {
            assert_eq!(vid, "31");
            Ok(lookup_answer(
                vid,
                vec![master_pb::Location {
                    url: "10.0.0.2:5301".to_string(),
                    grpc_port: 5311,
                    ..Default::default()
                }],
                "",
            ))
        })
        .await;

        for _ in 0..2 {
            let (locations, _) = super::lookup_volume(None, &master_url, 31)
                .await
                .expect("lookup over the master's gRPC port");
            assert_eq!(locations.len(), 1);
            assert_eq!(locations[0].url, "10.0.0.2:5301");
            assert_eq!(locations[0].public_or_url(), "10.0.0.2:5301");
            assert_eq!(locations[0].grpc_port, 5311);
        }
    }

    /// A master that accepts the connection but never finishes the TLS
    /// handshake fails the lookup at the dial bound.
    #[tokio::test(start_paused = true)]
    async fn test_lookup_volume_times_out_on_a_stalled_tls_master() {
        crate::security::tls::install_default_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _held = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
            drop(socket);
        });
        let tls = crate::server::grpc_client::OutgoingGrpcTlsConfig::self_signed_for_test();
        let master_url = format!("127.0.0.1:1.{}", addr.port());
        let started = tokio::time::Instant::now();
        let looked_up = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            super::lookup_volume(Some(&tls), &master_url, 9),
        )
        .await
        .expect("lookup must not outlive its dial bound");
        let err = looked_up.expect_err("a stalled master cannot answer");
        assert!(err.contains("connection timeout"), "{err}");
        assert!(started.elapsed() >= super::LOOKUP_DIAL_TIMEOUT);
    }

    /// The master answers a missing volume with a per-volume error. Go's
    /// LookupResult.Error never becomes the Go error return — the volume
    /// server treats it as empty locations and replies 404. Surfacing it as
    /// Err would make proxy-mode reads answer 500. A failed call (e.g.
    /// Unavailable while the master warms up) stays an error.
    #[tokio::test]
    async fn test_lookup_volume_missing_volume_returns_empty() {
        let master_url = spawn_lookup_master(|vid| match vid {
            "7" => Ok(lookup_answer(vid, Vec::new(), "volume id 7 not found")),
            _ => Err(tonic::Status::unavailable(
                "service warming up, please retry",
            )),
        })
        .await;

        let (locations, _) = super::lookup_volume(None, &master_url, 7)
            .await
            .expect("missing volume is not a lookup failure");
        assert!(locations.is_empty());

        let err = super::lookup_volume(None, &master_url, 8)
            .await
            .expect_err("master failure is a lookup failure");
        assert!(err.contains("warming up"));
    }

    /// A body streaming `data_size` bytes of `file` from offset 0.
    fn file_streaming_body(
        file: &std::fs::File,
        data_size: usize,
        chunk_size: usize,
        expected_checksum: u32,
    ) -> StreamingBody {
        StreamingBody {
            source: Arc::new(crate::storage::volume::NeedleStreamSource::Local(
                file.try_clone().unwrap(),
            )),
            data_offset: 0,
            data_size: data_size as u32,
            pos: 0,
            chunk_size,
            data_file_access_control: Arc::new(
                crate::storage::volume::DataFileAccessControl::default(),
            ),
            hold_read_lock_for_stream: true,
            _held_read_lease: None,
            io_unavailable: Arc::default(),
            io_errors: Arc::default(),
            pending: None,
            disk: None,
            buf: bytes::BytesMut::new(),
            state: None,
            tracked_bytes: 0,
            needle_id: NeedleId(7),
            expected_checksum,
            crc: CRC(0),
        }
    }

    /// Repeated target response headers (e.g. Set-Cookie) must all reach the
    /// client, as Go's `w.Header().Add` does; only `Server` is dropped.
    #[tokio::test]
    async fn test_proxy_request_keeps_repeated_response_headers() {
        use axum::{Router, routing::get};

        let app = Router::new().route(
            "/3,01637037d6",
            get(|| async {
                (
                    axum::response::AppendHeaders([
                        (header::SET_COOKIE, "a=1"),
                        (header::SET_COOKIE, "b=2"),
                        (header::SERVER, "target"),
                    ]),
                    "payload",
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers: HeaderMap::new(),
            original_query: String::new(),
            path: "/3,01637037d6".to_string(),
        };
        let target = VolumeLocation {
            url: addr.to_string(),
            public_url: String::new(),
            grpc_port: 0,
            read_only: false,
            read_only_can_delete: false,
        };

        let response = proxy_request(&streaming_test_state(), &info, &target)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let cookies: Vec<_> = response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect();
        assert_eq!(cookies, vec!["a=1", "b=2"]);
        assert!(response.headers().get(header::SERVER).is_none());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], b"payload");

        server.abort();
    }

    /// Go now forwards the inbound method (volume_server_handlers_read.go), so
    /// a client HEAD reaches the replica as HEAD, not GET.
    #[tokio::test]
    async fn test_proxy_request_preserves_method() {
        use axum::{Router, routing::get};
        use std::sync::Arc as StdArc;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let head_count = StdArc::new(AtomicUsize::new(0));
        let get_count = StdArc::new(AtomicUsize::new(0));
        let app = {
            let head_count = head_count.clone();
            let get_count = get_count.clone();
            Router::new().route(
                "/{*path}",
                get(move |request: axum::extract::Request| {
                    let head_count = head_count.clone();
                    let get_count = get_count.clone();
                    async move {
                        if *request.method() == Method::HEAD {
                            head_count.fetch_add(1, AtomicOrdering::SeqCst);
                        } else {
                            get_count.fetch_add(1, AtomicOrdering::SeqCst);
                        }
                        StatusCode::OK
                    }
                }),
            )
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let target = VolumeLocation {
            url: addr.to_string(),
            public_url: String::new(),
            grpc_port: 0,
            read_only: false,
            read_only_can_delete: false,
        };
        let state = streaming_test_state();
        for method in [Method::HEAD, Method::GET] {
            let info = ProxyRequestInfo {
                method,
                original_headers: HeaderMap::new(),
                original_query: String::new(),
                path: "/3,01637037d6".to_string(),
            };
            let response = proxy_request(&state, &info, &target).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        assert_eq!(head_count.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(get_count.load(AtomicOrdering::SeqCst), 1);

        server.abort();
    }

    /// A forwarded read goes on to the next server when one is down or does not
    /// have the volume. A 404 for the file itself is the answer.
    #[tokio::test]
    async fn test_proxied_read_asks_the_next_server() {
        async fn serve(app: axum::Router) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            addr.to_string()
        }
        let (_down_socket, down) = refusing_addr();
        let down = down.to_string();
        // a server without volume 3
        let moved = serve(super::super::volume_server::build_public_router(
            streaming_test_state(),
        ))
        .await;
        let holder = serve(axum::Router::new().fallback(|| async { "holder" })).await;
        let empty = serve(
            axum::Router::new().fallback(|| async { (StatusCode::NOT_FOUND, "no such file") }),
        )
        .await;

        // a file can be stored with any header
        let marked = serve(
            axum::Router::new().fallback(|| async { ([(VOLUME_NOT_LOCAL, "true")], "marked") }),
        )
        .await;

        for (servers, status, body, not_local) in [
            (vec![&down, &moved, &holder], StatusCode::OK, "holder", None),
            (vec![&moved, &marked], StatusCode::OK, "marked", Some("true")),
            (vec![&moved, &empty], StatusCode::NOT_FOUND, "no such file", None),
            (vec![&moved], StatusCode::NOT_FOUND, "", Some("true")),
            (vec![&moved, &down], StatusCode::INTERNAL_SERVER_ERROR, "", None),
        ] {
            let locations: Vec<_> = servers
                .iter()
                .map(|url| master_pb::Location {
                    url: url.to_string(),
                    ..Default::default()
                })
                .collect();
            let mut state = streaming_test_state();
            {
                let s = Arc::get_mut(&mut state).unwrap();
                s.self_url = "127.0.0.1:8080".to_string();
                s.read_mode = ReadMode::Proxy;
            }
            *state.current_master_url.write().await =
                spawn_lookup_master(move |vid| Ok(lookup_answer(vid, locations.clone(), ""))).await;
            // the servers are asked in random order
            for _ in 0..8 {
                let (got, headers, text) =
                    send_read(&state, Method::GET, "/3,01637037d6", None).await;
                assert_eq!(
                    (got, String::from_utf8_lossy(&text).as_ref()),
                    (status, body),
                    "{servers:?}"
                );
                assert_eq!(
                    headers
                        .get(VOLUME_NOT_LOCAL)
                        .and_then(|value| value.to_str().ok()),
                    not_local,
                    "{servers:?}"
                );
            }
        }
    }

    /// A lookup with no other usable server is the master's no-location
    /// answer; a redirect-mode lookup failure is only a volume-level 404 that
    /// another server may still answer.
    #[tokio::test]
    async fn test_proxied_read_marks_no_location_and_redirect_lookup_failure() {
        for (name, locations) in [
            ("no locations", Vec::new()),
            (
                "only this server listed",
                vec![master_pb::Location {
                    url: "127.0.0.1:8080".to_string(),
                    ..Default::default()
                }],
            ),
        ] {
            let mut state = streaming_test_state();
            {
                let s = Arc::get_mut(&mut state).unwrap();
                s.self_url = "127.0.0.1:8080".to_string();
                s.read_mode = ReadMode::Proxy;
            }
            let locations = locations.clone();
            *state.current_master_url.write().await =
                spawn_lookup_master(move |vid| Ok(lookup_answer(vid, locations.clone(), ""))).await;
            let (status, headers, _) = send_read(&state, Method::GET, "/3,01637037d6", None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{name}");
            assert_eq!(
                headers
                    .get(VOLUME_NOT_LOCAL)
                    .and_then(|value| value.to_str().ok()),
                Some("no-location"),
                "{name}"
            );
        }

        let mut state = streaming_test_state();
        Arc::get_mut(&mut state).unwrap().read_mode = ReadMode::Redirect;
        *state.current_master_url.write().await =
            spawn_lookup_master(|_| Err(tonic::Status::unavailable("master unavailable"))).await;
        let (status, headers, _) = send_read(&state, Method::GET, "/3,01637037d6", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            headers
                .get(VOLUME_NOT_LOCAL)
                .and_then(|value| value.to_str().ok()),
            Some("true")
        );
    }

    /// A volume mounted locally while the proxy lookup ran must not be
    /// reported as having no location: the 404 is only not-local.
    #[tokio::test]
    async fn test_proxied_read_local_volume_is_not_marked_no_location() {
        for (name, locations) in [
            ("no locations", Vec::new()),
            (
                "only this server listed",
                vec![master_pb::Location {
                    url: "127.0.0.1:8080".to_string(),
                    ..Default::default()
                }],
            ),
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            {
                let s = Arc::get_mut(&mut state).unwrap();
                s.self_url = "127.0.0.1:8080".to_string();
                s.read_mode = ReadMode::Proxy;
            }
            let locations = locations.clone();
            *state.current_master_url.write().await =
                spawn_lookup_master(move |vid| Ok(lookup_answer(vid, locations.clone(), ""))).await;
            let info = ProxyRequestInfo {
                method: Method::GET,
                original_headers: HeaderMap::new(),
                original_query: String::new(),
                path: "/1,01637037d6".to_string(),
            };
            let resp = proxy_or_redirect_to_target(&state, info, VolumeId(1)).await;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{name}");
            assert_eq!(
                resp.headers()
                    .get(VOLUME_NOT_LOCAL)
                    .and_then(|value| value.to_str().ok()),
                Some("true"),
                "{name}"
            );
        }

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.self_url = "127.0.0.1:8080".to_string();
            s.read_mode = ReadMode::Proxy;
        }
        put_ec_manifest(&state, &tmp, 0x99, b"ec", false);
        *state.current_master_url.write().await =
            spawn_lookup_master(|vid| Ok(lookup_answer(vid, Vec::new(), ""))).await;
        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers: HeaderMap::new(),
            original_query: String::new(),
            path: "/2,01637037d6".to_string(),
        };
        let resp = proxy_or_redirect_to_target(&state, info, VolumeId(2)).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "EC volume");
        assert_eq!(
            resp.headers()
                .get(VOLUME_NOT_LOCAL)
                .and_then(|value| value.to_str().ok()),
            Some("true"),
            "EC volume"
        );
    }

    /// A volume can leave after a read of it was let in. The 404 is then not one
    /// for the file.
    #[tokio::test]
    async fn test_read_tells_a_volume_that_left_from_a_missing_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let (needle_id, cookie) = (NeedleId(0x77), Cookie(TEST_COOKIE));
        let request_kind =
            parse_read_request("/1,77", false, &ReadQueryParams::default(), &Method::GET).1;
        let (here, gone) = (VolumeId(1), VolumeId(9));
        let ControlFlow::Break(Some(resp)) = read_volume_needle(
            &state,
            here,
            needle_id,
            cookie,
            false,
            request_kind,
            &mut None,
        )
        .await
        else {
            panic!("a missing file must be answered as one");
        };
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert!(!resp.headers().contains_key(VOLUME_NOT_LOCAL));

        let left = read_volume_needle(
            &state,
            gone,
            needle_id,
            cookie,
            false,
            request_kind,
            &mut None,
        )
        .await;
        assert!(matches!(left, ControlFlow::Break(None)));

        let ControlFlow::Break(resp) = read_ec_shard_needle(&state, gone, needle_id, cookie).await
        else {
            panic!("read a file that is not there");
        };
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert!(resp.headers().contains_key(VOLUME_NOT_LOCAL));
    }

    #[tokio::test(start_paused = true)]
    async fn test_proxy_request_gives_up_on_a_silent_server() {
        // connections are accepted, but nobody answers
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = VolumeLocation {
            url: listener.local_addr().unwrap().to_string(),
            public_url: String::new(),
            grpc_port: 0,
            read_only: false,
            read_only_can_delete: false,
        };
        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers: HeaderMap::new(),
            original_query: String::new(),
            path: "/3,01637037d6".to_string(),
        };
        let state = streaming_test_state();
        let answer = tokio::time::timeout(
            PROXY_RESPONSE_HEADER_TIMEOUT * 2,
            proxy_request(&state, &info, &target),
        )
        .await
        .expect("the read still waits");
        assert!(answer.is_none());
    }

    /// Go's query.Set replaces any proxied params the client sent, so the
    /// forwarded query carries a single proxied=true marker — a stale
    /// proxied=false cannot outrank it on the replica's first-value lookup.
    #[tokio::test]
    async fn test_proxy_request_replaces_stale_proxied_param() {
        use axum::{Router, routing::get};
        use std::sync::Arc as StdArc;
        use std::sync::Mutex;

        let seen = StdArc::new(Mutex::new(String::new()));
        let app = {
            let seen = seen.clone();
            Router::new().route(
                "/{*path}",
                get(move |request: axum::extract::Request| {
                    let seen = seen.clone();
                    async move {
                        *seen.lock().unwrap() =
                            request.uri().query().unwrap_or("").to_string();
                        StatusCode::OK
                    }
                }),
            )
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let target = VolumeLocation {
            url: addr.to_string(),
            public_url: String::new(),
            grpc_port: 0,
            read_only: false,
            read_only_can_delete: false,
        };
        let state = streaming_test_state();
        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers: HeaderMap::new(),
            original_query: "proxied=false&collection=photos&proxied".to_string(),
            path: "/3,01637037d6".to_string(),
        };
        let response = proxy_request(&state, &info, &target).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            seen.lock().unwrap().as_str(),
            "collection=photos&proxied=true"
        );

        server.abort();
    }

    /// End-to-end headers like Range reach the replica; hop-by-hop headers do
    /// not — a forwarded Content-Length or Host describes this hop, not the
    /// replica's, and a lying Content-Length stalls the peer's body read.
    #[tokio::test]
    async fn test_proxy_request_drops_hop_by_hop_headers() {
        use axum::{Router, routing::get};
        use std::sync::Arc as StdArc;
        use std::sync::Mutex;

        let seen = StdArc::new(Mutex::new(Vec::new()));
        let app = {
            let seen = seen.clone();
            Router::new().route(
                "/{*path}",
                get(move |request: axum::extract::Request| {
                    let seen = seen.clone();
                    async move {
                        let headers: Vec<(String, String)> = request
                            .headers()
                            .iter()
                            .map(|(k, v)| {
                                (k.as_str().to_string(), v.to_str().unwrap_or("").to_string())
                            })
                            .collect();
                        seen.lock().unwrap().push(headers);
                        (
                            [
                                (header::CONNECTION, "keep-alive, x-resp-marker"),
                                (header::HeaderName::from_static("keep-alive"), "timeout=5"),
                                (header::HeaderName::from_static("x-resp-marker"), "private"),
                                (header::ETAG, "\"peer-etag\""),
                            ],
                            request
                                .headers()
                                .get(header::RANGE)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_string(),
                        )
                    }
                }),
            )
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let target = VolumeLocation {
            url: addr.to_string(),
            public_url: String::new(),
            grpc_port: 0,
            read_only: false,
            read_only_can_delete: false,
        };
        let mut original_headers = HeaderMap::new();
        original_headers.insert(header::RANGE, header::HeaderValue::from_static("bytes=0-3"));
        original_headers.insert(
            header::HOST,
            header::HeaderValue::from_static("client-facing:8080"),
        );
        original_headers.insert(
            header::CONTENT_LENGTH,
            header::HeaderValue::from_static("999"),
        );
        original_headers.insert(
            header::TRANSFER_ENCODING,
            header::HeaderValue::from_static("chunked"),
        );
        original_headers.insert(
            header::CONNECTION,
            header::HeaderValue::from_static("keep-alive, x-hop-marker"),
        );
        original_headers.insert(
            "x-hop-marker",
            header::HeaderValue::from_static("private"),
        );
        original_headers.insert(
            "proxy-authorization",
            header::HeaderValue::from_static("Basic cHJveHk6c2VjcmV0"),
        );
        let info = ProxyRequestInfo {
            method: Method::GET,
            original_headers,
            original_query: String::new(),
            path: "/3,01637037d6".to_string(),
        };
        let response = proxy_request(&streaming_test_state(), &info, &target)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let seen = seen.lock().unwrap();
        let headers = seen.first().expect("peer saw a request");
        assert!(
            headers
                .iter()
                .any(|(n, v)| n == "range" && v == "bytes=0-3"),
            "Range was not forwarded: {headers:?}"
        );
        for dropped in [
            "content-length",
            "transfer-encoding",
            "connection",
            "x-hop-marker",
            "proxy-authorization",
        ] {
            assert!(
                !headers.iter().any(|(n, _)| n == dropped),
                "hop-by-hop header {dropped} reached the replica: {headers:?}"
            );
        }
        // The peer must see its own host, not the client's.
        let host = headers
            .iter()
            .find(|(n, _)| n == "host")
            .map(|(_, v)| v.as_str())
            .expect("replica request has a host header");
        assert_eq!(host, addr.to_string());

        // End-to-end response fields reach the client; the replica's
        // hop-by-hop fields and Connection-nominated markers do not.
        assert_eq!(
            response.headers().get(header::ETAG).unwrap(),
            "\"peer-etag\""
        );
        for dropped in ["connection", "keep-alive", "x-resp-marker"] {
            assert!(
                response.headers().get(dropped).is_none(),
                "hop-by-hop response header {dropped} reached the client"
            );
        }

        server.abort();
    }

    fn streaming_test_state() -> Arc<VolumeServerState> {
        use crate::storage::needle_map::NeedleMapKind;
        use crate::storage::store::Store;
        test_state_with_store(Store::new(NeedleMapKind::InMemory))
    }

    fn test_state_with_store(store: crate::storage::store::Store) -> Arc<VolumeServerState> {
        use crate::security::{Guard, SigningKey};
        use crate::server::volume_server::RuntimeMetricsConfig;
        use std::sync::RwLock;
        use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32};

        Arc::new(VolumeServerState {
            store: RwLock::new(store),
            guard: RwLock::new(Guard::new(
                &[],
                SigningKey(vec![]),
                0,
                SigningKey(vec![]),
                0,
            )),
            is_stopping: RwLock::new(false),
            maintenance: AtomicBool::new(false),
            state_version: AtomicU32::new(0),
            concurrent_upload_limit: 0,
            concurrent_download_limit: 0,
            inflight_upload_data_timeout: std::time::Duration::ZERO,
            inflight_download_data_timeout: std::time::Duration::ZERO,
            inflight_upload_bytes: AtomicI64::new(0),
            inflight_download_bytes: AtomicI64::new(0),
            upload_notify: tokio::sync::Notify::new(),
            upload_intakes: Default::default(),
            upload_pace: crate::server::upload_pace::UploadPace::default(),
            download_notify: tokio::sync::Notify::new(),
            data_center: String::new(),
            rack: String::new(),
            file_size_limit_bytes: 0,
            maintenance_byte_per_second: 0,
            vacuum_commit_slots: None,
            vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
            is_heartbeating: AtomicBool::new(false),
            has_master: false,
            pre_stop_seconds: 0,
            volume_state_notify: tokio::sync::Notify::new(),
            write_queue: std::sync::OnceLock::new(),
            read_mode: crate::config::ReadMode::Local,
            allow_untrusted_remote_endpoints: false,
            master_url: String::new(),
            master_urls: Vec::new(),
            seed_master_set: std::collections::HashSet::new(),
            current_master_url: tokio::sync::RwLock::new(String::new()),
            self_url: String::new(),
            http_client: reqwest::Client::new(),
            guarded_peer_http_client: reqwest::Client::new(),
            outgoing_http_scheme: "http".to_string(),
            outgoing_grpc_tls: None,
            metrics_runtime: RwLock::new(RuntimeMetricsConfig::default()),
            metrics_notify: tokio::sync::Notify::new(),
            fix_jpg_orientation: false,
            has_slow_read: false,
            read_buffer_size_bytes: 4 * 1024 * 1024,
            security_file: String::new(),
            cli_white_list: vec![],
            state_file_path: String::new(),
            ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
            ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            volume_copies_in_flight: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
            ec_decode_tail_notify: tokio::sync::Notify::new(),
            memory_pressure: Default::default(),
        })
    }

    /// Go's readNeedleDataInto holds back the last chunk of a whole-needle read
    /// until the checksum verifies; a streamed needle that fails its CRC must
    /// likewise end short of the declared length instead of looking complete.
    #[tokio::test]
    async fn test_streaming_body_checksum_failure_drops_last_chunk() {
        use futures::StreamExt;
        use std::io::Write;

        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        tmp.write_all(&data).unwrap();
        let file = tmp.reopen().unwrap();

        let mk_body = |expected_checksum: u32, file: &std::fs::File| {
            file_streaming_body(file, data.len(), 4096, expected_checksum)
        };

        // Healthy needle: every byte is delivered.
        let body = Body::new(mk_body(CRC::new(&data).0, &file));
        let mut stream = body.into_data_stream();
        let mut got = 0usize;
        while let Some(item) = stream.next().await {
            got += item.expect("healthy stream errored").len();
        }
        assert_eq!(got, data.len());

        // Corrupted needle: the last chunk fails the checksum and is never
        // emitted — the body ends short of the data size.
        let body = Body::new(mk_body(CRC::new(&data).0 ^ 0xff, &file));
        let mut stream = body.into_data_stream();
        let mut got = 0usize;
        let mut saw_err = false;
        while let Some(item) = stream.next().await {
            match item {
                Ok(bytes) => got += bytes.len(),
                Err(e) => {
                    assert!(
                        e.to_string().contains("checksum"),
                        "unexpected stream error: {e}"
                    );
                    saw_err = true;
                }
            }
        }
        assert!(saw_err, "corrupted stream must fail");
        assert!(got < data.len(), "delivered {got} of {} bytes", data.len());
    }

    const TEST_COOKIE: u32 = 0x1234_5678;

    /// State whose store holds volume 1 in `tmp`.
    fn volume_test_state(tmp: &tempfile::TempDir) -> Arc<VolumeServerState> {
        use crate::storage::needle_map::NeedleMapKind;
        use crate::storage::store::Store;
        use crate::storage::volume::VolumeSpec;

        let dir = tmp.path().to_str().unwrap();
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                10,
                DiskType::HardDrive,
                crate::config::MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        test_state_with_store(store)
    }

    /// State whose store holds volume 1 in one directory and volume 2 in another,
    /// with needle 1 in each, and the directory of volume 1.
    fn two_disk_test_state(tmp: &tempfile::TempDir) -> (Arc<VolumeServerState>, String) {
        use crate::storage::volume::VolumeSpec;
        let state = streaming_test_state();
        let mut store = state.store.write().unwrap();
        for vid in [1, 2] {
            let dir = tmp.path().join(vid.to_string());
            std::fs::create_dir(&dir).unwrap();
            let dir = dir.to_str().unwrap();
            let free = crate::config::MinFreeSpace::Percent(1.0);
            store
                .add_location(dir, dir, 1, DiskType::HardDrive, free, Vec::new())
                .unwrap();
            store
                .add_volume(VolumeId(vid), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(TEST_COOKIE),
                data: b"on a disk".to_vec(),
                data_size: 9,
                ..Needle::default()
            };
            store
                .write_volume_needle(VolumeId(vid), &mut n, false)
                .unwrap();
        }
        drop(store);
        let dir = tmp.path().join("1").to_str().unwrap().to_string();
        (state, dir)
    }

    fn request_of(method: Method, vid: u32, query: &str) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(format!("/{vid},01{TEST_COOKIE:08x}{query}"))
            .body(Body::from("on a disk"))
            .unwrap()
    }

    #[test]
    fn reads_of_a_disk_that_hangs_leave_threads_to_the_other_disks() {
        let threads = disk_queue::blocking_threads(2);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(threads)
            .enable_all()
            .build()
            .unwrap();
        let tmp = tempfile::TempDir::new().unwrap();
        let (state, _) = two_disk_test_state(&tmp);
        let (_, volume) = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap();
        let disk_hangs = volume.io_write_for_test();
        let read = |vid| {
            let request = request_of(Method::GET, vid, "");
            runtime.spawn(get_or_head_handler_from_request(
                State(state.clone()),
                request,
            ))
        };
        let hanging: Vec<_> = (0..threads + 100).map(|_| read(1)).collect();
        std::thread::sleep(std::time::Duration::from_secs(1));
        let other = read(2);
        let other = runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), other).await
        });
        drop(disk_hangs);
        let other = other.expect("the other disk waits as well").unwrap();
        assert_eq!(other.status(), StatusCode::OK);
        for read in hanging {
            let read = runtime.block_on(read).unwrap();
            assert_eq!(read.status(), StatusCode::OK, "the disk goes on");
        }
    }

    /// A refused request must not pass for a missing needle or a finished write.
    #[tokio::test(start_paused = true)]
    async fn requests_of_a_disk_that_hangs_are_refused() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (state, dir) = two_disk_test_state(&tmp);
        let places = DiskQueue::of(&dir).hang_for_test();
        let get = |vid| {
            let request = request_of(Method::GET, vid, "");
            get_or_head_handler_from_request(State(state.clone()), request)
        };
        let refused = async |resp: Response| {
            assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
            let body = String::from_utf8_lossy(&body).into_owned();
            assert!(body.contains("the disk does not answer"), "{body}");
        };
        refused(get(1).await).await;
        assert_eq!(get(2).await.status(), StatusCode::OK);
        let delete = request_of(Method::DELETE, 1, "");
        refused(delete_handler(State(state.clone()), delete).await).await;
        let write = request_of(Method::POST, 1, "?fsync=true");
        refused(post_handler(State(state.clone()), write).await).await;

        let (_, volume) = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap();
        let upload = volume.track_pending_write(&Needle {
            id: NeedleId(1),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        });
        let delete = request_of(Method::DELETE, 1, "?type=replicate");
        refused(delete_handler(State(state.clone()), delete).await).await;
        let service = crate::server::grpc_server::VolumeGrpcService {
            state: state.clone(),
        };
        let delete = volume_server_pb::BatchDeleteRequest {
            file_ids: vec![format!("1,01{TEST_COOKIE:08x}")],
            ..Default::default()
        };
        use crate::pb::volume_server_pb::volume_server_server::VolumeServer;
        let deleted = service.batch_delete(tonic::Request::new(delete)).await;
        let results = deleted.unwrap().into_inner().results;
        assert!(results[0].error.contains("try again"), "{results:?}");
        assert!(!upload.is_cancelled(), "a refused delete cancels an upload");
        drop(upload);

        drop(places);
        assert_eq!(get(1).await.status(), StatusCode::OK);
        assert_eq!(volume.file_count(), 1);
    }

    /// These two must not read on a thread of the runtime.
    #[tokio::test(start_paused = true)]
    async fn needle_status_and_query_of_a_disk_that_hangs_are_refused() {
        use crate::pb::volume_server_pb::volume_server_server::VolumeServer;
        let tmp = tempfile::TempDir::new().unwrap();
        let (state, dir) = two_disk_test_state(&tmp);
        let service = crate::server::grpc_server::VolumeGrpcService { state };
        let status = |volume_id| {
            let request = volume_server_pb::VolumeNeedleStatusRequest {
                volume_id,
                needle_id: 1,
            };
            service.volume_needle_status(tonic::Request::new(request))
        };
        let query = |vid| {
            let request = volume_server_pb::QueryRequest {
                from_file_ids: vec![format!("{vid},01{TEST_COOKIE:08x}")],
                ..Default::default()
            };
            service.query(tonic::Request::new(request))
        };

        let places = DiskQueue::of(&dir).hang_for_test();
        let refused = status(1).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unknown);
        assert!(refused.message().contains("try again"), "{refused}");
        let refused = query(1).await.err().expect("the disk hangs");
        assert!(refused.message().contains("try again"), "{refused}");
        assert_eq!(status(2).await.unwrap().into_inner().cookie, TEST_COOKIE);
        assert!(query(2).await.is_ok());

        drop(places);
        assert_eq!(status(1).await.unwrap().into_inner().cookie, TEST_COOKIE);
        assert!(query(1).await.is_ok());
    }

    #[tokio::test]
    async fn query_reads_compressed_files() {
        use crate::pb::volume_server_pb::volume_server_server::VolumeServer;
        use tokio_stream::StreamExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let plain = b"{\"n\":1}\n{\"n\":2}\n".repeat(100);
        let gz = try_gzip_data(&plain).unwrap();
        let service = crate::server::grpc_server::VolumeGrpcService {
            state: state.clone(),
        };
        let query = async |id, data: &[u8], compressed: bool| {
            let path = put_test_needle_with(&state, id, data, |n| {
                if compressed {
                    n.set_is_compressed();
                }
            });
            let request = volume_server_pb::QueryRequest {
                selections: vec!["n".to_string()],
                from_file_ids: vec![path.trim_start_matches('/').to_string()],
                input_serialization: Some(volume_server_pb::query_request::InputSerialization {
                    json_input: Some(Default::default()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut stripes = service
                .query(tonic::Request::new(request))
                .await?
                .into_inner();
            stripes.next().await.unwrap().map(|s| s.records)
        };

        let want = b"{n:1}{n:2}".repeat(100);
        assert_eq!(query(1, &plain, false).await.unwrap(), want);
        assert_eq!(query(2, &gz, true).await.unwrap(), want);
        // flagged by the upload, but plain
        assert_eq!(query(3, &plain, true).await.unwrap(), want);
        assert!(query(4, &gz[..gz.len() / 2], true).await.is_err());
    }

    /// A delete that does not find the needle looks again once it has cancelled the
    /// upload. When the disk refuses that second read, the upload goes on.
    #[tokio::test(start_paused = true)]
    async fn a_delete_refused_at_its_second_read_does_not_cancel_the_upload() {
        use crate::pb::volume_server_pb::volume_server_server::VolumeServer;
        let tmp = tempfile::TempDir::new().unwrap();
        let (state, dir) = two_disk_test_state(&tmp);
        let store = state.store.read().unwrap();
        let (_, volume) = store.find_volume(VolumeId(1)).unwrap();
        drop(store);
        let upload = volume.track_pending_write(&Needle {
            id: NeedleId(2),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        });
        let fid = format!("1,02{TEST_COOKIE:08x}");
        let http = async {
            let request = Request::delete(format!("/{fid}?type=replicate"));
            let request = request.body(Body::empty()).unwrap();
            let response = delete_handler(State(state.clone()), request).await;
            let body = axum::body::to_bytes(response.into_body(), 4096).await;
            String::from_utf8_lossy(&body.unwrap()).into_owned()
        };
        let grpc = async {
            let service = crate::server::grpc_server::VolumeGrpcService {
                state: state.clone(),
            };
            let request = volume_server_pb::BatchDeleteRequest {
                file_ids: vec![fid.clone()],
                ..Default::default()
            };
            let deleted = service.batch_delete(tonic::Request::new(request)).await;
            deleted.unwrap().into_inner().results.remove(0).error
        };
        let deletes: [std::pin::Pin<Box<dyn Future<Output = String>>>; 2] =
            [Box::pin(http), Box::pin(grpc)];
        for mut delete in deletes {
            let disk = DiskQueue::of(&dir);
            let mut places = disk.hang_for_test();
            places.pop();
            let first_read = volume.io_write_for_test();
            let next = loop {
                assert!(futures::poll!(&mut delete).is_pending());
                tokio::task::yield_now().await;
                let mut next = Box::pin(disk.enter());
                if futures::poll!(&mut next).is_pending() {
                    break next; // after the first read, which has the last place
                }
            };
            drop(first_read);
            let (error, _next) = tokio::join!(delete, next);
            assert!(error.contains("try again"), "{error}");
            assert!(!upload.is_cancelled());
        }
    }

    /// An upload that finds no budget within the wait answers 503 with
    /// Retry-After, the same as the Go volume server.
    #[tokio::test]
    async fn upload_limit_timeout_answers_503_with_retry_after() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        state.inflight_upload_bytes.store(11, Ordering::Relaxed);

        let request = Request::builder()
            .method(Method::POST)
            .uri("/1,0123456789abcdef")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from("abcd"))
            .unwrap();
        let resp = post_handler(State(state.clone()), request).await;

        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get(header::RETRY_AFTER).unwrap(),
            &header::HeaderValue::from_static("1")
        );
        assert!(resp.headers().get(header::CONNECTION).is_none());
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 11);
    }

    /// An upload that cannot be stored whatever its body holds is answered while
    /// there is no budget for it. Mirrors Go's TestUploadIsCheckedBeforeItIsCharged.
    #[tokio::test]
    async fn upload_is_checked_before_it_is_charged() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        state.inflight_upload_bytes.store(11, Ordering::Relaxed);

        for (target, want) in [
            ("/1,01637037d6", StatusCode::SERVICE_UNAVAILABLE),
            ("/notavolume,01637037d6", StatusCode::BAD_REQUEST),
            ("/1", StatusCode::BAD_REQUEST),
            ("/1,0163", StatusCode::BAD_REQUEST),
            ("/1/01637037d6/name,02637037d6", StatusCode::BAD_REQUEST),
            ("/1/01637037d6.x,02637037d6", StatusCode::BAD_REQUEST),
            ("/1/01637037d6_,02637037d6", StatusCode::BAD_REQUEST),
            ("/2,01637037d6", StatusCode::INTERNAL_SERVER_ERROR),
            (
                "/2,01637037d6?type=replicate",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(target)
                .header(header::CONTENT_LENGTH, "4")
                .body(Body::from("abcd"))
                .unwrap();
            let resp = post_handler(State(state.clone()), request).await;
            assert_eq!(resp.status(), want, "{target}");
            assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 11);
        }

        // the connection of a large body closes, after the client had time to read the answer
        for target in ["/1/01637037d6/name,02637037d6", "/2,01637037d6"] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(target)
                .header(header::CONTENT_LENGTH, "1048576")
                .body(Body::empty())
                .unwrap();
            let resp = post_handler(State(state.clone()), request).await;
            assert_eq!(resp.headers()[header::CONNECTION], "close", "{target}");
        }
    }

    /// A gateway's fan-out write (type=replicate&src=client) waits for upload
    /// budget like any client write; a primary's own forward does not wait,
    /// and is admitted while the uploads in flight are within the limit, even
    /// when its own size takes them past it.
    #[tokio::test]
    async fn upload_limit_counts_gateway_fan_out_not_replica_forward() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        state.inflight_upload_bytes.store(10, Ordering::Relaxed);

        let post = |uri: &str| {
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(header::CONTENT_LENGTH, "4")
                .body(Body::from("abcd"))
                .unwrap()
        };
        let fan_out = post_handler(
            State(state.clone()),
            post("/1,0123456789abcdef?type=replicate&src=client"),
        )
        .await;
        assert_eq!(fan_out.status(), StatusCode::SERVICE_UNAVAILABLE);

        let forward = post_handler(
            State(state.clone()),
            post("/1,0123456789abcdef?type=replicate"),
        )
        .await;
        assert_ne!(forward.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 10);
    }

    /// A forward that comes while the uploads in flight are already over the
    /// limit is refused at once with 503 and Retry-After, without waiting for
    /// budget and without its body being read, so its primary fails the write
    /// instead of waiting on this server. Mirrors Go's
    /// TestUploadLimitRefusesAForwardOverTheLimitAtOnce.
    #[tokio::test]
    async fn upload_limit_refuses_a_forward_over_the_limit_at_once() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_secs(4);
        }
        state.inflight_upload_bytes.store(11, Ordering::Relaxed);

        for (declared, close) in [(4u64, false), (1 << 20, true)] {
            let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let body = {
                let polled = polled.clone();
                futures::stream::once(async move {
                    polled.store(true, Ordering::Relaxed);
                    Ok::<_, std::io::Error>("abcd")
                })
            };
            let request = Request::builder()
                .method(Method::POST)
                .uri("/1,0123456789abcdef?type=replicate")
                .header(header::CONTENT_LENGTH, declared.to_string())
                .body(Body::from_stream(body))
                .unwrap();
            let started = std::time::Instant::now();
            let resp = post_handler(State(state.clone()), request).await;

            assert!(
                started.elapsed() < std::time::Duration::from_secs(1),
                "{declared}: a forward must not wait for budget"
            );
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{declared}");
            assert_eq!(
                resp.headers().get(header::RETRY_AFTER).unwrap(),
                &header::HeaderValue::from_static("1"),
                "{declared}"
            );
            assert_eq!(
                resp.headers()
                    .get(upload_pace::REPLICA_STATE_HEADER)
                    .unwrap(),
                "behind;wait=1.000",
                "{declared}"
            );
            assert_eq!(
                resp.headers().get(header::CONNECTION).is_some(),
                close,
                "{declared}"
            );
            assert!(resp.headers().get("x-seaweed-write-outcome").is_none());
            assert!(
                !polled.load(Ordering::Relaxed),
                "{declared}: a refused forward must not read the body"
            );
            assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 11);
        }
    }

    #[tokio::test]
    async fn upload_limit_refusal_closes_the_connection_after_the_delay() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().concurrent_upload_limit = 10;
        state.inflight_upload_bytes.store(11, Ordering::Relaxed);
        assert_refusal_closes_after_the_delay(state, "/1,0123456789abcdef?type=replicate").await;
    }

    #[tokio::test]
    async fn memory_pressure_refusal_closes_the_connection_after_the_delay() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let _lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        assert_refusal_closes_after_the_delay(state.clone(), "/1,0123456789abcdef").await;
    }

    /// A 503 that closes the connection over an unread body keeps the
    /// connection open for RST_AVOIDANCE_DELAY after it, so the client reads
    /// the 503 before the reset. Go's closeWriteAndWait.
    async fn assert_refusal_closes_after_the_delay(state: Arc<VolumeServerState>, target: &str) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                super::super::volume_server::build_admin_router(state),
            )
            .await
            .unwrap();
        });

        let mut conn = tokio::net::TcpStream::connect(addr).await.unwrap();
        let sent = tokio::time::Instant::now();
        conn.write_all(
            format!("POST {target} HTTP/1.1\r\nHost: v\r\nContent-Length: 1048576\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut reply = Vec::new();
        let mut answered = None;
        let mut buf = [0u8; 4096];
        loop {
            match tokio::time::timeout(std::time::Duration::from_secs(5), conn.read(&mut buf))
                .await
                .unwrap()
            {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    answered.get_or_insert_with(|| sent.elapsed());
                    reply.extend_from_slice(&buf[..n]);
                }
            }
        }
        let closed = sent.elapsed();
        let reply = String::from_utf8_lossy(&reply);
        assert!(reply.starts_with("HTTP/1.1 503"), "{reply}");
        assert!(
            reply.to_ascii_lowercase().contains("connection: close"),
            "{reply}"
        );
        let answered = answered.unwrap();
        assert!(
            answered < RST_AVOIDANCE_DELAY / 2,
            "answered after {answered:?}"
        );
        assert!(closed >= RST_AVOIDANCE_DELAY, "closed after {closed:?}");
        server.abort();
    }

    /// A forward whose size the in-flight counter cannot hold is refused
    /// instead of wrapping the counter negative.
    #[tokio::test]
    async fn upload_limit_refuses_a_forward_the_counter_cannot_hold() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        // At the limit, not over it, so only the size can refuse the forward.
        state.inflight_upload_bytes.store(10, Ordering::Relaxed);

        let request = |uri: &str| {
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(header::CONTENT_LENGTH, i64::MAX.to_string())
                .body(Body::from("abcd"))
                .unwrap()
        };
        for uri in [
            "/1,0123456789abcdef?type=replicate",
            "/1,0123456789abcdef?type=replicate&src=client",
        ] {
            let resp = post_handler(State(state.clone()), request(uri)).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{uri}");
            assert_eq!(
                state.inflight_upload_bytes.load(Ordering::Relaxed),
                10,
                "{uri}"
            );
        }
    }

    #[test]
    fn upload_charge_matches_go() {
        assert_eq!(upload_charge(Some(0), 1, 8 << 20, 10), 0);
        assert_eq!(upload_charge(Some(123), 1, 8 << 20, 10), 123);
        assert_eq!(upload_charge(None, 1, 8 << 20, 100 << 20), 8 << 20);
        assert_eq!(upload_charge(None, 1, 8 << 20, 10 << 20), 5 << 20);
        assert_eq!(upload_charge(None, 1, 8 << 20, 1), 1);
        assert_eq!(upload_charge(None, 1, 8 << 20, 0), 8 << 20);
        assert_eq!(upload_charge(None, 1, 0, 10), 5);
        // Go's UploadSizeForCopies: a known length once per copy, but no
        // more than the larger of the length and the limit.
        let limit: i64 = 1 << 30;
        assert_eq!(upload_charge(Some(123), 0, 8 << 20, limit), 123);
        assert_eq!(upload_charge(Some(123), 2, 8 << 20, limit), 246);
        assert_eq!(upload_charge(Some(4 << 20), 3, 8 << 20, limit), 12 << 20);
        assert_eq!(upload_charge(Some(0), 3, 8 << 20, limit), 0);
        assert_eq!(
            upload_charge(Some((limit / 2) as u64), 2, 8 << 20, limit),
            limit
        );
        assert_eq!(upload_charge(Some(600 << 20), 2, 8 << 20, limit), limit);
        assert_eq!(upload_charge(Some(2 << 30), 3, 8 << 20, limit), 2 << 30);
        assert_eq!(upload_charge(Some(4 << 20), 3, 8 << 20, 0), 4 << 20);
        let wraps = i64::MAX / 2 + 1;
        assert_eq!(upload_charge(Some(wraps as u64), 2, 8 << 20, limit), wraps);
        assert_eq!(upload_charge(Some(u64::MAX), 3, 8 << 20, limit), i64::MAX);
        // An unknown length is charged once whatever the copy count.
        assert_eq!(upload_charge(None, 2, 8 << 20, 100 << 20), 8 << 20);
    }

    /// State whose store holds volume 1 with two copies (replication 001)
    /// and volume 2 with one (000), with an upload limit of `limit` bytes.
    fn copy_charge_test_state(tmp: &tempfile::TempDir, limit: i64) -> Arc<VolumeServerState> {
        use crate::storage::super_block::ReplicaPlacement;
        use crate::storage::volume::VolumeSpec;

        let mut state = volume_test_state(tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = limit;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        {
            let mut store = state.store.write().unwrap();
            store
                .find_volume(VolumeId(1))
                .unwrap()
                .1
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
            store
                .add_volume(VolumeId(2), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
        }
        state
    }

    /// A client write to a replicated volume is forwarded to the other
    /// copies, which admit a forward without waiting, so it reserves its
    /// length once per copy here. The forward itself, a gateway's fan-out write, and a
    /// write to a single-copy volume are charged their length; whatever was
    /// reserved is given back in full. Mirrors Go's
    /// TestUploadLimitChargesAForwardedWriteForEveryCopy.
    #[tokio::test]
    async fn upload_limit_charges_a_forwarded_write_for_every_copy() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = copy_charge_test_state(&tmp, 12);
        for (uri, want) in [
            ("/1,0123456789abcdef", 8),
            ("/1,0123456789abcdef?type=replicate", 4),
            ("/1,0123456789abcdef?type=replicate&src=client", 4),
            ("/2,0123456789abcdef", 4),
        ] {
            // The held body declares 4 bytes; admission happens before the
            // handler reads it, so the charge is in flight once it has.
            let (read, _release, upload) = start_held_upload(&state, uri.to_string());
            read.await.unwrap();
            assert_eq!(
                state.inflight_upload_bytes.load(Ordering::Relaxed),
                want,
                "{uri}"
            );
            upload.abort();
            assert!(upload.await.unwrap_err().is_cancelled(), "{uri}");
            assert_eq!(
                state.inflight_upload_bytes.load(Ordering::Relaxed),
                0,
                "{uri}"
            );
        }
    }

    /// With one write to a two-copy volume holding two thirds of the budget,
    /// a second one waits and is refused, while a single-copy write of the
    /// same length still fits. Mirrors Go's
    /// TestUploadLimitHoldsASecondForwardedWriteBack.
    #[tokio::test]
    async fn upload_limit_holds_a_second_forwarded_write_back() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = copy_charge_test_state(&tmp, 12);
        let (read, _release, first) = start_held_upload(&state, "/1,0123456789abcdef".to_string());
        read.await.unwrap();
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 8);

        let post = |uri: &str| {
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(header::CONTENT_LENGTH, "4")
                .body(Body::from("abcd"))
                .unwrap()
        };
        let second = post_handler(State(state.clone()), post("/1,0123456789abcdef")).await;
        assert_eq!(second.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            second.headers().get(header::RETRY_AFTER).unwrap(),
            &header::HeaderValue::from_static("1")
        );
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 8);

        let single = post_handler(State(state.clone()), post("/2,0123456789abcdef")).await;
        assert_ne!(single.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 8);

        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 0);
    }

    /// A client write whose copy-scaled length would pass the limit holds the
    /// limit's worth, not more, so the counter sits at the limit rather than
    /// over it and a replica forward that comes while it is held is still
    /// admitted. A second forward, which finds the counter over the limit, is
    /// refused at once. Mirrors Go's
    /// TestUploadLimitKeepsRoomForForwardsUnderAnOversizedWrite.
    #[tokio::test]
    async fn upload_limit_keeps_room_for_forwards_under_an_oversized_write() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = copy_charge_test_state(&tmp, 12);
        let charge = upload_charge(Some(8), 2, state.file_size_limit_bytes, 12);
        assert_eq!(charge, 12);
        state.inflight_upload_bytes.store(charge, Ordering::Relaxed);

        let (read, _release, forward) =
            start_held_upload(&state, "/2,0123456789abcdef?type=replicate".to_string());
        read.await.unwrap();
        assert_eq!(
            state.inflight_upload_bytes.load(Ordering::Relaxed),
            charge + 4
        );

        let second = post_handler(
            State(state.clone()),
            Request::builder()
                .method(Method::POST)
                .uri("/2,0123456789abcdef?type=replicate")
                .header(header::CONTENT_LENGTH, "4")
                .body(Body::from("abcd"))
                .unwrap(),
        )
        .await;
        assert_eq!(second.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            state.inflight_upload_bytes.load(Ordering::Relaxed),
            charge + 4
        );

        forward.abort();
        assert!(forward.await.unwrap_err().is_cancelled());
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), charge);
    }

    /// A chunked upload without Content-Length still reserves upload budget.
    #[tokio::test]
    async fn upload_limit_charges_an_unknown_length_upload() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        state.inflight_upload_bytes.store(6, Ordering::Relaxed);

        let body = Body::from_stream(futures::stream::iter(vec![Ok::<_, std::io::Error>(
            bytes::Bytes::from_static(b"abcd"),
        )]));
        let request = Request::builder()
            .method(Method::POST)
            .uri("/1,0123456789abcdef")
            .body(body)
            .unwrap();
        let resp = post_handler(State(state.clone()), request).await;

        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get(header::CONNECTION).unwrap(),
            &header::HeaderValue::from_static("close")
        );
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 6);
    }

    #[test]
    fn upload_admits_matches_go() {
        assert!(upload_admits(1 << 40, 1 << 30, 0));
        assert!(upload_admits(6, 4, 10));
        assert!(!upload_admits(8, 4, 10));
        assert!(upload_admits(0, 100, 10));
        assert!(!upload_admits(1, 100, 10));
        assert!(upload_admits(10, 0, 10));
        assert!(!upload_admits(11, i64::MAX, 10));
    }

    /// Admission counts the request's own size: under the limit is not
    /// enough when the upload would overshoot it.
    #[tokio::test]
    async fn upload_limit_refuses_an_upload_that_would_overshoot() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_millis(50);
        }
        state.inflight_upload_bytes.store(8, Ordering::Relaxed);

        let request = Request::builder()
            .method(Method::POST)
            .uri("/1,0123456789abcdef")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from("abcd"))
            .unwrap();
        let resp = post_handler(State(state.clone()), request).await;

        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 8);
    }

    #[tokio::test]
    async fn upload_limit_waiter_proceeds_once_budget_is_released() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = 10;
            s.inflight_upload_data_timeout = std::time::Duration::from_secs(4);
        }
        state.inflight_upload_bytes.store(8, Ordering::Relaxed);

        let request = Request::builder()
            .method(Method::POST)
            .uri("/1,0123456789abcdef")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from("abcd"))
            .unwrap();
        let waiter = tokio::spawn(post_handler(State(state.clone()), request));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!waiter.is_finished());
        state.inflight_upload_bytes.store(0, Ordering::Relaxed);
        state.upload_notify.notify_waiters();

        let resp = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
            .await
            .expect("waiter should be admitted once budget is released")
            .unwrap();
        assert_ne!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 0);
    }

    /// write_upload_needle for a write tracked on volume 1 and charged
    /// `bytes` of the inflight upload bytes, as post_handler tracks and
    /// charges it.
    async fn write_tracked_needle(
        state: &Arc<VolumeServerState>,
        n: Needle,
        fsync: bool,
        bytes: i64,
    ) -> Result<
        Result<(u64, Size, bool), crate::storage::volume::VolumeError>,
        crate::storage::volume::VolumeError,
    > {
        write_tracked_needle_to(VolumeId(1), state, n, fsync, bytes).await
    }

    async fn write_tracked_needle_to(
        vid: VolumeId,
        state: &Arc<VolumeServerState>,
        n: Needle,
        fsync: bool,
        bytes: i64,
    ) -> Result<
        Result<(u64, Size, bool), crate::storage::volume::VolumeError>,
        crate::storage::volume::VolumeError,
    > {
        let pending = {
            let store = state.store.read().unwrap();
            let (_, vol) = store.find_volume(vid).unwrap();
            vol.track_pending_write(&n)
        };
        state
            .inflight_upload_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        let charge = Arc::new(UploadCharge {
            state: state.clone(),
            bytes,
            intake: Default::default(),
            turn: Default::default(),
            received: Arc::default(),
        });
        write_upload_needle(state, vid, n, fsync, pending, charge).await
    }

    /// Starts an upload whose body has been sent but not ended. The first
    /// channel fires once the handler has read the data; dropping the second
    /// ends the body.
    fn start_held_upload(
        state: &Arc<VolumeServerState>,
        uri: String,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<Response>,
    ) {
        use futures::StreamExt;
        let (read_tx, read) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let body = futures::stream::once(async { Ok::<_, std::io::Error>("late") }).chain(
            futures::stream::once(async move {
                let _ = read_tx.send(());
                let _ = released.await;
                Ok("")
            }),
        );
        let request = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from_stream(body))
            .unwrap();
        let upload = tokio::spawn(post_handler(State(state.clone()), request));
        (read, release, upload)
    }

    /// A replicate delete that arrives before the write it undoes has reached
    /// the volume finds nothing to delete, yet the write must not be stored
    /// afterwards. Mirrors Go's TestDeleteHandlerCancelsAnUploadStillComingIn.
    #[tokio::test]
    async fn test_replicate_delete_cancels_an_upload_still_coming_in() {
        use crate::server::write_queue::{SyncBatchOption, WriteQueue};
        use std::time::{Duration, Instant};

        let id = 0x6e7a_0c08u64;
        for (name, fsync, no_budget, del_cookie, status) in [
            ("reading the body", false, false, TEST_COOKIE, 500),
            ("durable write", true, false, TEST_COOKIE, 500),
            ("waiting for budget", false, true, TEST_COOKIE, 500),
            ("volume remounted", false, false, TEST_COOKIE, 500),
            ("durable, remounted", true, false, TEST_COOKIE, 500),
            ("other cookie", false, false, TEST_COOKIE + 1, 201),
        ] {
            let remount = name.ends_with("remounted");
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            if no_budget {
                let s = Arc::get_mut(&mut state).unwrap();
                s.concurrent_upload_limit = 10;
                s.inflight_upload_data_timeout = Duration::from_secs(4);
                state.inflight_upload_bytes.store(10, Ordering::Relaxed);
            }
            assert!(
                state
                    .write_queue
                    .set(WriteQueue::new(
                        state.clone(),
                        128,
                        SyncBatchOption::default()
                    ))
                    .is_ok()
            );
            let volume = || {
                let store = state.store.read().unwrap();
                store.find_volume(VolumeId(1)).unwrap().1
            };
            let path = format!("/1,{id:x}{TEST_COOKIE:08x}?fsync={fsync}");

            let (read, release, upload) = start_held_upload(&state, path.clone());
            if no_budget {
                let deadline = Instant::now() + Duration::from_secs(3);
                while volume().pending_writes_for_test(NeedleId(id)) == 0 {
                    assert!(Instant::now() < deadline, "the upload never registered");
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            } else {
                read.await.unwrap();
            }
            if remount {
                let mut store = state.store.write().unwrap();
                assert!(store.unmount_volume(VolumeId(1)).unwrap());
                store.mount_volume_by_id(VolumeId(1), None).unwrap();
            }
            let delete = format!("/1,{id:x}{del_cookie:08x}?type=replicate");
            assert_eq!(send_delete(&state, &delete).await, StatusCode::NOT_FOUND);
            if no_budget {
                state.inflight_upload_bytes.store(0, Ordering::Relaxed);
                state.upload_notify.notify_waiters();
            }
            drop(release);

            assert_eq!(upload.await.unwrap().status().as_u16(), status, "{name}");
            assert_eq!(volume().pending_writes_for_test(NeedleId(id)), 0, "{name}");
            let live = || {
                volume()
                    .read_needle(&mut Needle {
                        id: NeedleId(id),
                        ..Needle::default()
                    })
                    .is_ok()
            };
            assert_eq!(live(), status == 201, "{name}");

            if status != 201 {
                let (_, release, upload) = start_held_upload(&state, path);
                drop(release);
                let again = upload.await.unwrap().status();
                assert_eq!(again, StatusCode::CREATED, "{name}: write after the delete");
                assert!(live(), "{name}");
            }
        }
    }

    /// A write cancelled while its body came in is not forwarded: the replica
    /// would keep a needle this server refuses.
    #[tokio::test]
    async fn test_cancelled_upload_is_not_forwarded() {
        use crate::storage::super_block::ReplicaPlacement;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
        let peer_tmp = tempfile::TempDir::new().unwrap();
        let peer = volume_test_state(&peer_tmp);
        let volume_of = |state: &Arc<VolumeServerState>| {
            let store = state.store.read().unwrap();
            store.find_volume(VolumeId(1)).unwrap().1
        };
        for s in [&state, &peer] {
            volume_of(s)
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
        }
        let peer_volume = volume_of(&peer);
        let before = peer_volume.dat_file_size().unwrap();
        let app = super::super::volume_server::build_admin_router(peer);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

        let path = format!("/1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c09u64);
        for cancel in [true, false] {
            let (read, release, upload) = start_held_upload(&state, path.clone());
            read.await.unwrap();
            if cancel {
                let delete = format!("{path}?type=replicate");
                assert_eq!(send_delete(&state, &delete).await, StatusCode::NOT_FOUND);
            }
            drop(release);
            let status = upload.await.unwrap().status();
            let after = peer_volume.dat_file_size().unwrap();
            if cancel {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(after, before);
            } else {
                assert_eq!(status, StatusCode::CREATED);
                assert!(after > before);
            }
        }
        peer_server.abort();
    }

    #[test]
    fn client_upload_wait_is_capped() {
        use std::time::Duration;
        assert_eq!(
            client_upload_wait(Duration::ZERO),
            VOLUME_CLIENT_UPLOAD_WAIT_CAP
        );
        assert_eq!(
            client_upload_wait(Duration::from_millis(50)),
            Duration::from_millis(50)
        );
        assert_eq!(
            client_upload_wait(Duration::from_secs(60)),
            VOLUME_CLIENT_UPLOAD_WAIT_CAP
        );
    }

    fn refused_counter(kind: &str) -> u64 {
        metrics::MEMORY_PRESSURE_REFUSED_COUNTER
            .with_label_values(&["volumeServer", kind])
            .get()
    }

    /// A needle read under memory pressure waits up to
    /// MEMORY_PRESSURE_READ_WAIT for it to lift, and is served if it does;
    /// HEAD reads no needle data and is never held. The refusal comes before
    /// the store is looked at: this store holds no volume, so a read let
    /// through answers 404.
    #[tokio::test(start_paused = true)]
    async fn memory_pressure_read_waits_for_the_pressure_to_lift() {
        let state = streaming_test_state();
        let read = |method: Method| {
            let request = Request::builder()
                .method(method)
                .uri("/1,0123456789abcdef")
                .body(Body::empty())
                .unwrap();
            get_or_head_handler_from_request(State(state.clone()), request)
        };

        let resp = read(Method::GET).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "refused without pressure"
        );

        // Pressure that outlasts the wait.
        let lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        let refused_before = refused_counter(memory_pressure::KIND_READ);
        let start = tokio::time::Instant::now();
        let resp = read(Method::GET).await;
        assert_eq!(start.elapsed(), MEMORY_PRESSURE_READ_WAIT);
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get(header::RETRY_AFTER).unwrap(),
            memory_pressure::RETRY_AFTER_SECONDS
        );
        assert!(
            resp.headers().get(header::CONNECTION).is_none(),
            "a read without a body keeps its connection"
        );
        assert!(refused_counter(memory_pressure::KIND_READ) > refused_before);

        let start = tokio::time::Instant::now();
        let resp = read(Method::HEAD).await;
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "HEAD was held");

        // Pressure that lifts within the wait.
        let lifter = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            lift();
        });
        let start = tokio::time::Instant::now();
        let resp = read(Method::GET).await;
        assert_eq!(start.elapsed(), std::time::Duration::from_millis(150));
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        lifter.await.unwrap();
    }

    /// A read refused with a body it did not read holds that body for
    /// RST_AVOIDANCE_DELAY before its connection closes, as a refused write
    /// does.
    #[tokio::test(start_paused = true)]
    async fn memory_pressure_read_refusal_holds_its_unread_body() {
        use std::sync::atomic::AtomicBool;
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let state = streaming_test_state();
        let _lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = Dropped(dropped.clone());
        let body = futures::stream::once(async move {
            let _guard = guard;
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"abcd"))
        });
        let request = Request::builder()
            .method(Method::GET)
            .uri("/1,0123456789abcdef")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from_stream(body))
            .unwrap();
        let resp = get_or_head_handler_from_request(State(state.clone()), request).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers().get(header::CONNECTION).unwrap(), "close");
        assert!(
            !dropped.load(Ordering::SeqCst),
            "the body was dropped with the reply"
        );
        tokio::time::sleep(RST_AVOIDANCE_DELAY + std::time::Duration::from_millis(1)).await;
        assert!(dropped.load(Ordering::SeqCst), "the body was never dropped");
    }

    /// A write's JWT is checked before the memory pressure, as in Go: a write
    /// without a valid one gets the 401 even while writes are refused.
    #[tokio::test]
    async fn memory_pressure_answers_a_write_without_a_valid_jwt_with_401() {
        use crate::security::SigningKey;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        state.guard.write().unwrap().signing_key = SigningKey(b"write-key".to_vec());
        let _lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        let request = Request::builder()
            .method(Method::POST)
            .uri("/1,0123456789abcdef")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from("abcd"))
            .unwrap();
        let resp = post_handler(State(state.clone()), request).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    /// A read's JWT is checked before the read waits out the memory pressure,
    /// as in Go: a read without a valid one gets its 401 at once, not a 503
    /// after MEMORY_PRESSURE_READ_WAIT.
    ///
    /// The check runs whenever the monitor runs, not only while it refuses: a
    /// check made only while refusing leaves a gap for refusals that start
    /// between it and the admission. The second case has a running monitor
    /// that does not refuse.
    #[tokio::test(start_paused = true)]
    async fn memory_pressure_answers_a_read_without_a_valid_jwt_with_401() {
        use crate::security::SigningKey;
        let state = streaming_test_state();
        state.guard.write().unwrap().read_signing_key = SigningKey(b"read-key".to_vec());
        let lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        let read = || {
            let request = Request::builder()
                .method(Method::GET)
                .uri("/1,0123456789abcdef")
                .body(Body::empty())
                .unwrap();
            get_or_head_handler_from_request(State(state.clone()), request)
        };
        let start = tokio::time::Instant::now();
        let resp = read().await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            start.elapsed(),
            std::time::Duration::ZERO,
            "the read waited out the pressure"
        );

        lift();
        assert!(state.memory_pressure.monitored());
        let resp = read().await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    /// Under memory pressure a client write, a gateway's fan-out write
    /// included, is refused at once with Retry-After and its body unread; a
    /// primary-to-replica forward and a delete go on. Once the pressure lifts
    /// a client write is stored again.
    #[tokio::test]
    async fn memory_pressure_refuses_client_writes_but_not_replica_forwards() {
        use std::sync::atomic::AtomicBool;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        // A body that records whether anything read it.
        let post = |uri: &str, body_read: &Arc<AtomicBool>| {
            let body_read = body_read.clone();
            let body = futures::stream::once(async move {
                body_read.store(true, Ordering::SeqCst);
                Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"abcd"))
            });
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header(header::CONTENT_LENGTH, "4")
                .body(Body::from_stream(body))
                .unwrap()
        };

        let lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        let refused_before = refused_counter(memory_pressure::KIND_WRITE);
        for uri in [
            "/1,0123456789abcdef",
            "/1,0123456789abcdef?type=replicate&src=client",
        ] {
            let body_read = Arc::new(AtomicBool::new(false));
            let start = std::time::Instant::now();
            let resp = post_handler(State(state.clone()), post(uri, &body_read)).await;
            assert!(
                start.elapsed() < std::time::Duration::from_secs(1),
                "{uri} waited"
            );
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{uri}");
            assert_eq!(
                resp.headers().get(header::RETRY_AFTER).unwrap(),
                memory_pressure::RETRY_AFTER_SECONDS,
                "{uri}"
            );
            assert_eq!(
                resp.headers().get(header::CONNECTION).unwrap(),
                "close",
                "{uri}"
            );
            assert!(
                !body_read.load(Ordering::SeqCst),
                "{uri}: the refused body was read"
            );
        }
        assert!(refused_counter(memory_pressure::KIND_WRITE) >= refused_before + 2);

        let body_read = Arc::new(AtomicBool::new(false));
        let resp = post_handler(
            State(state.clone()),
            post("/1,0123456789abcdef?type=replicate", &body_read),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "the replica forward was refused"
        );

        let request = Request::builder()
            .method(Method::DELETE)
            .uri("/1,0123456789abcdef")
            .body(Body::empty())
            .unwrap();
        let resp = delete_handler(State(state.clone()), request).await;
        assert_eq!(
            resp.status(),
            StatusCode::ACCEPTED,
            "the delete was refused"
        );

        lift();
        let resp = post_handler(
            State(state.clone()),
            post("/1,0123456789abcdef", &body_read),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "still refused after the pressure lifted"
        );
    }

    /// volume_test_state holding `in_flight` upload bytes, with a byte limit
    /// of `limit`, a client-write wait of `wait`, and a measured rate of `rate`
    /// bytes per second.
    fn paced_test_state(
        tmp: &tempfile::TempDir,
        limit: i64,
        in_flight: i64,
        rate: f64,
        wait: std::time::Duration,
    ) -> Arc<VolumeServerState> {
        let mut state = volume_test_state(tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.concurrent_upload_limit = limit;
            s.inflight_upload_data_timeout = wait;
            s.upload_pace = UploadPace::measured(rate);
        }
        state
            .inflight_upload_bytes
            .store(in_flight, Ordering::Relaxed);
        state
    }

    fn upload_of(uri: &str, len: usize) -> Request<Body> {
        Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(header::CONTENT_LENGTH, len.to_string())
            .body(Body::from(vec![b'x'; len]))
            .unwrap()
    }

    /// A client upload that would finish beyond the target is refused
    /// with how far beyond it would have finished. When that is more than the
    /// upload may wait, the queue cannot get within the limit in time and the
    /// refusal comes at once; otherwise it waits first, like a byte-limit
    /// refusal. The byte limit is far away.
    #[tokio::test]
    async fn upload_queue_time_refuses_a_client_upload_that_would_finish_late() {
        let wait = std::time::Duration::from_millis(500);
        for (name, charged, want_retry, want_wait) in [
            ("far beyond", 250, "3", false),
            ("within the wait", 20, "1", true),
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            // 10 s held.
            let state = paced_test_state(&tmp, 1 << 30, 1000, 100.0, wait);
            let refused = metrics::HANDLER_COUNTER
                .with_label_values(&[metrics::UPLOAD_QUEUE_REFUSED])
                .get();

            let started = std::time::Instant::now();
            let resp = post_handler(
                State(state.clone()),
                upload_of("/1,0123456789abcdef", charged),
            )
            .await;
            let elapsed = started.elapsed();

            if want_wait {
                assert!(
                    elapsed >= wait,
                    "{name}: 0.2 s beyond can drain within the wait"
                );
            } else {
                assert!(
                    elapsed < wait / 2,
                    "{name}: 2.5 s beyond cannot drain within a 0.5 s wait, took {elapsed:?}"
                );
            }
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{name}");
            assert_eq!(
                resp.headers().get(header::RETRY_AFTER).unwrap(),
                want_retry,
                "{name}"
            );
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(body.contains("beyond 10s"), "{name}: {body}");
            assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 1000);
            // Other tests running beside this one count refusals too.
            let counter =
                metrics::HANDLER_COUNTER.with_label_values(&[metrics::UPLOAD_QUEUE_REFUSED]);
            assert!(counter.get() > refused, "{name}");
        }
    }

    /// An upload larger than the target itself is admitted by an idle server
    /// only. When the uploads held finish within the wait it waits for that,
    /// although the server would be far beyond the target with it.
    #[tokio::test]
    async fn upload_queue_time_waits_for_an_idle_server() {
        let tmp = tempfile::TempDir::new().unwrap();
        let wait = std::time::Duration::from_secs(5);
        let state = paced_test_state(&tmp, 1 << 30, 10, 100.0, wait);
        let upload = tokio::spawn(post_handler(
            State(state.clone()),
            upload_of("/1,0123456789abcdef", 2000),
        ));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!upload.is_finished());
        state.inflight_upload_bytes.store(0, Ordering::Relaxed);
        state.upload_notify.notify_waiters();
        assert_eq!(upload.await.unwrap().status(), StatusCode::CREATED);
    }

    /// An upload whose body broke off counts as finished for the bytes that
    /// came, not for its whole charge.
    #[tokio::test]
    async fn received_body_tells_a_whole_body_from_a_broken_one() {
        use futures::StreamExt;

        let finished = |declared, broken: bool| async move {
            let received = Arc::new(UploadReceived::default());
            let end = broken.then(|| Err(std::io::Error::other("client gone")));
            let chunks = futures::stream::iter([Ok("data"), Ok("more")].into_iter().chain(end));
            let mut body = Body::new(ReceivedBody {
                body: Body::from_stream(chunks),
                declared,
                received: received.clone(),
            })
            .into_data_stream();
            assert_eq!(received.finished(100), 0, "nothing read yet");
            while let Some(Ok(_)) = body.next().await {}
            received.finished(100)
        };
        assert_eq!(finished(None, false).await, 100);
        assert_eq!(finished(Some(8), false).await, 100);
        assert_eq!(finished(None, true).await, 8);
        assert_eq!(finished(Some(50), true).await, 8);
    }

    /// A form of unknown length counts its whole charge, half the byte limit
    /// here, as in Go: what follows
    /// its parts is read to the end of the body before the write is done.
    #[tokio::test]
    async fn upload_queue_time_counts_a_form_of_unknown_length_whole() {
        let form = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.bin\"\r\n\r\ndata\r\n--b--\r\n";
        for (rest, status, counted) in [
            (Ok("after the form"), StatusCode::CREATED, 500),
            (
                Err(std::io::Error::other("client gone")),
                StatusCode::BAD_REQUEST,
                form.len() as i64,
            ),
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state =
                paced_test_state(&tmp, 1000, 0, 100.0, std::time::Duration::from_millis(50));
            let request = Request::builder()
                .method(Method::POST)
                .uri("/1,0123456789abcdef")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=b")
                .body(Body::from_stream(futures::stream::iter([Ok(form), rest])))
                .unwrap();

            let resp = post_handler(State(state.clone()), request).await;

            assert_eq!(resp.status(), status);
            assert_eq!(state.upload_pace.window_bytes(), counted, "{status}");
            assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn upload_queue_time_admits_within_the_target() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = paced_test_state(
            &tmp,
            1 << 30,
            500,
            100.0,
            std::time::Duration::from_millis(50),
        );

        let resp = post_handler(State(state.clone()), upload_of("/1,0123456789abcdef", 500)).await;

        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 500);
    }

    /// A refused upload is admitted as soon as finished uploads bring the
    /// queue back within the target.
    #[tokio::test]
    async fn upload_queue_time_admits_once_the_queue_drains() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = paced_test_state(
            &tmp,
            1 << 30,
            1000,
            100.0,
            std::time::Duration::from_secs(5),
        );

        let waiter = tokio::spawn(post_handler(
            State(state.clone()),
            upload_of("/1,0123456789abcdef", 250),
        ));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!waiter.is_finished());
        state.inflight_upload_bytes.store(500, Ordering::Relaxed);
        state.upload_notify.notify_waiters();

        let resp = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
            .await
            .expect("the upload should be admitted once the queue drains")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 500);
    }

    /// A primary's forward is never refused, however far behind this server
    /// is, and its answer tells the primary by how much: what the server holds
    /// besides the forward, which is done by the time it is answered.
    #[tokio::test]
    async fn upload_queue_time_admits_and_marks_primary_forwards() {
        let tmp = tempfile::TempDir::new().unwrap();
        // 15 s held.
        let state = paced_test_state(
            &tmp,
            1 << 30,
            1500,
            100.0,
            std::time::Duration::from_millis(50),
        );

        let resp = post_handler(
            State(state.clone()),
            upload_of("/1,0123456789abcdef?type=replicate", 100),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::CREATED, "the forward is written");
        // 1500 held at 100 B/s is 15 s, 5 s beyond the target.
        assert_eq!(
            resp.headers()
                .get(upload_pace::REPLICA_STATE_HEADER)
                .unwrap(),
            "behind;wait=5.000"
        );
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 1500);
    }

    /// The excess is measured when the answer is written, not when the
    /// forward was admitted: the uploads held then were written while the
    /// forward waited.
    #[tokio::test]
    async fn upload_queue_time_marks_a_forward_when_it_answers() {
        let tmp = tempfile::TempDir::new().unwrap();
        // 30 s held when the forward is admitted.
        let state = paced_test_state(
            &tmp,
            1 << 30,
            3000,
            100.0,
            std::time::Duration::from_millis(50),
        );
        let (body_tx, body_rx) =
            futures::channel::mpsc::unbounded::<Result<bytes::Bytes, std::io::Error>>();
        let request = Request::builder()
            .method(Method::POST)
            .uri("/1,0123456789abcdef?type=replicate")
            .header(header::CONTENT_LENGTH, "100")
            .body(Body::from_stream(body_rx))
            .unwrap();
        let forward = tokio::spawn(post_handler(State(state.clone()), request));

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while state.inflight_upload_bytes.load(Ordering::Acquire) != 3100 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the forward was not admitted"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // 12 s held besides the forward by the time it is answered.
        state.inflight_upload_bytes.store(1300, Ordering::Release);
        body_tx
            .unbounded_send(Ok(bytes::Bytes::from(vec![b'x'; 100])))
            .unwrap();
        drop(body_tx);

        let resp = tokio::time::timeout(std::time::Duration::from_secs(5), forward)
            .await
            .expect("the forward should be answered")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(
            resp.headers()
                .get(upload_pace::REPLICA_STATE_HEADER)
                .unwrap(),
            "behind;wait=2.000"
        );
        assert_eq!(state.inflight_upload_bytes.load(Ordering::Relaxed), 1200);
    }

    #[tokio::test]
    async fn upload_queue_time_marks_nothing_within_the_target() {
        for (name, in_flight, pace) in [
            ("within the target", 100, UploadPace::measured(100.0)),
            ("no byte limit", 1 << 30, UploadPace::default()),
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            {
                let s = Arc::get_mut(&mut state).unwrap();
                s.concurrent_upload_limit = if pace.enabled() { 1 << 30 } else { 0 };
                s.upload_pace = pace;
            }
            state
                .inflight_upload_bytes
                .store(in_flight, Ordering::Relaxed);

            let resp = post_handler(
                State(state.clone()),
                upload_of("/1,0123456789abcdef?type=replicate", 100),
            )
            .await;

            assert_eq!(resp.status(), StatusCode::CREATED, "{name}");
            assert!(
                resp.headers()
                    .get(upload_pace::REPLICA_STATE_HEADER)
                    .is_none(),
                "{name}"
            );
        }
    }

    /// A replica that answers a forward with an excess makes the primary
    /// refuse the next client writes for its volumes, before appending
    /// anything locally or forwarding, until the excess has passed since the
    /// answer came. Without an excess in the replica's answers nothing is
    /// refused.
    #[tokio::test]
    async fn http_replicated_write_is_refused_while_the_replica_is_behind() {
        let excess = Arc::new(std::sync::Mutex::new(String::new()));
        let delay = Arc::new(std::sync::Mutex::new(std::time::Duration::ZERO));
        let answered = Arc::new(std::sync::Mutex::new(None::<std::time::Instant>));
        let forwards = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = {
            let (excess, delay, answered, forwards) = (
                excess.clone(),
                delay.clone(),
                answered.clone(),
                forwards.clone(),
            );
            axum::Router::new().fallback(move || {
                forwards.fetch_add(1, Ordering::SeqCst);
                let excess = excess.lock().unwrap().clone();
                let delay = *delay.lock().unwrap();
                let answered = answered.clone();
                async move {
                    tokio::time::sleep(delay).await;
                    *answered.lock().unwrap() = Some(std::time::Instant::now());
                    let mut response = (StatusCode::CREATED, r#"{"size":1}"#).into_response();
                    if !excess.is_empty() {
                        response
                            .headers_mut()
                            .insert(upload_pace::REPLICA_STATE_HEADER, excess.parse().unwrap());
                    }
                    response
                }
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let tmp = tempfile::TempDir::new().unwrap();
        let pace = UploadPace::default();
        let state = replicated_test_state(&tmp, peer, pace).await;
        let volume = test_volume(&state);
        let write = |id| replicated_write(&state, id);

        for id in 1..=2 {
            assert_eq!(write(id).await.status(), StatusCode::CREATED);
        }
        assert_eq!(forwards.load(Ordering::SeqCst), 2);

        *excess.lock().unwrap() = "behind;wait=60.000".to_string();
        *delay.lock().unwrap() = std::time::Duration::from_millis(50);
        assert_eq!(write(3).await.status(), StatusCode::CREATED);
        assert_eq!(forwards.load(Ordering::SeqCst), 3);
        // The replica measured as it answered: the time the forward took to
        // be answered is not taken off the report.
        let answered_at = answered.lock().unwrap().unwrap();
        assert!(
            !upload_pace::replica_wait(
                &peer.to_string(),
                answered_at + std::time::Duration::from_secs(60)
                    - std::time::Duration::from_millis(1),
            )
            .is_zero(),
            "the report must last the reported 60 s from the answer"
        );

        let before = volume.dat_file_size().unwrap();
        let refused = metrics::HANDLER_COUNTER
            .with_label_values(&[metrics::REPLICA_QUEUE_REFUSED])
            .get();
        let response = write(4).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get("x-seaweed-write-outcome").unwrap(),
            "refused-before-append"
        );
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "30");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains(&peer.to_string()), "{body}");
        assert_eq!(
            forwards.load(Ordering::SeqCst),
            3,
            "no forward for the refused write"
        );
        assert_eq!(
            volume.dat_file_size().unwrap(),
            before,
            "nothing appended locally"
        );
        // Other tests running beside this one count refusals too.
        let counter = metrics::HANDLER_COUNTER.with_label_values(&[metrics::REPLICA_QUEUE_REFUSED]);
        assert!(counter.get() > refused);

        // Once the report has ended, writes go through.
        excess.lock().unwrap().clear();
        *delay.lock().unwrap() = std::time::Duration::ZERO;
        upload_pace::forget_replica(&peer.to_string());
        assert_eq!(write(5).await.status(), StatusCode::CREATED);
        assert_eq!(forwards.load(Ordering::SeqCst), 4);
        peer_server.abort();
    }

    /// With an upload limit, a replica that lets a forward time out counts
    /// as behind: client writes are refused before anything is appended or
    /// forwarded. Once a probe is due one write goes through, and an answer to
    /// it, even a failure, ends the refusals.
    #[tokio::test]
    async fn http_replicated_write_probes_a_replica_that_timed_out() {
        let silent = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let forwards = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = {
            let (silent, forwards) = (silent.clone(), forwards.clone());
            axum::Router::new().fallback(move || {
                let nth = forwards.fetch_add(1, Ordering::SeqCst);
                let silent = silent.load(Ordering::SeqCst);
                async move {
                    if silent {
                        std::future::pending::<()>().await;
                    }
                    if nth == 1 {
                        StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        StatusCode::CREATED
                    }
                }
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let tmp = tempfile::TempDir::new().unwrap();
        let pace = UploadPace::new(true);
        let state = replicated_test_state(&tmp, peer, pace).await;
        let volume = test_volume(&state);
        let write = |id| replicated_write(&state, id);

        let response = write(1).await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(forwards.load(Ordering::SeqCst), 1);

        let before = volume.dat_file_size().unwrap();
        let response = write(2).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get("x-seaweed-write-outcome").unwrap(),
            "refused-before-append"
        );
        assert_eq!(forwards.load(Ordering::SeqCst), 1, "nothing is forwarded");
        assert_eq!(volume.dat_file_size().unwrap(), before, "nothing is stored");

        // The probe comes due, and the replica answers it with a failure.
        silent.store(false, Ordering::SeqCst);
        upload_pace::note_replica_silent(
            &peer.to_string(),
            std::time::Instant::now() - upload_pace::REPLICA_PROBE_INTERVAL,
            None,
        );
        let response = write(3).await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(write(4).await.status(), StatusCode::CREATED);
        assert_eq!(forwards.load(Ordering::SeqCst), 3);
        peer_server.abort();
    }

    /// A replica that refuses a forward with 503 and says it is behind makes the
    /// primary refuse the next writes before it appends them, whatever the
    /// primary's own flags. A 503 that does not say so changes nothing.
    #[tokio::test]
    async fn http_replicated_write_honours_behind_on_a_refused_forward() {
        let says_behind = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let forwards = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = {
            let (says_behind, forwards) = (says_behind.clone(), forwards.clone());
            axum::Router::new().fallback(move || {
                forwards.fetch_add(1, Ordering::SeqCst);
                let mut response = StatusCode::SERVICE_UNAVAILABLE.into_response();
                if says_behind.load(Ordering::SeqCst) {
                    mark_replica_behind(&mut response, std::time::Duration::from_secs(60));
                }
                std::future::ready(response)
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let tmp = tempfile::TempDir::new().unwrap();
        let state = replicated_test_state(&tmp, peer, UploadPace::default()).await;

        for id in 1..=2 {
            let response = replicated_write(&state, id).await;
            assert!(!refused_before_append(&response), "write {id}");
        }
        says_behind.store(true, Ordering::SeqCst);
        let response = replicated_write(&state, 3).await;
        assert!(!refused_before_append(&response));
        assert_eq!(forwards.load(Ordering::SeqCst), 3);

        let volume = test_volume(&state);
        let before = volume.dat_file_size().unwrap();
        let response = replicated_write(&state, 4).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(refused_before_append(&response));
        assert_eq!(forwards.load(Ordering::SeqCst), 3, "nothing is forwarded");
        assert_eq!(volume.dat_file_size().unwrap(), before, "nothing is stored");
        upload_pace::forget_replica(&peer.to_string());
        peer_server.abort();
    }

    /// A connection the replica refuses says nothing about its speed: only a
    /// forward that ran into its bound marks a replica. Nor does it end a
    /// silence: the next write is a probe again.
    #[tokio::test]
    async fn http_replicated_write_does_not_mark_a_refused_connection() {
        let (_peer_socket, peer) = refusing_addr();
        let tmp = tempfile::TempDir::new().unwrap();
        let pace = UploadPace::new(true);
        let state = replicated_test_state(&tmp, peer, pace).await;
        let url = peer.to_string();

        let response = replicated_write(&state, 1).await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let now = std::time::Instant::now();
        assert!(upload_pace::replica_wait(&url, now).is_zero());

        let long_ago = now - upload_pace::REPLICA_PROBE_INTERVAL;
        upload_pace::note_replica_silent(&url, long_ago, None);
        for id in 2..=3 {
            let response = replicated_write(&state, id).await;
            assert_eq!(
                response.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "write {id} goes through as a probe"
            );
        }
        let now = std::time::Instant::now();
        let admitted = upload_pace::admit_to_replicas(std::iter::once(url.as_str()), now);
        assert_eq!(admitted.unwrap().len(), 1, "still silent and due a probe");
        upload_pace::forget_replica(&url);
    }

    /// Tests run in parallel, so the histogram can only be checked to have moved.
    #[tokio::test]
    async fn http_replicated_write_is_timed() {
        let app = axum::Router::new().fallback(|| async { StatusCode::CREATED });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let tmp = tempfile::TempDir::new().unwrap();
        let state = replicated_test_state(&tmp, peer, UploadPace::new(false)).await;
        let seconds = metrics::REPLICATION_SECONDS.with_label_values(&["write"]);
        let before = seconds.get_sample_count();

        let response = replicated_write(&state, 1).await;
        assert_eq!(response.status(), StatusCode::CREATED);
        assert!(seconds.get_sample_count() > before);
    }

    /// While a replica is behind, a write whose replicas cannot be looked up
    /// fails before it is stored: it could not be checked against the report.
    #[tokio::test]
    async fn http_replicated_write_needs_its_replicas_while_one_is_behind() {
        let tmp = tempfile::TempDir::new().unwrap();
        let peer = "127.0.0.1:1".parse().unwrap();
        let state = replicated_test_state(&tmp, peer, UploadPace::default()).await;
        *state.current_master_url.write().await = "127.0.0.1:1".to_string();
        let behind = "replica-lookup-test:8080";
        let now = std::time::Instant::now();
        upload_pace::note_replica_answer(behind, now, std::time::Duration::from_secs(60));

        let volume = test_volume(&state);
        let before = volume.dat_file_size().unwrap();
        let response = replicated_write(&state, 1).await;
        upload_pace::forget_replica(behind);
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(volume.dat_file_size().unwrap(), before, "nothing is stored");
    }

    /// A volume that turns read-only while the replicas are looked up refuses
    /// the write before it is forwarded, so no replica keeps a needle the
    /// primary does not have.
    #[tokio::test]
    async fn http_replicated_write_is_not_forwarded_once_the_volume_is_read_only() {
        let forwards = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = {
            let forwards = forwards.clone();
            axum::Router::new().fallback(move || {
                forwards.fetch_add(1, Ordering::SeqCst);
                async { StatusCode::CREATED }
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let tmp = tempfile::TempDir::new().unwrap();
        let state = replicated_test_state(&tmp, peer, UploadPace::default()).await;
        let volume = test_volume(&state);
        let location = |url: String| master_pb::Location {
            url,
            ..Default::default()
        };
        *state.current_master_url.write().await = spawn_lookup_master({
            let volume = volume.clone();
            move |vid| {
                volume.set_read_only().unwrap();
                let locations = vec![
                    location("127.0.0.1:8080".to_string()),
                    location(peer.to_string()),
                ];
                Ok(lookup_answer(vid, locations, ""))
            }
        })
        .await;
        // Replicas are looked up ahead of the fan-out while one is behind.
        let behind = "replica-read-only-test:8080";
        let now = std::time::Instant::now();
        upload_pace::note_replica_answer(behind, now, std::time::Duration::from_secs(60));

        let before = volume.dat_file_size().unwrap();
        let response = replicated_write(&state, 1).await;
        upload_pace::forget_replica(behind);

        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(forwards.load(Ordering::SeqCst), 0, "no forward");
        assert_eq!(volume.dat_file_size().unwrap(), before);
        peer_server.abort();
    }

    /// The forwards hold the body, so the upload stays charged until they are
    /// answered, also when the client has gone.
    #[tokio::test]
    async fn http_replicated_write_stays_charged_while_it_is_forwarded() {
        let forwarded = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let app = {
            let (forwarded, release) = (forwarded.clone(), release.clone());
            axum::Router::new().fallback(move || {
                let (forwarded, release) = (forwarded.clone(), release.clone());
                async move {
                    forwarded.notify_one();
                    release.notified().await;
                    StatusCode::CREATED
                }
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let tmp = tempfile::TempDir::new().unwrap();
        let state = replicated_test_state(&tmp, peer, UploadPace::default()).await;

        let write = tokio::spawn({
            let state = state.clone();
            async move { replicated_write(&state, 1).await }
        });
        forwarded.notified().await;
        let volume = test_volume(&state);
        let wait = std::time::Duration::from_secs(5);
        let stored = async {
            while volume.file_count() == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(wait, stored).await.unwrap();
        write.abort();
        assert!(write.await.unwrap_err().is_cancelled());
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(state.inflight_upload_bytes.load(Ordering::Relaxed) > 0);

        release.notify_one();
        let released = async {
            while state.inflight_upload_bytes.load(Ordering::Relaxed) > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(wait, released).await.unwrap();
        peer_server.abort();
    }

    /// A primary whose volume 1 (replication 001) has its replica at `peer`.
    async fn replicated_test_state(
        tmp: &tempfile::TempDir,
        peer: std::net::SocketAddr,
        pace: UploadPace,
    ) -> Arc<VolumeServerState> {
        use crate::storage::super_block::ReplicaPlacement;

        let mut state = volume_test_state(tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.self_url = "127.0.0.1:8080".to_string();
            s.upload_pace = pace;
        }
        test_volume(&state)
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();
        *state.current_master_url.write().await = spawn_replica_master(peer).await;
        state
    }

    fn test_volume(state: &VolumeServerState) -> Arc<crate::storage::volume::Volume> {
        let store = state.store.read().unwrap();
        store.find_volume(VolumeId(1)).unwrap().1
    }

    async fn replicated_write(state: &Arc<VolumeServerState>, id: u64) -> Response {
        use tower::ServiceExt;

        super::super::volume_server::build_admin_router(state.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                    .body(Body::from("write data"))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    fn refused_before_append(response: &Response) -> bool {
        let outcome = response.headers().get("x-seaweed-write-outcome");
        outcome.is_some_and(|v| v == "refused-before-append")
    }

    /// Mirrors Go's TestReplicatedWriteOrdersUpdatesOfOneNeedle: while the
    /// first forward of a needle is held, a second write of it does not reach
    /// the replica, also when the first client has gone, and a write of another
    /// needle does not wait.
    #[tokio::test]
    async fn http_replicated_write_orders_updates_of_one_needle() {
        let (forwarded, mut forwards) = tokio::sync::mpsc::unbounded_channel::<String>();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let app = {
            let release = release.clone();
            axum::Router::new().fallback(move |body: axum::body::Bytes| {
                let (forwarded, release) = (forwarded.clone(), release.clone());
                async move {
                    let body = String::from_utf8_lossy(&body).into_owned();
                    let held = body.contains("first");
                    forwarded.send(body).unwrap();
                    if held {
                        let _ = release.acquire().await;
                    }
                    (StatusCode::CREATED, r#"{"size":1}"#).into_response()
                }
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let tmp = tempfile::TempDir::new().unwrap();
        let state = replicated_test_state(&tmp, peer, UploadPace::default()).await;

        let write = |id: u64, data: &'static str| {
            let state = state.clone();
            tokio::spawn(async move {
                use tower::ServiceExt;
                super::super::volume_server::build_admin_router(state)
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                            .body(Body::from(data))
                            .unwrap(),
                    )
                    .await
                    .unwrap()
                    .status()
            })
        };
        let five_seconds = std::time::Duration::from_secs(5);
        let first = write(1, "first");
        let got = tokio::time::timeout(five_seconds, forwards.recv()).await;
        assert!(got.unwrap().unwrap().contains("first"));
        first.abort();
        assert!(first.await.is_err());
        let second = write(1, "second");
        assert_eq!(write(2, "other").await.unwrap(), StatusCode::CREATED);
        assert!(forwards.recv().await.unwrap().contains("other"));
        let early =
            tokio::time::timeout(std::time::Duration::from_millis(200), forwards.recv()).await;
        assert!(early.is_err(), "forwarded before the first was answered");

        release.add_permits(1);
        let got = tokio::time::timeout(five_seconds, forwards.recv()).await;
        assert!(got.unwrap().unwrap().contains("second"));
        assert_eq!(second.await.unwrap(), StatusCode::CREATED);
        let volume = test_volume(&state);
        let mut stored = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        volume.read_needle(&mut stored).unwrap();
        assert_eq!(stored.data, b"second");
        assert_eq!(volume.replicated_writes_for_test(), 0);
        peer_server.abort();
    }

    /// A primary's forward to this server has no replicas of its own to check,
    /// so it is never refused for a replica's queue.
    #[tokio::test]
    async fn replica_forward_is_not_refused_for_a_queue() {
        use crate::storage::super_block::ReplicaPlacement;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8081".to_string();
        state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();
        let primary = "replica-forward-queue-test:8080";
        let now = std::time::Instant::now();
        upload_pace::note_replica_answer(primary, now, std::time::Duration::from_secs(60));

        let resp = post_handler(
            State(state),
            upload_of("/1,0123456789abcdef?type=replicate", 10),
        )
        .await;

        // Forget the report, so other tests do not look replicas up early.
        upload_pace::forget_replica(primary);
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn download_limit_local_read_mode_waits_instead_of_proxying() {
        use crate::storage::super_block::ReplicaPlacement;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.read_mode = ReadMode::Local;
            s.concurrent_download_limit = 1;
            s.inflight_download_data_timeout = std::time::Duration::from_millis(50);
        }
        *state.current_master_url.write().await = "127.0.0.1:1".to_string();
        state.inflight_download_bytes.store(2, Ordering::Relaxed);
        state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();

        let path = put_test_needle(&state, 0x6e7b_0107, b"local");
        let uri: axum::http::Uri = path.parse().unwrap();
        let flow = check_download_limit(
            &state,
            &uri,
            &HeaderMap::new(),
            &path,
            VolumeId(1),
            &Method::GET,
        )
        .await;
        match flow {
            ControlFlow::Break(resp) => assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS),
            ControlFlow::Continue(_) => panic!("read over the download limit must not proceed"),
        }
    }

    /// Over the limit a read goes to a replica. When there is none, or it does
    /// not answer, the read waits here: this server has the file.
    #[tokio::test]
    async fn download_limit_waits_when_no_replica_answers() {
        let (_down_socket, down) = refusing_addr();
        let tmp = tempfile::TempDir::new().unwrap();
        // the master lists this server and `down`
        let mut state = replicated_test_state(&tmp, down, UploadPace::default()).await;
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.read_mode = ReadMode::Proxy;
            s.concurrent_download_limit = 1;
            s.inflight_download_data_timeout = std::time::Duration::from_millis(50);
        }
        state.inflight_download_bytes.store(2, Ordering::Relaxed);

        let path = put_test_needle(&state, 0x6e7b_0108, b"local");
        let (status, _, _) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn download_limit_wait_sees_release_before_waiting() {
        let mut state = streaming_test_state();
        {
            let s = Arc::get_mut(&mut state).unwrap();
            s.read_mode = ReadMode::Proxy;
            s.concurrent_download_limit = 1;
            s.inflight_download_data_timeout = std::time::Duration::from_secs(5);
        }
        *state.current_master_url.write().await = "127.0.0.1:1".to_string();
        state.inflight_download_bytes.store(2, Ordering::Relaxed);

        let master_guard = state.current_master_url.write().await;
        let waiter = tokio::spawn({
            let state = state.clone();
            async move {
                let path = "/1,0123456789abcdef";
                let uri: axum::http::Uri = path.parse().unwrap();
                check_download_limit(
                    &state,
                    &uri,
                    &HeaderMap::new(),
                    path,
                    VolumeId(1),
                    &Method::GET,
                )
                .await
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        state.inflight_download_bytes.store(0, Ordering::Relaxed);
        state.download_notify.notify_waiters();
        drop(master_guard);

        let flow = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
            .await
            .expect("waiter missed the released download slot")
            .unwrap();
        assert!(matches!(flow, ControlFlow::Continue(true)));
    }

    /// The needle map size a GET of needle `id` in volume 1 reserves.
    fn reserved_download_size(state: &VolumeServerState, id: u64) -> i64 {
        let size = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .lookup_needle(NeedleId(id))
            .unwrap()
            .unwrap();
        i64::from(size.0)
    }

    /// A GET through the public router, its reply body left unread, so the
    /// read stays in flight until the reply is dropped.
    async fn start_get(state: &Arc<VolumeServerState>, path: &str) -> Response {
        use tower::ServiceExt;
        super::super::volume_server::build_public_router(state.clone())
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    fn set_download_limit(
        state: &mut Arc<VolumeServerState>,
        limit: i64,
        timeout: std::time::Duration,
    ) {
        let s = Arc::get_mut(state).unwrap();
        s.concurrent_download_limit = limit;
        s.inflight_download_data_timeout = timeout;
    }

    /// Reads arriving together must not all pass an admission check that
    /// none of them is counted in yet: with room for two needles, a burst of
    /// eight serves two and refuses six.
    #[tokio::test]
    async fn download_burst_is_admitted_only_up_to_the_limit() {
        const ID: u64 = 0x6e7b_0001;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'x'; 1000];
        let path = put_test_needle(&state, ID, &data);
        let size = reserved_download_size(&state, ID);
        set_download_limit(
            &mut state,
            2 * size + size / 2,
            std::time::Duration::from_millis(100),
        );

        let burst: Vec<_> = (0..8)
            .map(|_| {
                let state = state.clone();
                let path = path.clone();
                tokio::spawn(async move { start_get(&state, &path).await })
            })
            .collect();
        let mut served = Vec::new();
        let mut refused = 0;
        for get in burst {
            let resp = get.await.unwrap();
            match resp.status() {
                StatusCode::OK => served.push(resp),
                StatusCode::TOO_MANY_REQUESTS => refused += 1,
                other => panic!("unexpected status {other}"),
            }
        }
        assert_eq!(served.len(), 2, "reads served at once");
        assert_eq!(refused, 6, "reads refused over the limit");
        assert_eq!(
            state.inflight_download_bytes.load(Ordering::Relaxed),
            2 * size,
            "in flight while two reads are held"
        );

        for resp in served {
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(body, data);
        }
        assert_eq!(
            state.inflight_download_bytes.load(Ordering::Relaxed),
            0,
            "in flight after every read ended"
        );
    }

    /// A read waiting for budget is served as soon as a running read gives
    /// its reservation back, which it does when its reply body is dropped.
    #[tokio::test]
    async fn download_waiting_for_budget_is_served_when_a_read_ends() {
        const ID: u64 = 0x6e7b_0002;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'y'; 1000];
        let path = put_test_needle(&state, ID, &data);
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, size, std::time::Duration::from_secs(5));

        let first = start_get(&state, &path).await;
        assert_eq!(first.status(), StatusCode::OK);
        let second = tokio::spawn({
            let state = state.clone();
            let path = path.clone();
            async move { send_read(&state, Method::GET, &path, None).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !second.is_finished(),
            "the second read was answered while the budget was full"
        );

        drop(first);
        let (status, _, body) = tokio::time::timeout(std::time::Duration::from_secs(3), second)
            .await
            .expect("the waiting read was not served after the first one ended")
            .unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, data);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    /// A volume can be deleted while a read of it waits for budget, as
    /// ec.encode does once the shards are in place. The file is then in the
    /// shards, or on another server.
    #[tokio::test]
    async fn download_goes_on_when_its_volume_leaves() {
        use crate::storage::erasure_coding::ec_encoder::write_ec_files;
        const ID: u64 = 0x6e7b_0013;
        let data = vec![b'z'; 1000];
        for encoded in [true, false] {
            let peer_tmp = tempfile::TempDir::new().unwrap();
            let peer = volume_test_state(&peer_tmp);
            put_test_needle(&peer, ID, &data);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = listener.local_addr().unwrap();
            let peer_server = tokio::spawn(async move {
                let router = super::super::volume_server::build_public_router(peer);
                axum::serve(listener, router).await.unwrap();
            });

            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            let path = put_test_needle(&state, ID, &data);
            let size = reserved_download_size(&state, ID);
            set_download_limit(&mut state, size, std::time::Duration::from_secs(5));
            {
                let s = Arc::get_mut(&mut state).unwrap();
                s.self_url = "127.0.0.1:8080".to_string();
                s.read_mode = ReadMode::Proxy;
            }
            *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

            let first = start_get(&state, &path).await;
            assert_eq!(first.status(), StatusCode::OK);
            let second = tokio::spawn({
                let state = state.clone();
                async move { send_read(&state, Method::GET, &path, None).await }
            });
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            assert!(!second.is_finished(), "answered while the budget was full");

            if encoded {
                test_volume(&state).sync_to_disk().unwrap();
                let dir = tmp.path().to_str().unwrap();
                write_ec_files(dir, dir, "", VolumeId(1), 10, 4).unwrap();
            }
            {
                let mut store = state.store.write().unwrap();
                if encoded {
                    let shards: Vec<_> = (0..14).collect();
                    store.mount_ec_shards(VolumeId(1), "", &shards).unwrap();
                }
                store
                    .delete_volume(VolumeId(1), false, false, false)
                    .unwrap();
            }
            drop(first);
            let (status, _, body) = second.await.unwrap();
            assert_eq!(status, StatusCode::OK, "encoded: {encoded}");
            assert_eq!(body, data, "encoded: {encoded}");
            assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
            peer_server.abort();
        }
    }

    /// A disk that hangs refuses the read, and the volume leaves meanwhile. The
    /// reply from the shards on another disk is counted all the same.
    #[tokio::test(start_paused = true)]
    async fn download_is_counted_when_its_disk_hangs_and_its_volume_leaves() {
        use crate::storage::erasure_coding::ec_encoder::write_ec_files;
        const ID: u64 = 0x6e7b_0014;
        const SOON: std::time::Duration = std::time::Duration::from_millis(10);
        let data = vec![b'z'; 1000];
        let (tmp, other) = (
            tempfile::TempDir::new().unwrap(),
            tempfile::TempDir::new().unwrap(),
        );
        let (dir, other) = (tmp.path().to_str().unwrap(), other.path().to_str().unwrap());
        let mut state = volume_test_state(&tmp);
        let path = put_test_needle(&state, ID, &data);
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, size, std::time::Duration::from_secs(3600));
        test_volume(&state).sync_to_disk().unwrap();
        write_ec_files(dir, dir, "", VolumeId(1), 10, 4).unwrap();
        for file in std::fs::read_dir(dir).unwrap() {
            let name = file.unwrap().file_name().into_string().unwrap();
            if name.starts_with("1.ec") {
                std::fs::rename(format!("{dir}/{name}"), format!("{other}/{name}")).unwrap();
            }
        }
        let free = crate::config::MinFreeSpace::Percent(1.0);
        state
            .store
            .write()
            .unwrap()
            .add_location(other, other, 1, DiskType::HardDrive, free, Vec::new())
            .unwrap();

        let first = start_get(&state, &path).await;
        assert_eq!(first.status(), StatusCode::OK);
        let second = tokio::spawn({
            let state = state.clone();
            async move { start_get(&state, &path).await }
        });
        tokio::time::sleep(SOON).await;
        let _places = DiskQueue::of(dir).hang_for_test();
        drop(first);
        tokio::time::sleep(SOON).await;
        assert!(!second.is_finished(), "the disk does not hang");
        {
            let mut store = state.store.write().unwrap();
            let shards: Vec<_> = (0..14).collect();
            store.mount_ec_shards(VolumeId(1), "", &shards).unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
        }
        let second = second.await.unwrap();
        assert_eq!(second.status(), StatusCode::OK);
        let in_flight = || state.inflight_download_bytes.load(Ordering::Relaxed);
        assert_eq!(in_flight(), data.len() as i64, "while the reply is sent");
        let body = axum::body::to_bytes(second.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(body, data);
        assert_eq!(in_flight(), 0);
    }

    /// A streamed read counts what it reserved once, and holds it until its
    /// body has been sent.
    #[tokio::test]
    async fn download_reservation_of_a_streamed_read_lasts_until_its_body_ends() {
        const ID: u64 = 0x6e7b_0003;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data: Vec<u8> = (0..(STREAMING_THRESHOLD as usize + 4096))
            .map(|i| (i % 251) as u8)
            .collect();
        let path = put_test_needle(&state, ID, &data);
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, 4 * size, std::time::Duration::from_secs(1));

        let resp = start_get(&state, &path).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            state.inflight_download_bytes.load(Ordering::Relaxed),
            size,
            "a streamed read is counted once, at its reserved size"
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, data);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    /// A buffered reply keeps its read's reservation after handing over its
    /// only frame, until a further poll ends it: hyper drops a body that
    /// reports its end with its last frame before that frame is flushed.
    #[tokio::test]
    async fn download_reservation_of_a_buffered_read_lasts_until_its_body_ends() {
        use http_body::Body as _;
        const ID: u64 = 0x6e7b_0006;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'b'; 1000];
        let path = put_test_needle(&state, ID, &data);
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, 4 * size, std::time::Duration::from_secs(1));

        let resp = start_get(&state, &path).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let mut body = resp.into_body();
        let frame = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a frame")
            .unwrap();
        assert_eq!(frame.into_data().unwrap(), data);
        assert!(
            !body.is_end_stream(),
            "the end is reported with the last frame, before it is flushed"
        );
        assert_eq!(
            state.inflight_download_bytes.load(Ordering::Relaxed),
            size,
            "the reservation is held while the frame may still be queued"
        );
        assert!(
            std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none()
        );
        drop(body);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    /// A gzip-stored needle served decoded is counted at its decoded length,
    /// far above the stored size it reserved, for as long as its reply holds it.
    #[tokio::test]
    async fn download_reservation_grows_to_a_decoded_payload() {
        const ID: u64 = 0x6e7b_0007;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'z'; 256 * 1024];
        let gz = try_gzip_data(&data).unwrap();
        let path = put_test_needle_with(&state, ID, &gz, |n| n.set_is_compressed());
        let size = reserved_download_size(&state, ID);
        assert!(size < data.len() as i64);
        set_download_limit(&mut state, 1 << 30, std::time::Duration::from_secs(1));

        // No Accept-Encoding: gzip, so the reply is the decoded payload.
        let resp = start_get(&state, &path).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            state.inflight_download_bytes.load(Ordering::Relaxed),
            data.len() as i64,
            "a decoded reply is counted at its decoded length"
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, data);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    /// A manifest's reservation is given back before its chunks are read, and
    /// its reply is counted at the assembled object it holds, once.
    #[tokio::test]
    async fn download_reservation_of_a_chunk_manifest_ends_before_its_chunks_are_read() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'c'; 1000];
        let chunk = put_test_needle(&state, 0x6e7b_0008, &data);
        let manifest = format!(
            r#"{{"name":"obj.bin","size":1000,"chunks":[{{"fid":"{}","offset":0,"size":1000}}]}}"#,
            &chunk[1..]
        );
        let path = put_manifest(&state, 0x6e7b_0009, &manifest);
        set_download_limit(&mut state, 1 << 30, std::time::Duration::from_secs(1));

        let resp = start_get(&state, &path).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            state.inflight_download_bytes.load(Ordering::Relaxed),
            data.len() as i64,
            "the assembled object is counted, the manifest no longer"
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, data);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    /// A ranged reply of a chunk manifest, single or multipart, is counted at
    /// the buffer it holds once the manifest's reservation is given back.
    #[tokio::test]
    async fn download_reservation_of_a_chunk_manifest_range_counts_its_reply() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'r'; 1000];
        let chunk = put_test_needle(&state, 0x6e7b_000b, &data);
        let manifest = format!(
            r#"{{"name":"obj.bin","size":1000,"chunks":[{{"fid":"{}","offset":0,"size":1000}}]}}"#,
            &chunk[1..]
        );
        let path = put_manifest(&state, 0x6e7b_000c, &manifest);
        set_download_limit(&mut state, 1 << 30, std::time::Duration::from_secs(1));

        use tower::ServiceExt;
        for range in ["bytes=0-999", "bytes=0-9,500-509"] {
            let resp = super::super::volume_server::build_public_router(state.clone())
                .oneshot(
                    Request::get(path.as_str())
                        .header(header::RANGE, range)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT, "{range}");
            let held = state.inflight_download_bytes.load(Ordering::Relaxed);
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(held, body.len() as i64, "{range} counted at its reply");
            assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
        }
    }

    /// A multipart range reply is counted at the buffer it holds, which its
    /// part headers make larger than the needle.
    #[tokio::test]
    async fn download_reservation_grows_to_a_multipart_range_reply() {
        const ID: u64 = 0x6e7b_000a;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let data = vec![b'm'; 1000];
        let path = put_test_needle(&state, ID, &data);
        set_download_limit(&mut state, 1 << 30, std::time::Duration::from_secs(1));
        let range = format!("bytes={}", vec!["0-0"; 300].join(","));

        use tower::ServiceExt;
        let resp = super::super::volume_server::build_public_router(state.clone())
            .oneshot(
                Request::get(path.as_str())
                    .header(header::RANGE, range)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        let held = state.inflight_download_bytes.load(Ordering::Relaxed);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body.len() > data.len());
        assert_eq!(held, body.len() as i64, "counted at the reply it holds");
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    /// A reservation grows to what the read holds, never shrinks, and gives
    /// back the grown total when dropped.
    #[tokio::test]
    async fn download_reservation_charges_only_what_it_does_not_hold_yet() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        state.inflight_download_bytes.store(10, Ordering::Relaxed);
        let mut reservation = DownloadReservation {
            state: state.clone(),
            bytes: 10,
        };
        reservation.charge_up_to(4);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 10);
        reservation.charge_up_to(25);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 25);
        drop(reservation);
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn download_size_to_reserve_covers_a_get_of_a_local_needle_only() {
        const ID: u64 = 0x6e7b_0004;
        const DELETED: u64 = 0x6e7b_0005;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        put_test_needle(&state, ID, b"reserved");
        let deleted_path = put_test_needle(&state, DELETED, b"deleted");
        assert_eq!(
            send_delete(&state, &deleted_path).await,
            StatusCode::ACCEPTED
        );
        let size = reserved_download_size(&state, ID);

        assert_eq!(
            download_size_to_reserve(&state, VolumeId(1), NeedleId(ID), &Method::GET).await,
            None,
            "no limit set"
        );
        set_download_limit(&mut state, 1 << 20, std::time::Duration::from_secs(1));
        let cases = [
            ("needle in a local volume", Method::GET, 1, ID, Some(size)),
            ("head holds no data", Method::HEAD, 1, ID, None),
            ("missing needle", Method::GET, 1, ID + 100, None),
            ("deleted needle", Method::GET, 1, DELETED, None),
            ("volume not on this server", Method::GET, 7, ID, None),
        ];
        for (name, method, vid, id, want) in cases {
            assert_eq!(
                download_size_to_reserve(&state, VolumeId(vid), NeedleId(id), &method).await,
                want,
                "{name}"
            );
        }
    }

    /// Over budget, a reserved read in local read mode does not go to a
    /// replica: it waits for budget, then is refused without reserving.
    #[tokio::test]
    async fn download_reservation_over_budget_in_local_read_mode_waits_then_refuses() {
        use crate::storage::super_block::ReplicaPlacement;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let path = put_test_needle(&state, 0x6e7b_0101, b"local");
        set_download_limit(&mut state, 10, std::time::Duration::from_millis(50));
        *state.current_master_url.write().await = "127.0.0.1:1".to_string();
        state.inflight_download_bytes.store(1, Ordering::Relaxed);
        state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();

        let uri: axum::http::Uri = path.parse().unwrap();
        let started = std::time::Instant::now();
        let flow = reserve_download(
            &state,
            &uri,
            &HeaderMap::new(),
            &path,
            VolumeId(1),
            &Method::GET,
            10,
        )
        .await;
        match flow {
            ControlFlow::Break(resp) => assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS),
            ControlFlow::Continue(_) => panic!("a read over the budget must not be admitted"),
        }
        assert!(started.elapsed() >= std::time::Duration::from_millis(50));
        assert_eq!(state.inflight_download_bytes.load(Ordering::Relaxed), 1);
    }

    /// With no wait configured, a read over budget is refused at once, as
    /// the unreserved check does.
    #[tokio::test]
    async fn download_reservation_with_no_wait_refuses_at_once() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let path = put_test_needle(&state, 0x6e7b_0102, b"nowait");
        set_download_limit(&mut state, 10, std::time::Duration::ZERO);
        state.inflight_download_bytes.store(1, Ordering::Relaxed);

        let uri: axum::http::Uri = path.parse().unwrap();
        let flow = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            reserve_download(
                &state,
                &uri,
                &HeaderMap::new(),
                &path,
                VolumeId(1),
                &Method::GET,
                10,
            ),
        )
        .await
        .expect("a read with no wait configured waited for budget");
        match flow {
            ControlFlow::Break(resp) => assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS),
            ControlFlow::Continue(_) => panic!("a read over the budget must not be admitted"),
        }
    }

    /// A read without the needle's cookie is answered 404 whether or not the
    /// budget has room for the needle, so it learns neither that the needle
    /// exists nor its size.
    #[tokio::test]
    async fn download_with_a_wrong_cookie_is_not_found_whether_or_not_it_fits() {
        const ID: u64 = 0x6e7b_0103;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        put_test_needle(&state, ID, &[b'c'; 1000]);
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, 3 * size, std::time::Duration::from_secs(5));
        let wrong_cookie = format!("/1,{:x}{:08x}", ID, TEST_COOKIE ^ 1);
        for in_flight in [0, 2 * size + 1] {
            state
                .inflight_download_bytes
                .store(in_flight, Ordering::Relaxed);
            let (status, _, _) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                send_read(&state, Method::GET, &wrong_cookie, None),
            )
            .await
            .expect("a read with a wrong cookie waited for budget");
            assert_eq!(status, StatusCode::NOT_FOUND, "in flight {in_flight}");
            assert_eq!(
                state.inflight_download_bytes.load(Ordering::Relaxed),
                in_flight
            );
        }
    }

    /// Over budget, a GET of a missing or deleted needle is answered 404 as
    /// one without the cookie is, so its status does not tell which needles
    /// exist. A deleted needle read with readDeleted is checked by its cookie.
    #[tokio::test]
    async fn download_over_budget_of_a_missing_needle_is_not_found() {
        const ID: u64 = 0x6e7b_0105;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let deleted = put_test_needle(&state, ID, b"deleted");
        let mut n = Needle {
            id: NeedleId(ID),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        };
        state
            .store
            .write()
            .unwrap()
            .delete_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();
        set_download_limit(&mut state, 1, std::time::Duration::ZERO);
        state.inflight_download_bytes.store(2, Ordering::Relaxed);
        for (path, want) in [
            (
                format!("/1,{:x}{:08x}", ID + 1, TEST_COOKIE),
                StatusCode::NOT_FOUND,
            ),
            (deleted.clone(), StatusCode::NOT_FOUND),
            (
                format!("/1,{:x}{:08x}?readDeleted=true", ID, TEST_COOKIE ^ 1),
                StatusCode::NOT_FOUND,
            ),
            (
                format!("{deleted}?readDeleted=true"),
                StatusCode::TOO_MANY_REQUESTS,
            ),
        ] {
            let (status, _, _) = send_read(&state, Method::GET, &path, None).await;
            assert_eq!(status, want, "{path}");
        }
    }

    /// A read the budget refuses checks its cookie from the needle header
    /// alone and reads none of the rest of the record, which has no room in
    /// the budget. The metadata read it used to do loads a version 1 needle
    /// whole.
    #[tokio::test]
    async fn refused_download_does_not_read_the_payload() {
        use crate::storage::volume::needle_read_hook;
        const ID: u64 = 0x6e7b_0104;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let path = put_test_needle_with(&state, ID, &[b'y'; 4096], |n| n.set_is_compressed());
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, size, std::time::Duration::ZERO);
        state.inflight_download_bytes.store(1, Ordering::Relaxed);
        let read_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let _reg = {
            let read_bytes = read_bytes.clone();
            needle_read_hook::register(NeedleId(ID), move |len| {
                read_bytes.fetch_add(len, Ordering::SeqCst);
            })
        };
        let wrong_cookie = format!("/1,{:x}{:08x}", ID, TEST_COOKIE ^ 1);
        for (path, want) in [
            (wrong_cookie.as_str(), StatusCode::NOT_FOUND),
            (path.as_str(), StatusCode::TOO_MANY_REQUESTS),
        ] {
            let (status, _, _) = send_read(&state, Method::GET, path, None).await;
            assert_eq!(status, want, "{path}");
            assert!(read_bytes.swap(0, Ordering::SeqCst) < 1024, "{path}");
        }
    }

    /// A read whose client leaves keeps its reservation until the blocking
    /// read ends, since the read still holds the record, as in Go.
    #[tokio::test]
    async fn cancelled_read_keeps_its_reservation_until_the_read_ends() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::{Condvar, Mutex};
        const ID: u64 = 0x6e7b_0109;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let path = put_test_needle(&state, ID, b"held");
        let size = reserved_download_size(&state, ID);
        set_download_limit(&mut state, size, std::time::Duration::ZERO);
        // (read started, read released)
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let _reg = {
            let gate = gate.clone();
            needle_read_hook::register(NeedleId(ID), move |_| {
                let (lock, cvar) = &*gate;
                let mut g = lock.lock().unwrap();
                g.0 = true;
                cvar.notify_all();
                let _ = cvar
                    .wait_timeout_while(g, std::time::Duration::from_secs(10), |g| !g.1)
                    .unwrap();
            })
        };
        let in_flight = || state.inflight_download_bytes.load(Ordering::SeqCst);

        let get = {
            let state = state.clone();
            tokio::spawn(async move { start_get(&state, &path).await })
        };
        for _ in 0..500 {
            if gate.0.lock().unwrap().0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(gate.0.lock().unwrap().0, "the read started");
        get.abort();
        assert!(get.await.unwrap_err().is_cancelled());
        assert_eq!(in_flight(), size, "held while the read runs");

        gate.0.lock().unwrap().1 = true;
        gate.1.notify_all();
        for _ in 0..500 {
            if in_flight() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(in_flight(), 0, "given back when the read ends");
    }

    /// Write a needle to volume 1 and return its URL path.
    fn put_test_needle(state: &VolumeServerState, id: u64, data: &[u8]) -> String {
        put_test_needle_with(state, id, data, |_| {})
    }

    fn put_test_needle_with(
        state: &VolumeServerState,
        id: u64,
        data: &[u8],
        prepare: impl FnOnce(&mut Needle),
    ) -> String {
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(TEST_COOKIE),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        prepare(&mut n);
        state
            .store
            .write()
            .unwrap()
            .write_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();
        format!("/1,{:x}{:08x}", id, TEST_COOKIE)
    }

    fn watch_reads(
        ids: &[u64],
    ) -> (
        Vec<crate::storage::volume::needle_read_hook::Registration>,
        std::sync::Arc<[std::sync::atomic::AtomicUsize]>,
    ) {
        use crate::storage::volume::needle_read_hook;
        use std::sync::atomic::AtomicUsize;
        let reads: std::sync::Arc<[AtomicUsize]> = std::sync::Arc::from(
            std::iter::repeat_with(|| AtomicUsize::new(0))
                .take(ids.len())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        let regs = ids
            .iter()
            .enumerate()
            .map(|(i, &id)| {
                let reads = reads.clone();
                needle_read_hook::register(NeedleId(id), move |_| {
                    reads[i].fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                })
            })
            .collect();
        (regs, reads)
    }

    fn taken(reads: &std::sync::Arc<[std::sync::atomic::AtomicUsize]>) -> Vec<usize> {
        use std::sync::atomic::Ordering;
        reads.iter().map(|c| c.swap(0, Ordering::SeqCst)).collect()
    }

    fn put_manifest(state: &VolumeServerState, id: u64, json: &str) -> String {
        put_test_needle_with(state, id, json.as_bytes(), |n| n.set_is_chunk_manifest())
    }

    fn put_gzip_manifest(state: &VolumeServerState, id: u64, json: &str) -> String {
        let gz = try_gzip_data(json.as_bytes()).unwrap();
        put_test_needle_with(state, id, &gz, |n| {
            n.set_is_chunk_manifest();
            n.set_is_compressed();
        })
    }

    /// EC reconstructed-interval counter: one fresh volume per case, the needle (on
    /// shard 0) EC-encoded under a known generation, the `missing` shards
    /// unmounted and the shards in `corrupt` overwritten where the needle lies.
    /// Returns the read's bytes and the marker lines logged at debug.
    async fn read_ec_reconstructed(
        vid: u32,
        missing: &[crate::storage::erasure_coding::ec_shard::ShardId],
        corrupt: &[crate::storage::erasure_coding::ec_shard::ShardId],
    ) -> (Option<Vec<u8>>, Vec<String>) {
        use crate::storage::erasure_coding::ec_encoder::write_ec_files;
        use crate::storage::needle_map::NeedleMapKind;
        use crate::storage::volume::{VifEcShardConfig, VifVolumeInfo, Volume, VolumeSpec};
        use std::io::{Seek, SeekFrom, Write};
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let dir = tmp.path().to_str().unwrap();
        let v = Volume::new(
            dir,
            dir,
            VolumeId(vid),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let mut n = Needle {
            id: NeedleId(7),
            cookie: Cookie(TEST_COOKIE),
            data: b"ec degraded read".to_vec(),
            data_size: 16,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();
        v.close();
        let block_size = write_ec_files(dir, dir, "", VolumeId(vid), 10, 4).unwrap();
        let vif = format!("{dir}/{vid}.vif");
        let mut info: VifVolumeInfo =
            serde_json::from_str(&std::fs::read_to_string(&vif).unwrap()).unwrap();
        info.ec_shard_config = Some(VifEcShardConfig {
            data_shards: 10,
            parity_shards: 4,
            encode_ts_ns: EC_GENERATION,
            block_size,
        });
        crate::storage::store::save_vif_volume_info(&vif, &info).unwrap();
        for shard in corrupt {
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(format!("{dir}/{vid}.ec{shard:02}"))
                .unwrap();
            f.seek(SeekFrom::Start(0)).unwrap();
            f.write_all(&[0xA5; 256]).unwrap();
        }
        let mounted: Vec<_> = (0..14).filter(|s| !missing.contains(s)).collect();
        state
            .store
            .write()
            .unwrap()
            .mount_ec_shards(VolumeId(vid), "", &mounted)
            .unwrap();

        let out = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(out.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        // Another test may have reached the marker's callsite first, with no
        // subscriber, and cached it as never enabled.
        tracing::callsite::rebuild_interest_cache();
        let read = crate::server::store_ec::read_ec_shard_needle_or_miss(
            &state,
            VolumeId(vid),
            NeedleId(7),
        )
        .await;
        drop(guard);
        let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        let lines = text
            .lines()
            .filter(|l| l.contains("ec reconstructed interval:"))
            .map(|l| l.trim_end().to_string())
            .collect();
        (read.ok().and_then(Result::ok).map(|n| n.data), lines)
    }

    const EC_GENERATION: i64 = 1_700_000_000_123_456_789;

    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// What the counter and line mean, case by case. A direct read logs nothing;
    /// a read that rebuilds shard 0 logs and counts one success; one with 5
    /// shards left fails and logs one failure; a corrupt interval read directly
    /// goes to the repair path and isn't marked. `success` is not needle
    /// validation: rebuilt from corrupt parity, the interval logs success while
    /// the read fails.
    #[tokio::test]
    async fn test_ec_reconstructed_interval() {
        use crate::metrics::EC_RECONSTRUCTED_INTERVAL_COUNTER as C;
        let prefix = |vid: u32| {
            format!(
                "ec reconstructed interval: volume={vid} generation={EC_GENERATION} needle=7 shard=0 "
            )
        };
        let data = Some(b"ec degraded read".to_vec());

        assert_eq!(
            read_ec_reconstructed(61, &[], &[]).await,
            (data.clone(), vec![])
        );

        let success = C.with_label_values(&["success"]).get();
        let (read, lines) = read_ec_reconstructed(62, &[0], &[]).await;
        assert_eq!(read, data);
        assert!(
            matches!(&lines[..], [l] if l.ends_with(&(prefix(62) + "result=success error=<nil>"))),
            "{lines:?}"
        );
        assert!(C.with_label_values(&["success"]).get() > success);

        let failure = C.with_label_values(&["failure"]).get();
        let (read, lines) = read_ec_reconstructed(63, &[0, 6, 7, 8, 9, 10, 11, 12, 13], &[]).await;
        assert_eq!(read, None);
        assert!(
            matches!(&lines[..], [l] if l.contains(&(prefix(63) + "result=failure error=")) && !l.ends_with("error=")),
            "{lines:?}"
        );
        assert!(C.with_label_values(&["failure"]).get() > failure);

        let (read, lines) = read_ec_reconstructed(64, &[], &[0, 10, 11, 12, 13]).await;
        assert_eq!(
            (read, lines),
            (None, vec![]),
            "an unrepairable corrupt read was marked"
        );

        let success = C.with_label_values(&["success"]).get();
        let (read, lines) = read_ec_reconstructed(65, &[0], &[10, 11, 12, 13]).await;
        assert_eq!(read, None, "a read rebuilt from corrupt parity was served");
        assert!(
            matches!(&lines[..], [l] if l.ends_with(&(prefix(65) + "result=success error=<nil>"))),
            "{lines:?}"
        );
        assert!(C.with_label_values(&["success"]).get() > success);
    }

    /// Write `data` as a chunk manifest on a fresh EC volume 2. Chunks stay on volume 1.
    fn put_ec_manifest(
        state: &VolumeServerState,
        tmp: &tempfile::TempDir,
        id: u64,
        data: &[u8],
        compressed: bool,
    ) -> String {
        use crate::storage::erasure_coding::ec_encoder::write_ec_files;
        use crate::storage::erasure_coding::ec_shard::ShardId;
        use crate::storage::needle_map::NeedleMapKind;
        use crate::storage::volume::{Volume, VolumeSpec};

        let dir = tmp.path().to_str().unwrap();
        let v = Volume::new(
            dir,
            dir,
            VolumeId(2),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(TEST_COOKIE),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        n.set_is_chunk_manifest();
        if compressed {
            n.set_is_compressed();
        }
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();
        v.close();
        write_ec_files(dir, dir, "", VolumeId(2), 10, 4).unwrap();
        let shard_ids: Vec<ShardId> = (0..14).collect();
        state
            .store
            .write()
            .unwrap()
            .mount_ec_shards(VolumeId(2), "", &shard_ids)
            .unwrap();
        format!("/2,{:x}{:08x}", id, TEST_COOKIE)
    }

    fn slash_name(stored: &str, name: &str) -> String {
        let fid = stored.trim_start_matches('/');
        let (vid, needle) = fid.split_once(',').unwrap();
        format!("/{vid}/{needle}/{name}")
    }

    async fn send_read(
        state: &Arc<VolumeServerState>,
        method: Method,
        path: &str,
        range: Option<&[u8]>,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        use tower::ServiceExt;
        let mut req = Request::builder().method(method).uri(path);
        if let Some(range) = range {
            req = req.header(
                header::RANGE,
                header::HeaderValue::from_bytes(range).unwrap(),
            );
        }
        let resp = super::super::volume_server::build_public_router(state.clone())
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, headers, body)
    }

    /// The public router does not accept DELETE requests, so this calls the
    /// handler directly, the same way the admin router does.
    async fn send_delete(state: &Arc<VolumeServerState>, path: &str) -> StatusCode {
        let request = Request::builder()
            .method(Method::DELETE)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        delete_handler(State(state.clone()), request).await.status()
    }

    /// Uploads and deletes that wait for a disk do not take the last thread of the
    /// runtime, which the requests for the other disks need. The status page does
    /// not wait with them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_uploads_and_deletes_leave_the_runtime_a_thread() {
        use crate::storage::volume::{VolumeSpec, needle_read_hook, needle_write_hook};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        const FIRST_ID: u64 = 0x6e7a_2000;
        const REQUESTS: u32 = 4;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        for vid in 2..=REQUESTS {
            let mut store = state.store.write().unwrap();
            store
                .add_volume(VolumeId(vid), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
        }
        let status = || status_handler(Query(ReadQueryParams::default()), State(state.clone()));
        assert_eq!(status().await.status(), StatusCode::OK);

        for delete in [false, true] {
            let disk = Arc::new(std::sync::RwLock::new(()));
            let waiting = Arc::new(AtomicUsize::new(0));
            let (mut read_hooks, mut write_hooks) = (Vec::new(), Vec::new());
            let mut requests = Vec::new();
            let disk_hangs = disk.write().unwrap();
            for vid in 1..=REQUESTS {
                let id = FIRST_ID + vid as u64;
                let (disk, waiting) = (disk.clone(), waiting.clone());
                let wait = move |_| {
                    waiting.fetch_add(1, Ordering::SeqCst);
                    drop(disk.read());
                };
                let state = state.clone();
                if delete {
                    read_hooks.push(needle_read_hook::register(NeedleId(id), wait));
                    let path = format!("/{vid},{id:x}{:08x}", 0);
                    requests.push(tokio::spawn(async move {
                        assert_eq!(send_delete(&state, &path).await, StatusCode::ACCEPTED);
                    }));
                } else {
                    write_hooks.push(needle_write_hook::register(NeedleId(id), wait));
                    let mut n = Needle {
                        id: NeedleId(id),
                        data: b"data".to_vec(),
                        ..Needle::default()
                    };
                    n.checksum = CRC::new(&n.data);
                    requests.push(tokio::spawn(async move {
                        let vid = VolumeId(vid);
                        let written = write_tracked_needle_to(vid, &state, n, false, 0).await;
                        written.unwrap().unwrap();
                    }));
                }
            }

            // not on the runtime, whose threads can all be taken here
            for _ in 0..500 {
                if waiting.load(Ordering::SeqCst) == REQUESTS as usize {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let at_the_disk = waiting.load(Ordering::SeqCst);
            let (tx, rx) = std::sync::mpsc::channel();
            let polled = state.clone();
            tokio::spawn(async move {
                let page = status_handler(Query(ReadQueryParams::default()), State(polled)).await;
                tx.send(page.status())
            });
            let other_request = rx.recv_timeout(Duration::from_secs(5));
            drop(disk_hangs);
            assert_eq!(at_the_disk, REQUESTS as usize, "delete: {delete}");
            assert_eq!(other_request, Ok(StatusCode::OK), "delete: {delete}");
            for request in requests {
                request.await.unwrap();
            }
        }
    }

    #[test]
    fn test_not_modified_checks_if_none_match_first() {
        let n = Needle {
            last_modified: 1700000000,
            ..Needle::default()
        };
        let (etag, last_modified_str) = etag_and_last_modified(&n);
        let bare = n.etag();
        let before = "Tue, 14 Nov 2023 22:12:20 GMT".to_string();
        let after = "Tue, 14 Nov 2023 22:14:20 GMT".to_string();

        let cases: Vec<(Vec<(axum::http::HeaderName, String)>, bool)> = vec![
            (vec![(header::IF_NONE_MATCH, format!("\"{bare}\""))], true),
            (vec![(header::IF_NONE_MATCH, format!("W/\"{bare}\""))], true),
            (
                vec![(header::IF_NONE_MATCH, format!("\"x\", \"{bare}\""))],
                true,
            ),
            (vec![(header::IF_NONE_MATCH, "*".into())], true),
            (vec![(header::IF_NONE_MATCH, "\"x\"".into())], false),
            (
                vec![
                    (header::IF_NONE_MATCH, "\"x\"".into()),
                    (header::IF_NONE_MATCH, format!("\"{bare}\"")),
                ],
                true,
            ),
            (
                vec![(header::IF_NONE_MATCH, format!("\"{bare},old\""))],
                false,
            ),
            (
                vec![(header::IF_NONE_MATCH, format!("\"x\",,\"{bare}\""))],
                true,
            ),
            (
                vec![
                    (header::IF_NONE_MATCH, "\"x\"".into()),
                    (header::IF_MODIFIED_SINCE, after.clone()),
                ],
                false,
            ),
            (
                vec![
                    (header::IF_NONE_MATCH, "".into()),
                    (header::IF_MODIFIED_SINCE, after.clone()),
                ],
                false,
            ),
            (vec![(header::IF_MODIFIED_SINCE, after)], true),
            (vec![(header::IF_MODIFIED_SINCE, before)], false),
        ];
        for (pairs, want) in cases {
            let mut headers = HeaderMap::new();
            for (name, value) in &pairs {
                headers.append(name, value.parse().unwrap());
            }
            assert_eq!(
                not_modified_response(&n, &headers, &etag, &last_modified_str).is_some(),
                want,
                "{pairs:?}"
            );
        }

        let mut headers = HeaderMap::new();
        headers.insert(
            header::IF_NONE_MATCH,
            format!("\"{bare}\"").parse().unwrap(),
        );
        let resp = not_modified_response(&n, &headers, &etag, &last_modified_str).unwrap();
        assert!(resp.headers().contains_key(header::ETAG));
        assert!(resp.headers().contains_key(header::LAST_MODIFIED));
    }

    #[test]
    fn test_if_range_matches() {
        let etag = "\"v2\"".to_string();
        let last_modified_str = Some("Sat, 24 Oct 2026 22:01:04 GMT".to_string());
        let cases: Vec<(Option<&str>, bool)> = vec![
            (None, true),
            (Some("\"v2\""), true),
            (Some("Sat, 24 Oct 2026 22:01:04 GMT"), true),
            (Some("Saturday, 24-Oct-26 22:01:04 GMT"), true),
            (Some("Sat Oct 24 22:01:04 2026"), true),
            (Some("\"v1\""), false),
            (Some("W/\"v2\""), false),
            (Some("Sat, 24 Oct 2026 22:01:03 GMT"), false),
            (Some("not a date"), false),
        ];
        for (if_range, want) in cases {
            let mut headers = HeaderMap::new();
            if let Some(v) = if_range {
                headers.insert(header::IF_RANGE, v.parse().unwrap());
            }
            assert_eq!(
                if_range_matches(&headers, &etag, &last_modified_str),
                want,
                "{if_range:?}"
            );
        }

        // A present value that is not valid UTF-8 fails the condition.
        let mut headers = HeaderMap::new();
        headers.insert(
            header::IF_RANGE,
            header::HeaderValue::from_bytes(b"\"\xff\xfev2\"").unwrap(),
        );
        assert!(!if_range_matches(&headers, &etag, &last_modified_str));

        // No Last-Modified on the representation: a date validator fails,
        // an entity-tag still applies.
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_RANGE, "\"v2\"".parse().unwrap());
        assert!(if_range_matches(&headers, &etag, &None));
        headers.insert(
            header::IF_RANGE,
            "Sat, 24 Oct 2026 22:01:04 GMT".parse().unwrap(),
        );
        assert!(!if_range_matches(&headers, &etag, &None));
    }

    /// A GET whose needle read is parked must not hold the store lock: a
    /// writer, here a real append to the same volume, must get through.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_get_needle_read_runs_off_the_store_lock() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::Mutex;
        use std::sync::mpsc;
        use std::time::Duration;

        const ID: u64 = 0x6e7a_0001;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data = b"parked needle".to_vec();
        let path = put_test_needle(&state, ID, &data);

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let _hook = needle_read_hook::register(NeedleId(ID), move |_| {
            let _ = entered_tx.send(());
            // Returns once released, or at once when the sender is gone.
            let _ = release_rx.lock().unwrap().recv();
        });

        let get = tokio::spawn({
            let state = state.clone();
            async move { send_read(&state, Method::GET, &path, None).await }
        });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(10)))
            .await
            .unwrap()
            .expect("the GET never reached its needle read");

        let try_write_ok = state.store.try_write().is_ok();
        let (wrote_tx, wrote_rx) = mpsc::channel();
        std::thread::spawn({
            let state = state.clone();
            move || {
                put_test_needle(&state, ID + 1, b"written meanwhile");
                let _ = wrote_tx.send(());
            }
        });
        let write_done = tokio::task::spawn_blocking(move || {
            wrote_rx.recv_timeout(Duration::from_secs(5)).is_ok()
        })
        .await
        .unwrap();
        drop(release_tx);

        assert!(
            try_write_ok,
            "a parked GET read must not hold the store lock"
        );
        assert!(write_done, "an append must not wait for a parked GET read");
        let (status, _, body) = get.await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, data);
    }

    /// A small needle is read from disk once, not once for its meta and
    /// again in full; a large one never reads its payload before streaming.
    #[tokio::test]
    async fn test_get_reads_small_needle_once_and_large_needle_meta_only() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::Mutex;

        const SMALL: u64 = 0x6e7a_0101;
        const LARGE: u64 = 0x6e7a_0102;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let small = b"small needle".to_vec();
        let large: Vec<u8> = (0..(STREAMING_THRESHOLD as usize + 4096))
            .map(|i| (i % 251) as u8)
            .collect();
        let small_path = put_test_needle(&state, SMALL, &small);
        let large_path = put_test_needle(&state, LARGE, &large);

        let small_reads = Arc::new(Mutex::new(Vec::new()));
        let large_reads = Arc::new(Mutex::new(Vec::new()));
        let _small_hook = needle_read_hook::register(NeedleId(SMALL), {
            let reads = small_reads.clone();
            move |len| reads.lock().unwrap().push(len)
        });
        let _large_hook = needle_read_hook::register(NeedleId(LARGE), {
            let reads = large_reads.clone();
            move |len| reads.lock().unwrap().push(len)
        });

        let (status, _, body) = send_read(&state, Method::GET, &small_path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, small);
        let reads = small_reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 1, "reads of the small needle: {reads:?}");

        let (status, _, body) = send_read(&state, Method::GET, &large_path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, large);
        let reads = large_reads.lock().unwrap().clone();
        assert!(
            !reads.is_empty() && reads.iter().all(|&len| len < 64 * 1024),
            "the large needle's payload must not be read before streaming: {reads:?}"
        );
    }

    /// A needle whose data size is damaged to 0 is not served as an empty one, whole or
    /// as a range.
    #[tokio::test]
    async fn test_get_needle_with_damaged_data_size() {
        const ID: u64 = 0x6e7a_0201;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let path = put_test_needle(&state, ID, &[0; 1024]);
        let dat = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|ext| ext == "dat"))
            .unwrap();
        let mut bytes = std::fs::read(&dat).unwrap();
        let at = bytes.windows(8).position(|w| w == ID.to_be_bytes()).unwrap() + 8 + 4;
        assert_eq!(bytes[at..at + 4], 1024u32.to_be_bytes());
        bytes[at..at + 4].fill(0);
        std::fs::write(&dat, &bytes).unwrap();
        for range in [None, Some(b"bytes=0-99".as_slice())] {
            let (status, _, _) = send_read(&state, Method::GET, &path, range).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{range:?}");
        }
    }

    /// A delete needs the needle's cookie and its chunk-manifest flag. Both
    /// are stored in the header and trailer, so the delete must not read the
    /// payload.
    #[tokio::test]
    async fn test_delete_reads_needle_meta_only() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::Mutex;

        const ID: u64 = 0x6e7a_0a01;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data: Vec<u8> = (0..512 * 1024).map(|i| (i % 251) as u8).collect();
        let path = put_test_needle(&state, ID, &data);

        let reads = Arc::new(Mutex::new(Vec::new()));
        let _hook = needle_read_hook::register(NeedleId(ID), {
            let reads = reads.clone();
            move |len| reads.lock().unwrap().push(len)
        });

        let wrong_cookie = format!("/1,{:x}{:08x}", ID, TEST_COOKIE + 1);
        assert_eq!(
            send_delete(&state, &wrong_cookie).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(send_delete(&state, &path).await, StatusCode::ACCEPTED);

        let reads = reads.lock().unwrap().clone();
        assert!(
            !reads.is_empty() && reads.iter().all(|&len| len < 4096),
            "a delete must not read the needle's payload ({} bytes): {reads:?}",
            data.len()
        );
        let (status, _, _) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// An empty file's cookie is checked like any other file's.
    #[tokio::test]
    async fn test_delete_of_an_empty_file_needs_its_cookie() {
        const ID: u64 = 0x6e7a_0a02;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let path = put_test_needle(&state, ID, b"");

        let wrong_cookie = format!("/1,{:x}{:08x}", ID, TEST_COOKIE + 1);
        assert_eq!(
            send_delete(&state, &wrong_cookie).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(send_delete(&state, &path).await, StatusCode::ACCEPTED);
    }

    /// A range streams a small needle from the data file, unless it has no
    /// URL extension and asks for a resize or crop the stored name may call
    /// for: then the needle is read whole, like Go.
    #[test]
    fn test_range_reads_meta_first_unless_it_may_need_a_transform() {
        let small = Size(4096);
        let width = ReadQueryParams {
            width: Some(100),
            ..Default::default()
        };
        let crop = ReadQueryParams {
            crop_x2: Some(10),
            crop_y2: Some(10),
            ..Default::default()
        };
        for (path, query, want) in [
            ("/1,abc", ReadQueryParams::default(), true),
            ("/1,abc", width, false),
            ("/1,abc", crop, false),
            (
                "/1,abc.bin",
                ReadQueryParams {
                    width: Some(100),
                    ..Default::default()
                },
                true,
            ),
        ] {
            let (_, request) = parse_read_request(path, true, &query, &Method::GET);
            assert_eq!(request.try_meta_first(small), want, "{path}");
            let (_, request) = parse_read_request(path, false, &query, &Method::GET);
            assert!(!request.try_meta_first(small), "{path} without a range");
        }
    }

    /// HEAD and ranged reads keep answering from the needle meta and the
    /// data file, and a missing or wrong-cookie needle is still a 404.
    #[tokio::test]
    async fn test_get_head_range_and_not_found_after_single_read() {
        const ID: u64 = 0x6e7a_0201;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let path = put_test_needle(&state, ID, &data);

        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], data.len().to_string());
        assert!(headers.contains_key(header::ETAG));

        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=10-19")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, &data[10..20]);
        assert_eq!(
            headers["Content-Range"],
            format!("bytes 10-19/{}", data.len())
        );

        let wrong_cookie = format!("/1,{:x}{:08x}", ID, TEST_COOKIE ^ 1);
        let (status, _, _) = send_read(&state, Method::GET, &wrong_cookie, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let missing = format!("/1,{:x}{:08x}", ID + 1, TEST_COOKIE);
        let (status, _, _) = send_read(&state, Method::GET, &missing, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// Tests run in parallel, so a counter can only be checked to have moved.
    #[tokio::test]
    async fn test_failed_requests_are_counted() {
        use tower::ServiceExt;
        const ID: u64 = 0x6e7a_0501;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        put_test_needle(&state, ID, b"data");
        let failed = &*metrics::FILE_READ_FAILURES;
        let invalid = &*metrics::FILE_READ_INVALID_NEEDLES;
        let writes = &*metrics::FILE_WRITE_FAILURES;
        for (method, vid, id, cookie, status, counters) in [
            ("GET", 1, ID, TEST_COOKIE ^ 1, 404, vec![failed]),
            // a needle and a volume that are not here
            ("GET", 1, ID + 1, TEST_COOKIE, 404, vec![failed, invalid]),
            ("GET", 9, ID, TEST_COOKIE, 404, vec![failed, invalid]),
            // the body does not have this digest
            ("POST", 1, ID + 2, TEST_COOKIE, 400, vec![writes]),
        ] {
            let before: Vec<u64> = counters.iter().map(|counter| counter.get()).collect();
            let request = Request::builder()
                .method(method)
                .uri(format!("/{vid},{id:x}{cookie:08x}"))
                .header("Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA==")
                .body(Body::from("body"))
                .unwrap();
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), status, "{method} {vid},{id:x}");
            for (counter, before) in counters.iter().zip(before) {
                assert!(counter.get() > before, "{method} {vid},{id:x}: {counter:?}");
            }
        }
    }

    #[tokio::test]
    async fn test_empty_file_is_served_like_any_other() {
        use tower::ServiceExt;
        const ID: u64 = 0x6e7a_0301;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let path = put_test_needle(&state, ID, b"");

        for method in [Method::GET, Method::HEAD] {
            let (status, headers, body) = send_read(&state, method.clone(), &path, None).await;
            assert_eq!(status, StatusCode::OK, "{method}");
            assert!(body.is_empty());
            assert_eq!(headers[header::CONTENT_LENGTH], "0");
            assert_eq!(headers[header::ETAG], "\"00000000\"");

            let named = format!("{}/a.txt", path.replace(',', "/"));
            let (status, headers, _) = send_read(&state, method.clone(), &named, None).await;
            assert_eq!(status, StatusCode::OK, "{method}");
            assert_eq!(headers[header::CONTENT_TYPE], "text/plain");

            let request = Request::builder()
                .method(method.clone())
                .uri(&path)
                .header(header::IF_NONE_MATCH, "\"00000000\"")
                .body(Body::empty())
                .unwrap();
            let response = super::super::volume_server::build_public_router(state.clone())
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_MODIFIED, "{method}");

            let wrong_cookie = format!("/1,{:x}{:08x}", ID, TEST_COOKIE ^ 1);
            let (status, _, _) = send_read(&state, method, &wrong_cookie, None).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
        }

        let (status, headers, _) = send_read(&state, Method::GET, &path, Some(b"bytes=0-0")).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(headers[header::CONTENT_RANGE], "bytes */0");

        state
            .store
            .write()
            .unwrap()
            .delete_volume_needle(
                VolumeId(1),
                &mut Needle {
                    id: NeedleId(ID),
                    cookie: Cookie(TEST_COOKIE),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        let (status, _, _) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// A ranged read served from the data file reports its outcome to the
    /// io-error streak, like readNeedleDataInto: a finished range clears the
    /// count a failed meta read left.
    #[test]
    fn test_range_from_source_reports_to_io_error_streak() {
        use std::io::Write;

        let tmp = tempfile::TempDir::new().unwrap();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(tmp.path().join("1.dat"))
            .unwrap();
        let data: Vec<u8> = (0..256u32).map(|i| i as u8).collect();
        (&file).write_all(&data).unwrap();

        let io_errors = Arc::new(crate::storage::io_error::IoErrorTracker::default());
        let eio = crate::storage::volume::media_error_for_test();
        io_errors.check_read_write_error(Some(&eio));
        io_errors.check_read_write_error(Some(&eio));
        assert_eq!(io_errors.get_io_error_state().1, 2);

        let info = crate::storage::volume::NeedleStreamInfo {
            source: crate::storage::volume::NeedleStreamSource::Local(file),
            data_file_offset: 0,
            data_size: data.len() as u32,
            data_file_access_control: Arc::default(),
            io_unavailable: Arc::default(),
            io_errors: io_errors.clone(),
            needle_id: NeedleId(1),
            checksum: CRC::new(&data).0,
            append_at_ns: 0,
            disk: None,
            load_generation: u64::MAX,
        };
        // The checksum pass leaves the streak to the range read.
        info.verify_checksum(64).unwrap();
        assert_eq!(io_errors.get_io_error_state().1, 2);
        let resp =
            handle_range_request_from_source("bytes=10-19", info, HeaderMap::new(), None, 64);
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(io_errors.get_io_error_state().1, 0);
    }

    /// A range carries no checksum of its own, so the first ranged read of a
    /// needle checks the whole needle's CRC and sends none of the range on a
    /// mismatch; the reader can then fall back to another replica. A verified
    /// needle is checked again once the volume reloads.
    #[tokio::test]
    async fn test_range_read_checks_the_needle_checksum() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload =
            |seed: u32| -> Vec<u8> { (0..3000u32).map(|i| ((i * 7 + seed) % 251) as u8).collect() };
        let damage = |data: &[u8]| {
            let dat = tmp.path().join("1.dat");
            let mut bytes = std::fs::read(&dat).unwrap();
            let at = bytes.windows(data.len()).position(|w| w == data).unwrap();
            bytes[at + 10] ^= 0xff;
            std::fs::write(&dat, bytes).unwrap();
        };

        let intact = payload(1);
        let path = put_test_needle(&state, 0x6e7a_0c01, &intact);
        let (status, _, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=1000-1499")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, &intact[1000..1500]);

        // Damage a byte outside the range: the range itself is intact, but
        // the needle is not, so this replica must not serve it.
        let damaged = payload(2);
        let path = put_test_needle(&state, 0x6e7a_0c02, &damaged);
        damage(&damaged);
        for range in [&b"bytes=1000-1499"[..], b"bytes=0-", b"bytes=0-1,1000-1001"] {
            let (status, _, body) = send_read(&state, Method::GET, &path, Some(range)).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{range:?}");
            assert!(
                !body.windows(2).any(|w| w == &damaged[1000..1002]),
                "{range:?}"
            );
        }

        // Concurrent first ranges of a needle all see the outcome of the check.
        for (seed, damage_it) in [(3, false), (4, true)] {
            let data = payload(seed);
            let path = put_test_needle(&state, 0x6e7a_0c00 + seed as u64, &data);
            if damage_it {
                damage(&data);
            }
            let reads = (0..8).map(|_| send_read(&state, Method::GET, &path, Some(b"bytes=10-19")));
            for (status, _, _) in futures::future::join_all(reads).await {
                assert_eq!(status == StatusCode::PARTIAL_CONTENT, !damage_it, "{seed}");
            }
        }

        // A verified needle is checked again after a reload, as a compaction
        // commit does; until then later ranges skip the check.
        let data = payload(5);
        let path = put_test_needle(&state, 0x6e7a_0c05, &data);
        let (status, _, _) = send_read(&state, Method::GET, &path, Some(b"bytes=10-19")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        let (_, v) = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap();
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        damage(&data);
        let (status, _, _) = send_read(&state, Method::GET, &path, Some(b"bytes=10-19")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

        // Damage that appears after a needle passed its check is caught by
        // the block it falls in, while ranges over intact blocks still read.
        let block = 64 * 1024;
        let data: Vec<u8> = (0..5 * block - 100)
            .map(|i| (i * 7 + i / 251) as u8)
            .collect();
        let path = put_test_needle(&state, 0x6e7a_0c06, &data);
        let range = |from: usize, to: usize| format!("bytes={}-{}", from, to - 1).into_bytes();
        let damaged_ranges = [
            (3 * block + 10, 3 * block + 110),
            (block - 50, 4 * block - 50),
        ];
        for (from, to) in damaged_ranges {
            let (status, _, body) =
                send_read(&state, Method::GET, &path, Some(&range(from, to))).await;
            assert_eq!(status, StatusCode::PARTIAL_CONTENT);
            assert_eq!(body, &data[from..to]);
        }
        let dat = tmp.path().join("1.dat");
        let mut bytes = std::fs::read(&dat).unwrap();
        let at = bytes.windows(64).position(|w| w == &data[..64]).unwrap();
        bytes[at + 3 * block + 500] ^= 0xff;
        std::fs::write(&dat, bytes).unwrap();
        for (from, to) in damaged_ranges {
            let (status, _, _) =
                send_read(&state, Method::GET, &path, Some(&range(from, to))).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{from}-{to}");
        }
        for (from, to) in [
            (10, 110),
            (2 * block + 1, 3 * block),
            (4 * block + 5, data.len()),
        ] {
            let (status, _, body) =
                send_read(&state, Method::GET, &path, Some(&range(from, to))).await;
            assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{from}-{to}");
            assert_eq!(body, &data[from..to]);
        }
    }

    #[test]
    fn test_range_check_block_size() {
        use crate::storage::volume::range_check_block_size;
        let block = 64 * 1024;
        let mib = 1024 * 1024;
        for (size, want) in [
            (0, block),
            (64 * block, block),
            (64 * block + 1, 2 * block),
            (64 * mib, mib),
            (1 << 34, mib),
        ] {
            assert_eq!(range_check_block_size(size), want, "{size}");
        }
    }

    /// Range is read as Go reads it: a byte its parseRange cannot parse is a
    /// 416, Unicode whitespace around a range is trimmed, an empty value is no
    /// range, nor are ranges with more bytes than the content, and HEAD ignores it.
    #[tokio::test]
    async fn test_get_range_header_is_read_as_go_reads_it() {
        const PLAIN: u64 = 0x6e7a_0501;
        const GZIPPED: u64 = 0x6e7a_0502;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data = b"range over a needle".to_vec();
        let plain_path = put_test_needle(&state, PLAIN, &data);
        let gz = try_gzip_data(&data).unwrap();
        let gz_path = put_test_needle_with(&state, GZIPPED, &gz, |n| n.set_is_compressed());

        for path in [&plain_path, &gz_path] {
            let (status, _, body) =
                send_read(&state, Method::GET, path, Some(b"bytes=0-1\xff")).await;
            assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "{path}");
            assert_eq!(body, b"invalid range", "{path}");

            let (status, _, _) =
                send_read(&state, Method::HEAD, path, Some(b"bytes=0-1\xff")).await;
            assert_eq!(status, StatusCode::OK, "{path}");

            for range in ["bytes=0-1\u{a0}", "bytes=\u{85}0-1"] {
                let (status, headers, body) =
                    send_read(&state, Method::GET, path, Some(range.as_bytes())).await;
                assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{path} {range:?}");
                assert_eq!(body, &data[..2], "{path} {range:?}");
                assert_eq!(
                    headers["Content-Range"],
                    format!("bytes 0-1/{}", data.len())
                );
            }

            for range in ["", "bytes=", "bytes=0-,0-", "bytes=0-9,-10"] {
                let (status, headers, body) =
                    send_read(&state, Method::GET, path, Some(range.as_bytes())).await;
                assert_eq!(status, StatusCode::OK, "{path} {range:?}");
                assert_eq!(body, data, "{path} {range:?}");
                assert_eq!(headers[header::CONTENT_LENGTH], data.len().to_string());
            }
        }
    }

    /// A needle of concatenated gzip members decodes to all of them, as Go's
    /// gzip reader does, so a range spans the whole decoded content.
    #[tokio::test]
    async fn test_get_range_over_multi_member_gzip_needle() {
        const ID: u64 = 0x6e7a_0503;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let mut gz = try_gzip_data(b"hello").unwrap();
        gz.extend(try_gzip_data(b"world").unwrap());
        let path = put_test_needle_with(&state, ID, &gz, |n| n.set_is_compressed());

        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=3-7")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"lowor");
        assert_eq!(headers["Content-Range"], "bytes 3-7/10");

        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"helloworld");
    }

    /// An EC needle is served from memory: its GET parses Range like any
    /// other, and its HEAD ignores it as Go's writeResponseContent does.
    #[tokio::test]
    async fn test_ec_needle_range_and_head() {
        use crate::storage::erasure_coding::ec_encoder::write_ec_files;
        use crate::storage::erasure_coding::ec_shard::ShardId;
        use crate::storage::needle_map::NeedleMapKind;
        use crate::storage::volume::{Volume, VolumeSpec};

        const ID: u64 = 0x6e7a_0601;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let dir = tmp.path().to_str().unwrap();
        let data: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let v = Volume::new(
            dir,
            dir,
            VolumeId(2),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let mut n = Needle {
            id: NeedleId(ID),
            cookie: Cookie(TEST_COOKIE),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();
        v.close();
        write_ec_files(dir, dir, "", VolumeId(2), 10, 4).unwrap();
        let shard_ids: Vec<ShardId> = (0..14).collect();
        state
            .store
            .write()
            .unwrap()
            .mount_ec_shards(VolumeId(2), "", &shard_ids)
            .unwrap();
        let path = format!("/2,{:x}{:08x}", ID, TEST_COOKIE);

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-1\xff")).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(body, b"invalid range");

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=10-19")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, &data[10..20]);

        for range in [&b"bytes=10-19"[..], b"bytes=0-1\xff"] {
            let (status, headers, _) = send_read(&state, Method::HEAD, &path, Some(range)).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(headers[header::CONTENT_LENGTH], data.len().to_string());
        }
    }

    /// A chunk manifest applies Range to the assembled object. HEAD reports the
    /// sum of chunk sizes, including when a Range header is present.
    #[tokio::test]
    async fn test_chunk_manifest_range() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data = b"0123456789abcdef";
        let a = put_test_needle(&state, 0x6e7a_0701, &data[..8]);
        let b = put_test_needle(&state, 0x6e7a_0702, &data[8..]);
        let manifest = format!(
            r#"{{"name":"obj.txt","size":16,"chunks":[{{"fid":"{}","offset":0,"size":8}},{{"fid":"{}","offset":8,"size":8}}]}}"#,
            &a[1..],
            &b[1..]
        );
        let path = put_test_needle_with(&state, 0x6e7a_0703, manifest.as_bytes(), |n| {
            n.set_is_chunk_manifest()
        });

        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, data);

        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=5-12")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, &data[5..13]);
        assert_eq!(headers["Content-Range"], "bytes 5-12/16");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert!(headers.contains_key(header::ETAG));

        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=0-1,14-15")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert!(
            headers[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("multipart/byteranges")
        );
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("Content-Range: bytes 0-1/16\r\n\r\n01"));
        assert!(body.contains("Content-Range: bytes 14-15/16\r\n\r\nef"));

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-8,-8")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, data);

        let (status, headers, _) = send_read(&state, Method::GET, &path, Some(b"bytes=16-")).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(headers["Content-Range"], "bytes */16");

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-1\xff")).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(body, b"invalid range");

        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], "16");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
        let (range_status, range_headers, range_body) =
            send_read(&state, Method::HEAD, &path, Some(b"bytes=0-9")).await;
        assert_eq!(range_status, StatusCode::OK);
        assert!(range_body.is_empty());
        assert_eq!(range_headers[header::CONTENT_LENGTH], "16");
        assert_eq!(range_headers["X-File-Store"], "chunked");
    }

    /// A ranged GET of a chunk manifest fetches only the chunks its ranges
    /// overlap, as Go's ChunkedFileReader does.
    #[tokio::test]
    async fn test_chunk_manifest_range_fetches_only_overlapping_chunks() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const IDS: [u64; 3] = [0x6e7a_0901, 0x6e7a_0902, 0x6e7a_0903];
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data = b"chunk-1:chunk-2:chunk-3:";
        let fids: Vec<String> = IDS
            .iter()
            .zip(data.chunks(8))
            .map(|(&id, part)| put_test_needle(&state, id, part)[1..].to_string())
            .collect();
        let manifest = format!(
            r#"{{"name":"obj.txt","size":24,"chunks":[{{"fid":"{}","offset":0,"size":8}},{{"fid":"{}","offset":8,"size":8}},{{"fid":"{}","offset":16,"size":8}}]}}"#,
            fids[0], fids[1], fids[2]
        );
        let path = put_test_needle_with(&state, 0x6e7a_0904, manifest.as_bytes(), |n| {
            n.set_is_chunk_manifest()
        });

        let reads: Arc<[AtomicUsize; 3]> = Arc::new(Default::default());
        let _hooks: Vec<_> = IDS
            .iter()
            .enumerate()
            .map(|(i, &id)| {
                let reads = reads.clone();
                needle_read_hook::register(NeedleId(id), move |_| {
                    reads[i].fetch_add(1, Ordering::SeqCst);
                })
            })
            .collect();
        let fetched =
            || -> [usize; 3] { std::array::from_fn(|i| reads[i].swap(0, Ordering::SeqCst)) };

        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, data);
        assert_eq!(fetched(), [1, 1, 1]);

        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=10-13")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, &data[10..14]);
        assert_eq!(headers["Content-Range"], "bytes 10-13/24");
        assert_eq!(headers[header::CONTENT_LENGTH], "4");
        assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert!(headers.contains_key(header::ETAG));
        assert_eq!(fetched(), [0, 1, 0]);

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=4-11")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, &data[4..12]);
        assert_eq!(fetched(), [1, 1, 0]);

        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=0-1,20-23")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert!(
            headers[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("multipart/byteranges")
        );
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("Content-Range: bytes 0-1/24\r\n\r\nch"));
        assert!(body.contains("Content-Range: bytes 20-23/24\r\n\r\nk-3:\r\n"));
        assert_eq!(fetched(), [1, 0, 1]);

        let (status, headers, _) = send_read(&state, Method::GET, &path, Some(b"bytes=24-")).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(headers["Content-Range"], "bytes */24");
        assert_eq!(fetched(), [0, 0, 0]);
    }

    /// What a manifest's chunks really hold counts, not the sizes it declares,
    /// each time an entry names them.
    #[tokio::test]
    async fn test_chunk_manifest_work_is_bounded() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let zeros = vec![0u8; 4 * 1024 * 1024];
        let gz = try_gzip_data(&zeros).unwrap();
        let mut bad = gz.clone();
        let crc = bad.len() - 8;
        bad[crc] ^= 1;
        let gzipped = |id, data: &[u8]| {
            put_test_needle_with(&state, id, data, |n| n.set_is_compressed())
        };
        let good = gzipped(0x6e7a_0921, &gz);
        let bad = gzipped(0x6e7a_0922, &bad);
        let manifest = |id, fid: &str, sizes: &[usize]| {
            let entry = |size| format!(r#"{{"fid":"{}","offset":0,"size":{size}}}"#, &fid[1..]);
            let entries: Vec<String> = sizes.iter().map(entry).collect();
            let json = format!(r#"{{"chunks":[{}]}}"#, entries.join(","));
            put_manifest(&state, id, &json)
        };
        let get = async |path: &str, range: Option<&[u8]>| {
            let (status, _, body) = send_read(&state, Method::GET, path, range).await;
            (status, body.len())
        };
        let too_large = (
            StatusCode::PAYLOAD_TOO_LARGE,
            "chunk manifest exceeds expansion limit".len(),
        );

        let few = manifest(0x6e7a_0923, &good, &[1; 3]);
        assert_eq!(get(&few, None).await, (StatusCode::OK, 3));
        for (id, fid) in [(0x6e7a_0924, &good), (0x6e7a_0925, &bad)] {
            let many = manifest(id, fid, &[1; 5]);
            assert_eq!(get(&many, None).await, too_large);
            assert_eq!(get(&many, Some(b"bytes=0-0")).await, too_large);
        }

        // The reads stay below 16 MiB; the copies of the last chunk exceed it.
        let whole = manifest(0x6e7a_0926, &good, &[zeros.len(); 2]);
        let twice = b"bytes=0-4194303,0-4194303";
        assert_eq!(
            get(&whole, Some(b"bytes=0-4194303")).await,
            (StatusCode::PARTIAL_CONTENT, zeros.len())
        );
        assert_eq!(get(&whole, Some(twice)).await, too_large);
        let last = manifest(0x6e7a_0927, &good, &[1, 1, zeros.len()]);
        assert_eq!(get(&last, None).await, too_large);
    }

    #[tokio::test]
    async fn test_chunk_manifest_range_checks_are_bounded() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let chunk = put_test_needle(&state, 0x6e7a_0931, b"AAAAAAAA");
        let entry = format!(r#"{{"fid":"{}","offset":0,"size":8}}"#, &chunk[1..]);
        let json = format!(r#"{{"chunks":[{}]}}"#, vec![entry; 4097].join(","));
        let path = put_manifest(&state, 0x6e7a_0932, &json);
        let (_regs, reads) = watch_reads(&[0x6e7a_0931]);

        let range = format!("bytes={}", vec!["0-0"; 4096].join(","));
        let (status, _, _) = send_read(&state, Method::GET, &path, Some(range.as_bytes())).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(taken(&reads), vec![0]);
    }

    /// Reading a manifest's chunks leaves the async worker to other requests.
    #[tokio::test]
    async fn test_chunk_manifest_reads_do_not_block_the_worker() {
        use crate::storage::volume::needle_read_hook;
        use std::time::Duration;

        const ID: u64 = 0x6e7a_0941;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let chunk = put_test_needle(&state, ID, b"AAAAAAAA");
        let json = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":8}}]}}"#,
            &chunk[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0942, &json);

        let (reading_tx, reading_rx) = tokio::sync::oneshot::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel();
        let hook = std::sync::Mutex::new((Some(reading_tx), go_rx));
        let _hook = needle_read_hook::register(NeedleId(ID), move |_| {
            let mut hook = hook.lock().unwrap();
            if let Some(reading) = hook.0.take() {
                reading.send(()).unwrap();
                hook.1
                    .recv_timeout(Duration::from_secs(10))
                    .expect("no other task ran during the chunk read");
            }
        });
        let other = async {
            reading_rx.await.unwrap();
            go_tx.send(()).unwrap();
        };
        let ((status, _, body), ()) =
            tokio::join!(send_read(&state, Method::GET, &path, None), other);
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AAAAAAAA");
    }

    /// A long Content-Type, asked for by the client or named by a manifest, is
    /// not repeated in every part of a multi-range reply.
    #[tokio::test]
    async fn test_multi_range_parts_do_not_repeat_a_long_content_type() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data = vec![b'x'; 1000];
        let long = format!("a/{}", "b".repeat(4096));
        let plain = put_test_needle(&state, 0x6e7a_0911, &data);
        let gz = try_gzip_data(&data).unwrap();
        let gzipped = put_test_needle_with(&state, 0x6e7a_0912, &gz, |n| n.set_is_compressed());
        let manifest = |mime: &str| {
            format!(
                r#"{{"mime":"{mime}","size":1000,"chunks":[{{"fid":"{}","offset":0,"size":1000}}]}}"#,
                &plain[1..]
            )
        };
        let short_mime = put_manifest(&state, 0x6e7a_0913, &manifest("text/plain"));
        let long_mime = put_manifest(&state, 0x6e7a_0914, &manifest(&long));
        let range = format!("bytes={}", vec!["0-0"; 300].join(","));

        let asked = |path: &str, ty: &str| format!("{path}?response-content-type={ty}");
        for (path, part_type) in [
            (asked(&plain, "text/css"), "text/css"),
            (asked(&plain, &long), "application/octet-stream"),
            (asked(&gzipped, &long), "application/octet-stream"),
            (short_mime, "text/plain"),
            (long_mime, "application/octet-stream"),
        ] {
            let (status, _, body) =
                send_read(&state, Method::GET, &path, Some(range.as_bytes())).await;
            assert_eq!(status, StatusCode::PARTIAL_CONTENT);
            assert!(body.len() < 300 * 200, "{} bytes", body.len());
            let body = String::from_utf8(body).unwrap();
            let part = format!("Content-Type: {part_type}\r\nContent-Range: bytes 0-0/1000\r\n");
            assert_eq!(body.matches(&part).count(), 300);
        }
    }

    /// Ranges served from fetched chunks read what assembly would: clamped
    /// chunks, later ones overwriting earlier ones, and zero-filled gaps.
    #[tokio::test]
    async fn test_chunk_manifest_range_matches_assembly() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let a = put_test_needle(&state, 0x6e7a_0905, b"AAAAAAAA");
        let b = put_test_needle(&state, 0x6e7a_0906, b"BBBB");
        let c = put_test_needle(&state, 0x6e7a_0907, b"CCCC");
        let manifest = format!(
            r#"{{"size":12,"chunks":[{{"fid":"{}","offset":0,"size":6}},{{"fid":"{}","offset":4,"size":4}},{{"fid":"{}","offset":10,"size":4}}]}}"#,
            &a[1..],
            &b[1..],
            &c[1..]
        );
        let path = put_test_needle_with(&state, 0x6e7a_0908, manifest.as_bytes(), |n| {
            n.set_is_chunk_manifest()
        });

        let (status, _, full) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(full, b"AAAABBBB\0\0CCCC");
        for start in 0..14 {
            for end in start..14 {
                let range = format!("bytes={start}-{end}");
                let (status, _, body) =
                    send_read(&state, Method::GET, &path, Some(range.as_bytes())).await;
                assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{range}");
                assert_eq!(body, &full[start..=end], "{range}");
            }
        }
    }

    /// Regular and EC HEAD of a chunk manifest, plain or gzipped, report the
    /// sum and do not read chunks. The sum is not the stored needle length.
    #[tokio::test]
    async fn test_chunk_manifest_head_sum() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let a = put_test_needle(&state, 0x6e7a_0a01, b"AAAAAAAA");
        let b = put_test_needle(&state, 0x6e7a_0a02, b"BBBBBBBB");
        let json = format!(
            r#"{{"name":"obj.txt","size":100,"chunks":[{{"fid":"{}","offset":0,"size":8}},{{"fid":"{}","offset":8,"size":8}}]}}"#,
            &a[1..],
            &b[1..]
        );
        assert_ne!(json.len(), 16);
        let path = put_manifest(&state, 0x6e7a_0a03, &json);
        let (_regs, reads) = watch_reads(&[0x6e7a_0a01, 0x6e7a_0a02]);

        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], "16");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
        assert_eq!(taken(&reads), vec![0, 0]);

        let gz_path = put_gzip_manifest(&state, 0x6e7a_0a04, &json);
        let (status, headers, _) = send_read(&state, Method::HEAD, &gz_path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_LENGTH], "16");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert_eq!(taken(&reads), vec![0, 0]);

        let cached = format!("{path}?response-cache-control=max-age%3D9");
        let (status, headers, _) = send_read(&state, Method::HEAD, &cached, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CACHE_CONTROL], "max-age=9");
        assert_eq!(headers[header::CONTENT_LENGTH], "16");
        assert_eq!(taken(&reads), vec![0, 0]);

        // Regression pins: expansion does not claim these.
        let raw = put_manifest(&state, 0x6e7a_0a05, "not-json");
        let (status, headers, body) = send_read(&state, Method::HEAD, &raw, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], "8");
        assert!(!headers.contains_key("X-File-Store"));

        let bypass = format!("{path}?cm=false");
        let (status, headers, _) = send_read(&state, Method::HEAD, &bypass, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_LENGTH], json.len().to_string());
        assert!(!headers.contains_key("X-File-Store"));
    }

    /// An EC manifest used to fetch every chunk on HEAD. It now reports the sum.
    #[tokio::test]
    async fn test_chunk_manifest_head_ec() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let a = put_test_needle(&state, 0x6e7a_0a11, b"AAAAAAAA");
        let b = put_test_needle(&state, 0x6e7a_0a12, b"BBBBBBBB");
        let json = format!(
            r#"{{"name":"obj.txt","size":100,"chunks":[{{"fid":"{}","offset":0,"size":8}},{{"fid":"{}","offset":8,"size":8}}]}}"#,
            &a[1..],
            &b[1..]
        );
        let path = put_ec_manifest(&state, &tmp, 0x6e7a_0a13, json.as_bytes(), false);
        let (_regs, reads) = watch_reads(&[0x6e7a_0a11, 0x6e7a_0a12]);
        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], "16");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert_eq!(taken(&reads), vec![0, 0]);
        drop(_regs);

        // A second mount of volume 2 on the same store fails. Gzip gets its own.
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let a = put_test_needle(&state, 0x6e7a_0a15, b"AAAAAAAA");
        let b = put_test_needle(&state, 0x6e7a_0a16, b"BBBBBBBB");
        let json = format!(
            r#"{{"name":"obj.txt","size":100,"chunks":[{{"fid":"{}","offset":0,"size":8}},{{"fid":"{}","offset":8,"size":8}}]}}"#,
            &a[1..],
            &b[1..]
        );
        let gz = try_gzip_data(json.as_bytes()).unwrap();
        assert_ne!(gz.len(), 16);
        let path = put_ec_manifest(&state, &tmp, 0x6e7a_0a17, &gz, true);
        let (_regs, reads) = watch_reads(&[0x6e7a_0a15, 0x6e7a_0a16]);
        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], "16");
        assert_eq!(headers["X-File-Store"], "chunked");
        assert_eq!(taken(&reads), vec![0, 0]);
    }

    fn solid_png(width: u32, height: u32) -> Vec<u8> {
        let mut img = image::RgbImage::new(width, height);
        for px in img.pixels_mut() {
            *px = image::Rgb([10, 20, 30]);
        }
        let mut buf = Vec::new();
        img.write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .unwrap();
        buf
    }

    /// A zero crop is not a transform. A real crop of one PNG still fetches,
    /// and Range applies to the transformed bytes.
    #[tokio::test]
    async fn test_chunk_manifest_head_image() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let first = put_test_needle(&state, 0x6e7a_0a21, b"AAAA");
        let second = put_test_needle(&state, 0x6e7a_0a22, b"BBBB");
        let raw = format!(
            r#"{{"name":"obj.txt","size":8,"chunks":[{{"fid":"{}","offset":0,"size":4}},{{"fid":"{}","offset":4,"size":4}}]}}"#,
            &first[1..],
            &second[1..]
        );
        let stored = put_manifest(&state, 0x6e7a_0a23, &raw);
        let (_regs, reads) = watch_reads(&[0x6e7a_0a21, 0x6e7a_0a22]);
        for query in ["crop_x2=0&crop_y2=0", "width=0&height=0"] {
            let url = format!("{}?{query}", slash_name(&stored, "obj.jpg"));
            let (status, headers, _) = send_read(&state, Method::HEAD, &url, None).await;
            assert_eq!(status, StatusCode::OK, "{query}");
            assert_eq!(headers[header::CONTENT_LENGTH], "8", "{query}");
            assert_eq!(headers["X-File-Store"], "chunked", "{query}");
            assert_eq!(taken(&reads), vec![0, 0], "{query}");
        }
        let partial = format!("{}?crop_x2=0&crop_y2=0", slash_name(&stored, "obj.jpg"));
        let (status, _, body) = send_read(&state, Method::GET, &partial, Some(b"bytes=0-3")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"AAAA");
        assert_eq!(taken(&reads), vec![1, 0]);

        let png = solid_png(8, 8);
        let chunk = put_test_needle(&state, 0x6e7a_0a24, &png);
        let image = format!(
            r#"{{"name":"obj.txt","size":{},"chunks":[{{"fid":"{}","offset":0,"size":{}}}]}}"#,
            png.len(),
            &chunk[1..],
            png.len()
        );
        let stored = put_manifest(&state, 0x6e7a_0a25, &image);
        let (_regs, reads) = watch_reads(&[0x6e7a_0a24]);
        let crop = format!(
            "{}?crop_x1=0&crop_y1=0&crop_x2=2&crop_y2=2",
            slash_name(&stored, "obj.jpg")
        );
        let (get_status, _, cropped) = send_read(&state, Method::GET, &crop, None).await;
        assert_eq!(get_status, StatusCode::OK);
        assert_ne!(cropped.len(), png.len(), "the crop must change the length");
        assert_eq!(taken(&reads), vec![1]);

        let (status, headers, body) =
            send_read(&state, Method::HEAD, &crop, Some(b"bytes=0-1")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], cropped.len().to_string());
        assert_eq!(taken(&reads), vec![1]);

        let past = format!("bytes={}-", cropped.len());
        let (status, _, _) = send_read(&state, Method::GET, &crop, Some(past.as_bytes())).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(taken(&reads), vec![1]);
    }

    /// A HEAD asking for an image transform needs the payload too: a
    /// meta-only read could not produce the transformed length.
    #[tokio::test]
    async fn test_head_with_image_op_reads_full() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let png = solid_png(8, 8);
        let stored = put_test_needle(&state, 0x6e7a_0a30, &png);
        let crop = format!(
            "{}.png?crop_x1=0&crop_y1=0&crop_x2=2&crop_y2=2",
            stored
        );

        let (get_status, _, cropped) = send_read(&state, Method::GET, &crop, None).await;
        assert_eq!(get_status, StatusCode::OK);
        assert_ne!(cropped.len(), png.len(), "the crop must change the length");

        let (status, headers, body) = send_read(&state, Method::HEAD, &crop, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], cropped.len().to_string());
    }

    #[tokio::test]
    async fn test_head_of_an_image_named_only_in_the_needle() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let png = solid_png(8, 8);
        let stored = put_test_needle_with(&state, 0x6e7a_0a31, &png, |n| {
            n.name = b"a.png".to_vec();
            n.name_size = n.name.len() as u8;
            n.set_has_name();
        });

        for query in [
            "width=2&height=2",
            "crop_x1=0&crop_y1=0&crop_x2=2&crop_y2=2",
        ] {
            let url = format!("{stored}?{query}");
            let (get_status, _, image) = send_read(&state, Method::GET, &url, None).await;
            assert_eq!(get_status, StatusCode::OK);
            assert_ne!(image.len(), png.len(), "{query} must change the length");

            let (status, headers, body) = send_read(&state, Method::HEAD, &url, None).await;
            assert_eq!(status, StatusCode::OK);
            assert!(body.is_empty());
            assert_eq!(headers[header::CONTENT_LENGTH], image.len().to_string());
        }
    }

    /// Go takes the transform extension from the URL first — including a fid
    /// suffix like /vid,fid.png — before the resolved filename's.
    #[tokio::test]
    async fn test_chunk_manifest_fid_extension_drives_transform() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let png = solid_png(8, 8);
        let chunk = put_test_needle(&state, 0x6e7a_0f01, &png);
        let (_regs, reads) = watch_reads(&[0x6e7a_0f01]);
        let json = format!(
            r#"{{"name":"obj","size":{},"chunks":[{{"fid":"{}","offset":0,"size":{}}}]}}"#,
            png.len(),
            &chunk[1..],
            png.len()
        );
        let stored = put_manifest(&state, 0x6e7a_0f02, &json);
        let url = format!("{stored}.png?width=2&height=2");
        let (status, _, body) = send_read(&state, Method::GET, &url, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(body.len(), png.len(), "resize must run on the fid suffix");
        assert_eq!(taken(&reads), vec![1]);

        let (status, headers, head_body) = send_read(&state, Method::HEAD, &url, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(head_body.is_empty());
        assert_eq!(headers[header::CONTENT_LENGTH], body.len().to_string());
        assert_eq!(taken(&reads), vec![1]);
    }

    #[tokio::test]
    async fn test_request_path_is_percent_decoded_once() {
        use tower::ServiceExt;
        const ID: u64 = 0x6e7a_0401;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let stored = put_test_needle(&state, ID, b"body");
        let key = &stored[3..];

        for path in [
            format!("/1%2C{key}"),
            format!("/1%2c{key}"),
            format!("/1%2F{key}"),
            format!("/1,{key}%5F0"),
        ] {
            let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
            assert_eq!((status, body), (StatusCode::OK, b"body".to_vec()), "{path}");
            assert!(build_proxy_request_info(&path, &HeaderMap::new(), "", &Method::GET).is_some());
        }
        for (name, disposition) in [
            ("my%20report.pdf", "inline; filename=\"my report.pdf\""),
            ("%E4%B8%AD.txt", "inline; filename*=utf-8''%E4%B8%AD.txt"),
            ("a%2520b.txt", "inline; filename=a%20b.txt"),
            ("a+b.txt", "inline; filename=a+b.txt"),
            ("a%0D%0Ab.txt", "inline; filename*=utf-8''a%0D%0Ab.txt"),
        ] {
            let path = format!("/1/{key}/{name}");
            let (status, headers, _) = send_read(&state, Method::GET, &path, None).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert_eq!(headers[header::CONTENT_DISPOSITION], disposition);
        }

        let router = super::super::volume_server::build_admin_router(state.clone());
        for method in [Method::GET, Method::POST, Method::DELETE] {
            for name in ["%zz", "%2", "%"] {
                let request = Request::builder()
                    .method(method.clone())
                    .uri(format!("/1/{key}/{name}"))
                    .body(Body::from("x"))
                    .unwrap();
                let response = router.clone().oneshot(request).await.unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::BAD_REQUEST,
                    "{method} {name}"
                );
            }
        }
        for (method, status) in [
            (Method::POST, StatusCode::CREATED),
            (Method::DELETE, StatusCode::ACCEPTED),
        ] {
            let request = Request::builder()
                .method(method.clone())
                .uri(format!("/1%2C{key}"))
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from("new body"))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), status, "{method}");
        }
        // Go's write path reads the file id after the last comma.
        for path in [
            format!("/1/{key}"),
            format!("/1%2F{key}"),
            format!("/1/{key}/a.txt"),
            format!("/1/{key}/my,file.txt"),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(&path)
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from("other body"))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
        }
        let (status, _, _) = send_read(&state, Method::GET, &format!("/1,{key}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// The replicas have to store the name the primary stores. One with line
    /// breaks must not end the headers of its part, which would put the rest of
    /// the name in front of the data.
    #[tokio::test]
    async fn test_replica_upload_body_round_trips_the_name() {
        for name in [
            "a.bin",
            "a b.bin",
            "\u{4e2d}.bin",
            "a\u{85}b.bin",
            "a\r\n\r\nb.bin",
            "a\\b.bin",
            "a\"b.bin",
        ] {
            let (content_type, body) = replica_upload_body(name, "", None, None, b"data");
            let boundary = multer::parse_boundary(content_type).unwrap();
            let body = futures::stream::iter([Ok::<_, std::convert::Infallible>(body)]);
            let mut parts = multer::Multipart::new(body, boundary);
            let part = parts.next_field().await.unwrap().unwrap();
            assert_eq!(part_file_name(&part).as_deref(), Some(name));
            assert_eq!(&part.bytes().await.unwrap()[..], b"data", "{name:?}");
        }

        let body = "--b\r\nContent-Disposition: form-data; name=\"file\"; \
                    filename=\"C:\\foo\\bar.txt\"\r\n\r\ndata\r\n--b--\r\n";
        let body = futures::stream::iter([Ok::<_, std::convert::Infallible>(
            bytes::Bytes::from(body),
        )]);
        let mut parts = multer::Multipart::new(body, "b");
        let part = parts.next_field().await.unwrap().unwrap();
        assert_eq!(part_file_name(&part).as_deref(), Some("C:\\foo\\bar.txt"));
    }

    #[test]
    fn test_expansion_limit_allows_exactly_two_gib() {
        assert!(!exceeds_expansion_limit(MAX_EXPANSION_BYTES));
        assert!(exceeds_expansion_limit(MAX_EXPANSION_BYTES + 1));
        assert!(!exceeds_expansion_limit(0));
    }

    #[test]
    fn test_remote_whole_window_caps_at_visible_window() {
        let ranges = [HttpRange {
            start: 100,
            length: 4,
        }];
        let how = remote_read_for(100, 4, Some(&ranges)).unwrap();
        assert!(matches!(how, RemoteRead::Whole { cap: 4 }));
        let full = remote_read_for(0, 8, None).unwrap();
        assert!(matches!(full, RemoteRead::Whole { cap: 8 }));
        let prefix = remote_read_for(
            0,
            8,
            Some(&[HttpRange {
                start: 0,
                length: 4,
            }]),
        )
        .unwrap();
        assert!(matches!(prefix, RemoteRead::Range { lo: 0, hi: 4 }));
    }

    #[test]
    fn test_sum_ranges_size_ignores_non_positive() {
        let ranges = [
            HttpRange {
                start: 0,
                length: 8,
            },
            HttpRange {
                start: 0,
                length: 8,
            },
            HttpRange {
                start: 0,
                length: -1_073_741_824,
            },
        ];
        assert_eq!(sum_ranges_size(&ranges), 16);
        let over = [
            HttpRange {
                start: 0,
                length: MAX_EXPANSION_BYTES as i64 + 1,
            },
            HttpRange {
                start: 0,
                length: -1,
            },
        ];
        assert_eq!(sum_ranges_size(&over), MAX_EXPANSION_BYTES as i64 + 1);
        assert!(exceeds_expansion_limit(sum_ranges_size(&over) as u64));
    }

    /// `"size"` is not the object length. Holes stay zero. Chunks at or past
    /// the sum are not read.
    #[tokio::test]
    async fn test_chunk_manifest_length_is_sum() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);

        let a = put_test_needle(&state, 0x6e7a_0c01, b"AAAA");
        let b = put_test_needle(&state, 0x6e7a_0c02, b"BBBB");
        let omitted = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":4}},{{"fid":"{}","offset":4,"size":4}}]}}"#,
            &a[1..],
            &b[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c03, &omitted);
        let (status, headers, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AAAABBBB");
        assert_eq!(headers[header::CONTENT_LENGTH], "8");

        let padded = format!(
            r#"{{"size":100,"chunks":[{{"fid":"{}","offset":0,"size":4}}]}}"#,
            &a[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c04, &padded);
        let (status, headers, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AAAA");
        assert_eq!(headers[header::CONTENT_LENGTH], "4");

        let gap_b = put_test_needle(&state, 0x6e7a_0c05, b"BBBB");
        let (_regs, reads) = watch_reads(&[0x6e7a_0c01, 0x6e7a_0c05]);
        let gap = format!(
            r#"{{"size":100,"chunks":[{{"fid":"{}","offset":0,"size":4}},{{"fid":"{}","offset":8,"size":4}}]}}"#,
            &a[1..],
            &gap_b[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c06, &gap);
        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AAAA\0\0\0\0");
        assert_eq!(taken(&reads), vec![1, 0]);

        let zero = format!(
            r#"{{"chunks":[{{"fid":"9,0000000a12345678","offset":0,"size":0}},{{"fid":"{}","offset":0,"size":4}}]}}"#,
            &a[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c07, &zero);
        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AAAA");

        let empty = put_manifest(&state, 0x6e7a_0c08, r#"{"size":5,"chunks":[]}"#);
        let (status, headers, body) = send_read(&state, Method::HEAD, &empty, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_LENGTH], "0");
        assert!(body.is_empty());
        let (status, headers, body) = send_read(&state, Method::GET, &empty, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_LENGTH], "0");
        assert!(body.is_empty());
        let (status, headers, _) = send_read(&state, Method::GET, &empty, Some(b"bytes=0-0")).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(headers["Content-Range"], "bytes */0");

        let ten = put_test_needle(&state, 0x6e7a_0c09, b"0123456789");
        let (_regs, reads) = watch_reads(&[0x6e7a_0c09]);
        let dup = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":10}}]}}"#,
            &ten[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c0a, &dup);
        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=0-7,0-7")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"0123456789");
        assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
        assert_eq!(taken(&reads), vec![1]);
    }

    /// A negative suffix makes the whole header invalid, so the read is
    /// rejected before any chunk is fetched.
    #[tokio::test]
    async fn test_chunk_manifest_negative_suffix_is_rejected() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let ten = put_test_needle(&state, 0x6e7a_0c41, b"0123456789");
        let (_regs, reads) = watch_reads(&[0x6e7a_0c41]);
        let json = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":10}}]}}"#,
            &ten[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c42, &json);
        let (status, _, _) = send_read(
            &state,
            Method::GET,
            &path,
            Some(b"bytes=0-7,0-7,--1073741824"),
        )
        .await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(taken(&reads), vec![0]);
    }

    /// A negative field is rejected before any read, including a chunk the
    /// range does not overlap.
    #[tokio::test]
    async fn test_chunk_manifest_negative_reads_nothing() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let inside = put_test_needle(&state, 0x6e7a_0c11, b"AAAA");
        let outside = put_test_needle(&state, 0x6e7a_0c12, b"BBBB");
        let (_regs, reads) = watch_reads(&[0x6e7a_0c11, 0x6e7a_0c12]);
        let json = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":4}},{{"fid":"{}","offset":100,"size":4}},{{"fid":"9,0000000b12345678","offset":0,"size":-1}}]}}"#,
            &inside[1..],
            &outside[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c13, &json);
        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-1")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let body = String::from_utf8(body).unwrap();
        assert!(
            body.contains("invalid negative chunk offset/size"),
            "{body}"
        );
        assert_eq!(taken(&reads), vec![0, 0]);

        let (status, _, _) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(taken(&reads), vec![0, 0]);
    }

    /// The cap is the bytes that would be buffered. Exactly 2 GiB is allowed
    /// by the predicate. This test does not allocate that buffer.
    #[tokio::test]
    async fn test_chunk_manifest_cap_is_buffered_bytes() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let one = put_test_needle(&state, 0x6e7a_0c21, b"Z");
        let (_regs, reads) = watch_reads(&[0x6e7a_0c21]);
        let big = MAX_EXPANSION_BYTES + 1;
        let json = format!(
            r#"{{"size":1,"chunks":[{{"fid":"{}","offset":0,"size":{big}}}]}}"#,
            &one[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c22, &json);

        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_LENGTH], big.to_string());
        assert!(body.is_empty());
        assert_eq!(taken(&reads), vec![0]);

        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body, b"chunk manifest exceeds expansion limit");
        assert_eq!(taken(&reads), vec![0]);

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-3")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"Z\0\0\0");
        assert_eq!(taken(&reads), vec![1]);

        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-")).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body, b"chunk manifest exceeds expansion limit");
        assert_eq!(taken(&reads), vec![0]);

        let overflow = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":1}},{{"fid":"9,0000000c12345678","offset":0,"size":9223372036854775807}},{{"fid":"9,0000000d12345678","offset":0,"size":9223372036854775807}},{{"fid":"9,0000000e12345678","offset":0,"size":9223372036854775807}}]}}"#,
            &one[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0c23, &overflow);
        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body, b"chunk manifest exceeds expansion limit");
        assert_eq!(taken(&reads), vec![0]);
    }

    /// Two open ranges on an `i64::MAX` object must not wrap the covered
    /// length. The saturated sum equals the total, which is over the buffer
    /// cap, so this is 413 and reads nothing.
    #[tokio::test]
    async fn test_chunk_manifest_open_ranges_do_not_wrap() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let one = put_test_needle(&state, 0x6e7a_0c31, b"Z");
        let (_regs, reads) = watch_reads(&[0x6e7a_0c31]);
        let json = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":{}}}]}}"#,
            &one[1..],
            i64::MAX
        );
        let path = put_manifest(&state, 0x6e7a_0c32, &json);
        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-,0-")).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body, b"chunk manifest exceeds expansion limit");
        assert_eq!(taken(&reads), vec![0]);
    }

    #[derive(Clone)]
    enum PeerMode {
        /// Honor a single `bytes=lo-hi` range. No Range header returns `chunk`.
        Honor {
            chunk: Vec<u8>,
        },
        Always200 {
            body: Vec<u8>,
        },
        Status(u16),
        /// 206 whose Content-Range starts at 0, whatever Range was asked.
        WrongStart {
            body: Vec<u8>,
        },
        /// 206, correct start, body shorter than the asked span.
        Short {
            body: Vec<u8>,
        },
        /// 206, correct start, body longer than the asked span.
        Long {
            body: Vec<u8>,
        },
        /// 206 with no Content-Range header.
        NoContentRange {
            body: Vec<u8>,
        },
    }

    struct PeerHit {
        uri: String,
        range: Option<String>,
        authorization: Option<String>,
    }

    async fn spawn_chunk_peer(
        mode: std::sync::Arc<std::sync::Mutex<PeerMode>>,
        hits: std::sync::Arc<std::sync::Mutex<Vec<PeerHit>>>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use axum::routing::get;
        let app = axum::Router::new().route(
            "/{*rest}",
            get(move |uri: axum::http::Uri, headers: HeaderMap| {
                let mode = mode.clone();
                let hits = hits.clone();
                async move {
                    let range = headers
                        .get(header::RANGE)
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    let authorization = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    hits.lock().unwrap().push(PeerHit {
                        uri: uri.to_string(),
                        range: range.clone(),
                        authorization,
                    });
                    let mode = mode.lock().unwrap().clone();
                    match mode {
                        PeerMode::Honor { chunk } => match range {
                            None => (StatusCode::OK, chunk).into_response(),
                            Some(spec) => {
                                let nums = spec.trim_start_matches("bytes=");
                                let (lo, hi) = nums.split_once('-').unwrap();
                                let lo: usize = lo.parse().unwrap();
                                let hi: usize = hi.parse().unwrap();
                                let body = chunk[lo..=hi].to_vec();
                                let cr = format!("bytes {lo}-{hi}/{}", chunk.len());
                                (
                                    StatusCode::PARTIAL_CONTENT,
                                    [(header::CONTENT_RANGE, cr)],
                                    body,
                                )
                                    .into_response()
                            }
                        },
                        PeerMode::Always200 { body } => (StatusCode::OK, body).into_response(),
                        PeerMode::Status(code) => {
                            StatusCode::from_u16(code).unwrap().into_response()
                        }
                        PeerMode::WrongStart { body } => (
                            StatusCode::PARTIAL_CONTENT,
                            [(
                                header::CONTENT_RANGE,
                                format!("bytes 0-{}/8", body.len().saturating_sub(1)),
                            )],
                            body,
                        )
                            .into_response(),
                        PeerMode::Short { body } => {
                            let spec = range.unwrap();
                            let nums = spec.trim_start_matches("bytes=");
                            let (lo, hi) = nums.split_once('-').unwrap();
                            (
                                StatusCode::PARTIAL_CONTENT,
                                [(header::CONTENT_RANGE, format!("bytes {lo}-{hi}/8"))],
                                body,
                            )
                                .into_response()
                        }
                        PeerMode::Long { body } => {
                            let spec = range.unwrap();
                            let nums = spec.trim_start_matches("bytes=");
                            let (lo, hi) = nums.split_once('-').unwrap();
                            (
                                StatusCode::PARTIAL_CONTENT,
                                [(header::CONTENT_RANGE, format!("bytes {lo}-{hi}/8"))],
                                body,
                            )
                                .into_response()
                        }
                        PeerMode::NoContentRange { body } => {
                            (StatusCode::PARTIAL_CONTENT, body).into_response()
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (addr, handle)
    }

    async fn spawn_lookup(peer: std::net::SocketAddr) -> String {
        spawn_lookup_master(move |vid| {
            Ok(lookup_answer(
                vid,
                vec![master_pb::Location {
                    url: peer.to_string(),
                    ..Default::default()
                }],
                "",
            ))
        })
        .await
    }

    fn remote_manifest_state(
        tmp: &tempfile::TempDir,
        master_url: String,
    ) -> Arc<VolumeServerState> {
        let mut state = volume_test_state(tmp);
        let s = Arc::get_mut(&mut state).unwrap();
        // Empty self_url makes `url.contains(self_url)` true for every peer.
        s.self_url = "198.51.100.8:8080".to_string();
        s.master_url = master_url.clone();
        s.current_master_url = tokio::sync::RwLock::new(master_url);
        state
    }

    /// With a read signing key, a chunk held by a peer is asked for with a
    /// token for that chunk.
    #[tokio::test]
    async fn test_chunk_manifest_remote_chunk_is_read_with_a_token() {
        use crate::security::{SigningKey, gen_jwt};

        let tmp = tempfile::TempDir::new().unwrap();
        let mode = std::sync::Arc::new(std::sync::Mutex::new(PeerMode::Honor {
            chunk: b"ABCDEFGH".to_vec(),
        }));
        let hits = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (peer, peer_handle) = spawn_chunk_peer(mode, hits.clone()).await;
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        let key = SigningKey::from_string("read-key-of-the-cluster");
        state.guard.write().unwrap().read_signing_key = key.clone();
        let remote_fid = "9,0000000a12345678";
        let path = put_manifest(
            &state,
            0x6e7a_0d04,
            &format!(r#"{{"chunks":[{{"fid":"{remote_fid}","offset":0,"size":8}}]}}"#),
        );

        let token = gen_jwt(&key, 60, &path[1..]).unwrap();
        let (status, _, body) =
            send_read(&state, Method::GET, &format!("{path}?jwt={token}"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"ABCDEFGH");
        let seen = hits.lock().unwrap().drain(..).collect::<Vec<_>>();
        assert_eq!(seen.len(), 1);
        let sent = seen[0]
            .authorization
            .as_deref()
            .and_then(|v| v.strip_prefix("Bearer "));
        let asked = extract_file_id(seen[0].uri.split('?').next().unwrap());
        assert_eq!(asked, "9,0a12345678");
        state
            .guard
            .read()
            .unwrap()
            .check_jwt_for_file(sent, &asked, false)
            .expect("the peer would accept the token");

        peer_handle.abort();
    }

    /// The peer is asked for the parsed needle as stored, whatever else the
    /// uploader wrote into the chunk's fid.
    #[tokio::test]
    async fn test_chunk_manifest_remote_chunk_is_requested_by_parsed_fid() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mode = std::sync::Arc::new(std::sync::Mutex::new(PeerMode::Honor {
            chunk: b"ABCDEFGH".to_vec(),
        }));
        let hits = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (peer, peer_handle) = spawn_chunk_peer(mode, hits.clone()).await;
        let state = remote_manifest_state(&tmp, spawn_lookup(peer).await);
        for (i, (fid, asked)) in [
            ("9,0a12345678", "9,0a12345678"),
            ("9,012345678", "9,0012345678"),
            ("9,0812345678_2", "9,0a12345678"),
            ("9,0a12345678.jpg", "9,0a12345678"),
            ("3,04a7b8636e?jwt=x&y=/a/b/9,0a12345678", "9,0a12345678"),
            ("3,04a7b8636e#/a/b/9,0a12345678", "9,0a12345678"),
            ("9,0a12345678.?jwt=x#", "9,0a12345678"),
            ("9/0a12345678/..?jwt=x#", "9,0a12345678"),
        ]
        .into_iter()
        .enumerate()
        {
            let path = put_manifest(
                &state,
                0x6e7a_0f11 + i as u64,
                &format!(r#"{{"chunks":[{{"fid":"{fid}","offset":0,"size":8}}]}}"#),
            );
            let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
            assert_eq!(status, StatusCode::OK, "{fid}");
            assert_eq!(body, b"ABCDEFGH", "{fid}");
            let seen = hits.lock().unwrap().drain(..).collect::<Vec<_>>();
            assert_eq!(seen.len(), 1, "{fid}");
            assert_eq!(
                seen[0].uri,
                format!("/{asked}?proxied=true&cm=false"),
                "{fid}"
            );
        }
        peer_handle.abort();
    }

    /// Remote overlap is one bounded Range, indexed from `lo`. Local short
    /// needles still zero-fill.
    #[tokio::test]
    async fn test_chunk_manifest_remote_range() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mode = std::sync::Arc::new(std::sync::Mutex::new(PeerMode::Honor {
            chunk: b"ABCDEFGH".to_vec(),
        }));
        let hits = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (peer, peer_handle) = spawn_chunk_peer(mode.clone(), hits.clone()).await;
        let master = spawn_lookup(peer).await;
        let state = remote_manifest_state(&tmp, master);
        let local = put_test_needle(&state, 0x6e7a_0d01, b"0123456789");
        let remote_fid = "9,0000000a12345678";
        let json = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":10}},{{"fid":"{remote_fid}","offset":10,"size":8}}]}}"#,
            &local[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0d02, &json);

        hits.lock().unwrap().clear();
        let (status, headers, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=12-15")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"CDEF");
        assert_eq!(headers["Content-Range"], "bytes 12-15/18");
        let seen = hits.lock().unwrap().drain(..).collect::<Vec<_>>();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].range.as_deref(), Some("bytes=2-5"));

        hits.lock().unwrap().clear();
        let (status, _, body) =
            send_read(&state, Method::GET, &path, Some(b"bytes=11-12,15-16")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        let text = String::from_utf8(body).unwrap();
        assert!(
            text.contains("Content-Range: bytes 11-12/18\r\n\r\nBC"),
            "{text}"
        );
        assert!(
            text.contains("Content-Range: bytes 15-16/18\r\n\r\nFG"),
            "{text}"
        );
        let seen = hits.lock().unwrap().drain(..).collect::<Vec<_>>();
        assert_eq!(seen.len(), 1, "disjoint ranges share one span");
        assert_eq!(seen[0].range.as_deref(), Some("bytes=1-6"));

        hits.lock().unwrap().clear();
        let whole = put_manifest(
            &state,
            0x6e7a_0d03,
            &format!(r#"{{"chunks":[{{"fid":"{remote_fid}","offset":0,"size":8}}]}}"#),
        );
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=0-7")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"ABCDEFGH");
        let seen = hits.lock().unwrap().drain(..).collect::<Vec<_>>();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].range, None);

        *mode.lock().unwrap() = PeerMode::Short {
            body: b"AB".to_vec(),
        };
        hits.lock().unwrap().clear();
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=0-3")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"AB\0\0");

        *mode.lock().unwrap() = PeerMode::Long {
            body: b"ABCDEFGH".to_vec(),
        };
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=0-3")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"ABCD");

        *mode.lock().unwrap() = PeerMode::WrongStart {
            body: b"ABCD".to_vec(),
        };
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=2-5")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(String::from_utf8_lossy(&body).contains("read chunk"));

        *mode.lock().unwrap() = PeerMode::NoContentRange {
            body: b"CDEF".to_vec(),
        };
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=2-5")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(String::from_utf8_lossy(&body).contains("read chunk"));

        *mode.lock().unwrap() = PeerMode::Always200 {
            body: b"ABCDEFGH".to_vec(),
        };
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=2-5")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(String::from_utf8_lossy(&body).contains("read chunk"));

        *mode.lock().unwrap() = PeerMode::Status(416);
        let (status, _, body) = send_read(&state, Method::GET, &whole, Some(b"bytes=1-2")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(String::from_utf8_lossy(&body).contains("read chunk"));

        peer_handle.abort();
    }

    /// A local needle shorter than declared zero-fills. The remote 416 above
    /// is the intentional divergence.
    #[tokio::test]
    async fn test_chunk_manifest_local_short_needle_zero_fills() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let short = put_test_needle(&state, 0x6e7a_0d11, b"AB");
        let json = format!(
            r#"{{"chunks":[{{"fid":"{}","offset":0,"size":4}}]}}"#,
            &short[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0d12, &json);
        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=1-2")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"B\0");
        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AB\0\0");
    }

    /// A short range of a huge remote chunk is fetched. The span between two
    /// distant ranges is not, once it would buffer more than 2 GiB.
    #[tokio::test]
    async fn test_chunk_manifest_remote_span_over_cap_is_rejected() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mode = std::sync::Arc::new(std::sync::Mutex::new(PeerMode::Honor {
            chunk: b"ABCDEFGH".to_vec(),
        }));
        let hits = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (peer, peer_handle) = spawn_chunk_peer(mode, hits.clone()).await;
        let master = spawn_lookup(peer).await;
        let state = remote_manifest_state(&tmp, master);
        let big = MAX_EXPANSION_BYTES + 1;
        let path = put_manifest(
            &state,
            0x6e7a_0e01,
            &format!(r#"{{"chunks":[{{"fid":"9,0000000a12345678","offset":0,"size":{big}}}]}}"#),
        );

        hits.lock().unwrap().clear();
        let (status, _, body) = send_read(&state, Method::GET, &path, Some(b"bytes=0-3")).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"ABCD");
        assert_eq!(hits.lock().unwrap().len(), 1);

        hits.lock().unwrap().clear();
        let last = big - 1;
        let wide = format!("bytes=0-0,{last}-{last}");
        let (status, _, body) = send_read(&state, Method::GET, &path, Some(wide.as_bytes())).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body, b"chunk manifest exceeds expansion limit");
        assert!(hits.lock().unwrap().is_empty());
        peer_handle.abort();
    }

    /// An illegal manifest MIME is not a legal header value. HEAD reaches the
    /// header builder, so both HEAD and GET fall back instead of panicking.
    #[tokio::test]
    async fn test_chunk_manifest_illegal_mime_falls_back() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let chunk = put_test_needle(&state, 0x6e7a_0e11, b"AAAA");
        let (_regs, reads) = watch_reads(&[0x6e7a_0e11]);
        let json = format!(
            r#"{{"name":"obj.txt","mime":"text/plain\n","size":4,"chunks":[{{"fid":"{}","offset":0,"size":4}}]}}"#,
            &chunk[1..]
        );
        let path = put_manifest(&state, 0x6e7a_0e12, &json);

        let (status, headers, body) = send_read(&state, Method::HEAD, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
        assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
        assert_eq!(headers[header::CONTENT_LENGTH], "4");
        assert_eq!(taken(&reads), vec![0]);

        let (status, headers, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"AAAA");
        assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
        assert_eq!(taken(&reads), vec![1]);
    }

    const FRAMING_PAIRS: [(&str, &str); 9] = [
        ("Content-Length", "2"),
        ("transfer-encoding", "chunked"),
        ("Content-Range", "bytes 0-1/2"),
        ("Connection", "X-Extra"),
        ("Keep-Alive", "timeout=1"),
        ("Te", "trailers"),
        ("Trailer", "X-Extra"),
        ("Upgrade", "h2c"),
        ("Proxy-Connection", "close"),
    ];

    /// Whatever a needle stores as pairs, its reply is framed by the body that
    /// goes out, on every read path; other pairs are still returned.
    #[tokio::test]
    async fn test_stored_pairs_do_not_frame_the_reply() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let set_pairs = |n: &mut Needle| {
            let mut pairs: HashMap<&str, &str> = FRAMING_PAIRS.into_iter().collect();
            pairs.insert("Content-Encoding", "identity");
            pairs.insert("Color", "blue");
            n.pairs = serde_json::to_vec(&pairs).unwrap();
            n.pairs_size = n.pairs.len() as u16;
            n.set_has_pairs();
        };
        let data = b"0123456789abcdef";
        let plain = put_test_needle_with(&state, 0x6e7a_0e31, data, set_pairs);
        let gz = try_gzip_data(data).unwrap();
        let gzipped = put_test_needle_with(&state, 0x6e7a_0e32, &gz, |n| {
            n.set_is_compressed();
            set_pairs(n);
        });
        let json = format!(
            r#"{{"size":16,"chunks":[{{"fid":"{}","offset":0,"size":16}}]}}"#,
            &plain[1..]
        );
        let manifest = put_test_needle_with(&state, 0x6e7a_0e33, json.as_bytes(), |n| {
            n.set_is_chunk_manifest();
            set_pairs(n);
        });
        let large = vec![b'x'; STREAMING_THRESHOLD as usize + 1];
        let streamed = put_test_needle_with(&state, 0x6e7a_0e34, &large, set_pairs);

        for (path, size) in [
            (&plain, data.len()),
            (&gzipped, data.len()),
            (&manifest, data.len()),
            (&streamed, large.len()),
        ] {
            for (method, range) in [
                (Method::HEAD, None),
                (Method::GET, None),
                (Method::GET, Some("bytes=0-3")),
                (Method::GET, Some("bytes=0-1,4-5")),
                (Method::GET, Some("bytes=0-,0-")),
                (Method::GET, Some("bytes=bad")),
            ] {
                let case = format!("{method} {path} {range:?}");
                let head = method == Method::HEAD;
                let (_, headers, body) =
                    send_read(&state, method, path, range.map(str::as_bytes)).await;
                let want = if head { size } else { body.len() };
                assert_eq!(headers[header::CONTENT_LENGTH], want.to_string(), "{case}");
                assert_eq!(
                    headers.contains_key(header::CONTENT_RANGE),
                    range == Some("bytes=0-3"),
                    "{case}"
                );
                for (name, _) in &FRAMING_PAIRS {
                    let framing = ["content-length", "content-range"];
                    if !framing.contains(&name.to_ascii_lowercase().as_str()) {
                        assert!(!headers.contains_key(*name), "{case} {name}");
                    }
                }
                assert_eq!(headers["color"], "blue", "{case}");
                assert_eq!(headers[header::CONTENT_ENCODING], "identity", "{case}");
            }
        }
    }

    /// An upload stores its pairs without those that would frame a reply.
    #[tokio::test]
    async fn test_upload_leaves_out_framing_pairs() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let id = 0x6e7a_0e41u64;
        let mut request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
            .header("Seaweed-Color", "blue");
        for (name, value) in FRAMING_PAIRS {
            request = request.header(format!("Seaweed-{name}"), value);
        }
        let response = super::super::volume_server::build_admin_router(state.clone())
            .oneshot(request.body(Body::from("0123456789")).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let store = state.store.read().unwrap();
        let (_, volume) = store.find_volume(VolumeId(1)).unwrap();
        let mut stored = Needle {
            id: NeedleId(id),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        };
        volume.read_needle(&mut stored).unwrap();
        assert_eq!(stored.pairs, br#"{"Color":"blue"}"#);
    }

    /// A proxied read forwards request headers as raw bytes, as Go does: a
    /// Range the target cannot parse must reach it and come back as its 416.
    #[tokio::test]
    async fn test_proxy_forwards_non_ascii_range() {
        let tmp = tempfile::TempDir::new().unwrap();
        let target_state = volume_test_state(&tmp);
        let path = put_test_needle(&target_state, 0x6e7a_0801, b"proxied payload");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = super::super::volume_server::build_public_router(target_state);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let proxy_state = test_state_with_store(crate::storage::store::Store::new(
            crate::storage::needle_map::NeedleMapKind::InMemory,
        ));
        let target = VolumeLocation {
            url: addr.to_string(),
            public_url: addr.to_string(),
            grpc_port: 0,
            read_only: false,
            read_only_can_delete: false,
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            header::RANGE,
            header::HeaderValue::from_bytes(b"bytes=0-1\xff").unwrap(),
        );
        let info = build_proxy_request_info(&path, &headers, "", &Method::GET).unwrap();

        let resp = proxy_request(&proxy_state, &info, &target).await.unwrap();
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], b"invalid range");

        server.abort();
    }

    /// A large compressed needle cannot be streamed as stored: its meta is
    /// read first, then the payload exactly once.
    #[tokio::test]
    async fn test_get_large_compressed_needle_reads_payload_once() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::Mutex;

        const ID: u64 = 0x6e7a_0301;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        // Incompressible, so the stored gzip stays above the stream threshold.
        let mut x = 0x2545_f491_u32;
        let plain: Vec<u8> = (0..(STREAMING_THRESHOLD as usize + 64 * 1024))
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x as u8
            })
            .collect();
        let gz = try_gzip_data(&plain).unwrap();
        assert!(gz.len() > STREAMING_THRESHOLD as usize);
        let path = put_test_needle_with(&state, ID, &gz, |n| n.set_is_compressed());

        let reads = Arc::new(Mutex::new(Vec::new()));
        let _hook = needle_read_hook::register(NeedleId(ID), {
            let reads = reads.clone();
            move |len| reads.lock().unwrap().push(len)
        });
        let (status, _, body) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, plain);
        let reads = reads.lock().unwrap().clone();
        let full = reads.iter().filter(|&&len| len >= gz.len()).count();
        assert_eq!(full, 1, "reads: {reads:?}");
    }

    /// The single full read still verifies the needle checksum.
    #[tokio::test]
    async fn test_get_small_needle_with_bad_checksum_fails() {
        const ID: u64 = 0x6e7a_0401;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let data = b"checksummed payload, to be corrupted".to_vec();
        let path = put_test_needle(&state, ID, &data);

        let dat = tmp.path().join("1.dat");
        let mut bytes = std::fs::read(&dat).unwrap();
        let at = bytes
            .windows(data.len())
            .position(|w| w == data.as_slice())
            .unwrap();
        bytes[at] ^= 0xff;
        std::fs::write(&dat, bytes).unwrap();

        let (status, _, _) = send_read(&state, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    /// Each chunk reuses the buffer of the previous frame once that frame has
    /// been dropped, instead of allocating a new one.
    #[tokio::test]
    async fn test_streaming_body_reuses_its_chunk_buffer() {
        use std::io::Write;

        const CHUNK: usize = 4096;
        let data: Vec<u8> = (0..3 * CHUNK + 100).map(|i| (i % 251) as u8).collect();
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        tmp.write_all(&data).unwrap();
        let file = tmp.reopen().unwrap();
        let mut body = file_streaming_body(&file, data.len(), CHUNK, CRC::new(&data).0);

        let mut got = Vec::new();
        while let Some(frame) = std::future::poll_fn(|cx| {
            http_body::Body::poll_frame(std::pin::Pin::new(&mut body), cx)
        })
        .await
        {
            let chunk = frame.unwrap().into_data().unwrap();
            got.extend_from_slice(&chunk);
            assert!(
                !body.buf.try_reclaim(CHUNK),
                "the buffer must be the one the live frame points into"
            );
            drop(chunk);
            assert!(
                body.buf.try_reclaim(CHUNK),
                "the chunk buffer did not come back from the read"
            );
        }
        assert_eq!(got, data);
    }

    /// Start a GET and return its body unread.
    async fn open_read(state: &Arc<VolumeServerState>, path: &str) -> Body {
        use tower::ServiceExt;
        let resp = super::super::volume_server::build_public_router(state.clone())
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        resp.into_body()
    }

    /// A needle that streams in several chunks.
    fn multi_chunk_data() -> Vec<u8> {
        (0..9 * 1024 * 1024 + 123)
            .map(|i| (i % 251) as u8)
            .collect()
    }

    /// With -hasSlowRead=false a stream holds a data-file lease for its whole
    /// life, and a writer waits for that lease under store.write(). Producing
    /// a frame must not need the store lock, or the two wait on each other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_streaming_body_progresses_while_a_writer_holds_the_store() {
        use futures::StreamExt;
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        const ID: u64 = 0x6e7a_0501;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        assert!(!state.has_slow_read);
        let data = multi_chunk_data();
        let path = put_test_needle(&state, ID, &data);

        let mut stream = open_read(&state, &path).await.into_data_stream();
        let mut got = stream.next().await.unwrap().unwrap().to_vec();
        assert!(
            got.len() < data.len(),
            "the needle must span several frames"
        );

        // The writer takes store.write(), then parks on the stream's lease.
        let (wrote_tx, wrote_rx) = mpsc::channel();
        std::thread::spawn({
            let state = state.clone();
            move || {
                put_test_needle(&state, ID + 1, b"written meanwhile");
                let _ = wrote_tx.send(());
            }
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while state.store.try_read().is_ok() {
            assert!(Instant::now() < deadline, "the writer never took the store");
            std::thread::sleep(Duration::from_millis(1));
        }

        // Drained off the runtime: a frame stuck on the store lock would block
        // its thread, which a tokio timeout cannot interrupt.
        let (done_tx, done_rx) = mpsc::channel();
        let rt = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let rest = rt.block_on(async move {
                let mut rest = Vec::new();
                while let Some(chunk) = stream.next().await {
                    rest.extend_from_slice(&chunk?);
                }
                Ok::<_, axum::Error>(rest)
            });
            let _ = done_tx.send(rest);
        });
        let rest =
            tokio::task::spawn_blocking(move || done_rx.recv_timeout(Duration::from_secs(10)))
                .await
                .unwrap()
                .expect("the stream stalled behind a writer holding the store");
        got.extend(rest.unwrap());
        assert_eq!(got, data);

        let wrote = tokio::task::spawn_blocking(move || {
            wrote_rx.recv_timeout(Duration::from_secs(10)).is_ok()
        })
        .await
        .unwrap();
        assert!(wrote, "the writer must get the lease once the stream ends");
    }

    /// With -hasSlowRead=false the requests that wait for a stream to end can have
    /// all places of the disk, so the stream must not need one of them.
    #[tokio::test(start_paused = true)]
    async fn test_streaming_body_ends_while_writers_have_all_places_of_the_disk() {
        use futures::StreamExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        assert!(!state.has_slow_read);
        let data = multi_chunk_data();
        let path = put_test_needle(&state, 0x6e7a_0801, &data);
        let (_, volume) = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap();
        let disk = volume.disk().unwrap();

        let mut stream = open_read(&state, &path).await.into_data_stream();
        let mut got = stream.next().await.unwrap().unwrap().to_vec();
        let writers = disk.hang_for_test();
        while let Some(chunk) = stream.next().await {
            got.extend(chunk.unwrap());
        }
        assert!(got == data);

        drop(writers);
        let mut stream = open_read(&state, &path).await.into_data_stream();
        let _streams = disk.of_locked_reads().hang_for_test();
        let refused = stream.next().await.unwrap().unwrap_err();
        assert!(refused.to_string().contains("try again"), "{refused}");
    }

    /// With -hasSlowRead a writer gets the data-file lease between chunks; if
    /// its failed append leaves the volume unavailable, the stream must stop.
    #[tokio::test]
    async fn test_streaming_body_stops_once_the_volume_becomes_unavailable() {
        use futures::StreamExt;

        const ID: u64 = 0x6e7a_0701;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().has_slow_read = true;
        let data = multi_chunk_data();
        let path = put_test_needle(&state, ID, &data);

        let mut stream = open_read(&state, &path).await.into_data_stream();
        let first = stream.next().await.unwrap().unwrap();
        assert!(
            first.len() < data.len(),
            "the needle must span several frames"
        );

        {
            let store = state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.fail_next_fsync_for_test(true);
            vol.fail_next_truncate_for_test(true);
            let mut n = Needle {
                id: NeedleId(ID + 1),
                cookie: Cookie(TEST_COOKIE),
                data: b"never-landed".to_vec(),
                data_size: 12,
                ..Needle::default()
            };
            store
                .write_volume_needle(VolumeId(1), &mut n, true)
                .unwrap_err();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.fail_next_fsync_for_test(false);
            vol.fail_next_truncate_for_test(false);
            assert!(vol.unavailable_error().is_some());
        }

        match stream.next().await {
            Some(Err(err)) => assert!(
                err.to_string().contains("volume is unavailable"),
                "unexpected stream error: {err}"
            ),
            other => panic!(
                "the stream kept reading an unavailable volume: {:?}",
                other.map(|chunk| chunk.map(|c| c.len()))
            ),
        }
    }

    /// A leased stream blocks the compaction commit instead of racing the
    /// file swap, and still delivers the needle's bytes; the commit goes
    /// through once the stream releases its read lease.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_streaming_body_survives_a_vacuum_that_moves_the_needle() {
        use futures::StreamExt;

        const FILLER: u64 = 0x6e7a_0601;
        const ID: u64 = 0x6e7a_0602;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        put_test_needle(&state, FILLER, &[7u8; 4096]);
        let data = multi_chunk_data();
        let path = put_test_needle(&state, ID, &data);
        let mut filler = Needle {
            id: NeedleId(FILLER),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        };
        state
            .store
            .write()
            .unwrap()
            .delete_volume_needle(VolumeId(1), &mut filler, false)
            .unwrap();
        let data_offset = || {
            let mut plan = crate::storage::store::Store::needle_read_plan(
                &state.store,
                VolumeId(1),
                NeedleId(ID),
                false,
            )
            .unwrap();
            let mut n = Needle::default();
            plan.read_meta(&mut n).unwrap();
            plan.into_stream_info(&n).data_file_offset
        };
        let before = data_offset();

        let mut stream = open_read(&state, &path).await.into_data_stream();
        let mut got = stream.next().await.unwrap().unwrap().to_vec();
        assert!(
            got.len() < data.len(),
            "the needle must span several frames"
        );
        {
            let mut store = state.store.write().unwrap();
            store.compact_volume(VolumeId(1), 0, 0, |_| true).unwrap();
            let err = store.commit_compact_volume(VolumeId(1)).unwrap_err();
            assert!(
                err.to_string()
                    .contains(crate::storage::volume::COMMIT_WAITS_FOR_READS),
                "the leased stream must hold the commit back: {err}"
            );
        }

        while let Some(chunk) = stream.next().await {
            got.extend_from_slice(&chunk.expect("the stream failed across a vacuum"));
        }
        assert_eq!(got, data);
        drop(stream);

        {
            let mut store = state.store.write().unwrap();
            store.commit_compact_volume(VolumeId(1)).unwrap();
        }
        assert_ne!(
            data_offset(),
            before,
            "the vacuum moves the needle once the stream drains"
        );
    }

    #[tokio::test]
    async fn http_sealed_volume_reports_refused_before_append_without_changing_data() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        volume.set_read_only().unwrap();
        let before = volume.dat_file_size().unwrap();
        let response = super::super::volume_server::build_admin_router(state)
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c01u64))
                    .body(Body::from("kv-http-bytes"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            response
                .headers()
                .get("x-seaweed-write-outcome")
                .map(|value| value.to_str().unwrap()),
            Some("refused-before-append")
        );
        assert_eq!(volume.dat_file_size().unwrap(), before);
    }

    #[tokio::test]
    async fn http_replicated_write_refusal_is_not_marked() {
        for local_read_only in [true, false] {
            use crate::storage::super_block::ReplicaPlacement;
            use tower::ServiceExt;

            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
            let volume = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            volume
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
            if local_read_only {
                volume.set_read_only().unwrap();
            }
            let before = volume.dat_file_size().unwrap();

            let peer_tmp = tempfile::TempDir::new().unwrap();
            let peer = volume_test_state(&peer_tmp);
            let peer_volume = peer
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            if !local_read_only {
                peer_volume.set_read_only().unwrap();
            }
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = listener.local_addr().unwrap();
            let peer_server = tokio::spawn(async move {
                axum::serve(
                    listener,
                    super::super::volume_server::build_admin_router(peer),
                )
                .await
                .unwrap();
            });

            // The master's writable view can lag behind the local seal.
            *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

            let id = 0x6e7a_0c03u64;
            let payload = b"replicated bytes";
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                super::super::volume_server::build_admin_router(state).oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                        .body(Body::from(payload.as_slice()))
                        .unwrap(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                response.status(),
                if local_read_only {
                    StatusCode::CONFLICT
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                }
            );
            assert!(response.headers().get("x-seaweed-write-outcome").is_none());
            assert_eq!(peer_volume.dat_file_size().unwrap(), before);
            if local_read_only {
                assert_eq!(volume.dat_file_size().unwrap(), before);
                peer_server.abort();
                continue;
            }
            let mut stored = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                ..Needle::default()
            };
            volume.read_needle(&mut stored).unwrap();
            assert_eq!(stored.data, payload);
            peer_server.abort();
        }
    }

    /// A replica that refuses its forward for lack of upload budget fails the
    /// primary's write with 503 and Retry-After, as a refusal on the primary
    /// would, so the client backs off and retries on a fresh assignment
    /// instead of taking a 500. The local copy is written alongside the
    /// forward and lands anyway, so the primary does not say the write was
    /// refused before append. A body over the replica's close threshold, which
    /// it answers without reading and closes the connection on, still brings
    /// the 503 back. A replica that fails the forward otherwise still makes it
    /// a 500. Mirrors Go's
    /// TestPostHandlerAnswers503WhenAReplicaRefusesItsForward.
    #[tokio::test]
    async fn http_replicated_write_answers_503_when_a_replica_refuses_its_forward() {
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        const REPLICA_LIMIT: i64 = 4 << 20;
        for (i, (body_len, over, fail, status)) in [
            (16usize, false, false, StatusCode::CREATED),
            (16, true, false, StatusCode::SERVICE_UNAVAILABLE),
            (1 << 20, false, false, StatusCode::CREATED),
            (1 << 20, true, false, StatusCode::SERVICE_UNAVAILABLE),
            (16, false, true, StatusCode::INTERNAL_SERVER_ERROR),
        ]
        .into_iter()
        .enumerate()
        {
            let case =
                format!("{body_len} bytes, replica over its limit: {over}, replica fails: {fail}");
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
            let volume = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            volume
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();

            let peer_tmp = tempfile::TempDir::new().unwrap();
            let mut peer = volume_test_state(&peer_tmp);
            {
                let s = Arc::get_mut(&mut peer).unwrap();
                s.concurrent_upload_limit = REPLICA_LIMIT;
                s.inflight_upload_data_timeout = std::time::Duration::from_secs(4);
            }
            let in_flight = if over { REPLICA_LIMIT + 1 } else { 0 };
            peer.inflight_upload_bytes
                .store(in_flight, Ordering::Relaxed);
            let peer_volume = peer
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let peer_before = peer_volume.dat_file_size().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = listener.local_addr().unwrap();
            let peer_router = if fail {
                axum::Router::new().fallback(|| async {
                    (StatusCode::INTERNAL_SERVER_ERROR, "replica disk failed")
                })
            } else {
                super::super::volume_server::build_admin_router(peer.clone())
            };
            let peer_server = tokio::spawn(async move {
                axum::serve(listener, peer_router).await.unwrap();
            });
            *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

            let id = 0x6e7a_0c40u64 + i as u64;
            // Random, so the server does not compress it below the replica's
            // close threshold.
            let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ id;
            let payload: Vec<u8> = (0..body_len)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (x >> 24) as u8
                })
                .collect();
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                super::super::volume_server::build_admin_router(state).oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                        .body(Body::from(payload.clone()))
                        .unwrap(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(response.status(), status, "{case}");
            assert_eq!(
                response.headers().get(header::RETRY_AFTER).is_some(),
                status == StatusCode::SERVICE_UNAVAILABLE,
                "{case}"
            );
            assert!(
                response.headers().get("x-seaweed-write-outcome").is_none(),
                "{case}"
            );
            let mut stored = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                ..Needle::default()
            };
            volume.read_needle(&mut stored).unwrap();
            assert_eq!(stored.data, payload, "{case}: the local copy lands anyway");
            assert_eq!(
                peer_volume.dat_file_size().unwrap() > peer_before,
                status == StatusCode::CREATED,
                "{case}"
            );
            assert_eq!(
                peer.inflight_upload_bytes.load(Ordering::Relaxed),
                in_flight,
                "{case}"
            );
            peer_server.abort();
        }
    }

    /// A delete whose fan-out failed was already applied here, so the
    /// client's retry finds nothing locally; it must still reach the replica
    /// that kept the needle, or the replicas stay different.
    #[tokio::test]
    async fn test_delete_retry_reaches_the_replica_after_a_failed_fan_out() {
        use crate::storage::super_block::ReplicaPlacement;
        use axum::middleware;
        use axum::response::IntoResponse;

        let replicated = |state: &Arc<VolumeServerState>| {
            let vol = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            vol.set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
            vol
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
        let volume = replicated(&state);
        let peer_tmp = tempfile::TempDir::new().unwrap();
        let peer = volume_test_state(&peer_tmp);
        let peer_volume = replicated(&peer);

        let id = 0x6e7a_0c06u64;
        let path = put_test_needle(&state, id, b"replicated delete");
        put_test_needle(&peer, id, b"replicated delete");
        let live = |vol: &Arc<crate::storage::volume::Volume>| {
            vol.read_needle(&mut Needle {
                id: NeedleId(id),
                ..Needle::default()
            })
            .is_ok()
        };

        let fail_next = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let app = super::super::volume_server::build_admin_router(peer).layer(middleware::from_fn(
            move |request: Request<Body>, next: middleware::Next| {
                let fail = fail_next.swap(false, Ordering::SeqCst);
                async move {
                    if fail {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    next.run(request).await
                }
            },
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

        assert_eq!(
            send_delete(&state, &path).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(!live(&volume));
        assert!(live(&peer_volume));

        assert_eq!(send_delete(&state, &path).await, StatusCode::NOT_FOUND);
        assert!(!live(&peer_volume));
        peer_server.abort();
    }

    /// The handler of a client that disconnects is dropped. The delete reaches
    /// both copies all the same.
    #[tokio::test]
    async fn test_delete_goes_on_when_its_client_leaves() {
        use crate::storage::super_block::ReplicaPlacement;

        let id = 0x6e7a_0c50u64;
        let live = |state: &VolumeServerState| {
            let store = state.store.read().unwrap();
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            store.read_volume_needle(VolumeId(1), &mut n).is_ok()
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
        let path = put_test_needle(&state, id, b"replicated delete");
        let volume = state.store.read().unwrap().find_volume(VolumeId(1));
        let two_copies = ReplicaPlacement::from_string("001").unwrap();
        volume.unwrap().1.set_replica_placement(two_copies).unwrap();
        let peer_tmp = tempfile::TempDir::new().unwrap();
        let peer = volume_test_state(&peer_tmp);
        put_test_needle(&peer, id, b"replicated delete");
        let app = super::super::volume_server::build_admin_router(peer.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

        let request = Request::builder()
            .method(Method::DELETE)
            .uri(&path)
            .body(Body::empty())
            .unwrap();
        let mut handler = Box::pin(delete_handler(State(state.clone()), request));
        assert!(futures::poll!(handler.as_mut()).is_pending());
        drop(handler);

        let gone = async {
            while live(&state) || live(&peer) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        let gone = tokio::time::timeout(std::time::Duration::from_secs(10), gone).await;
        assert!(gone.is_ok(), "{} {}", live(&state), live(&peer));
        peer_server.abort();
    }

    /// A forwarding replica takes a 404 as the needle being gone here, so a
    /// delete whose read fails for another reason answers 500.
    #[tokio::test]
    async fn test_delete_whose_read_fails_is_not_a_404() {
        use std::io::{Seek, SeekFrom, Write};
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let id = 0x6e7a_0c07u64;
        let path = put_test_needle(&state, id, b"unreadable");
        let dat = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .dat_path();
        let mut file = std::fs::OpenOptions::new().write(true).open(dat).unwrap();
        // the needle's size field, right after the superblock, cookie and id
        file.seek(SeekFrom::Start(8 + 4 + 8)).unwrap();
        file.write_all(&u32::MAX.to_be_bytes()).unwrap();
        file.sync_all().unwrap();
        for query in ["", "?type=replicate"] {
            assert_eq!(
                send_delete(&state, &format!("{path}{query}")).await,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn http_replication_preserves_query_authentication() {
        use crate::security::{SigningKey, gen_jwt};
        use crate::storage::super_block::ReplicaPlacement;
        use axum::middleware;
        use tower::ServiceExt;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        volume
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();
        let peer_tmp = tempfile::TempDir::new().unwrap();
        let peer = volume_test_state(&peer_tmp);
        let peer_volume = peer
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let key = SigningKey(b"replication-secret".to_vec());
        state.guard.write().unwrap().signing_key = key.clone();
        peer.guard.write().unwrap().signing_key = key.clone();

        let queries = Arc::new(std::sync::Mutex::new(Vec::new()));
        let received = queries.clone();
        let app = super::super::volume_server::build_admin_router(peer).layer(middleware::from_fn(
            move |request: Request<Body>, next: middleware::Next| {
                received
                    .lock()
                    .unwrap()
                    .push(request.uri().query().unwrap().to_string());
                async move { next.run(request).await }
            },
        ));
        let (peer_addr, client) = spawn_https(app).await;
        let s = Arc::get_mut(&mut state).unwrap();
        s.http_client = client;
        s.outgoing_http_scheme = "https".to_string();
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;
        let id = 0x6e7a_0c05u64;
        // the second file id of an assignment of two
        let fid = format!("1,{:x}{TEST_COOKIE:08x}_1", id - 1);
        let token = gen_jwt(&key, 60, &fid).unwrap();
        // Go reads the encoded query jwt before the stale bearer.
        let query = format!(
            "%6Awt={token}&tag=a%2Fb+%2B&tag=x%20y&bare&ts=1700000000&%74ype=client&type=old"
        );
        // Forwards carry their JWT as the bearer, so they drop the query token.
        let expected_query = "tag=a%2Fb+%2B&tag=x%20y&bare&ts=1700000000&type=replicate";
        let payload = b"authenticated replica bytes";
        for method in [Method::POST, Method::DELETE] {
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                super::super::volume_server::build_admin_router(state.clone()).oneshot(
                    Request::builder()
                        .method(method.clone())
                        .uri(format!("/{fid}?{query}"))
                        .header(header::AUTHORIZATION, "Bearer stale")
                        .body(Body::from(if method == Method::POST {
                            payload.as_slice()
                        } else {
                            &[]
                        }))
                        .unwrap(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                response.status(),
                if method == Method::POST {
                    StatusCode::CREATED
                } else {
                    StatusCode::ACCEPTED
                }
            );
            for stored_volume in [&volume, &peer_volume] {
                let mut stored = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(TEST_COOKIE),
                    ..Needle::default()
                };
                let result = stored_volume.read_needle(&mut stored);
                if method == Method::POST {
                    result.unwrap();
                    assert_eq!(stored.data, payload);
                } else {
                    assert!(result.is_err());
                }
            }
        }
        assert_eq!(*queries.lock().unwrap(), [expected_query, expected_query]);
    }

    /// A JWT for one file id does not cover the file ids a manifest lists, on a
    /// replica forward as well. With only a read key, that key decides.
    #[tokio::test]
    async fn http_chunk_manifest_upload_needs_its_own_jwt() {
        use crate::security::{SigningKey, gen_chunk_manifest_jwt, gen_jwt};
        use tower::ServiceExt;

        let key = SigningKey(b"manifest-key".to_vec());
        let fid = format!("1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c0au64);
        let plain = gen_jwt(&key, 60, &fid).unwrap();
        let manifest = gen_chunk_manifest_jwt(&key, 60, &fid).unwrap();
        let other = gen_chunk_manifest_jwt(&key, 60, "1,0112345678").unwrap();
        for write_key in [true, false] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            {
                let mut guard = state.guard.write().unwrap();
                if write_key {
                    guard.signing_key = key.clone();
                } else {
                    guard.read_signing_key = key.clone();
                }
            }
            for (query, token, allowed) in [
                ("cm=true", &plain, false),
                ("cm=1&type=replicate", &plain, false),
                ("cm=true", &other, false),
                ("cm=true", &manifest, true),
                ("cm=false", &plain, true),
            ] {
                let response = super::super::volume_server::build_admin_router(state.clone())
                    .oneshot(
                        Request::builder()
                            .method(Method::PUT)
                            .uri(format!("/{fid}?{query}"))
                            .header(header::AUTHORIZATION, format!("Bearer {token}"))
                            .body(Body::from(r#"{"chunks":[{"fid":"1,0200005678"}]}"#))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                if allowed {
                    assert!(status.is_success(), "{write_key} {query}: {status}");
                } else {
                    assert_eq!(status, StatusCode::UNAUTHORIZED, "{write_key} {query}");
                }
            }
        }
    }

    /// Storing a manifest can outlast its JWT, so the forward carries a fresh
    /// one, also when only the read key is set.
    #[tokio::test]
    async fn http_chunk_manifest_forward_carries_a_fresh_jwt() {
        use crate::security::{SigningKey, decode_jwt, gen_chunk_manifest_jwt};
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let key = SigningKey(b"manifest-key".to_vec());
        for write_key in [true, false] {
            let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
            let app = axum::Router::new().fallback(move |request: Request<Body>| {
                let _ = sent.send(extract_jwt(request.headers(), request.uri()));
                async { StatusCode::CREATED }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
            *state.current_master_url.write().await = spawn_replica_master(peer).await;
            state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
            {
                let mut guard = state.guard.write().unwrap();
                if write_key {
                    guard.signing_key = key.clone();
                    guard.expires_after_sec = 60;
                } else {
                    guard.read_signing_key = key.clone();
                    guard.read_expires_after_sec = 60;
                }
            }
            let fid = format!("1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c0bu64);
            let token = gen_chunk_manifest_jwt(&key, 3600, &fid).unwrap();
            let response = super::super::volume_server::build_admin_router(state)
                .oneshot(
                    Request::builder()
                        .method(Method::PUT)
                        .uri(format!("/{fid}?cm=true"))
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .body(Body::from(r#"{"chunks":[]}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED, "{write_key}");
            let forwarded = received.try_recv().unwrap().unwrap();
            assert_ne!(forwarded, token, "{write_key}");
            assert!(decode_jwt(&key, &forwarded, &[]).unwrap().cm);
        }
    }

    /// A query jwt this server did not read stays in the forward rather than
    /// being dropped without a bearer to replace it.
    #[test]
    fn test_delete_forward_replaces_only_a_found_jwt() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Basic dTpw".parse().unwrap());
        let (forward, query) = delete_forward(&headers, "%6Awt=t&ts=1", None);
        assert!(forward.get(header::AUTHORIZATION).is_none());
        assert_eq!(query, "%6Awt=t&ts=1");
        let (forward, query) = delete_forward(&headers, "%6Awt=t&ts=1", Some("t"));
        assert_eq!(forward[header::AUTHORIZATION], "Bearer t");
        assert_eq!(query, "ts=1");
    }

    /// A delete authorized by the AT cookie alone forwards that JWT as the
    /// bearer, so a replica that checks it drops its copy too. Without HTTPS
    /// the delete is refused before either copy goes, as Go refuses it, and
    /// before a manifest's chunks are touched.
    #[tokio::test]
    async fn http_replicated_delete_forwards_a_cookie_jwt() {
        use crate::security::{SigningKey, gen_jwt};
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let key = SigningKey(b"replication-secret".to_vec());
        let id = 0x6e7a_0c06u64;
        let holds = |state: &VolumeServerState| {
            let volume = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                ..Needle::default()
            };
            volume.read_needle(&mut n).is_ok()
        };
        for https in [true, false] {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            let peer_tmp = tempfile::TempDir::new().unwrap();
            let peer = volume_test_state(&peer_tmp);
            let path = put_test_needle(&state, id, b"x");
            put_test_needle(&peer, id, b"x");
            state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
            state.guard.write().unwrap().signing_key = key.clone();
            peer.guard.write().unwrap().signing_key = key.clone();

            let app = super::super::volume_server::build_admin_router(peer.clone());
            let s = Arc::get_mut(&mut state).unwrap();
            s.self_url = "127.0.0.1:8080".to_string();
            let peer_addr = if https {
                let (addr, client) = spawn_https(app).await;
                s.http_client = client;
                s.outgoing_http_scheme = "https".to_string();
                addr
            } else {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                addr
            };
            *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;
            let delete = |path: String| {
                let token = gen_jwt(&key, 60, &path[1..]).unwrap();
                let app = super::super::volume_server::build_admin_router(state.clone());
                async move {
                    let response = app
                        .oneshot(
                            Request::builder()
                                .method(Method::DELETE)
                                .uri(&path)
                                .header(header::COOKIE, format!("AT={token}"))
                                .body(Body::empty())
                                .unwrap(),
                        )
                        .await
                        .unwrap();
                    let status = response.status();
                    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap();
                    (status, String::from_utf8_lossy(&body).into_owned())
                }
            };
            let (status, body) = delete(path).await;
            if https {
                assert_eq!(status, StatusCode::ACCEPTED, "{body}");
                assert!(!holds(&state) && !holds(&peer));
            } else {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
                assert!(body.contains("without HTTPS"), "{body}");
                assert!(holds(&state) && holds(&peer));
                let (status, body) = delete(put_manifest(&state, id + 1, "not-json")).await;
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
                assert!(body.contains("without HTTPS"), "{body}");
            }
        }
    }

    /// A replica published while a manifest's chunks are deleted gets the
    /// delete too. When the replicas cannot be looked up again, or the
    /// delete's JWT may not reach the new one without HTTPS, the delete fails
    /// once the copies found first have it.
    #[tokio::test]
    async fn http_delete_asks_a_replica_published_during_the_chunk_deletes() {
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let id = 0x6e7a_0c07u64;
        let manifest = r#"{"size":5}"#;
        let holds = |state: &VolumeServerState| {
            let volume = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                ..Needle::default()
            };
            volume.read_needle(&mut n).is_ok()
        };
        // 0 is this server; a second lookup of None fails
        let cases: [(Option<&str>, &[usize], Option<&[usize]>, [bool; 2], &str); 3] = [
            (None, &[0, 1], Some(&[0, 1, 2]), [false, false], ""),
            // degraded to this copy, so at first there is no one to send the
            // JWT to
            (
                Some("token"),
                &[0],
                Some(&[0, 2]),
                [true, true],
                "without HTTPS",
            ),
            (None, &[0, 1], None, [false, true], "lookup volume failed"),
        ];
        for (jwt, before, after, peers_hold, err) in cases {
            let tmp = tempfile::TempDir::new().unwrap();
            let mut state = volume_test_state(&tmp);
            Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
            let path = put_manifest(&state, id, manifest);
            state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1
                .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
                .unwrap();
            let mut urls = vec!["127.0.0.1:8080".to_string()];
            let mut peers = Vec::new();
            for _ in 0..2 {
                let peer_tmp = tempfile::TempDir::new().unwrap();
                let peer = volume_test_state(&peer_tmp);
                put_manifest(&peer, id, manifest);
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                urls.push(listener.local_addr().unwrap().to_string());
                let app = super::super::volume_server::build_admin_router(peer.clone());
                tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                peers.push((peer_tmp, peer));
            }
            let pick = move |indexes: &[usize]| -> Vec<master_pb::Location> {
                indexes
                    .iter()
                    .map(|&i| master_pb::Location {
                        url: urls[i].clone(),
                        ..Default::default()
                    })
                    .collect()
            };
            let (before, after) = (pick(before), after.map(&pick));
            let lookups = std::sync::atomic::AtomicUsize::new(0);
            *state.current_master_url.write().await = spawn_lookup_master(move |vid| {
                let locations = match lookups.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    0 => before.clone(),
                    _ => after
                        .clone()
                        .ok_or_else(|| tonic::Status::unavailable("no leader"))?,
                };
                let mut answer = lookup_answer(vid, locations, "");
                answer.volume_id_locations[0].min_writable_copies = 1;
                Ok(answer)
            })
            .await;

            let mut request = Request::builder().method(Method::DELETE).uri(&path);
            if let Some(jwt) = jwt {
                request = request.header(header::COOKIE, format!("AT={jwt}"));
            }
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body = String::from_utf8_lossy(&body);
            if err.is_empty() {
                assert_eq!(status, StatusCode::ACCEPTED, "{body}");
            } else {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
                assert!(body.contains(err), "{body}");
            }
            assert!(!holds(&state), "{body}");
            let held: Vec<_> = peers.iter().map(|(_, peer)| holds(peer)).collect();
            assert_eq!(held, peers_hold);
        }
    }

    #[tokio::test]
    async fn http_replica_stores_the_primary_needle() {
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        volume
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();
        let peer_tmp = tempfile::TempDir::new().unwrap();
        let peer = volume_test_state(&peer_tmp);
        let peer_volume = peer
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move {
            axum::serve(
                listener,
                super::super::volume_server::build_admin_router(peer),
            )
            .await
            .unwrap();
        });
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

        let payload = "compressible replica text ".repeat(64);
        let boundary = "replica-boundary";
        let multipart = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"ttl\"\r\n\r\n3m\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a \\\"b\\\".txt\"\r\n\
             Content-Type: text/plain\r\n\r\n{payload}\r\n--{boundary}--\r\n"
        );
        let cases = [
            (
                0x6e7a_0c06u64,
                Request::builder()
                    .header(header::CONTENT_TYPE, "text/plain")
                    .header(
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"notes.txt\"",
                    )
                    .header("Content-MD5", compute_md5_base64(payload.as_bytes()))
                    .header("Seaweed-Color", "blue"),
                Body::from(payload.clone()),
            ),
            (
                0x6e7a_0c07u64,
                Request::builder().header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                ),
                Body::from(multipart),
            ),
            (
                0x6e7a_0c0au64,
                Request::builder().header(
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"untyped.txt\"",
                ),
                Body::from(payload.clone()),
            ),
            (
                0x6e7a_0c0bu64,
                Request::builder().header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{}.txt\"", "n".repeat(300)),
                ),
                Body::from(payload.clone()),
            ),
            (
                0x6e7a_0c0eu64,
                Request::builder()
                    .header(header::CONTENT_TYPE, "Text/Plain; charset=UTF-8")
                    .header(
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"upper.txt\"",
                    ),
                Body::from(payload.clone()),
            ),
        ];
        for (id, request, body) in cases {
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                super::super::volume_server::build_admin_router(state.clone()).oneshot(
                    request
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}?ts=1700000000"))
                        .body(body)
                        .unwrap(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            let read = |v: &Arc<crate::storage::volume::Volume>| {
                let mut stored = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(TEST_COOKIE),
                    ..Needle::default()
                };
                v.read_needle(&mut stored).unwrap();
                stored
            };
            let (primary, replica) = (read(&volume), read(&peer_volume));
            assert!(primary.is_compressed());
            assert_eq!(
                maybe_decompress_gzip(&primary.data).unwrap(),
                payload.as_bytes()
            );
            assert_eq!(replica.data, primary.data);
            assert_eq!(replica.flags, primary.flags);
            assert_eq!(replica.name, primary.name);
            assert_eq!(replica.mime, primary.mime);
            assert_eq!(replica.pairs, primary.pairs);
            assert_eq!(replica.ttl, primary.ttl);
            assert_eq!(replica.last_modified, 1700000000);
        }
        peer_server.abort();
    }

    #[tokio::test]
    async fn http_version1_volume_stores_uncompressed_bytes() {
        use crate::storage::volume::VolumeSpec;
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let spec = VolumeSpec {
            version: VERSION_1,
            ..Default::default()
        };
        state
            .store
            .write()
            .unwrap()
            .add_volume(VolumeId(2), DiskType::HardDrive, &spec)
            .unwrap();
        let payload = "compressible version 1 text ".repeat(64).into_bytes();
        let gzipped = try_gzip_data(&payload).unwrap();
        let oversized = try_gzip_data(&[&payload[..], b"!"].concat()).unwrap();
        let mut damaged = gzipped.clone();
        *damaged.last_mut().unwrap() ^= 1;
        Arc::get_mut(&mut state).unwrap().file_size_limit_bytes = payload.len() as i64;
        let send = |request: Request<Body>| {
            super::super::volume_server::build_admin_router(state.clone()).oneshot(request)
        };
        for (id, query, encoding, body, status) in [
            (0x6e7a_0c10u64, "", None, &payload, StatusCode::CREATED),
            (0x6e7a_0c11, "", Some("gzip"), &gzipped, StatusCode::CREATED),
            (
                0x6e7a_0c12,
                "?type=replicate",
                Some("gzip"),
                &gzipped,
                StatusCode::CREATED,
            ),
            (
                0x6e7a_0c13,
                "",
                Some("gzip"),
                &payload,
                StatusCode::BAD_REQUEST,
            ),
            (
                0x6e7a_0c14,
                "",
                Some("gzip"),
                &oversized,
                StatusCode::BAD_REQUEST,
            ),
            (
                0x6e7a_0c15,
                "",
                Some("gzip"),
                &damaged,
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let path = format!("/2,{id:x}{TEST_COOKIE:08x}");
            let mut request = Request::builder()
                .method(Method::POST)
                .uri(format!("{path}{query}"))
                .header(header::CONTENT_TYPE, "text/plain");
            if let Some(encoding) = encoding {
                request = request.header(header::CONTENT_ENCODING, encoding);
            }
            let response = send(request.body(Body::from(body.clone())).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), status, "upload {id:x}");
            if status != StatusCode::CREATED {
                continue;
            }
            let response = send(Request::builder().uri(&path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "read {id:x}");
            let read = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert!(read == payload, "read {id:x}: {} bytes", read.len());
        }
    }

    #[tokio::test]
    async fn http_replica_keeps_uncompressed_bytes() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let payload = "compressible replica text ".repeat(64);
        for (id, query, compressed) in [
            (0x6e7a_0c08u64, "?type=replicate", false),
            (0x6e7a_0c09u64, "", true),
        ] {
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}{query}"))
                        .header(header::CONTENT_TYPE, "text/plain")
                        .body(Body::from(payload.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            let mut stored = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                ..Needle::default()
            };
            volume.read_needle(&mut stored).unwrap();
            assert_eq!(stored.is_compressed(), compressed, "query {query:?}");
        }
    }

    #[tokio::test]
    async fn http_upload_checks_content_crc32c() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = "chunk bytes from the uploader ".repeat(64);
        let gzipped = try_gzip_data(payload.as_bytes()).unwrap();
        let right = encode_content_crc32c(crc32c::crc32c(payload.as_bytes()));
        let wrong = encode_content_crc32c(crc32c::crc32c(b"other bytes"));
        let (right, wrong) = (right.as_str(), wrong.as_str());
        for (id, crc, gzip, want) in [
            (0x6e7a_0c20u64, None, false, StatusCode::CREATED),
            (0x6e7a_0c21, Some(right), false, StatusCode::CREATED),
            (0x6e7a_0c22, Some(wrong), false, StatusCode::BAD_REQUEST),
            (0x6e7a_0c23, Some("AAAA"), false, StatusCode::BAD_REQUEST),
            (0x6e7a_0c24, Some(right), true, StatusCode::CREATED),
            (0x6e7a_0c25, Some(wrong), true, StatusCode::BAD_REQUEST),
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                .header(header::CONTENT_TYPE, "application/octet-stream");
            if gzip {
                request = request.header(header::CONTENT_ENCODING, "gzip");
            }
            if let Some(crc) = crc {
                request = request.header(CONTENT_CRC32C_HEADER, crc);
            }
            let body = if gzip {
                gzipped.clone()
            } else {
                payload.as_bytes().to_vec()
            };
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(request.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), want, "{crc:?} gzip {gzip}");
            if want == StatusCode::BAD_REQUEST {
                let text = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                assert!(
                    String::from_utf8_lossy(&text).contains(CONTENT_CRC32C_HEADER),
                    "{text:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn http_uploads_waiting_for_continue_are_written() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let uploads = (0..6u64).map(|i| {
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("/1,{:x}{TEST_COOKIE:08x}", 0x7e7a_0c00u64 + i))
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header(header::EXPECT, "100-continue")
                .body(Body::from(vec![i as u8; 64 * 1024]))
                .unwrap();
            super::super::volume_server::build_admin_router(state.clone()).oneshot(request)
        });
        for response in futures::future::join_all(uploads).await {
            assert_eq!(response.unwrap().status(), StatusCode::CREATED);
        }
    }

    #[tokio::test]
    async fn http_upload_that_waited_into_memory_pressure_is_refused() {
        use crate::server::upload_intake::UPLOAD_INTAKE_MIN_WINDOW;
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let mut held = Vec::new();
        for _ in 0..UPLOAD_INTAKE_MIN_WINDOW {
            held.push(state.upload_intakes.enter(VolumeId(1), |_| true).await);
        }
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,{:x}{TEST_COOKIE:08x}", 0x7e7a_0d00u64))
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::EXPECT, "100-continue")
            .body(Body::from(vec![7u8; 64 * 1024]))
            .unwrap();
        let upload = tokio::spawn(
            super::super::volume_server::build_admin_router(state.clone()).oneshot(request),
        );
        for _ in 0..5000 {
            if state.upload_intakes.waiters(VolumeId(1)) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(state.upload_intakes.waiters(VolumeId(1)), 1);
        let _lift = crate::memory_pressure::under_memory_pressure(&state.memory_pressure);
        drop(held);
        let response = upload.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn http_upload_echoes_the_content_md5_with_a_crc32c() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = "chunk bytes from the uploader ".repeat(64);
        let md5 = compute_md5_base64(b"other bytes");
        for (key, crc32c) in [
            (0x6e7a_0c26u64, None),
            (
                0x6e7a_0c27u64,
                Some(encode_content_crc32c(crc32c::crc32c(payload.as_bytes()))),
            ),
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri(format!("/1,{key:x}{TEST_COOKIE:08x}"))
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header("Content-MD5", md5.as_str());
            if let Some(crc) = &crc32c {
                request = request.header(CONTENT_CRC32C_HEADER, crc);
            }
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(request.body(Body::from(payload.clone())).unwrap())
                .await
                .unwrap();
            if crc32c.is_none() {
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                continue;
            }
            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(response.headers()["Content-MD5"], md5.as_str());
        }
    }

    #[tokio::test]
    async fn http_upload_with_zero_ts_uses_now() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        for (id, query) in [(0x6e7a_0c30u64, "?ts=0"), (0x6e7a_0c31, "?ts=x")] {
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}{query}"))
                        .body(Body::from("payload"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED, "{query}");
            let mut stored = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                ..Needle::default()
            };
            volume.read_needle(&mut stored).unwrap();
            assert!(stored.last_modified >= before, "{query}");
        }
    }

    /// A multipart upload whose parts carry no filename uses the first part
    /// with its headers, as Go does, so its gzip body is checked unzipped.
    #[tokio::test]
    async fn http_multipart_without_filename_keeps_the_part_headers() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = "first part bytes ".repeat(64);
        let gzipped = try_gzip_data(payload.as_bytes()).unwrap();
        let mut body = b"--b\r\nContent-Disposition: form-data; name=\"file\"\r\n\
Content-Encoding: gzip\r\n\r\n"
            .to_vec();
        body.extend_from_slice(&gzipped);
        body.extend_from_slice(b"\r\n--b--\r\n");
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,6e7a0c28{TEST_COOKIE:08x}"))
            .header(header::CONTENT_TYPE, "multipart/form-data; boundary=b")
            .header(
                CONTENT_CRC32C_HEADER,
                encode_content_crc32c(crc32c::crc32c(payload.as_bytes())),
            )
            .body(Body::from(body))
            .unwrap();
        let response = super::super::volume_server::build_admin_router(state)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    #[test]
    fn test_extended_file_name() {
        assert_eq!(
            extended_file_name("form-data; filename*=utf-8''na%C3%AFve.txt; name=file"),
            Some("naïve.txt".to_string())
        );
        assert_eq!(
            extended_file_name("form-data; name=file; FILENAME*=US-ASCII'en'a%20b.txt"),
            Some("a b.txt".to_string())
        );
        assert_eq!(
            extended_file_name(r#"form-data; name="a\";b"; filename*=utf-8''x.txt"#),
            Some("x.txt".to_string())
        );
        assert_eq!(
            extended_file_name("form-data; filename*=utf-8''a%0D%0Ab.txt"),
            Some("a\r\nb.txt".to_string())
        );
        for value in [
            "form-data; filename=\"a.txt\"; name=file",
            "form-data; filename*=iso-8859-1''na%EFve.txt",
            "form-data; filename*=utf-8''bad%G1",
            "form-data; filename*=utf-8''cut%C",
            "form-data; filename*=utf-8''%FF",
            "form-data; filename*=na%C3%AFve.txt",
            "form-data; name=\"note; filename*=utf-8''decoy\"",
        ] {
            assert_eq!(extended_file_name(value), None, "{value}");
        }
    }

    /// Go's uploader names a non-ASCII file with `filename*`; the part is
    /// still found as the file, after a part without a filename.
    #[tokio::test]
    async fn http_multipart_reads_the_extended_filename() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = "na\u{ef}ve chunk bytes ".repeat(64);
        let gzipped = try_gzip_data(payload.as_bytes()).unwrap();
        let mut body = b"--b\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\nx\r\n\
--b\r\nContent-Disposition: form-data; filename*=utf-8''na%C3%AFve.txt; name=file\r\n\
Content-Encoding: gzip\r\n\r\n"
            .to_vec();
        body.extend_from_slice(&gzipped);
        body.extend_from_slice(b"\r\n--b--\r\n");
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,6e7a0c29{TEST_COOKIE:08x}"))
            .header(header::CONTENT_TYPE, "multipart/form-data; boundary=b")
            .header(
                CONTENT_CRC32C_HEADER,
                encode_content_crc32c(crc32c::crc32c(payload.as_bytes())),
            )
            .body(Body::from(body))
            .unwrap();
        let response = super::super::volume_server::build_admin_router(state)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    /// Upload data grows to the length the request announced and no further,
    /// as Go's util.ReadUpTo grows its buffer.
    #[test]
    fn test_extend_upload_data_follows_the_announced_length() {
        const MIB: usize = 1 << 20;
        // (case, body length, announced length or 0, capacity it ends in)
        for (name, body, expect, want) in [
            ("as announced", 3 * MIB + 17, 3 * MIB + 17, 3 * MIB + 17),
            (
                "past the eager buffer",
                8 * MIB + 5,
                8 * MIB + 5,
                8 * MIB + 5,
            ),
            // A multipart part inside its request.
            (
                "part of the announced length",
                3 * MIB,
                3 * MIB + 200,
                3 * MIB + 200,
            ),
            // Announced too short: the rest is still read, the buffer doubling.
            ("longer than announced", 3 * MIB, MIB, 4 * MIB),
            ("no announced length", 4 * MIB, 0, 4 * MIB),
        ] {
            let source = vec![7u8; body];
            let mut data = upload_buffer(expect);
            for piece in source.chunks(64 << 10) {
                extend_upload_data(&mut data, piece, expect);
            }
            assert_eq!(data, source, "{name}");
            assert_eq!(data.capacity(), want, "{name}");
        }
    }

    fn stored_upload(state: &Arc<VolumeServerState>, id: u64) -> Result<Vec<u8>, String> {
        let store = state.store.read().unwrap();
        let (_, volume) = store.find_volume(VolumeId(1)).unwrap();
        let mut stored = Needle {
            id: NeedleId(id),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        };
        volume
            .read_needle(&mut stored)
            .map(|_| stored.data)
            .map_err(|e| e.to_string())
    }

    fn upload_form(data: &[u8]) -> Vec<u8> {
        let mut body =
            b"--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"chunk.bin\"\r\n\
Content-Type: application/octet-stream\r\n\r\n"
                .to_vec();
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n--b--\r\n");
        body
    }

    /// Posts `body` in 7 KiB pieces, announcing its length when `announced`,
    /// and with an error in place of the last piece when `broken`.
    async fn post_in_pieces(
        state: &Arc<VolumeServerState>,
        id: u64,
        multipart: bool,
        body: Vec<u8>,
        announced: bool,
        broken: bool,
    ) -> Response {
        use tower::ServiceExt;
        let length = body.len();
        let mut pieces: Vec<Result<Vec<u8>, std::io::Error>> = body
            .chunks(7 << 10)
            .map(|piece| Ok(piece.to_vec()))
            .collect();
        if broken {
            *pieces.last_mut().unwrap() = Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "client went away",
            ));
        }
        let mut request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
            .header(
                header::CONTENT_TYPE,
                if multipart {
                    "multipart/form-data; boundary=b"
                } else {
                    "application/octet-stream"
                },
            );
        if announced {
            request = request.header(header::CONTENT_LENGTH, length);
        }
        let request = request
            .body(Body::from_stream(futures::stream::iter(pieces)))
            .unwrap();
        super::super::volume_server::build_admin_router(state.clone())
            .oneshot(request)
            .await
            .unwrap()
    }

    /// A body that arrives in pieces, with or without a length, is stored whole.
    #[tokio::test]
    async fn http_upload_reads_a_body_that_arrives_in_pieces() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload: Vec<u8> = (0..300_000u32).map(|i| (i * 7 % 251) as u8).collect();
        let mut id = 0x6e7a_0d00u64;
        for multipart in [false, true] {
            for announced in [true, false] {
                id += 1;
                let body = if multipart {
                    upload_form(&payload)
                } else {
                    payload.clone()
                };
                let response = post_in_pieces(&state, id, multipart, body, announced, false).await;
                let case = format!("multipart {multipart}, length announced {announced}");
                assert_eq!(response.status(), StatusCode::CREATED, "{case}");
                assert_eq!(
                    stored_upload(&state, id).as_deref(),
                    Ok(&payload[..]),
                    "{case}"
                );
            }
        }
    }

    /// A body the client stops sending fails the write, and nothing is stored,
    /// in a multipart form too, where the parts are read as the body arrives.
    #[tokio::test]
    async fn http_upload_fails_when_the_body_cannot_be_read() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = vec![9u8; 100_000];
        for (id, multipart) in [(0x6e7a_0d11u64, false), (0x6e7a_0d12, true)] {
            let body = if multipart {
                upload_form(&payload)
            } else {
                payload.clone()
            };
            let response = post_in_pieces(&state, id, multipart, body, true, true).await;
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "multipart {multipart}"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(
                body.contains("read body:") && body.contains("client went away"),
                "multipart {multipart}: {body}"
            );
            assert!(stored_upload(&state, id).is_err(), "multipart {multipart}");
        }
    }

    /// A form that ends inside its file part, or holds no part, stores nothing,
    /// as in Go. One cut after the file part has the whole file.
    #[tokio::test]
    async fn http_upload_refuses_a_form_without_a_whole_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload = vec![5u8; 20_000];
        let form = upload_form(&payload);
        let mut trailing = form[..form.len() - 4].to_vec();
        trailing.extend_from_slice(b"\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\ncut");
        for (id, name, body, stored) in [
            (
                0x6e7a_0d31u64,
                "cut inside the file part",
                form[..10_000].to_vec(),
                false,
            ),
            (
                0x6e7a_0d32,
                "cut inside the part headers",
                form[..20].to_vec(),
                false,
            ),
            (0x6e7a_0d33, "no part", b"--b--\r\n".to_vec(), false),
            (0x6e7a_0d34, "cut inside a later field", trailing, true),
        ] {
            let response = post_in_pieces(&state, id, true, body, true, false).await;
            let want = if stored {
                StatusCode::CREATED
            } else {
                StatusCode::BAD_REQUEST
            };
            assert_eq!(response.status(), want, "{name}");
            let found = stored_upload(&state, id);
            if stored {
                assert_eq!(found.as_deref(), Ok(&payload[..]), "{name}");
            } else {
                assert!(found.is_err(), "{name}");
            }
        }
    }

    /// Posts a multipart `body` in pieces of `piece` bytes that each arrive
    /// after a wait, with an error after the last piece when `broken`, and
    /// returns the response's status and text.
    async fn post_form_paced(
        state: &Arc<VolumeServerState>,
        id: u64,
        body: &[u8],
        piece: usize,
        broken: bool,
    ) -> (StatusCode, String) {
        use futures::StreamExt;
        use tower::ServiceExt;
        let mut pieces: Vec<Result<Vec<u8>, std::io::Error>> =
            body.chunks(piece).map(|piece| Ok(piece.to_vec())).collect();
        if broken {
            pieces.push(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "client went away",
            )));
        }
        let pieces = futures::stream::iter(pieces).then(|piece| async move {
            tokio::task::yield_now().await;
            piece
        });
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
            .header(header::CONTENT_TYPE, "multipart/form-data; boundary=b")
            .body(Body::from_stream(pieces))
            .unwrap();
        let response = super::super::volume_server::build_admin_router(state.clone())
            .oneshot(request)
            .await
            .unwrap();
        let status = response.status();
        let text = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&text).into_owned())
    }

    /// A delimiter line after the needle's data that multer cannot read on
    /// refuses the write: Go takes some for no delimiter at all. A malformed
    /// part after a whole delimiter line ends the parts, as in Go. Delivered
    /// whole, and in pieces that split the delimiters.
    #[tokio::test]
    async fn http_upload_refuses_a_delimiter_line_after_the_data() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        let payload: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        let form = upload_form(&payload);
        let data_end = form.len() - b"\r\n--b--\r\n".len();
        let first_part = |part: &[u8]| {
            [
                &b"--b\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\n"[..],
                part,
            ]
            .concat()
        };
        let mut id = 0x6e7a_0d40u64;
        for piece in [7 << 10, 3] {
            // (case, the needle's data part, what follows it, stored)
            for (name, part, rest, stored) in [
                ("closed", &form[..data_end], &b"\r\n--b--\r\n"[..], true),
                (
                    "not a delimiter",
                    &form[..data_end],
                    &b"\r\n--b!!"[..],
                    false,
                ),
                (
                    "not a delimiter, a later one",
                    &form[..data_end],
                    &b"\r\n--b!!more\r\n--b--\r\n"[..],
                    false,
                ),
                (
                    "body ends at the delimiter",
                    &form[..data_end],
                    &b"\r\n--b"[..],
                    false,
                ),
                (
                    "body ends in the next headers",
                    &form[..data_end],
                    &b"\r\n--b\r\nContent-Dispo"[..],
                    false,
                ),
                (
                    "malformed next headers",
                    &form[..data_end],
                    &b"\r\n--b\r\nno colon here\r\n\r\nmore"[..],
                    true,
                ),
                // The first part's data stands when no part has a filename.
                (
                    "first part, not a delimiter",
                    &first_part(&payload),
                    &b"\r\n--b!!"[..],
                    false,
                ),
                (
                    "first part, closed",
                    &first_part(&payload),
                    &b"\r\n--b--\r\n"[..],
                    true,
                ),
            ] {
                id += 1;
                let body = [part, rest].concat();
                let (status, text) = post_form_paced(&state, id, &body, piece, false).await;
                let case = format!("{name}, in pieces of {piece}: {text}");
                let found = stored_upload(&state, id);
                if stored {
                    assert_eq!(status, StatusCode::CREATED, "{case}");
                    assert_eq!(found.as_deref(), Ok(&payload[..]), "{case}");
                } else {
                    assert_eq!(status, StatusCode::BAD_REQUEST, "{case}");
                    assert!(found.is_err(), "{case}");
                }
            }
        }
    }

    /// The body past the parts is read without keeping it: one that then
    /// fails or runs past the limit fails the write, after a closed form or a
    /// malformed part alike; one that ends well stores the file.
    #[tokio::test]
    async fn http_upload_reads_the_body_past_the_parts() {
        let payload = vec![5u8; 100];
        let form = upload_form(&payload);
        let malformed = [
            &form[..form.len() - b"--\r\n".len()],
            &b"\r\nno colon here\r\n\r\n"[..],
        ]
        .concat();
        // (case, file size limit, length of the body past the form, whether
        // the body fails at its end, the message of a refusal)
        let cases = [
            ("body fails", 0, 64 << 10, true, Some("client went away")),
            (
                "body past the limit",
                1024,
                1024 + UPLOAD_BODY_OVERHEAD + 1,
                false,
                Some("file over the limited 1024 bytes"),
            ),
            ("body ends well", 0, 64 << 10, false, None),
        ];
        let mut id = 0x6e7a_0d50u64;
        for (form_case, form) in [("closed form", &form), ("malformed part", &malformed)] {
            for (name, limit, tail, broken, refusal) in cases {
                let tmp = tempfile::TempDir::new().unwrap();
                let mut state = volume_test_state(&tmp);
                Arc::get_mut(&mut state).unwrap().file_size_limit_bytes = limit;
                id += 1;
                let mut body = form.clone();
                body.resize(body.len() + tail, b'x');
                let (status, text) = post_form_paced(&state, id, &body, 7 << 10, broken).await;
                let case = format!("{form_case}, {name}: {text}");
                match refusal {
                    Some(refusal) => {
                        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}");
                        assert!(text.contains(refusal), "{case}");
                        assert!(stored_upload(&state, id).is_err(), "{case}");
                    }
                    None => {
                        assert_eq!(status, StatusCode::CREATED, "{case}");
                        assert_eq!(
                            stored_upload(&state, id).as_deref(),
                            Ok(&payload[..]),
                            "{case}"
                        );
                    }
                }
            }
        }
    }

    /// A body past the file size limit and the allowance for multipart framing
    /// is refused while it is read.
    #[tokio::test]
    async fn http_upload_over_the_body_limit_is_refused() {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().file_size_limit_bytes = 1024;
        let payload = vec![3u8; 1024 + UPLOAD_BODY_OVERHEAD + 1];
        for (id, multipart) in [(0x6e7a_0d21u64, false), (0x6e7a_0d22, true)] {
            let body = if multipart {
                upload_form(&payload)
            } else {
                payload.clone()
            };
            let response = post_in_pieces(&state, id, multipart, body, false, false).await;
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "multipart {multipart}"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert!(
                String::from_utf8_lossy(&body).contains("file over the limited 1024 bytes"),
                "multipart {multipart}"
            );
            assert!(stored_upload(&state, id).is_err(), "multipart {multipart}");
        }
    }

    /// The primary forwards the client's CRC32C so the replica checks it too.
    #[tokio::test]
    async fn http_replica_gets_the_content_crc32c() {
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().self_url = "127.0.0.1:8080".to_string();
        state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();
        let forwarded = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = forwarded.clone();
        let peer = axum::Router::new().fallback(move |headers: HeaderMap| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(
                    headers
                        .get(CONTENT_CRC32C_HEADER)
                        .map(|v| v.to_str().unwrap().to_string()),
                );
                (StatusCode::CREATED, "{}")
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

        let payload = "compressible replica text ".repeat(64);
        let crc = encode_content_crc32c(crc32c::crc32c(payload.as_bytes()));
        for (id, sent) in [(0x6e7a_0c26u64, Some(crc.as_str())), (0x6e7a_0c27, None)] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri(format!("/1,{id:x}{TEST_COOKIE:08x}"))
                .header(header::CONTENT_TYPE, "text/plain");
            if let Some(crc) = sent {
                request = request.header(CONTENT_CRC32C_HEADER, crc);
            }
            let response = super::super::volume_server::build_admin_router(state.clone())
                .oneshot(request.body(Body::from(payload.clone())).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
        }
        assert_eq!(*forwarded.lock().unwrap(), vec![Some(crc.clone()), None]);
        peer_server.abort();
    }

    /// A rotated JPEG goes to the replica with the CRC32C of the rewritten
    /// bytes, as Go's replicaContentCrc32c sends.
    #[tokio::test]
    async fn http_replica_gets_the_crc32c_of_a_rotated_jpeg() {
        use crate::storage::super_block::ReplicaPlacement;
        use tower::ServiceExt;

        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        let s = Arc::get_mut(&mut state).unwrap();
        s.self_url = "127.0.0.1:8080".to_string();
        s.fix_jpg_orientation = true;
        state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_replica_placement(ReplicaPlacement::from_string("001").unwrap())
            .unwrap();
        let forwarded = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = forwarded.clone();
        let peer = axum::Router::new().fallback(move |headers: HeaderMap| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(
                    headers
                        .get(CONTENT_CRC32C_HEADER)
                        .map(|v| v.to_str().unwrap().to_string()),
                );
                (StatusCode::CREATED, "{}")
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let peer_server = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
        *state.current_master_url.write().await = spawn_replica_master(peer_addr).await;

        let mut encoded = std::io::Cursor::new(Vec::new());
        image::DynamicImage::ImageRgba8(image::RgbaImage::new(3, 2))
            .write_to(&mut encoded, image::ImageFormat::Jpeg)
            .unwrap();
        let exif: &[u8] =
            b"Exif\0\0MM\0\x2a\0\0\0\x08\0\x01\x01\x12\0\x03\0\0\0\x01\0\x03\0\0\0\0\0\0";
        let mut tagged = vec![0xFF, 0xD8, 0xFF, 0xE1, 0, exif.len() as u8 + 2];
        tagged.extend_from_slice(exif);
        tagged.extend_from_slice(&encoded.into_inner()[2..]);
        let rotated = crate::images::fix_jpg_orientation(&tagged).await;
        assert_ne!(rotated, tagged);

        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/1,6e7a0c2a{TEST_COOKIE:08x}"))
            .header(header::CONTENT_TYPE, "image/jpeg")
            .header(
                CONTENT_CRC32C_HEADER,
                encode_content_crc32c(crc32c::crc32c(&tagged)),
            )
            .body(Body::from(tagged))
            .unwrap();
        let response = super::super::volume_server::build_admin_router(state)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(
            *forwarded.lock().unwrap(),
            vec![Some(encode_content_crc32c(crc32c::crc32c(&rotated)))]
        );
        peer_server.abort();
    }

    #[tokio::test]
    async fn http_version1_volume_fixes_the_orientation_of_a_gzipped_jpeg() {
        use crate::storage::volume::VolumeSpec;
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().fix_jpg_orientation = true;
        let spec = VolumeSpec {
            version: VERSION_1,
            ..Default::default()
        };
        state
            .store
            .write()
            .unwrap()
            .add_volume(VolumeId(2), DiskType::HardDrive, &spec)
            .unwrap();
        let mut encoded = std::io::Cursor::new(Vec::new());
        image::DynamicImage::ImageRgba8(image::RgbaImage::new(3, 2))
            .write_to(&mut encoded, image::ImageFormat::Jpeg)
            .unwrap();
        let exif: &[u8] =
            b"Exif\0\0MM\0\x2a\0\0\0\x08\0\x01\x01\x12\0\x03\0\0\0\x01\0\x03\0\0\0\0\0\0";
        let mut tagged = vec![0xFF, 0xD8, 0xFF, 0xE1, 0, exif.len() as u8 + 2];
        tagged.extend_from_slice(exif);
        tagged.extend_from_slice(&encoded.into_inner()[2..]);
        let response = super::super::volume_server::build_admin_router(state.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/2,6e7a0c14{TEST_COOKIE:08x}"))
                    .header(header::CONTENT_TYPE, "image/jpeg")
                    .header(header::CONTENT_ENCODING, "gzip")
                    .body(Body::from(try_gzip_data(&tagged).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(2))
            .unwrap()
            .1;
        let mut stored = Needle {
            id: NeedleId(0x6e7a_0c14),
            cookie: Cookie(TEST_COOKIE),
            ..Needle::default()
        };
        volume.read_needle(&mut stored).unwrap();
        assert!(stored.data == crate::images::fix_jpg_orientation(&tagged).await);
        assert!(stored.data != tagged);
    }

    #[tokio::test]
    async fn http_orientation_fix_follows_the_filename() {
        use tower::ServiceExt;
        let tmp = tempfile::TempDir::new().unwrap();
        let mut state = volume_test_state(&tmp);
        Arc::get_mut(&mut state).unwrap().fix_jpg_orientation = true;
        let volume = state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let mut encoded = std::io::Cursor::new(Vec::new());
        image::DynamicImage::ImageRgba8(image::RgbaImage::new(3, 2))
            .write_to(&mut encoded, image::ImageFormat::Jpeg)
            .unwrap();
        let exif: &[u8] =
            b"Exif\0\0MM\0\x2a\0\0\0\x08\0\x01\x01\x12\0\x03\0\0\0\x01\0\x03\0\0\0\0\0\0";
        let mut tagged = vec![0xFF, 0xD8, 0xFF, 0xE1, 0, exif.len() as u8 + 2];
        tagged.extend_from_slice(exif);
        tagged.extend_from_slice(&encoded.into_inner()[2..]);
        let upload = |id: u64, suffix: &'static str, filename: &'static str, body: Vec<u8>| {
            let (state, volume) = (state.clone(), volume.clone());
            async move {
                let response = super::super::volume_server::build_admin_router(state)
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri(format!("/1,{id:x}{TEST_COOKIE:08x}{suffix}"))
                            .header(header::CONTENT_TYPE, "application/octet-stream")
                            .header(
                                header::CONTENT_DISPOSITION,
                                format!("attachment; filename=\"{filename}\""),
                            )
                            .body(Body::from(body))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::CREATED,
                    "{suffix} {filename}"
                );
                let mut stored = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(TEST_COOKIE),
                    ..Needle::default()
                };
                volume.read_needle(&mut stored).unwrap();
                stored.data
            }
        };
        let rotated = upload(0x6e7a_0c10, "", "photo.jpg", tagged.clone()).await;
        assert_ne!(rotated, tagged);
        assert_eq!(
            upload(0x6e7a_0c11, ".jpg", "photo.png", tagged.clone()).await,
            tagged
        );
        assert_eq!(
            upload(0x6e7a_0c12, "?type=replicate", "photo.jpg", tagged.clone()).await,
            rotated
        );
        assert_eq!(
            upload(0x6e7a_0c13, "?type=replicate", "photo.jpg", rotated.clone()).await,
            rotated
        );
    }

    #[tokio::test]
    async fn http_multipart_replica_refusal_is_not_marked() {
        use tower::ServiceExt;
        for field_first in [true, false] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            let volume = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            volume.set_read_only().unwrap();
            let before = volume.dat_file_size().unwrap();
            let field =
                "--boundary\r\nContent-Disposition: form-data; name=\"type\"\r\n\r\nreplicate\r\n";
            let file = "--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"data.bin\"\r\nContent-Type: application/octet-stream\r\n\r\nreplica bytes\r\n";
            let body = if field_first {
                format!("{field}{file}--boundary--\r\n")
            } else {
                format!("{file}{field}--boundary--\r\n")
            };
            let response = super::super::volume_server::build_admin_router(state)
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{:x}{TEST_COOKIE:08x}", 0x6e7a_0c04u64))
                        .header(
                            header::CONTENT_TYPE,
                            "multipart/form-data; boundary=boundary",
                        )
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            assert!(response.headers().get("x-seaweed-write-outcome").is_none());
            assert_eq!(volume.dat_file_size().unwrap(), before);
        }
    }

    #[tokio::test]
    async fn http_write_errors_without_no_append_proof_are_not_marked() {
        use tower::ServiceExt;
        for query in [
            "",
            "?fsync=true",
            "?type=replicate",
            "?type=%72eplicate",
            "?%74ype=replicate",
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            let volume = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let id = 0x6e7a_0c02u64;
            if query.is_empty() {
                // This error is injected after the append. Its error variant
                // cannot prove a safe retry, even if rollback later succeeds.
                volume.fail_append_for_test(&[NeedleId(id)]);
            } else {
                volume.set_read_only().unwrap();
            }
            let response = super::super::volume_server::build_admin_router(state)
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/1,{id:x}{TEST_COOKIE:08x}{query}"))
                        .body(Body::from("kv-http-bytes"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                if query.is_empty() {
                    StatusCode::INTERNAL_SERVER_ERROR
                } else {
                    StatusCode::CONFLICT
                },
                "{query}"
            );
            assert!(
                response.headers().get("x-seaweed-write-outcome").is_none(),
                "{query}"
            );
        }
    }

    /// A write queued behind another write's fsync is not indexed yet, so a
    /// replicate delete of it finds nothing. The delete cancels the write, so
    /// it is taken back when it lands instead of reviving the needle on this
    /// copy alone, even when its handler was dropped while it waited in the
    /// durable queue. A plain delete on an unreplicated volume that finds
    /// nothing leaves the write alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn test_replicate_delete_cancels_a_queued_write() {
        use crate::server::write_queue::{SyncBatchOption, WriteQueue};
        use crate::storage::volume::VolumeError;
        use std::time::{Duration, Instant};

        for (id, fsync, query, abandon) in [
            (0x6e7a_0c01u64, false, "?type=replicate", false),
            (0x6e7a_0c02, true, "?type=replicate", false),
            (0x6e7a_0c03, true, "?type=replicate", true),
            (0x6e7a_0c04, false, "", false),
            (0x6e7a_0c05, false, "?%74ype=replicat%65", false),
        ] {
            let replicate = !query.is_empty();
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            assert!(
                state
                    .write_queue
                    .set(WriteQueue::new(
                        state.clone(),
                        128,
                        SyncBatchOption::default()
                    ))
                    .is_ok()
            );
            let vol = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let held = vol.sync_lock_for_test();

            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                data: b"late write".to_vec(),
                data_size: 10,
                ..Needle::default()
            };
            n.checksum = CRC::new(&n.data);
            let write = tokio::spawn({
                let state = state.clone();
                async move { write_tracked_needle(&state, n, fsync, 0).await }
            });
            let deadline = Instant::now() + Duration::from_secs(10);
            while vol.pending_writes_for_test(NeedleId(id)) == 0 {
                assert!(Instant::now() < deadline, "the write never registered");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }

            let path = format!("/1,{:x}{:08x}{}", id, TEST_COOKIE, query);
            assert_eq!(send_delete(&state, &path).await, StatusCode::NOT_FOUND);
            if abandon {
                write.abort();
                drop(held);
                while vol.pending_writes_for_test(NeedleId(id)) > 0 {
                    assert!(Instant::now() < deadline, "the queued write never settled");
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            } else {
                drop(held);
                let written = write.await.unwrap();
                if replicate {
                    assert!(matches!(written, Err(VolumeError::Deleted)), "{id:x}");
                } else {
                    assert!(matches!(written, Ok(Ok(_))), "{id:x}");
                }
                assert_eq!(vol.pending_writes_for_test(NeedleId(id)), 0);
            }

            let read = vol.read_needle(&mut Needle {
                id: NeedleId(id),
                ..Needle::default()
            });
            if replicate {
                assert!(read.is_err(), "{id:x}: the cancelled write is live");
            } else {
                assert!(read.is_ok(), "{id:x}: {read:?}");
            }
        }
    }

    /// An upload whose handler is dropped while it waits for an earlier write
    /// of its id (a client that disconnected while its replicas are being
    /// written) still lands once that write returns, inline and through the
    /// write queue, and its tracking ends with it. The upload's charge stays
    /// with the body until the write no longer carries it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_upload_dropped_while_waiting_for_an_earlier_write_still_lands() {
        use crate::server::write_queue::{SyncBatchOption, WriteQueue};
        use std::time::{Duration, Instant};

        for fsync in [false, true] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            assert!(
                state
                    .write_queue
                    .set(WriteQueue::new(
                        state.clone(),
                        128,
                        SyncBatchOption::default()
                    ))
                    .is_ok()
            );
            let vol = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let id = NeedleId(0x6e7a_0d01);
            let mut n = Needle {
                id,
                cookie: Cookie(TEST_COOKIE),
                data: b"after the drop".to_vec(),
                data_size: 14,
                ..Needle::default()
            };
            n.checksum = CRC::new(&n.data);
            let earlier = vol.track_pending_write(&n);

            let write = tokio::spawn({
                let state = state.clone();
                async move { write_tracked_needle(&state, n, fsync, 14).await }
            });
            let deadline = Instant::now() + Duration::from_secs(10);
            while vol.pending_writes_for_test(id) < 2 {
                assert!(
                    Instant::now() < deadline,
                    "fsync={fsync}: the write never registered"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(
                !write.is_finished(),
                "fsync={fsync}: the write did not wait"
            );
            write.abort();
            assert!(write.await.unwrap_err().is_cancelled());
            assert_eq!(
                state.inflight_upload_bytes.load(Ordering::Relaxed),
                14,
                "fsync={fsync}: the charge left with the handler, not the body"
            );
            drop(earlier);

            loop {
                let mut got = Needle {
                    id,
                    ..Needle::default()
                };
                let read = vol.read_needle(&mut got);
                if read.is_ok()
                    && vol.pending_writes_for_test(id) == 0
                    && state.inflight_upload_bytes.load(Ordering::Relaxed) == 0
                {
                    assert_eq!(got.data, b"after the drop", "fsync={fsync}");
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "fsync={fsync}: the dropped upload never landed: {read:?}, {} pending, {} charged",
                    vol.pending_writes_for_test(id),
                    state.inflight_upload_bytes.load(Ordering::Relaxed)
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    /// A handler dropped after it handed its body to the write keeps the
    /// upload's place in the intake until the write is done, inline and
    /// through the write queue.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_dropped_upload_keeps_its_intake_place_until_written() {
        use crate::server::upload_intake::UPLOAD_INTAKE_MIN_WINDOW;
        use crate::server::write_queue::{SyncBatchOption, WriteQueue};
        use crate::storage::volume::needle_write_hook;
        use std::future::Future;
        use std::sync::Barrier;
        use std::task::{Context, Waker};
        use std::time::Duration;

        for (fsync, id) in [(false, 0x6e7a_0d10u64), (true, 0x6e7a_0d13)] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            assert!(
                state
                    .write_queue
                    .set(WriteQueue::new(
                        state.clone(),
                        128,
                        SyncBatchOption::default()
                    ))
                    .is_ok()
            );
            let vol = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let needle = |data: &[u8]| {
                let mut n = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(TEST_COOKIE),
                    data: data.to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                n.checksum = CRC::new(&n.data);
                n
            };
            let in_append = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));
            let _hook = needle_write_hook::register(NeedleId(id), {
                let in_append = in_append.clone();
                let release = release.clone();
                move |_| {
                    in_append.wait();
                    release.wait();
                }
            });
            let earlier = vol.track_pending_write(&needle(b"earlier"));
            let upload = needle(b"the upload");
            let incoming = vol.track_incoming_write(&upload);
            let charge = Arc::new(UploadCharge {
                state: state.clone(),
                bytes: 0,
                intake: Default::default(),
                turn: Default::default(),
                received: Arc::default(),
            });
            let ticket = state.upload_intakes.enter(VolumeId(1), |_| true).await;
            ticket.body_read();
            let _ = charge.intake.set(ticket);
            let mut others = Vec::new();
            for _ in 1..UPLOAD_INTAKE_MIN_WINDOW {
                others.push(state.upload_intakes.enter(VolumeId(1), |_| true).await);
            }
            let mut write = Box::pin(write_upload_needle(
                &state,
                VolumeId(1),
                upload,
                fsync,
                incoming,
                charge,
            ));
            assert!(
                write
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            drop(write);

            let waiting = state.clone();
            let next =
                tokio::spawn(
                    async move { waiting.upload_intakes.enter(VolumeId(1), |_| true).await },
                );
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(state.upload_intakes.waiters(VolumeId(1)), 1);
            drop(earlier);
            let barrier = in_append.clone();
            tokio::task::spawn_blocking(move || barrier.wait())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let let_in_during_write = next.is_finished();
            let barrier = release.clone();
            tokio::task::spawn_blocking(move || barrier.wait())
                .await
                .unwrap();
            assert!(
                !let_in_during_write,
                "fsync={fsync}: let in during the write"
            );
            let next = tokio::time::timeout(Duration::from_secs(10), next)
                .await
                .unwrap()
                .unwrap();
            // A slow fsync can outlast the next upload's wait, which then lets
            // it in past the window until the write gives its place back.
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while state.upload_intakes.admitted(VolumeId(1)) != UPLOAD_INTAKE_MIN_WINDOW
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(
                state.upload_intakes.admitted(VolumeId(1)),
                UPLOAD_INTAKE_MIN_WINDOW,
                "fsync={fsync}: the write kept its place after it was done"
            );
            drop((next, others));
        }
    }

    /// An upload enters the volume when it is handed to its write, not when
    /// the task carrying the write first runs: a write of the same id that
    /// enters after the hand-off waits for the upload, inline and through
    /// the write queue.
    #[tokio::test]
    async fn test_upload_enters_when_handed_to_its_write() {
        use crate::server::write_queue::{SyncBatchOption, WriteQueue};
        use std::future::Future;
        use std::task::{Context, Waker};

        for fsync in [false, true] {
            let tmp = tempfile::TempDir::new().unwrap();
            let state = volume_test_state(&tmp);
            assert!(
                state
                    .write_queue
                    .set(WriteQueue::new(
                        state.clone(),
                        128,
                        SyncBatchOption::default()
                    ))
                    .is_ok()
            );
            let vol = state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .unwrap()
                .1;
            let needle = |data: &[u8]| {
                let mut n = Needle {
                    id: NeedleId(0x6e7a_0d02),
                    cookie: Cookie(TEST_COOKIE),
                    data: data.to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                n.checksum = CRC::new(&n.data);
                n
            };
            let earlier = vol.track_pending_write(&needle(b"earlier"));
            let upload = needle(b"the upload");
            let incoming = vol.track_incoming_write(&upload);
            let charge = Arc::new(UploadCharge {
                state: state.clone(),
                bytes: 0,
                intake: Default::default(),
                turn: Default::default(),
                received: Arc::default(),
            });
            // Handed off but not run: this test's runtime has one thread, and
            // nothing has yielded to the task carrying the write yet.
            let mut write = Box::pin(write_upload_needle(
                &state,
                VolumeId(1),
                upload,
                fsync,
                incoming,
                charge,
            ));
            assert!(
                write
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            let mut later = vol.track_pending_write(&needle(b"later"));
            drop(earlier);
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                later.wait_for_earlier_writes(),
            )
            .await
            .unwrap();
            let mut got = Needle {
                id: NeedleId(0x6e7a_0d02),
                ..Needle::default()
            };
            assert!(
                vol.read_needle(&mut got).is_ok(),
                "fsync={fsync}: the later write did not wait for the upload"
            );
            assert_eq!(got.data, b"the upload", "fsync={fsync}");
            assert!(write.await.unwrap().is_ok(), "fsync={fsync}");
        }
    }

    /// Issue #801: an fsync upload takes the per-volume worker so its sync is
    /// shared across the batch (Go's `writeNeedle2` split); a non-fsync write,
    /// or an fsync write landing while the server is stopping, takes the
    /// synchronous path instead.
    #[tokio::test]
    async fn test_write_upload_needle_routes_fsync_to_queue() {
        let tmp = tempfile::TempDir::new().unwrap();
        let state = volume_test_state(&tmp);
        assert!(
            state
                .write_queue
                .set(crate::server::write_queue::WriteQueue::new(
                    state.clone(),
                    128,
                    crate::server::write_queue::SyncBatchOption::default(),
                ))
                .is_ok()
        );
        let queue = state.write_queue.get().unwrap();

        let needle = |id: u64| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(TEST_COOKIE),
                data: vec![id as u8; 8],
                data_size: 8,
                ..Needle::default()
            };
            n.checksum = CRC::new(&n.data);
            n
        };

        write_tracked_needle(&state, needle(0x6e7a_0b01), true, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queue.submits_for_test(), 1);

        write_tracked_needle(&state, needle(0x6e7a_0b02), false, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queue.submits_for_test(), 1);

        *state.is_stopping.write().unwrap() = true;
        write_tracked_needle(&state, needle(0x6e7a_0b03), true, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queue.submits_for_test(), 1);
    }
}
