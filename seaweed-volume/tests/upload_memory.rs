//! How much memory a write holds against the Content-Length the upload limit
//! charges it.
//!
//! This binary counts every allocation the process makes, so it holds one
//! test only: a second test running alongside would count in the first.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use seaweed_volume::security::{Guard, SigningKey};
use seaweed_volume::server::volume_server::{VolumeServerState, build_admin_router};
use seaweed_volume::storage::needle_map::NeedleMapKind;
use seaweed_volume::storage::store::Store;
use seaweed_volume::storage::types::{DiskType, VolumeId};
use seaweed_volume::storage::volume::VolumeSpec;

/// The system allocator, counting the bytes allocated and not yet freed and
/// the most of them at any one time.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    let live = LIVE.fetch_add(by, Ordering::SeqCst) + by;
    PEAK.fetch_max(live, Ordering::SeqCst);
}

// SAFETY: every call is passed to the system allocator unchanged, with the
// caller's own guarantees; the counting only reads the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout, as GlobalAlloc::alloc requires.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout, as GlobalAlloc::alloc_zeroed requires.
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        // SAFETY: p came from System with this layout, as the caller guarantees.
        unsafe { System.dealloc(p, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
    }

    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: p came from System with this layout, and new_size is valid
        // for it, as the caller guarantees.
        let q = unsafe { System.realloc(p, layout, new_size) };
        if !q.is_null() {
            // Counted as growing or shrinking in place, the cheapest a
            // realloc can be (glibc remaps a large block without copying).
            if new_size > layout.size() {
                grew(new_size - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Ordering::SeqCst);
            }
        }
        q
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn test_state(dir: &std::path::Path) -> Arc<VolumeServerState> {
    let dir = dir.to_str().unwrap();
    let mut store = Store::new(NeedleMapKind::InMemory);
    store
        .add_location(
            dir,
            dir,
            10,
            DiskType::HardDrive,
            seaweed_volume::config::MinFreeSpace::Percent(1.0),
            Vec::new(),
        )
        .expect("failed to add location");
    store
        .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
        .expect("failed to create volume");
    let guard = Guard::new(&[], SigningKey(vec![]), 0, SigningKey(vec![]), 0);
    Arc::new(VolumeServerState {
        store: RwLock::new(store),
        guard: RwLock::new(guard),
        is_stopping: RwLock::new(false),
        maintenance: std::sync::atomic::AtomicBool::new(false),
        state_version: std::sync::atomic::AtomicU32::new(0),
        concurrent_upload_limit: 0,
        concurrent_download_limit: 0,
        inflight_upload_data_timeout: std::time::Duration::from_secs(60),
        inflight_download_data_timeout: std::time::Duration::from_secs(60),
        inflight_upload_bytes: std::sync::atomic::AtomicI64::new(0),
        inflight_download_bytes: std::sync::atomic::AtomicI64::new(0),
        upload_notify: tokio::sync::Notify::new(),
        upload_intakes: Default::default(),
        upload_pace: seaweed_volume::server::upload_pace::UploadPace::default(),
        memory_pressure: Default::default(),
        download_notify: tokio::sync::Notify::new(),
        data_center: String::new(),
        rack: String::new(),
        file_size_limit_bytes: 0,
        maintenance_byte_per_second: 0,
        vacuum_commit_slots: None,
        vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
        is_heartbeating: std::sync::atomic::AtomicBool::new(true),
        ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
        ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
        tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
        volume_copies_in_flight: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
        ec_decode_tail_notify: tokio::sync::Notify::new(),
        has_master: false,
        pre_stop_seconds: 0,
        volume_state_notify: tokio::sync::Notify::new(),
        write_queue: std::sync::OnceLock::new(),
        read_mode: seaweed_volume::config::ReadMode::Local,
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
        metrics_runtime: std::sync::RwLock::new(
            seaweed_volume::server::volume_server::RuntimeMetricsConfig::default(),
        ),
        metrics_notify: tokio::sync::Notify::new(),
        fix_jpg_orientation: false,
        has_slow_read: false,
        read_buffer_size_bytes: 1024 * 1024,
        security_file: String::new(),
        cli_white_list: vec![],
        state_file_path: String::new(),
    })
}

/// Bytes no compressor can shrink, from a fixed-seed xorshift.
fn incompressible(len: usize) -> Vec<u8> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn multipart(boundary: &str, filename: &str, data: &[u8]) -> Vec<u8> {
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
    )
    .into_bytes();
    body.extend_from_slice(data);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

/// Posts `body` to a server listening on `addr` and returns the response's
/// status and the most bytes the process held at once beyond what it held
/// before. The client writes from a buffer allocated before the count starts,
/// so what the count sees is the server's.
async fn peak_held(
    addr: std::net::SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (String, usize) {
    let mut head = format!(
        "POST {path} HTTP/1.1\r\nHost: volume\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut response = Vec::with_capacity(64 << 10);

    let before = LIVE.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    for piece in body.chunks(64 << 10) {
        stream.write_all(piece).await.unwrap();
    }
    stream.read_to_end(&mut response).await.unwrap();
    drop(stream);
    let peak = PEAK.load(Ordering::SeqCst);

    let status = String::from_utf8_lossy(&response)
        .lines()
        .next()
        .unwrap_or_default()
        .to_string();
    (status, peak - before)
}

// Go's volume server holds a write's body in one buffer of its Content-Length
// and builds the record it appends in another. This server read the body into
// one buffer, copied it into a second, a third for its uncompressed form, and
// built the record in a fourth that doubled as it grew: five times what the
// upload limit charged the write.
#[tokio::test]
async fn a_write_holds_its_body_and_the_record_it_writes() {
    const SIZE: usize = 8 << 20;
    // hyper's read buffer, the multipart parser's window, the compressor's
    // state, the request's own bookkeeping.
    const SLACK: usize = 2 << 20;
    let tmp = tempfile::TempDir::new().unwrap();
    let state = test_state(tmp.path());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            build_admin_router(state).into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap();
    });

    let data = incompressible(SIZE);
    let text: Vec<u8> = b"the quick brown fox jumps over the lazy dog\n"
        .iter()
        .copied()
        .cycle()
        .take(SIZE)
        .collect();
    let boundary = "sw-upload-memory";
    let form = format!("multipart/form-data; boundary={boundary}");
    let octets = ("Content-Type", "application/octet-stream");

    // The first write pays for what the process sets up once.
    let (status, _) = peak_held(addr, "/1,10637037d6", &[octets], b"warm up").await;
    assert!(status.contains(" 201 "), "warm-up write: {status}");

    // (case, fid, headers, body, the most it may hold)
    type Case<'a> = (&'a str, &'a str, Vec<(&'a str, &'a str)>, Vec<u8>, usize);
    let cases: Vec<Case> = vec![
        // The body, and the record it is copied into.
        (
            "plain",
            "/1,11637037d6",
            vec![octets],
            data.clone(),
            2 * SIZE,
        ),
        (
            "multipart",
            "/1,12637037d6",
            vec![("Content-Type", form.as_str())],
            multipart(boundary, "chunk.bin", &data),
            2 * SIZE,
        ),
        // The body, and its gunzipped form while it is checked; the
        // gunzipped form is gone before the record is built.
        (
            "gzip",
            "/1,13637037d6",
            vec![octets, ("Content-Encoding", "gzip")],
            gzip(&data),
            3 * SIZE,
        ),
        // The body, and the much smaller compressed record.
        (
            "compressible",
            "/1,14637037d6",
            vec![("Content-Type", "text/plain")],
            text.clone(),
            SIZE,
        ),
        (
            "multipart compressible",
            "/1,15637037d6",
            vec![("Content-Type", form.as_str())],
            multipart(boundary, "notes.txt", &text),
            SIZE,
        ),
        // A form field before the file holds no more than its own bytes.
        (
            "multipart compressible after a field",
            "/1,16637037d6",
            vec![("Content-Type", form.as_str())],
            [
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\nhello\r\n"
                )
                .as_bytes(),
                &multipart(boundary, "notes.txt", &text),
            ]
            .concat(),
            SIZE,
        ),
    ];

    let mut over = Vec::new();
    for (name, fid, headers, body, most) in cases {
        let (status, held) = peak_held(addr, fid, &headers, &body).await;
        assert!(status.contains(" 201 "), "{name}: {status}");
        eprintln!(
            "{name}: Content-Length {}, held at most {held} ({:.2}x)",
            body.len(),
            held as f64 / body.len() as f64
        );
        if held > most + SLACK {
            over.push(format!(
                "{name}: a write of {} bytes held {held} bytes, more than {}",
                body.len(),
                most + SLACK
            ));
        }
    }
    assert!(over.is_empty(), "{}", over.join("; "));
}
