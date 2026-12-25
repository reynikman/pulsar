//! Silent server-side wake-word verification for openWakeWord candidates.
//!
//! When `/data/pulsar/oww/verify_url` is configured (e.g. `http://192.168.1.82:10210/verify`),
//! candidates from local openWakeWord are checked against a fast LAN ASR verifier (GigaAM-v3-CTC)
//! on a dedicated worker thread *before* emitting `FrontendEvent::Wake`. Rejected, timed-out, or
//! failed candidates stay completely silent (fail-closed): no chime, no ducking, no TV auto-mute,
//! no HA wake, and no cooldown penalty.
//!
//! Audio is captured from a rolling unclipped `f32` ring (`FloatRing`) aligned to the candidate's
//! end sample and peak-normalized up to `-3.1 dBFS` (capped at `+60 dB` max gain so digital
//! silence remains zero) before PCM16 serialization.

use std::fs;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::Path;
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use pulsar_core::speech_policy::AmbientEstimate;

use crate::frontend::VoiceEpoch;

/// Rolling unclipped `f32` buffer for server verification: 1.792 s at 16 kHz (56 × 32 ms).
pub(crate) const VERIFY_RING_SAMPLES: usize = 28_672;
/// Audio clip sent to the verifier: 1.600 s at 16 kHz (matches `domovoy-verify` benchmark window).
pub(crate) const VERIFY_CLIP_SAMPLES: usize = 25_600;
/// Discard late verification decisions if processing advanced by more than 800 ms since candidate.
pub(crate) const VERIFY_MAX_STALE_SAMPLES: u64 = 12_800;

const VERIFY_CONNECT_TIMEOUT: Duration = Duration::from_millis(150);
const VERIFY_TOTAL_TIMEOUT: Duration = Duration::from_millis(550);
const VERIFY_MAX_RESPONSE_BYTES: usize = 4096;

/// Peak normalization target (-3.1 dBFS), bounded by +60 dB max gain so digital silence stays 0.
/// Note: clips quieter than -63.1 dBFS are boosted by +60 dB (not all the way to -3.1 dBFS).
const NORM_TARGET_PEAK: f32 = 0.7;
const NORM_MIN_PEAK: f32 = 1e-6;
const NORM_MAX_GAIN: f32 = 1000.0;

/// Rolling circular buffer of raw unclipped `f32` samples from `VQE_OMNI`.
pub(crate) struct FloatRing {
    buf: Vec<f32>,
    next: usize,
    filled: usize,
}

impl FloatRing {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            buf: vec![0.0; cap],
            next: 0,
            filled: 0,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.next = 0;
        self.filled = 0;
    }

    pub(crate) fn push(&mut self, samples: &[f32]) {
        let cap = self.buf.len();
        if cap == 0 || samples.is_empty() {
            return;
        }
        if samples.len() >= cap {
            let tail = &samples[samples.len() - cap..];
            self.buf.copy_from_slice(tail);
            self.next = 0;
            self.filled = cap;
            return;
        }
        let first = (cap - self.next).min(samples.len());
        self.buf[self.next..self.next + first].copy_from_slice(&samples[..first]);
        let rem = samples.len() - first;
        if rem > 0 {
            self.buf[..rem].copy_from_slice(&samples[first..]);
        }
        self.next = (self.next + samples.len()) % cap;
        self.filled = (self.filled + samples.len()).min(cap);
    }

    #[cfg(test)]
    pub(crate) fn stored(&self) -> usize {
        self.filled
    }

    /// Snapshot up to `want` samples ending `lag` samples before the newest sample in the ring
    /// (oldest first), peak-normalized up to `-3.1 dBFS` (capped at `+60 dB` gain) and encoded as
    /// little-endian signed 16-bit PCM. Returns empty on silence, empty buffer, or `lag >= filled`.
    pub(crate) fn snapshot_normalized_pcm16_ending_ago(&self, want: usize, lag: usize) -> Vec<u8> {
        let cap = self.buf.len();
        if cap == 0 || lag >= self.filled {
            return Vec::new();
        }
        let avail = self.filled - lag;
        let n = want.min(avail);
        if n == 0 {
            return Vec::new();
        }
        let end = (self.next + cap - lag) % cap;
        let start = (end + cap - n) % cap;
        let first_len = (cap - start).min(n);
        let first = &self.buf[start..start + first_len];
        let second = &self.buf[..n - first_len];

        let mut peak = 0.0f32;
        for &v in first.iter().chain(second.iter()) {
            if v.is_finite() {
                let a = v.abs();
                if a > peak {
                    peak = a;
                }
            }
        }
        if peak < NORM_MIN_PEAK {
            return Vec::new();
        }
        let scale = (NORM_TARGET_PEAK / peak).min(NORM_MAX_GAIN);
        let mut out = Vec::with_capacity(n * 2);
        for &v in first.iter().chain(second.iter()) {
            let clean = if v.is_finite() { v } else { 0.0 };
            let scaled = (clean * scale).clamp(-1.0, 1.0);
            let s16 = (scaled * 32767.0).round() as i16;
            out.extend_from_slice(&s16.to_le_bytes());
        }
        out
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifyEndpoint {
    /// IP literal + port (no blocking DNS anywhere on either processing or worker thread).
    pub(crate) addr: SocketAddr,
    pub(crate) host_header: String,
    pub(crate) path: String,
    pub(crate) raw: String,
}

impl VerifyEndpoint {
    /// Pure syntactic URL parsing requiring an explicit IP literal (`http://<ip>:<port><path>`),
    /// eliminating uninterruptible blocking DNS on both the audio and worker threads.
    pub(crate) fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        let rest = trimmed
            .strip_prefix("http://")
            .ok_or_else(|| format!("verify_url must start with http:// (got '{trimmed}')"))?;
        if rest.is_empty()
            || rest
                .bytes()
                .any(|b| b <= b' ' || b == b'\r' || b == b'\n' || b == 0x7f)
        {
            return Err(format!(
                "verify_url contains invalid whitespace or control chars: '{trimmed}'"
            ));
        }
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, "/verify"),
        };
        if authority.is_empty() {
            return Err(format!("verify_url missing host:port: '{trimmed}'"));
        }
        let path = if path == "/" { "/verify" } else { path };

        let (host, port) = parse_authority(authority)?;
        let ip = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .map_err(|_| format!("verify_url must use an IP literal, not hostname '{host}'"))?;
        let addr = SocketAddr::new(ip, port);

        Ok(Self {
            addr,
            host_header: authority.to_string(),
            path: path.to_string(),
            raw: trimmed.to_string(),
        })
    }
}

fn parse_authority(authority: &str) -> Result<(String, u16), String> {
    if let Some(rest) = authority.strip_prefix('[') {
        let close = rest
            .find(']')
            .ok_or_else(|| format!("unclosed IPv6 literal in '{authority}'"))?;
        let host = &rest[..close];
        if host.is_empty() {
            return Err(format!("empty IPv6 host in '{authority}'"));
        }
        let tail = &rest[close + 1..];
        let port = if tail.is_empty() {
            80
        } else if let Some(p) = tail.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| format!("invalid port in '{authority}'"))?
        } else {
            return Err(format!("invalid authority '{authority}'"));
        };
        return Ok((host.to_string(), port));
    }
    match authority.rsplit_once(':') {
        Some((h, p)) if !h.is_empty() => {
            let port = p
                .parse::<u16>()
                .map_err(|_| format!("invalid port in '{authority}'"))?;
            Ok((h.to_string(), port))
        }
        Some(_) => Err(format!("empty host in '{authority}'")),
        None => Ok((authority.to_string(), 80)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VerifyMode {
    /// Explicitly disabled (`verify_url` file does not exist, or contains empty / `"off"`).
    Off,
    /// Diagnostic shadow mode: local acoustic gate drives Wake, server verdict is logged only.
    Shadow(VerifyEndpoint),
    /// Mandatory fail-closed mode: server MUST return HTTP 200 + valid JSON `accept: true`.
    Enforcing(VerifyEndpoint),
    /// Mandatory verifier misconfigured or unreadable: fail-closed (suppress OWW wakes).
    Broken { reason: String, shadow: bool },
}

impl VerifyMode {
    /// Loads `/data/pulsar/oww/verify_url` and optional `/data/pulsar/oww/verify_shadow`.
    /// Only `ErrorKind::NotFound`, empty content, or explicit `"off"` yields `VerifyMode::Off`;
    /// any other read/parse failure in non-shadow mode returns `VerifyMode::Broken` so mandatory
    /// verification never silently degrades to unverified local Wake.
    pub(crate) fn load(dir: &Path) -> Self {
        let shadow = match fs::read_to_string(dir.join("verify_shadow")) {
            Ok(s) => {
                let t = s.trim();
                t == "1" || t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("yes")
            }
            Err(_) => false,
        };
        let url_path = dir.join("verify_url");
        let raw_url = match fs::read_to_string(&url_path) {
            Ok(s) => s.trim().to_string(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Self::Off,
            Err(e) => {
                return Self::Broken {
                    reason: format!("read {}: {e}", url_path.display()),
                    shadow,
                };
            }
        };
        if raw_url.is_empty() || raw_url.eq_ignore_ascii_case("off") {
            return Self::Off;
        }
        match VerifyEndpoint::parse(&raw_url) {
            Ok(ep) if shadow => Self::Shadow(ep),
            Ok(ep) => Self::Enforcing(ep),
            Err(reason) => Self::Broken { reason, shadow },
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct VerifyMeta {
    pub(crate) cand_id: u64,
    pub(crate) epoch: VoiceEpoch,
    pub(crate) seq: u32,
    pub(crate) discontinuity_id: u32,
    pub(crate) ring_gen: u64,
    /// Exact sample index of the openWakeWord hit (`cand.end_sample`), NOT submission time.
    pub(crate) cand_end_sample: u64,
    pub(crate) score: f32,
    pub(crate) level_db: f32,
    pub(crate) floor_db: f32,
    pub(crate) snr_db: f32,
    pub(crate) spk_quiet: bool,
    pub(crate) speech_end: Option<usize>,
    pub(crate) ambient: Option<AmbientEstimate>,
    pub(crate) phrase: String,
    pub(crate) default_after_samples: usize,
    pub(crate) offset_ms: i32,
    /// Local gate outcome for diagnostic logging in shadow mode.
    pub(crate) local_accepted: bool,
}

pub(crate) struct VerifyJob {
    pub(crate) meta: VerifyMeta,
    pub(crate) pcm16_le: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct VerifyDecision {
    pub(crate) meta: VerifyMeta,
    pub(crate) accept: bool,
    pub(crate) text: String,
    pub(crate) reason: String,
    pub(crate) http_ms: u64,
    pub(crate) infer_ms: Option<f32>,
}

#[derive(Debug, PartialEq)]
pub(crate) struct VerifyHttpOutcome {
    pub(crate) accept: bool,
    pub(crate) text: String,
    pub(crate) reason: String,
    pub(crate) infer_ms: Option<f32>,
}

struct VerifyMailbox {
    pending: Option<VerifyJob>,
    closed: bool,
}

struct VerifyCancelState {
    closed: bool,
    stream: Option<TcpStream>,
}

/// Non-blocking background verification worker with a 1-slot latest-wins mailbox and clean
/// cancellable shutdown (`Drop` atomically marks closed, shuts down any active socket, and joins
/// the worker thread).
pub(crate) struct VerifyWorker {
    mailbox: Arc<(Mutex<VerifyMailbox>, Condvar)>,
    cancel: Arc<Mutex<VerifyCancelState>>,
    rx: Receiver<VerifyDecision>,
    thread: Option<JoinHandle<()>>,
}

impl VerifyWorker {
    pub(crate) fn spawn(endpoint: VerifyEndpoint) -> Result<Self, String> {
        let mailbox = Arc::new((
            Mutex::new(VerifyMailbox {
                pending: None,
                closed: false,
            }),
            Condvar::new(),
        ));
        let cancel = Arc::new(Mutex::new(VerifyCancelState {
            closed: false,
            stream: None,
        }));
        let (tx, rx) = channel::<VerifyDecision>();
        let mb = mailbox.clone();
        let cancel_worker = cancel.clone();
        let thread = std::thread::Builder::new()
            .name("oww-verify".into())
            .spawn(move || {
                loop {
                    let job = {
                        let (lock, cvar) = &*mb;
                        let mut guard = match lock.lock() {
                            Ok(g) => g,
                            Err(e) => e.into_inner(),
                        };
                        loop {
                            if guard.closed {
                                break None;
                            }
                            if let Some(j) = guard.pending.take() {
                                break Some(j);
                            }
                            guard = match cvar.wait(guard) {
                                Ok(g) => g,
                                Err(e) => e.into_inner(),
                            };
                        }
                    };
                    let Some(job) = job else { break };
                    let decision = verify_http_with_cancel(&endpoint, &job, &cancel_worker);
                    if tx.send(decision).is_err() {
                        break;
                    }
                }
            })
            .map_err(|e| format!("spawn oww-verify thread: {e}"))?;
        Ok(Self {
            mailbox,
            cancel,
            rx,
            thread: Some(thread),
        })
    }

    /// Enqueues a verification job, replacing any unstarted older job (latest-wins).
    pub(crate) fn submit(&self, job: VerifyJob) {
        let (lock, cvar) = &*self.mailbox;
        let mut guard = match lock.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        if !guard.closed {
            guard.pending = Some(job);
            cvar.notify_one();
        }
    }

    /// Drops any queued unstarted job (used on mute/epoch change, engine switch, or after accept).
    pub(crate) fn clear_pending(&self) {
        let (lock, _) = &*self.mailbox;
        let mut guard = match lock.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        guard.pending = None;
    }

    pub(crate) fn try_recv(&self) -> Option<VerifyDecision> {
        self.rx.try_recv().ok()
    }
}

impl Drop for VerifyWorker {
    fn drop(&mut self) {
        {
            let (lock, cvar) = &*self.mailbox;
            let mut guard = match lock.lock() {
                Ok(g) => g,
                Err(e) => e.into_inner(),
            };
            guard.closed = true;
            guard.pending = None;
            cvar.notify_one();
        }
        let active = {
            let mut g = match self.cancel.lock() {
                Ok(g) => g,
                Err(e) => e.into_inner(),
            };
            g.closed = true;
            g.stream.take()
        };
        if let Some(stream) = active {
            let _ = stream.shutdown(Shutdown::Both);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

struct ActiveStreamGuard<'a> {
    cancel: &'a Mutex<VerifyCancelState>,
}

impl Drop for ActiveStreamGuard<'_> {
    fn drop(&mut self) {
        let mut g = match self.cancel.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        g.stream = None;
    }
}

/// Blocking HTTP/1.1 POST to `domovoy-verify`. Always fails closed (`accept: false`) on any
/// transport error, timeout, deadline overrun, non-200 status, ambiguous/truncated framing, or
/// invalid JSON.
#[cfg(test)]
pub(crate) fn verify_http(endpoint: &VerifyEndpoint, job: &VerifyJob) -> VerifyDecision {
    let cancel = Mutex::new(VerifyCancelState {
        closed: false,
        stream: None,
    });
    verify_http_with_cancel(endpoint, job, &cancel)
}

fn verify_http_with_cancel(
    endpoint: &VerifyEndpoint,
    job: &VerifyJob,
    cancel: &Mutex<VerifyCancelState>,
) -> VerifyDecision {
    let started = Instant::now();
    let deadline = started + VERIFY_TOTAL_TIMEOUT;
    let outcome = verify_http_inner(endpoint, &job.meta, &job.pcm16_le, deadline, cancel);
    let http_ms = started.elapsed().as_millis() as u64;
    VerifyDecision {
        meta: job.meta.clone(),
        accept: outcome.accept,
        text: outcome.text,
        reason: outcome.reason,
        http_ms,
        infer_ms: outcome.infer_ms,
    }
}

fn fail_closed(reason: impl Into<String>) -> VerifyHttpOutcome {
    VerifyHttpOutcome {
        accept: false,
        text: String::new(),
        reason: reason.into(),
        infer_ms: None,
    }
}

fn write_all_deadline(
    stream: &mut TcpStream,
    mut buf: &[u8],
    deadline: Instant,
) -> Result<(), String> {
    while !buf.is_empty() {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err("deadline".into());
        }
        stream
            .set_write_timeout(Some(rem))
            .map_err(|e| format!("write_timeout_cfg:{e}"))?;
        match stream.write(buf) {
            Ok(0) => return Err("write:eof".into()),
            Ok(n) => buf = &buf[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("write:{e}")),
        }
    }
    Ok(())
}

fn verify_http_inner(
    endpoint: &VerifyEndpoint,
    meta: &VerifyMeta,
    pcm16_le: &[u8],
    deadline: Instant,
    cancel: &Mutex<VerifyCancelState>,
) -> VerifyHttpOutcome {
    if pcm16_le.is_empty() {
        return fail_closed("empty_pcm");
    }

    {
        let g = match cancel.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        if g.closed {
            return fail_closed("cancelled");
        }
    }

    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return fail_closed("deadline");
    }
    let connect_to = VERIFY_CONNECT_TIMEOUT.min(rem);
    let mut stream = match TcpStream::connect_timeout(&endpoint.addr, connect_to) {
        Ok(s) => s,
        Err(e) => return fail_closed(format!("connect:{e}")),
    };
    let _ = stream.set_nodelay(true);

    // Atomically check `closed` and register the cloned socket under one lock so Drop can never
    // miss an active stream; fail closed if cloning fails.
    let cloned = match stream.try_clone() {
        Ok(c) => c,
        Err(e) => return fail_closed(format!("clone:{e}")),
    };
    {
        let mut g = match cancel.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        if g.closed {
            let _ = stream.shutdown(Shutdown::Both);
            return fail_closed("cancelled");
        }
        g.stream = Some(cloned);
    }
    let _active_guard = ActiveStreamGuard { cancel };

    let sep = if endpoint.path.contains('?') {
        '&'
    } else {
        '?'
    };
    let target = format!(
        "{}{sep}cand_id={}&score={:.3}&level_db={:.1}&floor_db={:.1}&snr_db={:.1}&spk_quiet={}",
        endpoint.path,
        meta.cand_id,
        meta.score,
        meta.level_db,
        meta.floor_db,
        meta.snr_db,
        if meta.spk_quiet { 1 } else { 0 },
    );
    let headers = format!(
        "POST {target} HTTP/1.1\r\n\
         Host: {}\r\n\
         Content-Type: application/octet-stream\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        endpoint.host_header,
        pcm16_le.len(),
    );

    if let Err(reason) = write_all_deadline(&mut stream, headers.as_bytes(), deadline) {
        return fail_closed(reason);
    }
    if let Err(reason) = write_all_deadline(&mut stream, pcm16_le, deadline) {
        return fail_closed(reason);
    }
    if let Err(e) = stream.flush() {
        return fail_closed(format!("flush:{e}"));
    }

    let mut resp = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    let mut expected_total: Option<usize> = None;
    loop {
        if resp.len() >= VERIFY_MAX_RESPONSE_BYTES {
            // Check whether we already received a complete Content-Length response at exact limit.
            if expected_total.is_some_and(|t| resp.len() >= t) {
                break;
            }
            return fail_closed("response_too_large");
        }
        let rem_read = deadline.saturating_duration_since(Instant::now());
        if rem_read.is_zero() {
            return fail_closed("deadline");
        }
        if let Err(e) = stream.set_read_timeout(Some(rem_read)) {
            return fail_closed(format!("read_timeout_cfg:{e}"));
        }
        let max_read = (VERIFY_MAX_RESPONSE_BYTES - resp.len()).min(chunk.len());
        match stream.read(&mut chunk[..max_read]) {
            Ok(0) => break,
            Ok(n) => {
                resp.extend_from_slice(&chunk[..n]);
                if expected_total.is_none()
                    && let Some(hdr_end) = find_subslice(&resp, b"\r\n\r\n")
                {
                    let body_start = hdr_end + 4;
                    match parse_framing(&resp[..hdr_end]) {
                        Ok(HttpFraming::ContentLength(cl)) => {
                            let Some(total) = body_start.checked_add(cl) else {
                                return fail_closed("response_too_large");
                            };
                            if total > VERIFY_MAX_RESPONSE_BYTES {
                                return fail_closed("response_too_large");
                            }
                            expected_total = Some(total);
                        }
                        Ok(HttpFraming::Chunked) => {}
                        Err(reason) => return fail_closed(reason),
                    }
                }
                if let Some(total) = expected_total
                    && resp.len() >= total
                {
                    break;
                }
            }
            // Fail closed on ANY read error, including after a partial body!
            Err(e) => return fail_closed(format!("read:{e}")),
        }
    }

    if Instant::now() > deadline {
        return fail_closed("deadline");
    }

    parse_http_verify_response(&resp)
}

#[derive(Debug, PartialEq, Eq)]
enum HttpFraming {
    ContentLength(usize),
    Chunked,
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_framing(headers: &[u8]) -> Result<HttpFraming, &'static str> {
    let text = std::str::from_utf8(headers).map_err(|_| "bad_header_utf8")?;
    let mut content_length: Option<usize> = None;
    let mut saw_te = false;
    let mut chunked = false;
    for line in text.split("\r\n").skip(1) {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();
        if key.eq_ignore_ascii_case("content-length") {
            let cl = val.parse::<usize>().map_err(|_| "bad_content_length")?;
            if content_length.is_some() {
                return Err("duplicate_content_length");
            }
            content_length = Some(cl);
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            if saw_te {
                return Err("duplicate_transfer_encoding");
            }
            saw_te = true;
            if val.eq_ignore_ascii_case("chunked") {
                chunked = true;
            }
        }
    }
    if saw_te && content_length.is_some() {
        return Err("ambiguous_framing");
    }
    if saw_te {
        if chunked {
            return Ok(HttpFraming::Chunked);
        }
        return Err("unsupported_transfer_encoding");
    }
    match content_length {
        Some(cl) => Ok(HttpFraming::ContentLength(cl)),
        None => Err("missing_framing"),
    }
}

fn decode_chunked(body: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < body.len() {
        let crlf = find_subslice(&body[pos..], b"\r\n")?;
        let size_line = std::str::from_utf8(&body[pos..pos + crlf]).ok()?;
        let size_hex = size_line.split(';').next()?.trim();
        if size_hex.is_empty() {
            return None;
        }
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        pos = pos.checked_add(crlf)?.checked_add(2)?;
        if size == 0 {
            // Require exact terminating CRLF with zero trailing bytes.
            let end = pos.checked_add(2)?;
            if end == body.len() && &body[pos..end] == b"\r\n" {
                return Some(out);
            }
            return None;
        }
        let data_end = pos.checked_add(size)?;
        let next_pos = data_end.checked_add(2)?;
        if next_pos > body.len() || &body[data_end..next_pos] != b"\r\n" {
            return None;
        }
        if out.len().checked_add(size)? > VERIFY_MAX_RESPONSE_BYTES {
            return None;
        }
        out.extend_from_slice(&body[pos..data_end]);
        pos = next_pos;
    }
    // Reached EOF without terminating 0-length chunk!
    None
}

pub(crate) fn parse_http_verify_response(raw: &[u8]) -> VerifyHttpOutcome {
    let Some(hdr_end) = find_subslice(raw, b"\r\n\r\n") else {
        return fail_closed("http_no_headers");
    };
    let headers = &raw[..hdr_end];
    let status_line_end = find_subslice(headers, b"\r\n").unwrap_or(headers.len());
    let status_line = std::str::from_utf8(&headers[..status_line_end]).unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok());
    if status_code != Some(200) {
        return fail_closed(format!("http_{}", status_code.unwrap_or(0)));
    }

    let framing = match parse_framing(headers) {
        Ok(f) => f,
        Err(reason) => return fail_closed(reason),
    };

    let raw_body = &raw[hdr_end + 4..];
    let decoded;
    let body_bytes = match framing {
        HttpFraming::ContentLength(cl) => {
            if raw_body.len() != cl {
                return fail_closed("truncated_body");
            }
            raw_body
        }
        HttpFraming::Chunked => match decode_chunked(raw_body) {
            Some(v) => {
                decoded = v;
                decoded.as_slice()
            }
            None => return fail_closed("bad_chunked"),
        },
    };
    let Ok(body) = std::str::from_utf8(body_bytes) else {
        return fail_closed("bad_utf8");
    };

    parse_verify_json(body)
}

/// Strict recursive-descent JSON object parser for `domovoy-verify` responses.
/// Requires a complete, balanced top-level JSON object with zero trailing garbage, a single
/// top-level `"accept": <bool>` key (rejects duplicates and nested-only `"accept"`), and valid
/// JSON syntax across all values.
pub(crate) fn parse_verify_json(body: &str) -> VerifyHttpOutcome {
    let mut p = JsonParser::new(body);
    match p.parse_top_object() {
        Ok(outcome) => outcome,
        Err(reason) => fail_closed(reason),
    }
}

struct JsonParser<'a> {
    s: &'a str,
    b: &'a [u8],
    i: usize,
}

impl<'a> JsonParser<'a> {
    fn new(s: &'a str) -> Self {
        Self {
            s,
            b: s.as_bytes(),
            i: 0,
        }
    }

    fn skip_ws(&mut self) {
        while let Some(&c) = self.b.get(self.i) {
            if matches!(c, b' ' | b'\t' | b'\r' | b'\n') {
                self.i += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.b.get(self.i).copied()
    }

    fn parse_top_object(&mut self) -> Result<VerifyHttpOutcome, &'static str> {
        self.skip_ws();
        if self.peek() != Some(b'{') {
            return Err("bad_json_root");
        }
        self.i += 1;
        self.skip_ws();

        let mut accept: Option<bool> = None;
        let mut text = String::new();
        let mut reason: Option<String> = None;
        let mut infer_ms: Option<f32> = None;

        if self.peek() == Some(b'}') {
            self.i += 1;
        } else {
            loop {
                self.skip_ws();
                let key = self.parse_string()?;
                self.skip_ws();
                if self.peek() != Some(b':') {
                    return Err("bad_json_colon");
                }
                self.i += 1;
                self.skip_ws();

                match key.as_str() {
                    "accept" => {
                        if accept.is_some() {
                            return Err("duplicate_accept");
                        }
                        accept = Some(self.parse_bool()?);
                    }
                    "text" => {
                        if self.peek() == Some(b'"') {
                            text = self.parse_string()?;
                        } else {
                            self.skip_value(0)?;
                        }
                    }
                    "reason" => {
                        if self.peek() == Some(b'"') {
                            reason = Some(self.parse_string()?);
                        } else {
                            self.skip_value(0)?;
                        }
                    }
                    "infer_ms" => {
                        let start = self.i;
                        if self.skip_number().is_ok() {
                            infer_ms = self.s[start..self.i]
                                .parse::<f32>()
                                .ok()
                                .filter(|x| x.is_finite());
                        } else {
                            self.i = start;
                            self.skip_value(0)?;
                        }
                    }
                    _ => {
                        self.skip_value(0)?;
                    }
                }

                self.skip_ws();
                match self.peek() {
                    Some(b',') => {
                        self.i += 1;
                    }
                    Some(b'}') => {
                        self.i += 1;
                        break;
                    }
                    _ => return Err("bad_json_delim"),
                }
            }
        }

        self.skip_ws();
        if self.i != self.b.len() {
            return Err("bad_json_trailing");
        }
        let Some(accept) = accept else {
            return Err("bad_json_accept");
        };
        let reason = reason.unwrap_or_else(|| if accept { "ok".into() } else { "reject".into() });
        Ok(VerifyHttpOutcome {
            accept,
            text,
            reason,
            infer_ms,
        })
    }

    fn parse_bool(&mut self) -> Result<bool, &'static str> {
        let rest = &self.s[self.i..];
        if rest.starts_with("true") {
            self.i += 4;
            Ok(true)
        } else if rest.starts_with("false") {
            self.i += 5;
            Ok(false)
        } else {
            Err("bad_json_accept")
        }
    }

    fn parse_string(&mut self) -> Result<String, &'static str> {
        if self.peek() != Some(b'"') {
            return Err("bad_json_string");
        }
        self.i += 1;
        let mut out = String::new();
        while self.i < self.b.len() {
            let ch = self.s[self.i..].chars().next().ok_or("bad_json_utf8")?;
            self.i += ch.len_utf8();
            match ch {
                '"' => return Ok(out),
                c if (c as u32) < 0x20 => return Err("bad_json_ctrl"),
                '\\' => {
                    let esc = self.s[self.i..].chars().next().ok_or("bad_json_esc")?;
                    self.i += esc.len_utf8();
                    match esc {
                        '"' => out.push('"'),
                        '\\' => out.push('\\'),
                        '/' => out.push('/'),
                        'b' => out.push('\u{0008}'),
                        'f' => out.push('\u{000C}'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'u' => {
                            let hex = self.s.get(self.i..self.i + 4).ok_or("bad_json_unicode")?;
                            let code =
                                u16::from_str_radix(hex, 16).map_err(|_| "bad_json_unicode")?;
                            self.i += 4;
                            if (0xD800..=0xDBFF).contains(&code) {
                                // Surrogate pair.
                                if !self.s[self.i..].starts_with("\\u") {
                                    return Err("bad_json_unicode");
                                }
                                self.i += 2;
                                let hex2 =
                                    self.s.get(self.i..self.i + 4).ok_or("bad_json_unicode")?;
                                let low = u16::from_str_radix(hex2, 16)
                                    .map_err(|_| "bad_json_unicode")?;
                                self.i += 4;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err("bad_json_unicode");
                                }
                                let cp = 0x10000
                                    + (((u32::from(code) - 0xD800) << 10)
                                        | (u32::from(low) - 0xDC00));
                                let c = char::from_u32(cp).ok_or("bad_json_unicode")?;
                                out.push(c);
                            } else if let Some(c) = char::from_u32(u32::from(code)) {
                                out.push(c);
                            } else {
                                return Err("bad_json_unicode");
                            }
                        }
                        _ => return Err("bad_json_esc"),
                    }
                }
                c => out.push(c),
            }
        }
        Err("bad_json_unterminated_string")
    }

    fn skip_number(&mut self) -> Result<(), &'static str> {
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        match self.peek() {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.i += 1;
                }
            }
            _ => return Err("bad_json_number"),
        }
        if self.peek() == Some(b'.') {
            self.i += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err("bad_json_number");
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err("bad_json_number");
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
        }
        Ok(())
    }

    fn skip_value(&mut self, depth: usize) -> Result<(), &'static str> {
        if depth > 16 {
            return Err("bad_json_depth");
        }
        self.skip_ws();
        match self.peek() {
            Some(b'"') => {
                let _ = self.parse_string()?;
                Ok(())
            }
            Some(b'{') => {
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    return Ok(());
                }
                loop {
                    self.skip_ws();
                    let nested_key = self.parse_string()?;
                    if nested_key == "accept" {
                        return Err("nested_accept");
                    }
                    self.skip_ws();
                    if self.peek() != Some(b':') {
                        return Err("bad_json_colon");
                    }
                    self.i += 1;
                    self.skip_value(depth + 1)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b'}') => {
                            self.i += 1;
                            return Ok(());
                        }
                        _ => return Err("bad_json_delim"),
                    }
                }
            }
            Some(b'[') => {
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.i += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value(depth + 1)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b']') => {
                            self.i += 1;
                            return Ok(());
                        }
                        _ => return Err("bad_json_delim"),
                    }
                }
            }
            Some(b't') if self.s[self.i..].starts_with("true") => {
                self.i += 4;
                Ok(())
            }
            Some(b'f') if self.s[self.i..].starts_with("false") => {
                self.i += 5;
                Ok(())
            }
            Some(b'n') if self.s[self.i..].starts_with("null") => {
                self.i += 4;
                Ok(())
            }
            Some(b'-' | b'0'..=b'9') => self.skip_number(),
            _ => Err("bad_json_value"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    fn sample_meta() -> VerifyMeta {
        VerifyMeta {
            cand_id: 42,
            epoch: VoiceEpoch::default(),
            seq: 1,
            discontinuity_id: 0,
            ring_gen: 1,
            cand_end_sample: 16_000,
            score: 0.91,
            level_db: -74.0,
            floor_db: -91.0,
            snr_db: 17.0,
            spk_quiet: true,
            speech_end: Some(120),
            ambient: None,
            phrase: "domovoy".into(),
            default_after_samples: 5120,
            offset_ms: 0,
            local_accepted: true,
        }
    }

    #[test]
    fn float_ring_normalizes_quiet_speech_and_aligns_lag() {
        let mut ring = FloatRing::new(1024);
        // -83 dBFS peak (~7.08e-5): normalized with +60 dB cap (1000x) -> ~2319 LSB.
        let amp = 7.08e-5f32;
        let samples: Vec<f32> = (0..512)
            .map(|i| if i % 2 == 0 { amp } else { -amp })
            .collect();
        ring.push(&samples);
        assert_eq!(ring.stored(), 512);
        let pcm = ring.snapshot_normalized_pcm16_ending_ago(512, 0);
        assert_eq!(pcm.len(), 1024);
        let s0 = i16::from_le_bytes([pcm[0], pcm[1]]);
        let s1 = i16::from_le_bytes([pcm[2], pcm[3]]);
        assert!(
            s0 > 2000,
            "expected normalized quiet sample > 2000, got {s0}"
        );
        assert_eq!(s1, -s0);

        // Lag-aligned slicing: push 2 more samples [0.8, 0.9] and ask for 2 samples ending 2 ago.
        let mut r2 = FloatRing::new(6);
        r2.push(&[0.1, 0.2, 0.3, 0.4, 0.8, 0.9]);
        let lagged = r2.snapshot_normalized_pcm16_ending_ago(2, 2);
        let vals: Vec<i16> = lagged
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| i16::from_le_bytes(*c))
            .collect();
        // Samples [0.3, 0.4], peak=0.4, scale=0.7/0.4 -> vals[1] ~= 22937, vals[0] ~= 17203.
        assert_eq!(vals.len(), 2);
        assert!((vals[1] - 22937).abs() <= 2, "got {:?}", vals);
        assert!((vals[0] - 17203).abs() <= 2, "got {:?}", vals);
        assert!(r2.snapshot_normalized_pcm16_ending_ago(2, 6).is_empty());
    }

    #[test]
    fn float_ring_wraps_chronologically_and_skips_silence() {
        let mut ring = FloatRing::new(4);
        ring.push(&[0.0, 0.0, 0.0, 0.0]);
        assert!(ring.snapshot_normalized_pcm16_ending_ago(4, 0).is_empty());

        ring.push(&[0.1, 0.2, 0.3, 0.4, 0.5, 0.6]);
        let pcm = ring.snapshot_normalized_pcm16_ending_ago(3, 0);
        assert_eq!(pcm.len(), 6);
        let vals: Vec<i16> = pcm
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| i16::from_le_bytes(*c))
            .collect();
        assert!(vals[0] < vals[1] && vals[1] < vals[2]);
        assert!(
            (vals[2] - 22937).abs() <= 2,
            "peak sample should be ~0.7*32767, got {}",
            vals[2]
        );
    }

    #[test]
    fn verify_endpoint_requires_ip_literal_with_no_dns() {
        let ep = VerifyEndpoint::parse("http://192.168.1.82:10210/verify\n").unwrap();
        assert_eq!(ep.addr.to_string(), "192.168.1.82:10210");
        assert_eq!(ep.host_header, "192.168.1.82:10210");
        assert_eq!(ep.path, "/verify");

        // Hostnames are rejected so neither processing nor worker ever blocks on DNS.
        assert!(VerifyEndpoint::parse("http://nonexistent.invalid:10210/verify").is_err());

        let ep2 = VerifyEndpoint::parse("http://127.0.0.1:8080").unwrap();
        assert_eq!(ep2.path, "/verify");

        assert!(VerifyEndpoint::parse("https://192.168.1.82:10210/verify").is_err());
        assert!(VerifyEndpoint::parse("http://192.168.1.82:10210/bad path").is_err());
    }

    #[test]
    fn verify_mode_distinguishes_off_from_broken_enforcing() {
        let tmp = std::env::temp_dir().join(format!("pulsar_verify_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // Missing file -> Off.
        assert_eq!(VerifyMode::load(&tmp), VerifyMode::Off);

        // Explicit "off" -> Off.
        fs::write(tmp.join("verify_url"), "off\n").unwrap();
        assert_eq!(VerifyMode::load(&tmp), VerifyMode::Off);

        // Broken URL in enforcing mode -> Broken (never silently Off!).
        fs::write(tmp.join("verify_url"), "ftp://bad\n").unwrap();
        assert!(matches!(
            VerifyMode::load(&tmp),
            VerifyMode::Broken { shadow: false, .. }
        ));

        // Valid URL -> Enforcing; with verify_shadow=1 -> Shadow.
        fs::write(tmp.join("verify_url"), "http://192.168.1.82:10210/verify\n").unwrap();
        assert!(matches!(VerifyMode::load(&tmp), VerifyMode::Enforcing(_)));
        fs::write(tmp.join("verify_shadow"), "1\n").unwrap();
        assert!(matches!(VerifyMode::load(&tmp), VerifyMode::Shadow(_)));

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn parse_verify_json_strict_negative_cases() {
        // Valid accept with unicode escapes.
        let ok = parse_verify_json(
            r#"{"accept": true, "text": "\u0434\u043e\u043c\u043e\u0432\u043e\u0439", "infer_ms": 114.3, "reason": "matched"}"#,
        );
        assert!(ok.accept);
        assert_eq!(ok.text, "домовой");
        assert_eq!(ok.reason, "matched");
        assert!((ok.infer_ms.unwrap() - 114.3).abs() < 0.1);

        // Truncated object (unclosed brace) MUST fail closed!
        let trunc = parse_verify_json(r#"{"accept":true"#);
        assert!(!trunc.accept);

        // Nested "accept" MUST fail closed even alongside a top-level "accept":true!
        let nested_only = parse_verify_json(r#"{"meta":{"accept":true}}"#);
        assert!(!nested_only.accept);
        assert_eq!(nested_only.reason, "nested_accept");

        let nested_and_true = parse_verify_json(r#"{"meta":{"accept":false},"accept":true}"#);
        assert!(!nested_and_true.accept);
        assert_eq!(nested_and_true.reason, "nested_accept");

        let nested_other =
            parse_verify_json(r#"{"meta":{"model":"gigaam"},"accept":false,"text":"домой"}"#);
        assert!(!nested_other.accept);
        assert_eq!(nested_other.text, "домой");

        // Duplicate top-level "accept" MUST fail closed!
        let dup = parse_verify_json(r#"{"accept":false,"accept":true}"#);
        assert!(!dup.accept);
        assert_eq!(dup.reason, "duplicate_accept");

        // Trailing garbage MUST fail closed!
        let trail = parse_verify_json(r#"{"accept":true} garbage"#);
        assert!(!trail.accept);
        assert_eq!(trail.reason, "bad_json_trailing");
    }

    #[test]
    fn parse_http_rejects_truncated_body_and_malformed_chunked() {
        // Content-Length mismatch (truncated body).
        let trunc = b"HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n{\"accept\":true}";
        let r = parse_http_verify_response(trunc);
        assert!(!r.accept);
        assert_eq!(r.reason, "truncated_body");

        // Missing framing.
        let no_frame = b"HTTP/1.1 200 OK\r\n\r\n{\"accept\":true}";
        assert!(!parse_http_verify_response(no_frame).accept);

        // Overflow chunk size (must never panic!).
        let overflow = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\nabc\r\n0\r\n\r\n";
        let r_ov = parse_http_verify_response(overflow);
        assert!(!r_ov.accept);
        assert_eq!(r_ov.reason, "bad_chunked");

        // Truncated chunked without 0\r\n\r\n terminator.
        let unterm =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nf\r\n{\"accept\":true}\r\n";
        assert!(!parse_http_verify_response(unterm).accept);

        // Duplicate Transfer-Encoding headers (e.g. gzip + chunked) MUST fail closed!
        let dup_te = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\nf\r\n{\"accept\":true}\r\n0\r\n\r\n";
        let r_te = parse_http_verify_response(dup_te);
        assert!(!r_te.accept);
        assert_eq!(r_te.reason, "duplicate_transfer_encoding");

        // Trailing bytes after chunked 0\r\n\r\n terminator MUST fail closed!
        let chunk_trail = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nf\r\n{\"accept\":true}\r\n0\r\n\r\nextra";
        let r_tr = parse_http_verify_response(chunk_trail);
        assert!(!r_tr.accept);
        assert_eq!(r_tr.reason, "bad_chunked");

        // Valid chunked response.
        let good_chunk = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nf\r\n{\"accept\":true}\r\n0\r\n\r\n";
        assert!(parse_http_verify_response(good_chunk).accept);
    }

    #[test]
    fn verify_http_roundtrip_partial_timeout_oversize_and_non_200_fail_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for idx in 0..4 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf);
                match idx {
                    0 => {
                        let body = r#"{"accept":true,"text":"\u0434\u043e\u043c\u043e\u0432\u043e\u0439","infer_ms":111.2,"reason":"match"}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes());
                    }
                    1 => {
                        let resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = sock.write_all(resp.as_bytes());
                    }
                    2 => {
                        // Partial body followed by stall until client read timeout!
                        let partial =
                            "HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\n{\"accept\":true";
                        let _ = sock.write_all(partial.as_bytes());
                        let _ = sock.flush();
                        std::thread::sleep(Duration::from_millis(750));
                    }
                    _ => {
                        // Oversized Content-Length > VERIFY_MAX_RESPONSE_BYTES.
                        let resp =
                            "HTTP/1.1 200 OK\r\nContent-Length: 99999\r\n\r\n{\"accept\":true}";
                        let _ = sock.write_all(resp.as_bytes());
                    }
                }
            }
        });

        let ep = VerifyEndpoint::parse(&format!("http://{addr}/verify")).unwrap();
        let job = VerifyJob {
            meta: sample_meta(),
            pcm16_le: vec![0x01, 0x02, 0x03, 0x04],
        };

        let d1 = verify_http(&ep, &job);
        assert!(d1.accept);
        assert_eq!(d1.text, "домовой");
        assert!((d1.infer_ms.unwrap() - 111.2).abs() < 0.1);

        let d2 = verify_http(&ep, &job);
        assert!(!d2.accept);
        assert_eq!(d2.reason, "http_503");

        let d3 = verify_http(&ep, &job);
        assert!(!d3.accept, "partial body + timeout must fail closed");

        let d4 = verify_http(&ep, &job);
        assert!(!d4.accept);
        assert_eq!(d4.reason, "response_too_large");

        handle.join().unwrap();
    }

    #[test]
    fn verify_worker_joins_cleanly_even_mid_blocking_read() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected_tx, connected_rx) = channel();
        let server = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf);
            let _ = connected_tx.send(());
            // Hold connection open silently to simulate slow/hung peer.
            std::thread::sleep(Duration::from_millis(800));
        });

        let ep = VerifyEndpoint::parse(&format!("http://{addr}/verify")).unwrap();
        let worker = VerifyWorker::spawn(ep).unwrap();
        worker.submit(VerifyJob {
            meta: sample_meta(),
            pcm16_le: vec![1, 2, 3, 4],
        });
        connected_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        let t0 = Instant::now();
        drop(worker);
        assert!(
            t0.elapsed() < Duration::from_millis(250),
            "Drop should interrupt active socket and join promptly, took {:?}",
            t0.elapsed()
        );
        server.join().unwrap();
    }
}
