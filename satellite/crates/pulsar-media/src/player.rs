//! Воспроизведение через GStreamer из прошивки Яндекса в PCM воспроизведения модели
//! (`Model::playback_pcm`: dmix, обычно за softvol — см. `Model::master_pcm`). Два независимых
//! канала:
//!   Music    — содержимое media_player, ставится на паузу и приглушается.
//!   Announce — TTS, объявления, earcons; играет поверх приглушённой музыки. Декодируется своим
//!              playbin, выводится писателем [`crate::pcm_out`] вместо alsasink.
//!
//! Threading: a dedicated thread runs a GMainLoop on the default GMainContext; the bus watches and
//! timeouts live there, and so does the state machine ([`Machine`], in a thread-local). Handle
//! methods marshal work into it with g_idle_add; events go back through the channel `spawn`
//! returns. One player per process (it owns the default main context).

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::ffi::{CStr, CString, c_void};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;

use log::{debug, error, info, warn};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use pulsar_core::i18n::language;
use pulsar_core::model::Model;

use crate::messages;

use crate::gst::{self, Api, Call, MainLoop, Pipeline};
use crate::pcm_out::{self, OutEvent, Output};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Channel {
    Music,
    Announce,
}

impl Channel {
    fn index(self) -> usize {
        self as usize
    }

    fn from_index(i: usize) -> Option<Channel> {
        match i {
            0 => Some(Channel::Music),
            1 => Some(Channel::Announce),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PlayState {
    Idle,
    Loading,
    Playing,
    Paused,
    Error,
}

impl PlayState {
    fn name(self) -> &'static str {
        match self {
            PlayState::Idle => "IDLE",
            PlayState::Loading => "LOADING",
            PlayState::Playing => "PLAYING",
            PlayState::Paused => "PAUSED",
            PlayState::Error => "ERROR",
        }
    }

    fn from_u8(v: u8) -> PlayState {
        match v {
            1 => PlayState::Loading,
            2 => PlayState::Playing,
            3 => PlayState::Paused,
            4 => PlayState::Error,
            _ => PlayState::Idle,
        }
    }
}

/// Идентификатор запроса воспроизведения, возвращаемый в [`PlayerEvent::Done`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub struct PlayId(pub u64);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PlayOutcome {
    /// Все URL проиграны до конца.
    Played,
    /// Запрос остановлен или вытеснен.
    Interrupted,
    /// Ошибка воспроизведения или пустой список.
    Failed,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SeekMode {
    Absolute,
    Relative,
    Invalid,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum EndReason {
    None,
    Eos,
    Stopped,
    Replaced,
    Error,
}

impl EndReason {
    pub fn as_str(self) -> &'static str {
        match self {
            EndReason::None => "",
            EndReason::Eos => "eos",
            EndReason::Stopped => "stopped",
            EndReason::Replaced => "replaced",
            EndReason::Error => "error",
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct MusicTelemetry {
    pub play_id: u64,
    pub state: PlayState,
    pub seeking: bool,
    pub position_ms: i64,
    pub duration_ms: i64,
    pub seekable: bool,
    pub end_reason: EndReason,
    pub last_seek_req: String,
    pub last_seek_ok: bool,
    pub last_seek_err: &'static str,
    pub last_seek_pos_ms: i64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PlayerEvent {
    State(Channel, PlayState),
    /// Подтверждённый старт или возобновление Music, с порядком фронта на потоке GLib.
    MusicStarted {
        id: PlayId,
        order: u64,
    },
    /// Начало вывода ANNOUNCE; id позволяет отбрасывать события заменённого ответа.
    Started {
        id: PlayId,
    },
    /// Ровно одно событие на принятый запрос. При замене `Interrupted` предшествует событиям
    /// нового запроса. Если GLib уже завершил список, результат сохраняется; получатель сверяет id.
    Done {
        id: PlayId,
        outcome: PlayOutcome,
    },
    /// Снимок состояния канала Music для диагностического сенсора и подтверждения seek.
    MusicTelemetry(MusicTelemetry),
}

// GstPlayFlags: AUDIO | SOFT_VOLUME (no video/text/visualisation). BUFFERING (1 << 8) is left out
// on purpose: in this playbin (GStreamer 1.14.5) it only sets uridecodebin "use-buffering", which
// reaches decodebin for non-stream uris (local files) alone. http(s) uris always get a queue2 with
// use-buffering=TRUE and adaptive (HLS) ones decodebin buffering regardless, so MSG_BUFFERING
// already arrives for every network source. Stock maind sets use-buffering because its own
// souphttpsrc ! decodebin pipelines have no queue2.
const PLAY_FLAGS: u32 = (1 << 1) | (1 << 4);
// MUSIC retries of an http(s) uri after a network failure (1, 2, 4 s apart), and the playtime
// after which a failure counts as a new outage rather than as another retry of the same one.
const MAX_RETRIES: u32 = 3;
const RETRY_RESET_MS: i64 = 60_000;
// GstResourceError codes souphttpsrc (1.14) posts for connection/TLS failures, unexpected HTTP
// statuses and transfers broken after its own reconnect attempts (OPEN_READ, READ).
const RESOURCE_ERROR_OPEN_READ: i32 = 5;
const RESOURCE_ERROR_READ: i32 = 9;
// Linear gain ramp (0.05 per 20 ms, full scale in 400 ms) to avoid clicks when ducking.
const RAMP_STEP: f64 = 0.05;
const RAMP_MS: u32 = 20;

/// GstState values the player sets or compares.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum GstState {
    Null = 1,
    Paused = 3,
    Playing = 4,
}

/// A bus message, as far as the player reads it.
#[derive(Debug)]
pub(crate) enum Msg {
    Eos,
    Error(ErrorInfo),
    Warning(String),
    #[allow(dead_code, reason = "ignored because both channels use pcm_out")]
    Buffering(i32),
    /// Of the pipeline itself; `new` is the GstState reached.
    StateChanged {
        new: i32,
    },
    ClockLost,
    DurationChanged,
    Other,
}

/// A GError from an error / warning message.
#[derive(Debug)]
pub(crate) struct ErrorInfo {
    pub(crate) message: String,
    pub(crate) debug: Option<String>,
    /// (domain quark, code); None when the message carried no GError.
    pub(crate) domain_code: Option<(u32, i32)>,
}

/// GLib timeouts of the state machine.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Timer {
    Retry(Channel),
    Ramp(Channel),
}

impl Timer {
    fn tag(self) -> usize {
        match self {
            Timer::Retry(ch) => ch.index() * 2,
            Timer::Ramp(ch) => ch.index() * 2 + 1,
        }
    }

    fn from_tag(tag: usize) -> Option<Timer> {
        let ch = Channel::from_index(tag / 2)?;
        Some(if tag.is_multiple_of(2) {
            Timer::Retry(ch)
        } else {
            Timer::Ramp(ch)
        })
    }
}

/// http(s)://, file:// or other uris pass unchanged; an absolute path becomes file://.
pub(crate) fn to_uri(u: &str) -> Cow<'_, str> {
    if u.contains("://") {
        Cow::Borrowed(u)
    } else if u.starts_with('/') {
        Cow::Owned(format!("file://{u}"))
    } else {
        Cow::Borrowed(u)
    }
}

/// souphttpsrc (1.14) writes the libsoup status into the error's debug text as
/// "<reason> (<status>), URL: <uri>, Redirect to: ..."; -1 when there is none.
pub(crate) fn soup_status(dbg: Option<&str>) -> i32 {
    let Some(dbg) = dbg else { return -1 };
    let Some(p) = dbg.find("), URL: ") else {
        return -1;
    };
    let b = dbg.as_bytes();
    let mut q = p;
    while q > 0 && b[q - 1].is_ascii_digit() {
        q -= 1;
    }
    if q == p || q == 0 || b[q - 1] != b'(' {
        return -1;
    }
    // atoi of the digits; saturating where C's atoi would overflow.
    b[q..p].iter().fold(0i32, |n, d| {
        n.saturating_mul(10).saturating_add(i32::from(d - b'0'))
    })
}

/// MUSIC http(s) streams only: the network may come back, a local file or a TTS answer will not
/// (and a late answer is worse than none). `url` as given to play().
pub(crate) fn retryable(
    ch: Channel,
    url: &str,
    err: &ErrorInfo,
    resource_quark: impl FnOnce() -> u32,
) -> bool {
    let Some((domain, code)) = err.domain_code else {
        return false;
    };
    if ch != Channel::Music || !(url.starts_with("http://") || url.starts_with("https://")) {
        return false;
    }
    // Transport failures (libsoup status < 100: DNS, connect, TLS, broken transfer), 5xx, 408 and
    // 429 may pass; other HTTP statuses (404, 403, ...) will not.
    let status = soup_status(err.debug.as_deref());
    if status >= 0 {
        return !(100..500).contains(&status) || status == 408 || status == 429;
    }
    let resource = resource_quark();
    resource != 0
        && domain == resource
        && (code == RESOURCE_ERROR_OPEN_READ || code == RESOURCE_ERROR_READ)
}

/// The next retry of a url that failed `retries` times so far and last (re)started at
/// `started_ms`: (retries including this one, delay in ms), None when they are used up.
pub(crate) fn next_retry(retries: u32, started_ms: i64, now_ms: i64) -> Option<(u32, u32)> {
    let retries = if now_ms - started_ms >= RETRY_RESET_MS {
        0
    } else {
        retries
    };
    (retries < MAX_RETRIES).then(|| (retries + 1, 1000 << retries))
}

/// Channel gain 0..1 (NaN = 0), as C++ `std::min(1.0, std::max(0.0, double(gain)))`.
fn clamp_gain(gain: f32) -> f64 {
    let g = f64::from(gain);
    let g = if 0.0 < g { g } else { 0.0 };
    if g < 1.0 { g } else { 1.0 }
}

/// What the state machine does to GStreamer (and GLib timeouts); faked by the tests.
pub(crate) trait Backend: Send {
    /// false on GST_STATE_CHANGE_FAILURE.
    fn set_state(&mut self, ch: Channel, s: GstState) -> bool;
    fn set_uri(&mut self, ch: Channel, uri: &str);
    fn set_volume(&mut self, ch: Channel, v: f64);
    fn set_earcon_gain(&mut self, _v: f32) {}
    /// ns; None without gst_element_query_position or when the query fails.
    fn query_position(&mut self, ch: Channel) -> Option<i64>;
    /// Длительность в нс; None для live-потоков или при ошибке запроса.
    fn query_duration(&mut self, ch: Channel) -> Option<i64>;
    /// Whether gst_element_seek_simple exists.
    fn can_seek(&self) -> bool;
    fn seek(&mut self, ch: Channel, pos_ns: i64) -> bool;
    fn resource_error_quark(&self) -> u32;
    fn timeout_add(&mut self, ms: u32, t: Timer) -> u32;
    fn source_remove(&mut self, id: u32);
    fn now_ms(&self) -> i64;
    /// The pipeline's address (message sources are compared with it).
    fn element(&self, ch: Channel) -> *const c_void;
    /// PCM output: item `item` starts (the pipeline is in NULL); false when its output could not
    /// be set up.
    fn out_begin(
        &mut self,
        ch: Channel,
        item: u64,
        assist_gain: Option<Arc<AtomicU32>>,
        bypass_floor: bool,
    ) -> bool;
    /// Channel reached EOS and its pipeline is in NULL: the output plays the rest, then reports
    /// PlayedOut.
    fn out_end(&mut self, ch: Channel);
    /// Channel's pipeline is in NULL: the output drops the current item and stops at once.
    fn out_flush(&mut self, ch: Channel);
    /// Channel paused: stops and closes the PCM while keeping the queued feed intact.
    fn out_pause(&mut self, ch: Channel);
    /// Channel resumed from pause.
    fn out_resume(&mut self, ch: Channel);
    /// Слышимая длительность проигранных медиаданных текущего элемента, мс.
    fn out_played_ms(&self, ch: Channel) -> i64;
    /// Сброс накопленного preroll-буфера Feed после gst.seek перед выходом из паузы.
    fn out_discard_queued(&self, ch: Channel);
}

struct PendingPlay {
    id: PlayId,
    // Для Music: порядок запроса до первого Playing, затем последний фактический старт.
    order: u64,
}

/// State shared by the handle (runtime thread) and the GLib thread.
pub(crate) struct Shared {
    /// PlayState per channel; written by the GLib thread only, before the State event.
    states: [AtomicU8; 2],
    /// Per channel: the play() whose Done is still owed.
    pending: Mutex<[Option<PendingPlay>; 2]>,
    events: UnboundedSender<PlayerEvent>,
}

impl Shared {
    fn new(events: UnboundedSender<PlayerEvent>) -> Shared {
        Shared {
            states: [AtomicU8::new(0), AtomicU8::new(0)],
            pending: Mutex::new([None, None]),
            events,
        }
    }

    fn state(&self, ch: Channel) -> PlayState {
        PlayState::from_u8(self.states[ch.index()].load(Ordering::Relaxed))
    }

    fn send(&self, ev: PlayerEvent) {
        // The receiver may be gone at shutdown.
        let _ = self.events.send(ev);
    }

    /// Замена или остановка на стороне вызывающего сразу завершает предыдущий запрос.
    fn supersede(&self, ch: Channel, new: Option<PlayId>) {
        let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let new = new.map(|id| PendingPlay {
            id,
            order: if ch == Channel::Music {
                pulsar_core::audio_start_order()
            } else {
                0
            },
        });
        if let Some(old) = std::mem::replace(&mut p[ch.index()], new) {
            self.send(PlayerEvent::Done {
                id: old.id,
                outcome: PlayOutcome::Interrupted,
            });
        }
    }

    fn music_started(&self, id: PlayId) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let event = if let Some(play) = &mut pending[Channel::Music.index()]
            && play.id == id
        {
            play.order = pulsar_core::audio_start_order();
            PlayerEvent::MusicStarted {
                id,
                order: play.order,
            }
        } else {
            PlayerEvent::State(Channel::Music, PlayState::Playing)
        };
        self.states[Channel::Music.index()].store(PlayState::Playing as u8, Ordering::Relaxed);
        self.send(event);
    }

    fn cancel_music_before(&self, order: u64) -> Option<PlayId> {
        // Фронт GLib и отмена запроса используют один замок, не порядок доставки событий.
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let music = &mut pending[Channel::Music.index()];
        let id = music.as_ref().filter(|play| play.order < order)?.id;
        *music = None;
        self.send(PlayerEvent::Done {
            id,
            outcome: PlayOutcome::Interrupted,
        });
        Some(id)
    }

    /// Отправляет результат списка `id`, только если его Done ещё не отправлен.
    fn complete(&self, ch: Channel, id: PlayId, outcome: PlayOutcome) -> bool {
        let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = &mut p[ch.index()];
        if slot.as_ref().is_none_or(|play| play.id != id) {
            return false;
        }
        *slot = None;
        self.send(PlayerEvent::Done { id, outcome });
        true
    }
}

/// GLib-thread state of one channel.
struct Chan {
    urls: Vec<String>,
    index: usize,
    /// The play() that loaded `urls`.
    item: PlayId,
    /// A url list is loaded.
    active: bool,
    /// The user wants PLAYING (false = paused).
    want_play: bool,
    buffering: bool,
    reached_playing: bool,
    music_start_reported: bool,
    /// ANNOUNCE: the output item of the current url (0 = none).
    out_gen: u64,
    all_ok: bool,
    /// Network retries of the current url.
    retries: u32,
    /// Last (re)start of the current url.
    started_ms: i64,
    /// Position to seek to once a retried url has prerolled.
    resume_ns: i64,
    /// Целевая позиция активной пользовательской перемотки (отдельно от сетевого retry).
    seek_target_ns: i64,
    /// Базовая позиция в мс от начала текущего трека (0 при старте, target_ms после seek).
    seek_base_ms: i64,
    /// Длительность текущего элемента в мс (-1 если неизвестна / live).
    duration_ms: i64,
    /// Идёт переоткрытие пайплайна для перемотки (play_id сохраняется, MediaState не уходит в Idle).
    seeking: bool,
    /// После EOS: пайплайн в NULL, PCM-выход доигрывает хвост до PlayedOut.
    draining: bool,
    /// Позиция до начала seek (для восстановления при ошибке после flush).
    seek_prev_ms: i64,
    /// Идентификатор текущей операции seek.
    seek_req_id: String,
    /// Ограниченный кэш дедупликации seek текущего play_id (request_id, ok, err, pos_ms).
    seek_cache: VecDeque<(String, bool, &'static str, i64)>,
    /// Последний завершённый запрос seek (для отчёта в HA).
    last_seek_req: String,
    last_seek_ok: bool,
    last_seek_err: &'static str,
    last_seek_pos_ms: i64,
    /// Явная причина завершения последнего элемента.
    end_reason: EndReason,
    /// GLib timeout of a pending retry.
    retry_src: u32,
    gain_cur: f64,
    gain_target: f64,
    ramp_src: u32,
}

impl Chan {
    fn new() -> Chan {
        Chan {
            urls: Vec::new(),
            index: 0,
            item: PlayId(0),
            active: false,
            want_play: false,
            buffering: false,
            reached_playing: false,
            music_start_reported: false,
            out_gen: 0,
            all_ok: true,
            retries: 0,
            started_ms: 0,
            resume_ns: 0,
            seek_target_ns: 0,
            seek_base_ms: 0,
            duration_ms: -1,
            seeking: false,
            draining: false,
            seek_prev_ms: 0,
            seek_req_id: String::new(),
            seek_cache: VecDeque::new(),
            last_seek_req: String::new(),
            last_seek_ok: false,
            last_seek_err: "",
            last_seek_pos_ms: -1,
            end_reason: EndReason::None,
            retry_src: 0,
            gain_cur: 1.0,
            gain_target: 1.0,
            ramp_src: 0,
        }
    }
}

/// The player's state machine; runs on the GLib thread.
pub(crate) struct Machine {
    backend: Box<dyn Backend>,
    shared: Arc<Shared>,
    chans: [Chan; 2],
    /// Last PCM output item per channel.
    out_gen: [u64; 2],
}

impl Machine {
    fn new(backend: Box<dyn Backend>, shared: Arc<Shared>) -> Machine {
        Machine {
            backend,
            shared,
            chans: [Chan::new(), Chan::new()],
            out_gen: [0; 2],
        }
    }

    fn set_state(&mut self, ch: Channel, s: PlayState) {
        let prev = self.shared.state(ch);
        if prev == s {
            return;
        }
        debug!(
            "{}",
            messages::player_state(language(), ch.index(), prev.name(), s.name())
        );
        let c = &mut self.chans[ch.index()];
        if ch == Channel::Music && s == PlayState::Playing && !c.music_start_reported {
            c.music_start_reported = true;
            self.shared.music_started(c.item);
        } else {
            self.shared.states[ch.index()].store(s as u8, Ordering::Relaxed);
            self.shared.send(PlayerEvent::State(ch, s));
        }
    }

    fn loading_or_paused(&self, ch: Channel) -> PlayState {
        if self.chans[ch.index()].want_play {
            PlayState::Loading
        } else {
            PlayState::Paused
        }
    }

    fn cancel_retry(&mut self, ch: Channel) {
        let src = std::mem::take(&mut self.chans[ch.index()].retry_src);
        if src != 0 {
            self.backend.source_remove(src);
        }
    }

    fn halt(&mut self, ch: Channel, failed: bool) {
        self.cancel_retry(ch);
        self.backend.set_state(ch, GstState::Null);
        self.backend.out_flush(ch);
        let c = &mut self.chans[ch.index()];
        c.out_gen = 0;
        c.active = false;
        c.buffering = false;
        c.seeking = false;
        c.draining = false;
        c.seek_target_ns = 0;
        c.seek_req_id.clear();
        c.urls.clear();
        if failed {
            self.set_state(ch, PlayState::Error);
        }
        self.set_state(ch, PlayState::Idle);
    }

    fn finish(&mut self, ch: Channel, ok: bool) {
        if ch == Channel::Music {
            self.chans[ch.index()].end_reason = if ok { EndReason::Eos } else { EndReason::Error };
        }
        self.halt(ch, !ok);
        let item = self.chans[ch.index()].item;
        let outcome = if ok {
            PlayOutcome::Played
        } else {
            PlayOutcome::Failed
        };
        self.shared.complete(ch, item, outcome);
        if ch == Channel::Music {
            self.emit_music_telemetry();
        }
    }

    fn audible_position_ms(&self, ch: Channel) -> i64 {
        let c = &self.chans[ch.index()];
        if !c.active {
            return -1;
        }
        if c.seeking {
            return c.seek_prev_ms;
        }
        let pos = c
            .seek_base_ms
            .saturating_add(self.backend.out_played_ms(ch))
            .max(0);
        if c.duration_ms > 0 {
            pos.min(c.duration_ms)
        } else {
            pos
        }
    }

    fn emit_music_telemetry(&self) {
        let c = &self.chans[Channel::Music.index()];
        let state = self.shared.state(Channel::Music);
        let pos = self.audible_position_ms(Channel::Music);
        let seekable = c.active && self.backend.can_seek() && c.duration_ms > 0;
        self.shared
            .send(PlayerEvent::MusicTelemetry(MusicTelemetry {
                play_id: c.item.0,
                state,
                seeking: c.seeking,
                position_ms: pos,
                duration_ms: c.duration_ms,
                seekable,
                end_reason: c.end_reason,
                last_seek_req: c.last_seek_req.clone(),
                last_seek_ok: c.last_seek_ok,
                last_seek_err: c.last_seek_err,
                last_seek_pos_ms: c.last_seek_pos_ms,
            }));
    }

    fn is_valid_seek_req_id(req: &str) -> bool {
        req.is_empty()
            || (req.len() <= 24
                && req
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')))
    }

    fn cache_seek_result(&mut self, request_id: String, ok: bool, err: &'static str, pos_ms: i64) {
        let c = &mut self.chans[Channel::Music.index()];
        if !request_id.is_empty() {
            c.seek_cache.retain(|(id, _, _, _)| id != &request_id);
            if c.seek_cache.len() >= 16 {
                c.seek_cache.pop_front();
            }
            c.seek_cache.push_back((request_id.clone(), ok, err, pos_ms));
        }
        c.last_seek_req = request_id;
        c.last_seek_ok = ok;
        c.last_seek_err = err;
        c.last_seek_pos_ms = pos_ms;
    }

    fn record_seek_error(&mut self, request_id: String, err: &'static str) {
        let pos = self.audible_position_ms(Channel::Music);
        let c = &mut self.chans[Channel::Music.index()];
        c.last_seek_req = request_id;
        c.last_seek_ok = false;
        c.last_seek_err = err;
        c.last_seek_pos_ms = pos;
        self.emit_music_telemetry();
    }

    fn seek_music(
        &mut self,
        mode: SeekMode,
        value_ms: i64,
        request_id: String,
        playback_id: String,
    ) {
        if !Self::is_valid_seek_req_id(&request_id) {
            warn!("pulsar-media: rejected invalid seek request_id");
            return;
        }
        let i = Channel::Music.index();
        if !self.chans[i].active || self.chans[i].urls.is_empty() {
            self.record_seek_error(request_id, "no_media");
            return;
        }
        // Сначала проверяем playback_id, чтобы чужой трек никогда не получил кэш от старого.
        if !playback_id.is_empty() && playback_id != self.chans[i].item.0.to_string() {
            self.record_seek_error(request_id, "stale_playback");
            return;
        }
        // Повтор выполняющегося запроса не возвращает противоречивый busy: переизлучаем seeking.
        if self.chans[i].seeking
            && !request_id.is_empty()
            && self.chans[i].seek_req_id == request_id
        {
            self.emit_music_telemetry();
            return;
        }
        // Дедупликация по ограниченному кэшу текущего play_id.
        if !request_id.is_empty()
            && let Some((id, ok, err, pos_ms)) = self.chans[i]
                .seek_cache
                .iter()
                .find(|(id, _, _, _)| id == &request_id)
                .cloned()
        {
            let c = &mut self.chans[i];
            c.last_seek_req = id;
            c.last_seek_ok = ok;
            c.last_seek_err = err;
            c.last_seek_pos_ms = pos_ms;
            self.emit_music_telemetry();
            return;
        }
        if self.chans[i].seeking {
            self.record_seek_error(request_id, "busy");
            return;
        }
        if mode == SeekMode::Invalid {
            self.record_seek_error(request_id, "invalid_mode");
            return;
        }
        if self.chans[i].duration_ms <= 0
            && let Some(dur_ns) = self.backend.query_duration(Channel::Music)
        {
            self.chans[i].duration_ms = dur_ns / 1_000_000;
        }
        let dur_ms = self.chans[i].duration_ms;
        if !self.backend.can_seek() || dur_ms <= 0 {
            self.record_seek_error(request_id, "not_seekable");
            return;
        }
        let cur_ms = self.audible_position_ms(Channel::Music).max(0);
        let target_ms = match mode {
            SeekMode::Absolute => {
                if value_ms < 0 {
                    self.record_seek_error(request_id, "out_of_range");
                    return;
                }
                value_ms
            }
            SeekMode::Relative => cur_ms.saturating_add(value_ms).max(0),
            SeekMode::Invalid => unreachable!(),
        };
        if target_ms >= dur_ms {
            self.record_seek_error(request_id, "out_of_range");
            return;
        }

        // Переоткрываем только конвейер Music (сохраняя play_id и не трогая Announce),
        // чтобы в Feed/socket/ALSA не осталось старого буфера и не было ложного Idle.
        self.cancel_retry(Channel::Music);
        let uri = to_uri(&self.chans[i].urls[self.chans[i].index]).into_owned();
        self.backend.set_state(Channel::Music, GstState::Null);
        self.backend.out_flush(Channel::Music);
        self.backend.set_uri(Channel::Music, &uri);
        self.out_gen[i] += 1;
        let out_item = self.out_gen[i];
        let c = &mut self.chans[i];
        c.out_gen = out_item;
        c.seeking = true;
        c.draining = false;
        c.seek_prev_ms = cur_ms;
        c.seek_req_id = request_id.clone();
        c.seek_target_ns = target_ms.saturating_mul(1_000_000);
        c.resume_ns = 0;
        c.end_reason = EndReason::None;
        c.buffering = false;
        c.reached_playing = false;

        if !self.backend.out_begin(Channel::Music, out_item, None, false) {
            self.chans[i].seeking = false;
            self.chans[i].seek_req_id.clear();
            self.chans[i].seek_target_ns = 0;
            self.cache_seek_result(request_id, false, "seek_failed", -1);
            // Старый конвейер уже в NULL: завершаем канал чисто, не оставляя мёртвый active=true.
            self.finish(Channel::Music, false);
            return;
        }
        // Держим вывод PCM на паузе до завершения gst.seek на Paused, чтобы preroll с 0 не попал в ALSA.
        self.backend.out_pause(Channel::Music);
        if !self.backend.set_state(Channel::Music, GstState::Paused) {
            self.chans[i].seeking = false;
            self.chans[i].seek_req_id.clear();
            self.chans[i].seek_target_ns = 0;
            self.cache_seek_result(request_id, false, "seek_failed", -1);
            self.finish(Channel::Music, false);
            return;
        }
        self.emit_music_telemetry();
    }

    // Every (re)start passes through NULL: GstPipeline's auto-flush-bus (on by default) drops
    // all queued bus messages on READY -> NULL, so an EOS/ERROR still pending from the previous
    // uri cannot end this one.
    fn start_current(
        &mut self,
        ch: Channel,
        assist_gain: Option<Arc<AtomicU32>>,
        bypass_floor: bool,
    ) {
        let c = &self.chans[ch.index()];
        let uri = to_uri(&c.urls[c.index]).into_owned();
        info!(
            "{}",
            messages::play(language(), ch.index(), c.index + 1, c.urls.len(), &uri)
        );
        self.backend.set_state(ch, GstState::Null);
        // After NULL: the fdsink no longer writes the fd the output closes.
        self.backend.out_flush(ch);
        self.backend.set_uri(ch, &uri);
        self.out_gen[ch.index()] += 1;
        let item = self.out_gen[ch.index()];
        self.chans[ch.index()].out_gen = item;
        if !self.backend.out_begin(ch, item, assist_gain, bypass_floor) {
            error!("{}", messages::no_output(language(), ch.index(), &uri));
            self.advance(ch, false);
            return;
        }
        let now = self.backend.now_ms();
        let c = &mut self.chans[ch.index()];
        c.buffering = false;
        c.reached_playing = false;
        c.started_ms = now;
        let want = c.want_play;
        self.set_state(ch, self.loading_or_paused(ch));
        if !want {
            self.backend.out_pause(ch);
        }
        let target = if want {
            GstState::Playing
        } else {
            GstState::Paused
        };
        if !self.backend.set_state(ch, target) {
            error!(
                "{}",
                messages::set_state_failed(language(), ch.index(), &uri)
            );
            self.advance(ch, false);
        }
    }

    /// Current url finished (ok) or failed; go to the next or finish the list.
    fn advance(&mut self, ch: Channel, ok: bool) {
        if ch == Channel::Music && self.chans[ch.index()].seeking {
            let req_id = std::mem::take(&mut self.chans[ch.index()].seek_req_id);
            self.chans[ch.index()].seeking = false;
            self.chans[ch.index()].seek_target_ns = 0;
            self.cache_seek_result(req_id, false, "seek_failed", -1);
        }
        let c = &mut self.chans[ch.index()];
        c.all_ok = c.all_ok && ok;
        c.retries = 0;
        c.resume_ns = 0;
        c.draining = false;
        if c.index + 1 < c.urls.len() {
            c.index += 1;
            c.seek_base_ms = 0;
            c.duration_ms = -1;
            c.seeking = false;
            c.seek_target_ns = 0;
            c.seek_req_id.clear();
            self.start_current(ch, None, false);
        } else {
            let all_ok = c.all_ok;
            self.finish(ch, all_ok);
        }
    }

    /// Restarts the current uri after a backoff, resuming at the position reached (live streams
    /// refuse the seek and simply restart); false when the retries are used up.
    fn schedule_retry(&mut self, ch: Channel) -> bool {
        let now = self.backend.now_ms();
        let c = &mut self.chans[ch.index()];
        let Some((retries, delay)) = next_retry(c.retries, c.started_ms, now) else {
            return false;
        };
        c.retries = retries;
        warn!(
            "{}",
            messages::network_retry(language(), ch.index(), retries, MAX_RETRIES, delay)
        );
        if ch == Channel::Music {
            // При активном seek сохраняем пользовательскую цель seek_target_ns нетронутой.
            if !self.chans[ch.index()].seeking {
                let played_ms = self.backend.out_played_ms(Channel::Music);
                if played_ms > 0 {
                    let audible_ms = self.audible_position_ms(Channel::Music);
                    if audible_ms > 0 {
                        self.chans[ch.index()].resume_ns = audible_ms.saturating_mul(1_000_000);
                    }
                } else if let Some(pos) = self.backend.query_position(ch)
                    && pos > 0
                {
                    self.chans[ch.index()].resume_ns = pos;
                }
            }
        } else if let Some(pos) = self.backend.query_position(ch)
            && pos > 0
        {
            self.chans[ch.index()].resume_ns = pos;
        }
        self.backend.set_state(ch, GstState::Null);
        self.backend.out_flush(ch);
        let c = &mut self.chans[ch.index()];
        c.out_gen = 0;
        c.buffering = false;
        c.reached_playing = false;
        c.draining = false;
        self.set_state(ch, self.loading_or_paused(ch));
        self.chans[ch.index()].retry_src = self.backend.timeout_add(delay, Timer::Retry(ch));
        true
    }

    fn retry_tick(&mut self, ch: Channel) {
        let c = &mut self.chans[ch.index()];
        c.retry_src = 0;
        if c.active {
            self.start_current(ch, None, false);
        }
    }

    fn apply_target_state(&mut self, ch: Channel) {
        let c = &self.chans[ch.index()];
        if !c.active {
            return;
        }
        if c.retry_src != 0 {
            // Waiting to retry: the pipeline stays in NULL until retry_tick.
            self.set_state(ch, self.loading_or_paused(ch));
            return;
        }
        let (want, buffering, reached) = (c.want_play, c.buffering, c.reached_playing);
        let st = if want && !buffering {
            GstState::Playing
        } else {
            GstState::Paused
        };
        self.backend.set_state(ch, st);
        if !want {
            self.backend.out_pause(ch);
            self.set_state(ch, PlayState::Paused);
        } else {
            self.backend.out_resume(ch);
            if buffering || !reached {
                self.set_state(ch, PlayState::Loading);
            } else {
                self.set_state(ch, PlayState::Playing);
            }
        }
    }

    fn handle_message(&mut self, ch: Channel, msg: Msg) {
        if !self.chans[ch.index()].active {
            return;
        }
        let i = ch.index();
        match msg {
            Msg::Eos => {
                info!("{}", messages::eos(language(), i));
                self.chans[i].draining = true;
                // Done once the output has played the rest (OutEvent::PlayedOut).
                self.backend.set_state(ch, GstState::Null);
                self.backend.out_end(ch);
            }
            Msg::Error(err) => {
                error!(
                    "{}",
                    messages::player_error(
                        language(),
                        i,
                        &err.message,
                        err.debug.as_deref().unwrap_or("")
                    )
                );
                let c = &self.chans[i];
                let backend = &self.backend;
                let retry = retryable(ch, &c.urls[c.index], &err, || {
                    backend.resource_error_quark()
                });
                if !retry || !self.schedule_retry(ch) {
                    self.advance(ch, false);
                }
            }
            Msg::Warning(message) => warn!("{}", messages::player_warning(language(), i, message)),
            // Both channels use pcm_out, which primes itself and feeds silence on network stalls:
            // queue2 drains into playsink's queue, so pausing on Buffering would starve the output.
            Msg::Buffering(_) => {}
            Msg::StateChanged { new } => {
                if ch == Channel::Music
                    && new >= GstState::Paused as i32
                    && self.chans[i].duration_ms <= 0
                    && let Some(dur_ns) = self.backend.query_duration(ch)
                {
                    self.chans[i].duration_ms = dur_ns / 1_000_000;
                }
                if ch == Channel::Music && self.chans[i].seeking && new >= GstState::Paused as i32 {
                    let target_ns = std::mem::take(&mut self.chans[i].seek_target_ns);
                    let target_ms = target_ns / 1_000_000;
                    let sought = target_ms == 0 || self.backend.seek(ch, target_ns);
                    self.backend.out_discard_queued(ch);
                    let req_id = std::mem::take(&mut self.chans[i].seek_req_id);
                    // Применяем актуальный want_play (если пользователь нажал паузу во время seek).
                    let want_play = self.chans[i].want_play;
                    if sought {
                        {
                            let c = &mut self.chans[i];
                            c.seek_base_ms = target_ms;
                            c.seeking = false;
                        }
                        self.cache_seek_result(req_id, true, "", target_ms);
                        if want_play {
                            self.backend.out_resume(ch);
                            self.backend.set_state(ch, GstState::Playing);
                        } else {
                            self.set_state(ch, PlayState::Paused);
                        }
                    } else {
                        // Восстанавливаем воспроизведение после разрушения конвейера, чтобы не оставить тишину.
                        let prev_ms = self.chans[i].seek_prev_ms;
                        let recovered_ms = if prev_ms > 0
                            && self.backend.seek(ch, prev_ms.saturating_mul(1_000_000))
                        {
                            prev_ms
                        } else {
                            0
                        };
                        self.backend.out_discard_queued(ch);
                        {
                            let c = &mut self.chans[i];
                            c.seek_base_ms = recovered_ms;
                            c.seeking = false;
                        }
                        self.cache_seek_result(req_id, false, "seek_failed", recovered_ms);
                        if want_play {
                            self.backend.out_resume(ch);
                            self.backend.set_state(ch, GstState::Playing);
                        } else {
                            self.set_state(ch, PlayState::Paused);
                        }
                    }
                    self.emit_music_telemetry();
                } else if self.chans[i].resume_ns > 0
                    && new >= GstState::Paused as i32
                    && self.backend.can_seek()
                {
                    let pos = std::mem::take(&mut self.chans[i].resume_ns);
                    let sought = self.backend.seek(ch, pos);
                    if ch == Channel::Music {
                        self.chans[i].seek_base_ms = if sought { pos / 1_000_000 } else { 0 };
                    }
                    let lang = language();
                    info!(
                        "{}",
                        messages::seek(
                            lang,
                            i,
                            if sought {
                                messages::resumed(lang)
                            } else {
                                messages::restarted(lang)
                            },
                            pos / 1_000_000
                        )
                    );
                }
            }
            Msg::ClockLost => {
                self.backend.set_state(ch, GstState::Paused);
                self.apply_target_state(ch);
            }
            Msg::DurationChanged => {
                if ch == Channel::Music
                    && let Some(dur_ns) = self.backend.query_duration(ch)
                {
                    let dur_ms = dur_ns / 1_000_000;
                    if dur_ms > 0 && dur_ms != self.chans[i].duration_ms {
                        self.chans[i].duration_ms = dur_ms;
                        self.emit_music_telemetry();
                    }
                }
            }
            Msg::Other => {}
        }
    }

    /// Progress of a channel's PCM output; events of an item no longer current are dropped.
    fn on_out(&mut self, ch: Channel, ev: OutEvent) {
        let (OutEvent::Started(item) | OutEvent::PlayedOut(item) | OutEvent::Failed(item)) = ev;
        let c = &mut self.chans[ch.index()];
        if !c.active || item != c.out_gen {
            return;
        }
        match ev {
            OutEvent::Started(_) => {
                if c.reached_playing {
                    return;
                }
                c.reached_playing = true;
                let want = c.want_play;
                let id = c.item;
                if want {
                    self.set_state(ch, PlayState::Playing);
                    if ch == Channel::Announce {
                        self.shared.send(PlayerEvent::Started { id });
                    }
                }
                if ch == Channel::Music {
                    if self.chans[ch.index()].duration_ms <= 0
                        && let Some(dur_ns) = self.backend.query_duration(ch)
                    {
                        self.chans[ch.index()].duration_ms = dur_ns / 1_000_000;
                    }
                    self.emit_music_telemetry();
                }
            }
            OutEvent::PlayedOut(_) => {
                c.out_gen = 0;
                info!("{}", messages::played_out(language(), ch.index()));
                self.advance(ch, true);
            }
            OutEvent::Failed(_) => {
                c.out_gen = 0;
                self.advance(ch, false);
            }
        }
    }

    fn ramp_tick(&mut self, ch: Channel) -> bool {
        let c = &mut self.chans[ch.index()];
        let d = c.gain_target - c.gain_cur;
        if d.abs() <= RAMP_STEP {
            c.gain_cur = c.gain_target;
        } else {
            c.gain_cur += if d > 0.0 { RAMP_STEP } else { -RAMP_STEP };
        }
        let cur = c.gain_cur;
        let done = c.gain_cur == c.gain_target;
        self.backend.set_volume(ch, cur);
        if done {
            self.chans[ch.index()].ramp_src = 0;
        }
        !done
    }

    /// A GLib timeout fired; true keeps it.
    fn on_timer(&mut self, t: Timer) -> bool {
        match t {
            Timer::Retry(ch) => {
                self.retry_tick(ch);
                false
            }
            Timer::Ramp(ch) => self.ramp_tick(ch),
        }
    }

    fn play(
        &mut self,
        ch: Channel,
        id: PlayId,
        urls: Vec<String>,
        assist_gain: Option<Arc<AtomicU32>>,
        bypass_floor: bool,
    ) {
        if urls.is_empty() {
            self.halt(ch, true);
            self.shared.complete(ch, id, PlayOutcome::Failed);
            return;
        }
        self.cancel_retry(ch);
        let was_active = self.chans[ch.index()].active;
        if ch == Channel::Music && was_active {
            self.chans[ch.index()].end_reason = EndReason::Replaced;
            self.emit_music_telemetry();
        }
        let c = &mut self.chans[ch.index()];
        c.urls = urls;
        c.index = 0;
        c.item = id;
        c.active = true;
        c.want_play = true;
        c.music_start_reported = false;
        c.all_ok = true;
        c.retries = 0;
        c.resume_ns = 0;
        c.seek_target_ns = 0;
        c.seek_base_ms = 0;
        c.duration_ms = -1;
        c.seeking = false;
        c.draining = false;
        c.seek_prev_ms = 0;
        c.seek_req_id.clear();
        c.seek_cache.clear();
        c.last_seek_req.clear();
        c.last_seek_ok = false;
        c.last_seek_err = "";
        c.last_seek_pos_ms = -1;
        c.end_reason = EndReason::None;
        self.start_current(ch, assist_gain, bypass_floor);
        if ch == Channel::Music {
            self.emit_music_telemetry();
        }
    }

    fn pause(&mut self, ch: Channel) {
        let c = &mut self.chans[ch.index()];
        // ANNOUNCE's output plays on regardless, and after EOS its pipeline must stay in NULL.
        if ch == Channel::Announce || !c.active || !c.want_play {
            return;
        }
        c.want_play = false;
        if c.seeking {
            // Пока идёт переоткрытие seek, не трогаем пайплайн: want_play применится по завершении.
            self.set_state(ch, PlayState::Paused);
        } else if c.draining {
            // После EOS пайплайн уже в NULL: ставим на паузу только PCM-выход.
            self.backend.out_pause(ch);
            self.set_state(ch, PlayState::Paused);
        } else {
            self.apply_target_state(ch);
        }
        if ch == Channel::Music {
            self.emit_music_telemetry();
        }
    }

    fn resume(&mut self, ch: Channel) {
        let c = &mut self.chans[ch.index()];
        if ch == Channel::Announce || !c.active || c.want_play {
            return;
        }
        c.want_play = true;
        c.music_start_reported = false;
        if c.seeking {
            // Актуальный want_play применится по завершении seek.
        } else if c.draining {
            self.backend.out_resume(ch);
            self.set_state(ch, PlayState::Playing);
        } else {
            self.apply_target_state(ch);
        }
        if ch == Channel::Music {
            self.emit_music_telemetry();
        }
    }

    fn stop(&mut self, ch: Channel) {
        if !self.chans[ch.index()].active {
            return;
        }
        info!("{}", messages::stop(language(), ch.index()));
        if ch == Channel::Music {
            self.chans[ch.index()].end_reason = EndReason::Stopped;
        }
        self.halt(ch, false);
        if ch == Channel::Music {
            self.emit_music_telemetry();
        }
    }

    fn set_earcon_gain(&mut self, gain: f32) {
        self.backend.set_earcon_gain(gain);
    }

    fn set_gain(&mut self, ch: Channel, gain: f64) {
        let c = &mut self.chans[ch.index()];
        c.gain_target = gain;
        if !c.active {
            // Nothing audible: apply at once, no ramp.
            let src = std::mem::take(&mut c.ramp_src);
            c.gain_cur = gain;
            if src != 0 {
                self.backend.source_remove(src);
            }
            self.backend.set_volume(ch, gain);
            return;
        }
        if c.ramp_src == 0 {
            self.chans[ch.index()].ramp_src = self.backend.timeout_add(RAMP_MS, Timer::Ramp(ch));
        }
    }

    /// After the main loop ended: no timeout may outlive the machine.
    fn teardown(&mut self) {
        for ch in [Channel::Music, Channel::Announce] {
            let src = std::mem::take(&mut self.chans[ch.index()].ramp_src);
            if src != 0 {
                self.backend.source_remove(src);
            }
            self.cancel_retry(ch);
        }
    }
}

thread_local! {
    // The GLib thread's machine: GLib dispatches every source of the default main context (bus
    // watches, timeouts, idle commands) on that thread. GStreamer calls made by the machine never
    // dispatch sources themselves, so the borrow is never re-entered. A panic in the machine
    // unwinds into an extern "C" callback and aborts the process (release builds abort anyway):
    // the supervisor restarts the daemon.
    static MACHINE: RefCell<Option<Machine>> = const { RefCell::new(None) };
}

fn with_machine<R>(f: impl FnOnce(&mut Machine) -> R) -> Option<R> {
    MACHINE.with_borrow_mut(|m| m.as_mut().map(f))
}

/// Bus watch of channel `tag`.
pub(crate) fn on_bus(tag: usize, msg: &gst::Message) {
    let Some(ch) = Channel::from_index(tag) else {
        return;
    };
    with_machine(|m| {
        if m.chans[ch.index()].active {
            let msg = msg.parse(m.backend.element(ch));
            m.handle_message(ch, msg);
        }
    });
}

/// PCM output event, delivered on the GLib thread.
fn on_out(ch: Channel, ev: OutEvent) {
    with_machine(|m| m.on_out(ch, ev));
}

/// GLib timeout `tag`; true keeps it.
pub(crate) fn on_timer(tag: usize) -> bool {
    Timer::from_tag(tag)
        .and_then(|t| with_machine(|m| m.on_timer(t)))
        .unwrap_or(false)
}

/// The firmware's GStreamer: one playbin per channel.
struct GstBackend {
    api: &'static Api,
    // Dropped before `outs`: the pipelines are in NULL when the outputs close the fdsinks' fds.
    pipes: [Pipeline; 2],
    outs: [Output; 2],
}

impl Backend for GstBackend {
    fn set_state(&mut self, ch: Channel, s: GstState) -> bool {
        self.pipes[ch.index()].set_state(s as i32)
    }

    fn set_uri(&mut self, ch: Channel, uri: &str) {
        // As a C string: up to the first NUL.
        if let Ok(uri) = CString::new(uri.split('\0').next().unwrap_or_default()) {
            self.pipes[ch.index()].set_uri(&uri);
        }
    }

    fn set_volume(&mut self, ch: Channel, v: f64) {
        // Both playbins stay at 1.0: their pcm_out writers apply gain immediately.
        self.outs[ch.index()].set_gain(v);
    }

    fn set_earcon_gain(&mut self, v: f32) {
        self.outs[Channel::Announce.index()].set_earcon_gain(v);
    }

    fn query_position(&mut self, ch: Channel) -> Option<i64> {
        self.pipes[ch.index()].query_position()
    }

    fn query_duration(&mut self, ch: Channel) -> Option<i64> {
        self.pipes[ch.index()].query_duration()
    }

    fn can_seek(&self) -> bool {
        self.pipes[0].can_seek()
    }

    fn seek(&mut self, ch: Channel, pos_ns: i64) -> bool {
        self.pipes[ch.index()].seek(pos_ns)
    }

    fn resource_error_quark(&self) -> u32 {
        gst::resource_error_quark(self.api)
    }

    fn timeout_add(&mut self, ms: u32, t: Timer) -> u32 {
        gst::timeout_add(self.api, ms, t.tag())
    }

    fn source_remove(&mut self, id: u32) {
        gst::source_remove(self.api, id);
    }

    fn now_ms(&self) -> i64 {
        pulsar_core::now_ms()
    }

    fn element(&self, ch: Channel) -> *const c_void {
        self.pipes[ch.index()].addr()
    }

    fn out_begin(
        &mut self,
        ch: Channel,
        item: u64,
        assist_gain: Option<Arc<AtomicU32>>,
        bypass_floor: bool,
    ) -> bool {
        let Some(fd) = self.outs[ch.index()].begin(item, assist_gain, bypass_floor) else {
            return false;
        };
        self.pipes[ch.index()].set_out_fd(fd);
        true
    }

    fn out_end(&mut self, ch: Channel) {
        self.outs[ch.index()].end();
    }

    fn out_flush(&mut self, ch: Channel) {
        self.outs[ch.index()].flush();
    }

    fn out_pause(&mut self, ch: Channel) {
        self.outs[ch.index()].pause();
    }

    fn out_resume(&mut self, ch: Channel) {
        self.outs[ch.index()].resume();
    }

    fn out_played_ms(&self, ch: Channel) -> i64 {
        self.outs[ch.index()].played_media_ms()
    }

    fn out_discard_queued(&self, ch: Channel) {
        self.outs[ch.index()].discard_queued();
    }
}

/// Where handle commands run.
trait Exec {
    fn invoke(&self, call: Call);
}

/// The GLib thread; stopped (after the commands queued before) and joined on drop.
struct GlibThread {
    api: &'static Api,
    main_loop: Arc<MainLoop>,
    thread: Option<JoinHandle<()>>,
}

impl Exec for GlibThread {
    fn invoke(&self, call: Call) {
        gst::idle_add(self.api, call);
    }
}

impl Drop for GlibThread {
    fn drop(&mut self) {
        let ml = Arc::clone(&self.main_loop);
        gst::idle_add(self.api, Box::new(move || ml.quit()));
        if let Some(t) = self.thread.take()
            && t.join().is_err()
        {
            error!("{}", messages::glib_panicked(language()));
        }
    }
}

// The fdsink of ANNOUNCE's output (pcm_out); playsink converts to its caps.
const OUT_SINK: &CStr = c"pcmout";

fn new_pipeline(api: &'static Api, ch: Channel) -> Option<Pipeline> {
    let sink = format!(
        "capsfilter caps=\\\"{}\\\" ! fdsink name={} sync=false",
        pcm_out::CAPS,
        OUT_SINK.to_string_lossy()
    );
    let desc = format!("playbin name=ch{} audio-sink=\"{sink}\"", ch.index());
    let mut p = Pipeline::launch(api, &CString::new(desc).ok()?)?;
    if !p.find_out_sink(OUT_SINK) {
        error!("{}", messages::no_sink(language(), ch.index()));
        return None;
    }
    p.set_flags(PLAY_FLAGS);
    p.set_volume(1.0);
    p.add_bus_watch(ch.index());
    Some(p)
}

/// dlopen + gst_init + static plugin registration + the GLib thread (C++ Player::init).
fn start(shared: &Arc<Shared>, model: &'static Model) -> Option<GlibThread> {
    // One player per process: its GLib thread owns the default main context.
    static STARTED: AtomicBool = AtomicBool::new(false);
    if STARTED.swap(true, Ordering::Relaxed) {
        error!("{}", messages::player_already_started(language()));
        return None;
    }
    let api = gst::load()?;
    // Process-global: alsa-lib messages go to the debug log.
    pulsar_alsa::quiet_error_handler();
    if !gst::init(api) {
        return None;
    }
    let pipes = [
        new_pipeline(api, Channel::Music)?,
        new_pipeline(api, Channel::Announce)?,
    ];
    let outs = [
        Output::spawn(
            model,
            "music",
            Box::new(move |ev| gst::idle_add(api, Box::new(move || on_out(Channel::Music, ev)))),
        )?,
        Output::spawn(
            model,
            "announce",
            Box::new(move |ev| gst::idle_add(api, Box::new(move || on_out(Channel::Announce, ev)))),
        )?,
    ];
    let main_loop = Arc::new(MainLoop::new(api)?);
    let machine = Machine::new(
        Box::new(GstBackend { api, pipes, outs }),
        Arc::clone(shared),
    );
    let ml = Arc::clone(&main_loop);
    let thread = std::thread::Builder::new()
        .name("gst".into())
        .spawn(move || {
            MACHINE.set(Some(machine));
            ml.run();
            if let Some(mut m) = MACHINE.take() {
                m.teardown();
            }
        });
    match thread {
        Ok(t) => Some(GlibThread {
            api,
            main_loop,
            thread: Some(t),
        }),
        Err(e) => {
            error!("{}", messages::player_thread(language(), e));
            None
        }
    }
}

struct Inner {
    assist_gain: Arc<AtomicU32>,
    shared: Arc<Shared>,
    next_id: Cell<u64>,
    /// При ошибке инициализации обычный play() сразу сообщает Failed.
    exec: Option<Box<dyn Exec>>,
}

/// Player commands; the GLib thread stops when the last clone is dropped.
#[derive(Clone)]
pub struct PlayerHandle {
    inner: Rc<Inner>,
}

/// Запускает плеер на ALSA PCM модели (`Model::playback_pcm`). При ошибке dlopen или gst_init
/// обычный play() сразу сообщает `Failed`, фоновые сигналы отклоняются, state() остаётся Idle.
pub fn spawn(model: &'static Model) -> (PlayerHandle, UnboundedReceiver<PlayerEvent>) {
    let (tx, rx) = unbounded_channel();
    let shared = Arc::new(Shared::new(tx));
    let exec = start(&shared, model).map(|t| Box::new(t) as Box<dyn Exec>);
    if exec.is_none() {
        error!("{}", messages::player_init_failed(language()));
    }
    (PlayerHandle::new(shared, exec), rx)
}

impl PlayerHandle {
    fn new(shared: Arc<Shared>, exec: Option<Box<dyn Exec>>) -> PlayerHandle {
        PlayerHandle {
            inner: Rc::new(Inner {
                shared,
                next_id: Cell::new(1),
                assist_gain: Arc::new(AtomicU32::new(1.0_f32.to_bits())),
                exec,
            }),
        }
    }

    fn invoke(&self, f: impl FnOnce(&mut Machine) + Send + 'static) {
        if let Some(exec) = &self.inner.exec {
            exec.invoke(Box::new(move || {
                with_machine(f);
            }));
        }
    }

    fn next_play_id(&self) -> PlayId {
        let id = PlayId(self.inner.next_id.get());
        self.inner.next_id.set(id.0 + 1);
        id
    }

    /// Plays urls sequentially (http(s)://, file://, or an absolute path), replacing the
    /// channel's current playback. MUSIC retries an http(s) url that fails for network reasons
    /// (3 times, 1/2/4 s apart, resuming at the position reached) before moving on; local files
    /// and ANNOUNCE fail at once.
    pub fn play(&self, ch: Channel, urls: Vec<String>) -> PlayId {
        self.play_with_gain(ch, urls, None, false)
    }

    /// Короткий сигнал подтверждения/ошибки на Announce: играет поверх программного
    /// ослабления ниже порога громкости (`bypass_floor = true`), но молчит при mute / 0%.
    pub fn play_earcon(&self, url: String) -> PlayId {
        self.play_with_gain(Channel::Announce, vec![url], None, true)
    }

    /// Поправка в дБ действует и на уже звучащий ответ.
    pub fn set_assist_gain_db(&self, db: i32) {
        let gain = 10.0_f32.powf(db as f32 / 20.0);
        self.inner
            .assist_gain
            .store(gain.to_bits(), Ordering::Relaxed);
    }

    pub fn play_speech(&self, url: String) -> PlayId {
        self.play_with_gain(
            Channel::Announce,
            vec![url],
            Some(Arc::clone(&self.inner.assist_gain)),
            true,
        )
    }

    /// Play assistant TTS with a fixed per-utterance gain snapshot (dB).
    /// Isolates the playing response from late HA automations or subsequent dialog changes.
    pub fn play_speech_with_gain_db(&self, url: String, db: f32) -> PlayId {
        let gain = 10.0_f32.powf(db / 20.0);
        self.play_with_gain(
            Channel::Announce,
            vec![url],
            Some(Arc::new(AtomicU32::new(gain.to_bits()))),
            true,
        )
    }

    fn play_with_gain(
        &self,
        ch: Channel,
        urls: Vec<String>,
        assist_gain: Option<Arc<AtomicU32>>,
        bypass_floor: bool,
    ) -> PlayId {
        let id = self.next_play_id();
        self.inner.shared.supersede(ch, Some(id));
        if self.inner.exec.is_none() {
            self.inner.shared.complete(ch, id, PlayOutcome::Failed);
        }
        self.invoke(move |m| m.play(ch, id, urls, assist_gain, bypass_floor));
        id
    }

    /// Фоновый сигнал не должен заменять звуки с более высоким приоритетом, включая те,
    /// которые ещё стоят в очереди GLib и не успели сменить публичное состояние канала.
    pub fn play_idle_announce(&self, url: String) -> Option<PlayId> {
        self.inner.exec.as_ref()?;
        let ch = Channel::Announce;
        let id = {
            let mut pending = self
                .inner
                .shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let slot = &mut pending[ch.index()];
            if slot.is_some() {
                return None;
            }
            let id = self.next_play_id();
            *slot = Some(PendingPlay { id, order: 0 });
            id
        };
        self.invoke(move |m| {
            let still_pending = m
                .shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)[ch.index()]
            .as_ref()
            .is_some_and(|play| play.id == id);
            if still_pending {
                m.play(ch, id, vec![url], None, false);
            }
        });
        Some(id)
    }

    /// Отмена сигнала не должна обрывать объявление или ответ, занявший канал после него.
    pub fn stop_announce(&self, id: PlayId) {
        if self
            .inner
            .shared
            .complete(Channel::Announce, id, PlayOutcome::Interrupted)
        {
            self.invoke(move |m| {
                if m.chans[Channel::Announce.index()].item == id {
                    m.stop(Channel::Announce);
                }
            });
        }
    }

    /// MUSIC only; ANNOUNCE ignores pause and resume.
    pub fn pause(&self, ch: Channel) {
        self.invoke(move |m| m.pause(ch));
    }

    pub fn resume(&self, ch: Channel) {
        self.invoke(move |m| m.resume(ch));
    }

    pub fn stop(&self, ch: Channel) {
        self.inner.shared.supersede(ch, None);
        self.invoke(move |m| m.stop(ch));
    }

    /// Перемотка канала Music (абсолютная или относительная) с дедупликацией по `request_id`.
    pub fn seek_music(
        &self,
        mode: SeekMode,
        value_ms: i64,
        request_id: String,
        playback_id: String,
    ) {
        self.invoke(move |m| m.seek_music(mode, value_ms, request_id, playback_id));
    }

    /// Периодический запрос свежего снимка телеметрии Music для HA.
    pub fn poll_music_telemetry(&self) {
        self.invoke(|m| {
            let i = Channel::Music.index();
            if m.chans[i].active {
                if m.chans[i].duration_ms <= 0
                    && let Some(dur_ns) = m.backend.query_duration(Channel::Music)
                {
                    m.chans[i].duration_ms = dur_ns / 1_000_000;
                }
                m.emit_music_telemetry();
            }
        });
    }

    /// Синхронно отменяет запрос Music, только если его фронт старше `order`.
    /// До первого Playing учитывает порядок запроса. Выход останавливается асинхронно в GLib.
    pub fn stop_music_before(&self, order: u64) -> Option<PlayId> {
        let id = self.inner.shared.cancel_music_before(order)?;
        // Следующий Play с этого handle встанет в очередь уже после остановки.
        self.invoke(|m| m.stop(Channel::Music));
        Some(id)
    }

    /// Changed by the GLib thread only: right after a command it still reports the state from
    /// before it.
    pub fn state(&self, ch: Channel) -> PlayState {
        self.inner.shared.state(ch)
    }

    /// Per-channel gain 0..1 (ducking MUSIC while listening / speaking), ramped while playing.
    pub fn set_channel_gain(&self, ch: Channel, gain: f32) {
        let gain = clamp_gain(gain);
        self.invoke(move |m| m.set_gain(ch, gain));
    }

    /// Earcon gain 0..1 on Announce (used by `play_earcon` to stay audible at low volume
    /// while respecting mute and 0% volume).
    pub fn set_earcon_gain(&self, gain: f32) {
        let gain = clamp_gain(gain) as f32;
        self.invoke(move |m| m.set_earcon_gain(gain));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    use Channel::{Announce, Music};
    use PlayOutcome::{Failed as PlayFailed, Interrupted, Played};
    use PlayState::{Error as Failed, Idle, Loading, Paused, Playing};
    use PlayerEvent::{Done, MusicStarted, Started, State};

    fn unescape(s: &str) -> String {
        let mut out = String::new();
        let mut it = s.chars();
        while let Some(c) = it.next() {
            if c != '\\' {
                out.push(c);
                continue;
            }
            match it.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some(o) => out.push(o),
                None => {}
            }
        }
        out
    }

    #[test]
    fn to_uri_matches_cxx() {
        let golden = include_str!("../tests/golden/to_uri.txt");
        let mut n = 0;
        for line in golden.lines() {
            let (input, want) = line.split_once('\t').unwrap();
            assert_eq!(to_uri(&unescape(input)), unescape(want), "{line}");
            n += 1;
        }
        assert_eq!(n, 12);
    }

    #[test]
    fn soup_status_matches_cxx() {
        let golden = include_str!("../tests/golden/soup_status.txt");
        let mut n = 0;
        for line in golden.lines() {
            let (want, input) = line.split_once('\t').unwrap();
            let input = (input != "<null>").then(|| unescape(input));
            assert_eq!(
                soup_status(input.as_deref()),
                want.parse::<i32>().unwrap(),
                "{line}"
            );
            n += 1;
        }
        assert_eq!(n, 25);
    }

    fn err(debug: Option<&str>, domain_code: Option<(u32, i32)>) -> ErrorInfo {
        ErrorInfo {
            message: "x".into(),
            debug: debug.map(str::to_owned),
            domain_code,
        }
    }

    #[test]
    fn retryable_cases() {
        let q = || 7;
        let status =
            |s: i32| format!("Reason ({s}), URL: http://192.168.1.50/a, Redirect to: (NULL)");
        let http = "http://192.168.1.50/a.mp3";
        for (s, want) in [
            (0, true),
            (2, true),
            (7, true),
            (99, true),
            (100, false),
            (200, false),
            (403, false),
            (404, false),
            (408, true),
            (429, true),
            (499, false),
            (500, true),
            (503, true),
        ] {
            let e = err(Some(&status(s)), Some((7, 1)));
            assert_eq!(retryable(Music, http, &e, q), want, "status {s}");
            assert_eq!(
                retryable(Music, "https://example.com/a.mp3", &e, q),
                want,
                "https status {s}"
            );
            assert!(!retryable(Announce, http, &e, q), "announce status {s}");
        }
        // No status: the resource-error domain with OPEN_READ / READ.
        assert!(retryable(Music, http, &err(None, Some((7, 5))), q));
        assert!(retryable(
            Music,
            http,
            &err(Some("no status"), Some((7, 9))),
            q
        ));
        assert!(!retryable(Music, http, &err(None, Some((7, 1))), q));
        assert!(!retryable(Music, http, &err(None, Some((8, 5))), q));
        assert!(!retryable(Music, http, &err(None, Some((0, 5))), || 0));
        // Not a network url, or no GError at all.
        let e500 = err(Some(&status(500)), Some((7, 5)));
        assert!(!retryable(Music, "/data/a.mp3", &e500, q));
        assert!(!retryable(Music, "file:///data/a.mp3", &e500, q));
        assert!(!retryable(Music, "HTTP://x/a.mp3", &e500, q));
        assert!(!retryable(Music, http, &err(Some(&status(500)), None), q));
        // The quark is looked up only when there is no status.
        assert!(retryable(Music, http, &e500, || unreachable!()));
    }

    #[test]
    fn backoff_doubles_and_resets_after_a_minute() {
        assert_eq!(next_retry(0, 0, 10), Some((1, 1000)));
        assert_eq!(next_retry(1, 0, 10), Some((2, 2000)));
        assert_eq!(next_retry(2, 0, 10), Some((3, 4000)));
        assert_eq!(next_retry(3, 0, 10), None);
        assert_eq!(next_retry(3, 0, 59_999), None);
        assert_eq!(next_retry(3, 0, 60_000), Some((1, 1000)));
        assert_eq!(next_retry(2, 1_000, 61_000), Some((1, 1000)));
    }

    #[test]
    fn gain_is_clamped_like_cxx() {
        assert_eq!(clamp_gain(0.3), f64::from(0.3f32));
        assert_eq!(clamp_gain(-1.0), 0.0);
        assert_eq!(clamp_gain(2.0), 1.0);
        assert_eq!(clamp_gain(f32::NAN), 0.0);
        assert_eq!(clamp_gain(f32::INFINITY), 1.0);
    }

    #[test]
    fn timer_tags_round_trip() {
        for t in [
            Timer::Retry(Music),
            Timer::Ramp(Music),
            Timer::Retry(Announce),
            Timer::Ramp(Announce),
        ] {
            assert_eq!(Timer::from_tag(t.tag()), Some(t));
        }
        assert_eq!(Timer::from_tag(4), None);
    }

    // ---- state machine on a fake GStreamer ----

    #[derive(Default)]
    struct Fake {
        assist_gain: Option<Arc<AtomicU32>>,
        last_bypass_floor: Option<bool>,
        earcon_gain: f32,
        calls: Vec<String>,
        timers: Vec<(u32, u32, Timer)>,
        next_src: u32,
        now: i64,
        fail_next_start: bool,
        position: Option<i64>,
        duration: Option<i64>,
        played_ms: i64,
        seek_ok: bool,
    }

    struct FakeBackend(Arc<Mutex<Fake>>);

    impl FakeBackend {
        fn log(&self, s: String) {
            self.0.lock().unwrap().calls.push(s);
        }
    }

    impl Backend for FakeBackend {
        fn set_state(&mut self, ch: Channel, s: GstState) -> bool {
            self.log(format!("ch{} {s:?}", ch.index()));
            let mut f = self.0.lock().unwrap();
            !(s != GstState::Null && std::mem::take(&mut f.fail_next_start))
        }
        fn set_uri(&mut self, ch: Channel, uri: &str) {
            self.log(format!("ch{} uri {uri}", ch.index()));
        }
        fn set_volume(&mut self, ch: Channel, v: f64) {
            self.log(format!("ch{} volume {v}", ch.index()));
        }
        fn query_position(&mut self, ch: Channel) -> Option<i64> {
            self.log(format!("ch{} position", ch.index()));
            self.0.lock().unwrap().position
        }
        fn query_duration(&mut self, _ch: Channel) -> Option<i64> {
            self.0.lock().unwrap().duration
        }
        fn can_seek(&self) -> bool {
            true
        }
        fn seek(&mut self, ch: Channel, pos_ns: i64) -> bool {
            self.log(format!("ch{} seek {pos_ns}", ch.index()));
            self.0.lock().unwrap().seek_ok
        }
        fn resource_error_quark(&self) -> u32 {
            7
        }
        fn timeout_add(&mut self, ms: u32, t: Timer) -> u32 {
            let mut f = self.0.lock().unwrap();
            f.next_src += 1;
            let id = f.next_src;
            f.timers.push((id, ms, t));
            id
        }
        fn source_remove(&mut self, id: u32) {
            let mut f = self.0.lock().unwrap();
            let n = f.timers.len();
            f.timers.retain(|&(i, _, _)| i != id);
            assert_eq!(f.timers.len() + 1, n, "removed an unknown source {id}");
        }
        fn now_ms(&self) -> i64 {
            self.0.lock().unwrap().now
        }
        fn element(&self, _: Channel) -> *const c_void {
            std::ptr::null()
        }
        fn set_earcon_gain(&mut self, v: f32) {
            self.0.lock().unwrap().earcon_gain = v;
        }
        fn out_begin(
            &mut self,
            ch: Channel,
            item: u64,
            assist_gain: Option<Arc<AtomicU32>>,
            bypass_floor: bool,
        ) -> bool {
            let mut f = self.0.lock().unwrap();
            f.assist_gain = assist_gain;
            f.last_bypass_floor = Some(bypass_floor);
            drop(f);
            self.log(format!("ch{} out begin {item}", ch.index()));
            true
        }
        fn out_end(&mut self, ch: Channel) {
            self.log(format!("ch{} out end", ch.index()));
        }
        fn out_flush(&mut self, ch: Channel) {
            self.log(format!("ch{} out flush", ch.index()));
        }
        fn out_pause(&mut self, ch: Channel) {
            self.log(format!("ch{} out pause", ch.index()));
        }
        fn out_resume(&mut self, ch: Channel) {
            self.log(format!("ch{} out resume", ch.index()));
        }
        fn out_played_ms(&self, _ch: Channel) -> i64 {
            self.0.lock().unwrap().played_ms
        }
        fn out_discard_queued(&self, ch: Channel) {
            self.0.lock().unwrap().played_ms = 0;
            self.log(format!("ch{} out discard", ch.index()));
        }
    }

    struct QueueExec(Rc<RefCell<VecDeque<Call>>>);

    impl Exec for QueueExec {
        fn invoke(&self, call: Call) {
            self.0.borrow_mut().push_back(call);
        }
    }

    /// A handle whose commands queue up until `pump` (the GLib thread's turn) and a machine on
    /// a fake backend, both on the test thread.
    struct Rig {
        h: PlayerHandle,
        rx: UnboundedReceiver<PlayerEvent>,
        queue: Rc<RefCell<VecDeque<Call>>>,
        fake: Arc<Mutex<Fake>>,
    }

    impl Rig {
        fn new() -> Rig {
            let (tx, rx) = unbounded_channel();
            let shared = Arc::new(Shared::new(tx));
            let fake = Arc::new(Mutex::new(Fake::default()));
            MACHINE.set(Some(Machine::new(
                Box::new(FakeBackend(Arc::clone(&fake))),
                Arc::clone(&shared),
            )));
            let queue = Rc::new(RefCell::new(VecDeque::new()));
            let h = PlayerHandle::new(shared, Some(Box::new(QueueExec(Rc::clone(&queue)))));
            Rig { h, rx, queue, fake }
        }

        fn pump(&self) {
            loop {
                let call = self.queue.borrow_mut().pop_front();
                match call {
                    Some(call) => call(),
                    None => break,
                }
            }
        }

        fn msg(&self, ch: Channel, m: Msg) {
            with_machine(|mm| mm.handle_message(ch, m));
        }

        fn state_changed(&self, ch: Channel, s: GstState) {
            self.msg(ch, Msg::StateChanged { new: s as i32 });
        }

        fn out(&self, ev: OutEvent) {
            with_machine(|m| m.on_out(Channel::Announce, ev));
        }

        fn out_ch(&self, ch: Channel, ev: OutEvent) {
            with_machine(|m| m.on_out(ch, ev));
        }

        fn events(&mut self) -> Vec<PlayerEvent> {
            let mut v = Vec::new();
            while let Ok(e) = self.rx.try_recv() {
                if !matches!(e, PlayerEvent::MusicTelemetry(_)) {
                    v.push(e);
                }
            }
            v
        }

        fn telemetry(&mut self) -> Vec<MusicTelemetry> {
            let mut v = Vec::new();
            while let Ok(e) = self.rx.try_recv() {
                if let PlayerEvent::MusicTelemetry(t) = e {
                    v.push(t);
                }
            }
            v
        }

        fn calls(&self) -> Vec<String> {
            std::mem::take(&mut self.fake.lock().unwrap().calls)
        }

        fn timers(&self) -> Vec<(u32, Timer)> {
            let f = self.fake.lock().unwrap();
            f.timers.iter().map(|&(_, ms, t)| (ms, t)).collect()
        }

        /// Fires pending timeout `t` as GLib would; returns whether it stays armed.
        fn fire(&self, t: Timer) -> bool {
            let entry = {
                let mut f = self.fake.lock().unwrap();
                let i = f
                    .timers
                    .iter()
                    .position(|&(_, _, x)| x == t)
                    .expect("timer armed");
                f.timers.remove(i)
            };
            let keep = with_machine(|m| m.on_timer(t)).unwrap();
            if keep {
                self.fake.lock().unwrap().timers.push(entry);
            }
            keep
        }

        fn now(&self, ms: i64) {
            self.fake.lock().unwrap().now = ms;
        }
    }

    impl Drop for Rig {
        fn drop(&mut self) {
            MACHINE.take();
        }
    }

    fn urls(u: &[&str]) -> Vec<String> {
        u.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn plays_to_eos_with_states_before_done() {
        let mut r = Rig::new();
        r.h.set_channel_gain(Music, 0.3);
        let id = r.h.play(Music, urls(&["/a.mp3"]));
        assert_eq!(id, PlayId(1));
        // Nothing changes before the GLib thread ran the commands.
        assert_eq!(r.h.state(Music), Idle);
        assert!(r.events().is_empty());
        r.pump();
        assert_eq!(
            r.calls(),
            [
                "ch0 volume 0.30000001192092896",
                "ch0 Null",
                "ch0 out flush",
                "ch0 uri file:///a.mp3",
                "ch0 out begin 1",
                "ch0 Playing"
            ]
        );
        assert_eq!(r.events(), [State(Music, Loading)]);
        assert_eq!(r.h.state(Music), Loading);
        r.state_changed(Music, GstState::Paused);
        assert!(r.events().is_empty());
        let other_audio = pulsar_core::audio_start_order();
        r.out_ch(Music, OutEvent::Started(1));
        assert!(matches!(
            r.events().as_slice(),
            [MusicStarted { id: started, order }] if *started == id && *order > other_audio
        ));
        assert_eq!(r.h.state(Music), Playing);
        r.msg(Music, Msg::Eos);
        assert_eq!(r.calls(), ["ch0 Null", "ch0 out end"]);
        assert!(r.events().is_empty());
        r.out_ch(Music, OutEvent::PlayedOut(1));
        assert_eq!(
            r.events(),
            [
                State(Music, Idle),
                Done {
                    id,
                    outcome: Played
                }
            ]
        );
        // Messages of an idle channel are ignored.
        r.msg(Music, Msg::Eos);
        assert!(r.events().is_empty());
    }

    #[test]
    fn bluetooth_takeover_keeps_newer_playing_even_if_its_event_is_unread() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.events();
        r.calls();
        let other = pulsar_core::audio_start_order();
        r.out_ch(Music, OutEvent::Started(1));

        // Фронт другого источника доставлен раньше MusicStarted, но произошёл раньше.
        assert_eq!(r.h.stop_music_before(other), None);
        r.pump();
        assert_eq!(r.h.state(Music), Playing);
        assert!(r.calls().is_empty());
        assert!(matches!(
            r.events().as_slice(),
            [MusicStarted { id: started, order }] if *started == id && *order > other
        ));
        assert_eq!(r.h.stop_music_before(other), None);

        let newer = pulsar_core::audio_start_order();
        assert_eq!(r.h.stop_music_before(newer), Some(id));
        r.pump();
        assert_eq!(
            r.events(),
            [
                Done {
                    id,
                    outcome: Interrupted
                },
                State(Music, Idle)
            ]
        );
    }

    #[test]
    fn bluetooth_takeover_compares_the_replacement_request_until_playing() {
        let mut r = Rig::new();
        let old = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.events();
        let other = pulsar_core::audio_start_order();
        let new = r.h.play(Music, urls(&["/b.mp3"]));

        assert_eq!(r.h.state(Music), Playing);
        assert_eq!(r.h.stop_music_before(other), None);
        assert_eq!(
            r.events(),
            [Done {
                id: old,
                outcome: Interrupted
            }]
        );
        r.pump();
        assert_eq!(r.events(), [State(Music, Loading)]);

        let newer = pulsar_core::audio_start_order();
        assert_eq!(r.h.stop_music_before(newer), Some(new));
        r.out_ch(Music, OutEvent::Started(2));
        r.pump();
        assert_eq!(
            r.events(),
            [
                Done {
                    id: new,
                    outcome: Interrupted
                },
                State(Music, Playing),
                State(Music, Idle),
            ]
        );
    }

    #[test]
    fn music_failing_before_playing_never_claims_the_audio_output() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["/missing.mp3"]));
        r.pump();
        r.msg(Music, Msg::Error(err(None, None)));
        assert_eq!(
            r.events(),
            [
                State(Music, Loading),
                State(Music, Failed),
                State(Music, Idle),
                Done {
                    id,
                    outcome: PlayFailed
                }
            ]
        );
    }

    #[test]
    fn failed_item_continues_the_list_and_fails_it() {
        let mut r = Rig::new();
        let id =
            r.h.play(Announce, urls(&["/a.wav", "http://192.168.1.50/b.flac"]));
        r.pump();
        // The output's fd changes only while the pipeline is in NULL.
        assert_eq!(
            r.calls(),
            [
                "ch1 Null",
                "ch1 out flush",
                "ch1 uri file:///a.wav",
                "ch1 out begin 1",
                "ch1 Playing"
            ]
        );
        r.state_changed(Announce, GstState::Playing);
        r.out(OutEvent::Started(1));
        r.msg(Announce, Msg::Eos);
        assert_eq!(r.calls(), ["ch1 Null", "ch1 out end"]);
        // The next url starts once the output has played this one out.
        assert_eq!(
            r.events(),
            [
                State(Announce, Loading),
                State(Announce, Playing),
                Started { id }
            ]
        );
        r.out(OutEvent::PlayedOut(1));
        assert_eq!(
            r.calls(),
            [
                "ch1 Null",
                "ch1 out flush",
                "ch1 uri http://192.168.1.50/b.flac",
                "ch1 out begin 2",
                "ch1 Playing"
            ]
        );
        assert_eq!(r.events(), [State(Announce, Loading)]);
        // ANNOUNCE never retries, even a 5xx.
        r.msg(
            Announce,
            Msg::Error(err(
                Some("Internal Server Error (500), URL: x"),
                Some((7, 5)),
            )),
        );
        assert_eq!(r.calls(), ["ch1 Null", "ch1 out flush"]);
        assert!(r.timers().is_empty());
        assert_eq!(
            r.events(),
            [
                State(Announce, Failed),
                State(Announce, Idle),
                Done {
                    id,
                    outcome: PlayFailed
                }
            ]
        );
    }

    #[test]
    fn idle_announce_stopped_before_pump_never_opens_the_uri() {
        let mut r = Rig::new();
        let cue = r.h.play_idle_announce("/thinking.wav".into()).unwrap();
        r.h.stop_announce(cue);
        r.pump();
        assert!(r.calls().is_empty());
        assert_eq!(
            r.events(),
            [Done {
                id: cue,
                outcome: Interrupted
            }]
        );
    }

    #[test]
    fn queued_idle_announce_yields_to_answer_and_cannot_stop_it() {
        let mut r = Rig::new();
        let cue = r.h.play_idle_announce("/thinking.wav".into()).unwrap();
        assert!(r.h.play_idle_announce("/extra.wav".into()).is_none());
        let answer = r.h.play(Announce, urls(&["/answer.wav"]));
        assert!(r.h.play_idle_announce("/extra.wav".into()).is_none());
        r.pump();
        assert_eq!(
            r.calls(),
            [
                "ch1 Null",
                "ch1 out flush",
                "ch1 uri file:///answer.wav",
                "ch1 out begin 1",
                "ch1 Playing",
            ]
        );
        assert_eq!(
            r.events(),
            [
                Done {
                    id: cue,
                    outcome: Interrupted
                },
                State(Announce, Loading)
            ]
        );
        r.out(OutEvent::Started(1));
        r.h.stop_announce(cue);
        r.pump();
        assert!(r.calls().is_empty());
        r.msg(Announce, Msg::Eos);
        r.out(OutEvent::PlayedOut(1));
        assert_eq!(
            r.events(),
            [
                State(Announce, Playing),
                Started { id: answer },
                State(Announce, Idle),
                Done {
                    id: answer,
                    outcome: Played
                },
            ]
        );
    }

    #[test]
    fn stopping_active_idle_announce_flushes_output_and_reports_interruption_once() {
        let mut r = Rig::new();
        // Из-за музыки PlayId сигнала отличается от поколения его вывода.
        r.h.play(Music, urls(&["/music.mp3"]));
        let cue = r.h.play_idle_announce("/thinking.wav".into()).unwrap();
        r.pump();
        r.out(OutEvent::Started(1));
        r.calls();
        r.events();

        r.h.stop_announce(cue);
        r.pump();
        assert_eq!(r.calls(), ["ch1 Null", "ch1 out flush"]);
        r.out(OutEvent::Failed(1));
        assert_eq!(
            r.events(),
            [
                Done {
                    id: cue,
                    outcome: Interrupted
                },
                State(Announce, Idle)
            ]
        );
    }

    #[test]
    fn announce_ignores_buffering_and_output_events_of_replaced_items() {
        let mut r = Rig::new();
        let a = r.h.play(Announce, urls(&["http://192.168.1.50/a.flac"]));
        r.pump();
        r.calls();
        // queue2's level does not hold ANNOUNCE, and a PLAYING pipeline is not audible yet.
        r.msg(Announce, Msg::Buffering(10));
        r.state_changed(Announce, GstState::Playing);
        assert!(r.calls().is_empty());
        assert_eq!(r.events(), [State(Announce, Loading)]);
        let b = r.h.play(Announce, urls(&["/b.wav"]));
        r.pump();
        assert_eq!(
            r.events(),
            [Done {
                id: a,
                outcome: Interrupted
            }]
        );
        r.calls();
        r.out(OutEvent::Started(1));
        r.out(OutEvent::PlayedOut(1));
        assert!(r.calls().is_empty());
        assert!(r.events().is_empty());
        r.out(OutEvent::Started(2));
        assert_eq!(r.events(), [State(Announce, Playing), Started { id: b }]);
        r.out(OutEvent::Started(2));
        assert!(r.events().is_empty());
        r.out(OutEvent::Failed(2));
        assert_eq!(
            r.events(),
            [
                State(Announce, Failed),
                State(Announce, Idle),
                Done {
                    id: b,
                    outcome: PlayFailed
                }
            ]
        );
        // After the list ended, a late event of its item changes nothing.
        r.out(OutEvent::PlayedOut(2));
        assert!(r.events().is_empty());
    }

    #[test]
    fn speech_gain_is_live_through_drain_and_does_not_transfer() {
        let mut r = Rig::new();
        let id = r.h.play_speech("/answer.wav".into());
        r.pump();
        let gain = r.fake.lock().unwrap().assist_gain.clone().unwrap();
        let current = || f32::from_bits(gain.load(Ordering::Relaxed));
        assert_eq!(current(), 1.0);
        r.calls();
        r.h.set_assist_gain_db(6);
        r.pump();
        assert!((current() - 1.995262).abs() < 0.00001);
        assert!(r.calls().is_empty());
        r.msg(Announce, Msg::Eos);
        assert_eq!(r.calls(), ["ch1 Null", "ch1 out end"]);
        r.h.set_assist_gain_db(-6);
        r.pump();
        assert!((current() - 0.501187).abs() < 0.00001);
        assert!(r.calls().is_empty());
        assert!(!r.events().iter().any(|e| matches!(e, Done { .. })));

        r.h.play(Announce, urls(&["/wake.wav"]));
        r.pump();
        assert!(r.events().contains(&Done {
            id,
            outcome: Interrupted
        }));
        assert!(r.fake.lock().unwrap().assist_gain.is_none());
        r.msg(Announce, Msg::Eos);
        r.out(OutEvent::PlayedOut(2));
        r.h.play_idle_announce("/thinking.wav".into()).unwrap();
        r.pump();
        assert!(r.fake.lock().unwrap().assist_gain.is_none());
        r.h.play(Announce, urls(&["/a.wav", "/b.wav"]));
        r.pump();
        assert!(r.fake.lock().unwrap().assist_gain.is_none());
        r.msg(Announce, Msg::Eos);
        r.out(OutEvent::PlayedOut(4));
        assert!(r.calls().iter().any(|c| c == "ch1 out begin 5"));
        assert!(r.fake.lock().unwrap().assist_gain.is_none());
        r.h.play_speech("/again.wav".into());
        r.pump();
        let f = r.fake.lock().unwrap();
        let next = f.assist_gain.as_ref().unwrap().load(Ordering::Relaxed);
        assert!((f32::from_bits(next) - 0.501187).abs() < 0.00001);
    }

    #[test]
    fn announce_ignores_pause_and_resume() {
        let mut r = Rig::new();
        r.h.play(Announce, urls(&["http://192.168.1.50/a.flac"]));
        r.pump();
        r.msg(Announce, Msg::Eos);
        r.calls();
        r.events();
        // After EOS the pipeline stays in NULL until the output played out.
        r.h.pause(Announce);
        r.h.resume(Announce);
        r.pump();
        assert!(r.calls().is_empty());
        assert!(r.events().is_empty());
    }

    #[test]
    fn replacing_play_reports_interruption_once_before_the_new_list_reports() {
        let mut r = Rig::new();
        let a = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.events();
        let b = r.h.play(Music, urls(&["/b.mp3"]));
        assert_eq!(b, PlayId(2));
        // Queued by play() itself; the state still shows the old playback.
        assert_eq!(
            r.events(),
            [Done {
                id: a,
                outcome: Interrupted
            }]
        );
        assert_eq!(r.h.state(Music), Playing);
        r.pump();
        assert_eq!(r.events(), [State(Music, Loading)]);
        r.out_ch(Music, OutEvent::Started(2));
        r.msg(Music, Msg::Eos);
        r.out_ch(Music, OutEvent::PlayedOut(2));
        assert!(matches!(
            r.events().as_slice(),
            [
                MusicStarted { id: started, .. },
                State(Music, Idle),
                Done { id: ended, outcome: Played }
            ] if *started == b && *ended == b
        ));
    }

    #[test]
    fn list_finished_after_its_replacement_was_requested_is_not_reported_again() {
        let mut r = Rig::new();
        let a = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        let b = r.h.play(Music, urls(&["/b.mp3"]));
        // The GLib thread ends `a` before it runs the second play().
        r.msg(Music, Msg::Eos);
        r.out_ch(Music, OutEvent::PlayedOut(1));
        r.pump();
        assert_eq!(
            r.events(),
            [
                State(Music, Loading),
                Done {
                    id: a,
                    outcome: Interrupted
                },
                State(Music, Idle),
                State(Music, Loading)
            ]
        );
        r.msg(Music, Msg::Eos);
        r.out_ch(Music, OutEvent::PlayedOut(2));
        assert_eq!(
            r.events(),
            [
                State(Music, Idle),
                Done {
                    id: b,
                    outcome: Played
                }
            ]
        );
    }

    #[test]
    fn stop_reports_interruption_once() {
        let mut r = Rig::new();
        // Nothing owed, nothing playing: no event.
        r.h.stop(Music);
        r.pump();
        assert!(r.events().is_empty());
        let a = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.events();
        r.calls();
        r.h.stop(Music);
        assert_eq!(
            r.events(),
            [Done {
                id: a,
                outcome: Interrupted
            }]
        );
        assert_eq!(r.h.state(Music), Playing);
        r.pump();
        assert_eq!(r.calls(), ["ch0 Null", "ch0 out flush"]);
        assert_eq!(r.events(), [State(Music, Idle)]);
        r.h.stop(Music);
        r.pump();
        assert!(r.events().is_empty());
        assert!(r.calls().is_empty());
    }

    #[test]
    fn empty_list_reports_error_then_idle() {
        let mut r = Rig::new();
        let id = r.h.play(Announce, Vec::new());
        r.pump();
        assert_eq!(
            r.events(),
            [
                State(Announce, Failed),
                State(Announce, Idle),
                Done {
                    id,
                    outcome: PlayFailed
                }
            ]
        );
    }

    #[test]
    fn pause_and_resume() {
        let mut r = Rig::new();
        // An inactive channel ignores both.
        r.h.pause(Music);
        r.h.resume(Music);
        r.pump();
        assert!(r.events().is_empty());
        assert!(r.calls().is_empty());
        let id = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.events();
        r.calls();
        r.h.pause(Music);
        r.pump();
        assert_eq!(r.calls(), ["ch0 Paused", "ch0 out pause"]);
        assert_eq!(r.events(), [State(Music, Paused)]);
        r.h.pause(Music);
        r.pump();
        assert!(r.calls().is_empty());
        let other = pulsar_core::audio_start_order();
        r.h.resume(Music);
        r.pump();
        assert_eq!(r.calls(), ["ch0 Playing", "ch0 out resume"]);
        assert_eq!(r.h.stop_music_before(other), None);
        assert!(matches!(
            r.events().as_slice(),
            [MusicStarted { id: resumed, order }] if *resumed == id && *order > other
        ));
        assert_eq!(r.h.state(Music), Playing);
    }

    #[test]
    fn bluetooth_is_not_preempted_by_resume_queued_after_stop() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.h.pause(Music);
        r.pump();
        r.events();
        r.calls();

        r.h.stop(Music);
        assert_eq!(r.h.state(Music), Paused);
        r.h.resume(Music);
        r.pump();
        r.state_changed(Music, GstState::Playing);
        assert_eq!(r.calls(), ["ch0 Null", "ch0 out flush"]);
        assert_eq!(
            r.events(),
            [
                Done {
                    id,
                    outcome: Interrupted
                },
                State(Music, Idle)
            ]
        );
    }

    #[test]
    fn paused_list_starts_its_next_item_paused() {
        let mut r = Rig::new();
        r.h.play(Music, urls(&["/a.mp3", "/b.mp3"]));
        r.pump();
        r.h.pause(Music);
        r.pump();
        r.msg(Music, Msg::Eos);
        r.out_ch(Music, OutEvent::PlayedOut(1));
        assert_eq!(r.events(), [State(Music, Loading), State(Music, Paused)]);
        assert_eq!(
            r.calls(),
            [
                "ch0 Null",
                "ch0 out flush",
                "ch0 uri file:///a.mp3",
                "ch0 out begin 1",
                "ch0 Playing",
                "ch0 Paused",
                "ch0 out pause",
                "ch0 Null",
                "ch0 out end",
                "ch0 Null",
                "ch0 out flush",
                "ch0 uri file:///b.mp3",
                "ch0 out begin 2",
                "ch0 out pause",
                "ch0 Paused"
            ]
        );
    }

    #[test]
    fn buffering_holds_the_pipeline_and_reports_loading() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["http://192.168.1.50/a.mp3"]));
        r.pump();
        r.calls();
        // With pcm_out, Music ignores GStreamer queue2 buffering messages so the PCM output
        // keeps priming/feeding without spurious 1.8s stalls.
        r.msg(Music, Msg::Buffering(10));
        r.msg(Music, Msg::Buffering(50));
        r.msg(Music, Msg::Buffering(100));
        assert!(r.calls().is_empty());
        r.out_ch(Music, OutEvent::Started(1));
        assert!(matches!(
            r.events().as_slice(),
            [State(Music, Loading), MusicStarted { id: started, .. }] if *started == id
        ));
        r.msg(Music, Msg::Buffering(20));
        assert!(r.calls().is_empty());
        assert!(r.events().is_empty());
    }

    #[test]
    fn network_failure_retries_at_the_position_reached() {
        let mut r = Rig::new();
        let url = "http://192.168.1.50/a.mp3";
        let e500 = || {
            Msg::Error(err(
                Some("Internal Server Error (500), URL: x"),
                Some((7, 5)),
            ))
        };
        let id = r.h.play(Music, urls(&[url]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.events();
        r.calls();
        r.fake.lock().unwrap().position = Some(5_000_000_000);
        r.fake.lock().unwrap().seek_ok = true;
        r.now(10_000);
        r.msg(Music, e500());
        assert_eq!(r.calls(), ["ch0 position", "ch0 Null", "ch0 out flush"]);
        assert_eq!(r.events(), [State(Music, Loading)]);
        assert_eq!(r.timers(), [(1000, Timer::Retry(Music))]);
        assert!(!r.fire(Timer::Retry(Music)));
        assert_eq!(
            r.calls(),
            [
                "ch0 Null",
                "ch0 out flush",
                format!("ch0 uri {url}").as_str(),
                "ch0 out begin 2",
                "ch0 Playing"
            ]
        );
        r.state_changed(Music, GstState::Paused);
        assert_eq!(r.calls(), ["ch0 seek 5000000000"]);
        r.out_ch(Music, OutEvent::Started(2));
        assert_eq!(r.events(), [State(Music, Playing)]);
        // Further failures of the same outage: 2 s, 4 s, then the url fails.
        r.fake.lock().unwrap().position = None;
        r.msg(Music, e500());
        assert_eq!(r.timers(), [(2000, Timer::Retry(Music))]);
        r.fire(Timer::Retry(Music));
        r.msg(Music, e500());
        assert_eq!(r.timers(), [(4000, Timer::Retry(Music))]);
        r.fire(Timer::Retry(Music));
        r.calls();
        // No seek without a position.
        r.state_changed(Music, GstState::Paused);
        assert!(r.calls().is_empty());
        r.msg(Music, e500());
        assert!(r.timers().is_empty());
        assert_eq!(
            r.events(),
            [
                State(Music, Loading),
                State(Music, Failed),
                State(Music, Idle),
                Done {
                    id,
                    outcome: PlayFailed
                }
            ]
        );
    }

    #[test]
    fn retries_count_again_after_a_minute_of_playback() {
        let r = Rig::new();
        let e = || Msg::Error(err(None, Some((7, 9))));
        r.h.play(Music, urls(&["https://example.com/a.mp3"]));
        r.pump();
        for delay in [1000, 2000] {
            r.msg(Music, e());
            assert_eq!(r.timers(), [(delay, Timer::Retry(Music))]);
            r.fire(Timer::Retry(Music));
        }
        r.now(60_000);
        r.msg(Music, e());
        assert_eq!(r.timers(), [(1000, Timer::Retry(Music))]);
    }

    #[test]
    fn retry_wait_keeps_the_pipeline_down_and_stop_cancels_it() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["http://192.168.1.50/a.mp3"]));
        r.pump();
        r.msg(
            Music,
            Msg::Error(err(Some("Service Unavailable (503), URL: x"), Some((7, 5)))),
        );
        r.events();
        r.calls();
        r.h.pause(Music);
        r.pump();
        assert!(r.calls().is_empty());
        assert_eq!(r.events(), [State(Music, Paused)]);
        r.h.stop(Music);
        r.pump();
        assert!(r.timers().is_empty());
        assert_eq!(
            r.events(),
            [
                Done {
                    id,
                    outcome: Interrupted
                },
                State(Music, Idle)
            ]
        );
    }

    #[test]
    fn http_status_and_local_file_failures_are_final() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["http://192.168.1.50/missing.flac"]));
        r.pump();
        r.msg(
            Music,
            Msg::Error(err(
                Some("Not Found (404), URL: http://192.168.1.50/missing.flac"),
                Some((7, 5)),
            )),
        );
        assert!(r.timers().is_empty());
        assert_eq!(
            r.events(),
            [
                State(Music, Loading),
                State(Music, Failed),
                State(Music, Idle),
                Done {
                    id,
                    outcome: PlayFailed
                }
            ]
        );
        let id = r.h.play(Music, urls(&["/data/a.mp3"]));
        r.pump();
        r.msg(Music, Msg::Error(err(None, Some((7, 5)))));
        assert!(r.timers().is_empty());
        assert_eq!(
            r.events().last(),
            Some(&Done {
                id,
                outcome: PlayFailed
            })
        );
    }

    #[test]
    fn failed_start_moves_on() {
        let mut r = Rig::new();
        r.fake.lock().unwrap().fail_next_start = true;
        let id = r.h.play(Music, urls(&["/a.mp3", "/b.mp3"]));
        r.pump();
        assert_eq!(
            r.calls(),
            [
                "ch0 Null",
                "ch0 out flush",
                "ch0 uri file:///a.mp3",
                "ch0 out begin 1",
                "ch0 Playing",
                "ch0 Null",
                "ch0 out flush",
                "ch0 uri file:///b.mp3",
                "ch0 out begin 2",
                "ch0 Playing"
            ]
        );
        r.msg(Music, Msg::Eos);
        r.out_ch(Music, OutEvent::PlayedOut(2));
        assert_eq!(
            r.events(),
            [
                State(Music, Loading),
                State(Music, Failed),
                State(Music, Idle),
                Done {
                    id,
                    outcome: PlayFailed
                }
            ]
        );
    }

    #[test]
    fn clock_lost_restarts_the_pipeline_clock() {
        let mut r = Rig::new();
        r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.events();
        r.calls();
        r.msg(Music, Msg::ClockLost);
        assert_eq!(r.calls(), ["ch0 Paused", "ch0 Playing", "ch0 out resume"]);
        assert!(r.events().is_empty());
        r.msg(Music, Msg::Warning("w".into()));
        r.msg(Music, Msg::Other);
        assert!(r.calls().is_empty());
        assert!(r.events().is_empty());
    }

    #[test]
    fn gain_ramps_while_playing_and_jumps_while_idle() {
        let r = Rig::new();
        r.h.set_channel_gain(Music, 0.2);
        r.pump();
        assert_eq!(r.calls(), ["ch0 volume 0.20000000298023224"]);
        assert!(r.timers().is_empty());
        r.h.set_channel_gain(Music, 1.0);
        r.pump();
        r.calls();
        r.h.play(Music, urls(&["/a.mp3"]));
        r.pump();
        r.calls();
        r.h.set_channel_gain(Music, 0.08);
        r.h.set_channel_gain(Music, 0.08);
        r.pump();
        assert_eq!(r.timers(), [(20, Timer::Ramp(Music))]);
        let mut ticks = 0;
        while r.fire(Timer::Ramp(Music)) {
            ticks += 1;
        }
        let vols: Vec<f64> = r
            .calls()
            .iter()
            .map(|c| c.strip_prefix("ch0 volume ").unwrap().parse().unwrap())
            .collect();
        assert_eq!(vols.len(), ticks + 1);
        assert!((vols[0] - 0.95).abs() < 1e-12);
        assert!(vols.windows(2).all(|w| w[1] < w[0]));
        assert_eq!(*vols.last().unwrap(), f64::from(0.08f32));
        assert!(r.timers().is_empty());
    }

    #[test]
    fn degraded_player_rejects_idle_announce_and_fails_ordinary_play_at_once() {
        let (tx, mut rx) = unbounded_channel();
        let h = PlayerHandle::new(Arc::new(Shared::new(tx)), None);
        let a = h.play(Music, urls(&["/a.mp3"]));
        assert_eq!(
            rx.try_recv().unwrap(),
            Done {
                id: a,
                outcome: PlayFailed
            }
        );
        h.pause(Music);
        h.stop(Music);
        h.set_channel_gain(Music, 0.5);
        assert!(h.play_idle_announce("/thinking.wav".into()).is_none());
        assert!(rx.try_recv().is_err());
        let b = h.play(Announce, Vec::new());
        assert_eq!(b, PlayId(2));
        assert_eq!(
            rx.try_recv().unwrap(),
            Done {
                id: b,
                outcome: PlayFailed
            }
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(h.state(Music), Idle);
        assert_eq!(h.state(Announce), Idle);
    }

    #[test]
    fn seek_absolute_relative_clamp_and_dedup() {
        let mut r = Rig::new();
        r.fake.lock().unwrap().duration = Some(200_000_000_000);
        r.fake.lock().unwrap().seek_ok = true;
        let id = r.h.play(Music, urls(&["http://192.168.1.50/a.flac"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.telemetry();
        r.calls();

        // Сыграно 40 с: относительная перемотка на +30 с -> 70 с, play_id сохраняется, out_gen растёт.
        r.fake.lock().unwrap().played_ms = 40_000;
        r.h.seek_music(SeekMode::Relative, 30_000, "req-1".into(), id.0.to_string());
        r.pump();
        assert_eq!(
            r.calls(),
            [
                "ch0 Null",
                "ch0 out flush",
                "ch0 uri http://192.168.1.50/a.flac",
                "ch0 out begin 2",
                "ch0 out pause",
                "ch0 Paused",
            ]
        );
        // Перемотка НЕ переводит Music в Idle.
        assert!(r.events().is_empty());
        r.state_changed(Music, GstState::Paused);
        assert_eq!(
            r.calls(),
            [
                "ch0 seek 70000000000",
                "ch0 out discard",
                "ch0 out resume",
                "ch0 Playing",
            ]
        );
        let t = r.telemetry().pop().expect("telemetry after seek");
        assert_eq!(t.play_id, id.0);
        assert!(t.last_seek_ok);
        assert_eq!(t.last_seek_req, "req-1");
        assert_eq!(t.last_seek_pos_ms, 70_000);
        assert_eq!(t.position_ms, 70_000);

        // Повторный request_id="req-1" НЕ применяет +30 с второй раз (дедупликация A0).
        r.calls();
        r.h.seek_music(SeekMode::Relative, 30_000, "req-1".into(), id.0.to_string());
        r.pump();
        assert!(r.calls().is_empty());
        let dup = r.telemetry().pop().expect("cached telemetry");
        assert_eq!(dup.last_seek_pos_ms, 70_000);

        // Перемотка назад за 0 -> clamp к 0 (без вызова gst.seek).
        r.h.seek_music(
            SeekMode::Relative,
            -90_000,
            "req-2".into(),
            id.0.to_string(),
        );
        r.pump();
        r.calls();
        r.state_changed(Music, GstState::Paused);
        assert_eq!(
            r.calls(),
            ["ch0 out discard", "ch0 out resume", "ch0 Playing"]
        );
        let t2 = r.telemetry().pop().expect("telemetry clamp 0");
        assert!(t2.last_seek_ok);
        assert_eq!(t2.last_seek_pos_ms, 0);
    }

    #[test]
    fn seek_not_seekable_out_of_range_stale_and_busy_do_not_interrupt() {
        let mut r = Rig::new();
        let id = r.h.play(Music, urls(&["http://192.168.1.50/live.aacp"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.telemetry();
        r.calls();

        // Live-радио (duration=None) -> not_seekable, конвейер не трогаем.
        r.h.seek_music(
            SeekMode::Relative,
            15_000,
            "r-live".into(),
            id.0.to_string(),
        );
        r.pump();
        assert!(r.calls().is_empty());
        let t = r.telemetry().pop().unwrap();
        assert!(!t.last_seek_ok);
        assert_eq!(t.last_seek_err, "not_seekable");

        // С длительностью 100 с: seek >= 100 с -> out_of_range, конвейер не трогаем.
        r.fake.lock().unwrap().duration = Some(100_000_000_000);
        r.h.seek_music(
            SeekMode::Absolute,
            100_000,
            "r-oor".into(),
            id.0.to_string(),
        );
        r.pump();
        assert!(r.calls().is_empty());
        assert_eq!(r.telemetry().pop().unwrap().last_seek_err, "out_of_range");

        // Устаревший playback_id -> stale_playback.
        r.h.seek_music(SeekMode::Absolute, 10_000, "r-stale".into(), "999".into());
        r.pump();
        assert!(r.calls().is_empty());
        assert_eq!(r.telemetry().pop().unwrap().last_seek_err, "stale_playback");

        // Второй seek пока первый в полёте -> busy.
        r.h.seek_music(SeekMode::Absolute, 20_000, "r-a".into(), id.0.to_string());
        r.pump();
        r.calls();
        r.h.seek_music(SeekMode::Absolute, 30_000, "r-b".into(), id.0.to_string());
        r.pump();
        assert!(r.calls().is_empty());
        assert_eq!(r.telemetry().pop().unwrap().last_seek_err, "busy");
    }

    #[test]
    fn seek_on_paused_stays_paused_and_silent() {
        let mut r = Rig::new();
        r.fake.lock().unwrap().duration = Some(200_000_000_000);
        r.fake.lock().unwrap().seek_ok = true;
        let id = r.h.play(Music, urls(&["http://192.168.1.50/book.mp3"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.h.pause(Music);
        r.pump();
        r.telemetry();
        r.calls();

        r.h.seek_music(
            SeekMode::Absolute,
            120_000,
            "r-pause".into(),
            id.0.to_string(),
        );
        r.pump();
        r.calls();
        r.state_changed(Music, GstState::Paused);
        // На паузе НЕ вызывается out_resume и Playing — полная тишина до resume!
        assert_eq!(r.calls(), ["ch0 seek 120000000000", "ch0 out discard"]);
        assert_eq!(r.h.state(Music), Paused);
        let t = r.telemetry().pop().unwrap();
        assert!(t.last_seek_ok);
        assert_eq!(t.last_seek_pos_ms, 120_000);
    }

    #[test]
    fn seek_failure_recovers_playback_and_music_seek_keeps_announce_intact() {
        let mut r = Rig::new();
        r.fake.lock().unwrap().duration = Some(200_000_000_000);
        r.fake.lock().unwrap().seek_ok = false;
        let mid = r.h.play(Music, urls(&["http://192.168.1.50/a.mp3"]));
        let _aid = r.h.play(Announce, urls(&["/tts.wav"]));
        r.pump();
        r.out_ch(Music, OutEvent::Started(1));
        r.out_ch(Announce, OutEvent::Started(1));
        r.fake.lock().unwrap().played_ms = 25_000;
        r.telemetry();
        r.calls();

        // Music seek падает (seek_ok=false) -> восстанавливает воспроизведение с 0 и НЕ трогает ch1 (Announce).
        r.h.seek_music(
            SeekMode::Absolute,
            80_000,
            "r-fail".into(),
            mid.0.to_string(),
        );
        r.pump();
        let pre_calls = r.calls();
        assert!(!pre_calls.iter().any(|c| c.starts_with("ch1")));
        // Старое PlayedOut(1) от разрушенного поколения должно игнорироваться (I5).
        r.out_ch(Music, OutEvent::PlayedOut(1));
        assert_eq!(r.h.state(Music), Playing);

        r.state_changed(Music, GstState::Paused);
        let post_calls = r.calls();
        assert!(!post_calls.iter().any(|c| c.starts_with("ch1")));
        assert!(post_calls.iter().any(|c| c == "ch0 out resume"));
        assert!(post_calls.iter().any(|c| c == "ch0 Playing"));
        let t = r.telemetry().pop().unwrap();
        assert!(!t.last_seek_ok);
        assert_eq!(t.last_seek_err, "seek_failed");
        assert_eq!(t.last_seek_pos_ms, 0);
        assert_eq!(r.h.state(Announce), Playing);
    }

    #[test]
    fn seek_regression_pause_inflight_dedup_draining_and_validation() {
        let mut r = Rig::new();
        {
            let mut f = r.fake.lock().unwrap();
            f.duration = Some(180_000 * 1_000_000);
            f.seek_ok = true;
        }
        let id1 = r.h.play(Music, vec!["http://x/1.flac".into()]);
        r.pump();
        r.state_changed(Music, GstState::Playing);
        r.out_ch(Music, OutEvent::Started(1));
        r.telemetry();
        r.calls();

        // 1) Неверный режим и отрицательный Absolute отклоняются без прерывания.
        r.h.seek_music(SeekMode::Invalid, 10_000, "r-badmode".into(), id1.0.to_string());
        r.pump();
        let t = r.telemetry().pop().unwrap();
        assert!(!t.last_seek_ok);
        assert_eq!(t.last_seek_err, "invalid_mode");

        r.h.seek_music(SeekMode::Absolute, -5_000, "r-negabs".into(), id1.0.to_string());
        r.pump();
        let t = r.telemetry().pop().unwrap();
        assert!(!t.last_seek_ok);
        assert_eq!(t.last_seek_err, "out_of_range");
        assert!(r.calls().is_empty());

        // 2) Pause во время выполняющегося seek -> после завершения seek остаётся на паузе (BLOCKER #2).
        r.h.seek_music(SeekMode::Absolute, 50_000, "r-a".into(), id1.0.to_string());
        r.pump();
        // Повтор того же request_id пока seek в полёте НЕ возвращает busy.
        r.h.seek_music(SeekMode::Absolute, 50_000, "r-a".into(), id1.0.to_string());
        r.pump();
        let t_inflight = r.telemetry().pop().unwrap();
        assert!(t_inflight.seeking);
        assert_ne!(t_inflight.last_seek_err, "busy");

        // Пауза во время seek.
        r.h.pause(Music);
        r.pump();
        r.calls();
        r.state_changed(Music, GstState::Paused);
        let post_calls = r.calls();
        assert!(!post_calls.iter().any(|c| c == "ch0 out resume"));
        assert!(!post_calls.iter().any(|c| c == "ch0 Playing"));
        assert_eq!(r.h.state(Music), Paused);
        let t_done = r.telemetry().pop().unwrap();
        assert!(t_done.last_seek_ok);
        assert_eq!(t_done.last_seek_req, "r-a");
        assert_eq!(t_done.last_seek_pos_ms, 50_000);

        // 3) Кэш дедупликации A -> B -> A не применяет A повторно.
        r.h.seek_music(SeekMode::Relative, 10_000, "r-b".into(), id1.0.to_string());
        r.pump();
        r.state_changed(Music, GstState::Paused);
        r.telemetry();
        r.calls();
        r.h.seek_music(SeekMode::Absolute, 50_000, "r-a".into(), id1.0.to_string());
        r.pump();
        assert!(r.calls().is_empty(), "cached request r-a must not re-seek");
        let t_cached = r.telemetry().pop().unwrap();
        assert!(t_cached.last_seek_ok);
        assert_eq!(t_cached.last_seek_req, "r-a");
        assert_eq!(t_cached.last_seek_pos_ms, 50_000);

        // 4) Pause/Resume во время EOS draining не трогают закрытый GStreamer pipeline.
        r.h.resume(Music);
        r.pump();
        r.out_ch(Music, OutEvent::Started(3));
        r.msg(Music, Msg::Eos);
        r.calls();
        r.h.pause(Music);
        r.pump();
        let drain_pause = r.calls();
        assert!(drain_pause.iter().any(|c| c == "ch0 out pause"));
        assert!(!drain_pause.iter().any(|c| c == "ch0 Paused"));
        r.h.resume(Music);
        r.pump();
        let drain_resume = r.calls();
        assert!(drain_resume.iter().any(|c| c == "ch0 out resume"));
        assert!(!drain_resume.iter().any(|c| c == "ch0 Playing"));

        // 5) На новом play_id старый request_id с чужим playback_id отклоняется как stale_playback.
        let id2 = r.h.play(Music, vec!["http://x/2.flac".into()]);
        r.pump();
        r.state_changed(Music, GstState::Playing);
        r.telemetry();
        r.h.seek_music(SeekMode::Absolute, 10_000, "r-a".into(), id1.0.to_string());
        r.pump();
        let t_stale = r.telemetry().pop().unwrap();
        assert!(!t_stale.last_seek_ok);
        assert_eq!(t_stale.last_seek_err, "stale_playback");
        assert_ne!(id1, id2);
    }

    #[test]
    fn earcon_bypasses_floor_and_uses_earcon_gain() {
        let mut r = Rig::new();
        r.h.set_earcon_gain(1.0);
        r.pump();
        assert_eq!(r.fake.lock().unwrap().earcon_gain, 1.0);

        r.h.play_earcon("/spotter_start.opus".into());
        r.pump();
        {
            let f = r.fake.lock().unwrap();
            assert_eq!(f.last_bypass_floor, Some(true));
            assert!(f.assist_gain.is_none());
        }

        r.h.play_speech("/answer.wav".into());
        r.pump();
        {
            let f = r.fake.lock().unwrap();
            assert_eq!(f.last_bypass_floor, Some(true));
            assert!(f.assist_gain.is_some());
        }

        r.h.play(Music, vec!["http://x/track.flac".into()]);
        r.pump();
        {
            let f = r.fake.lock().unwrap();
            assert_eq!(f.last_bypass_floor, Some(false));
            assert!(f.assist_gain.is_none());
        }

        r.h.set_earcon_gain(0.0);
        r.pump();
        assert_eq!(r.fake.lock().unwrap().earcon_gain, 0.0);
    }
}
