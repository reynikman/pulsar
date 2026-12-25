//! Microphone front-end: ALSA capture (mic + speaker-feedback channels, layout per Model) ->
//! Yandex VQE (AEC / beamforming / noise reduction, per-model preset) -> Yandex phrase spotters
//! (stock models from /system/vendor/quasar/spotter_models): the wake word ("Алиса"/"Яндекс")
//! and, optionally, the command model ("стоп", "громче", ...).
//!
//! Two threads: a capture thread that only drains ALSA into a FIFO, and a processing thread
//! (VQE + spotters). The Lite 2's PDM capture allows at most ~42 ms of buffer (2048 frames at
//! 8 ch S16); VQE chunks occasionally take longer than the remaining slack, which overran the
//! device buffer when reading and processing shared one thread.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{
    AtomicBool, AtomicI32, AtomicU8, AtomicU32, AtomicU64, Ordering::AcqRel, Ordering::Acquire,
    Ordering::Relaxed,
};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::messages as msg;
use log::{error, info, warn};
use pulsar_alsa::{Format, HwRequest, HwTrace, Pcm, Stream};
use pulsar_core::MusicFrame;
use pulsar_core::i18n::language;
use pulsar_core::model::{CaptureFormat, Model};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::engine::{Engine, SPOTTER_RATE, VQE_BNR, VQE_OMNI, db_to_gain, to_s16};
use crate::oww;
use crate::spectrum::SpectrumAnalyzer;
use crate::verify::{self, FloatRing, VerifyJob, VerifyMeta, VerifyMode, VerifyWorker};

/// Wake word level window: 1.5 s in 32 ms blocks at 16 kHz, independent of VQE chunk size.
/// Long enough to cover the phrase when the spotter confirms; the loudest blocks are the phrase.
const LEVEL_CHUNKS: usize = 47;
const LEVEL_TOP: usize = 8;
/// Quietest blocks in the 1.5 s window used to estimate the ambient noise floor around a wake word.
const LEVEL_FLOOR_BOTTOM: usize = 10;
/// Hard floor for openWakeWord: room silence/creaks below this never fire (blocks -81..-90 dB).
const OWW_HARD_FLOOR_DB: f32 = -77.0;
/// Above this level, speech is clearly louder than background (covers very loud barge-in).
const OWW_CLEAR_SPEECH_DB: f32 = -55.0;
/// Required margin above the local ambient floor in [-77, -55) dB (blocks AEC music leak & hum).
const OWW_MIN_SNR_DB: f32 = 4.0;
/// Quiet room threshold below which an OWW candidate must show sustained speech energy.
const OWW_QUIET_FLOOR_DB: f32 = -82.0;
/// Minimum number of active 32 ms blocks (> floor + 8 dB and > hard floor) in a quiet room (128 ms).
const OWW_QUIET_MIN_ACTIVE_BLOCKS: usize = 4;
/// Maximum energy share allowed in a single 32 ms block (rejects short impulsive room clicks).
const OWW_MAX_IMPULSE_RATIO: f32 = 0.68;
/// Wake cooldown in 16 kHz samples (1500 ms), enforced strictly *after* acoustic gate acceptance.
const OWW_ACCEPTED_COOLDOWN_SAMPLES: u64 = 24_000;
/// Short dedup for logging rejected OWW repeats of the same burst (350 ms @ 16 kHz).
const OWW_REJECT_DEDUP_SAMPLES: u64 = 5_600;
/// Rolling ambient noise window: 192 × 32 ms = 6.14 s of VQE_OMNI blocks.
const AMBIENT_BLOCKS: usize = 192;
/// Pre-wake guard interval (1.0 s @ 16 kHz) excluded from ambient floor so the user's voice does not bias it.
const AMBIENT_PRE_WAKE_GUARD_SAMPLES: u64 = 16_000;
/// Speaker reference threshold (-45 dBFS mean square): freeze ambient tracking when station plays audio.
const AMBIENT_SPK_ACTIVE_MSQ: f32 = 3.16e-5;
/// Samples of one level window block: 32 ms at 16 kHz.
const LEVEL_SAMPLES: usize = 512;
/// Pre-roll ring: 1.536 s at 16 kHz (48 chunks of 32 ms, 96 of 16 ms on the Mini 3 and Mini),
/// enough to cover confirmation delay plus silent LAN wake-word verification RTT without losing
/// continuous command words spoken right after the wake word.
const PREROLL_SAMPLES: usize = 24576;
/// Сэмплов выхода VQE (входа спотера) в миллисекунде.
const SAMPLES_PER_MS: usize = SPOTTER_RATE as usize / 1000;
/// Конец речи для строки лога "wake anchor": самый новый блок окна уровня в пределах 20 дБ
/// (по мощности) от самого громкого.
const SPEECH_END_RATIO: f32 = 0.01;

/// ALSA buffer in VQE chunks: 256 ms with 32 ms chunks, 128 ms on the Mini 3 and Mini (16 ms);
/// the device may grant less (Lite 2: 2048 frames).
const BUFFER_CHUNKS: u64 = 8;
const READ_WAIT_MS: i32 = 200;
const REOPEN_DELAY: Duration = Duration::from_secs(2);
const CHUNK_WAIT: Duration = Duration::from_millis(500);
// The VQE and the spotters run on the processing thread; the C++ daemon ran them on a default
// glibc thread (8 MiB stack), Rust's default is 2 MiB.
const PROCESSING_STACK: usize = 8 << 20;

pub enum FrontendEvent {
    /// level_db: wake word level in dBFS on VQE_OMNI (after echo cancellation, before AGC),
    /// rounded to 0.1 dB; -100 = no data.
    Wake {
        epoch: VoiceEpoch,
        /// `Some(oww_gen)` for openWakeWord hits so switching wake engines invalidates queued
        /// wakes in [`FrontendHandle::discard_stale_voice`]; `None` for the stock Yandex spotter.
        oww_gen: Option<u32>,
        phrase: String,
        level_db: f32,
        /// Room ambient noise snapshot captured prior to the wake word (excluding station playback).
        ambient: Option<pulsar_core::speech_policy::AmbientEstimate>,
        /// 16 кГц моно от точки хита спотера (`spotter_get_unhandled_nbytes`, сдвиг
        /// [`FrontendHandle::set_command_offset`]) до конца подтверждающего чанка, старые первыми;
        /// пусто без якоря или при сдвиге дальше подтверждения. События `Audio` после него
        /// продолжают его без разрыва до [`FrontendHandle::wake_handled`].
        preroll: Vec<i16>,
    },
    Command {
        epoch: VoiceEpoch,
        word: String,
    },
    /// 16 kHz mono, one VQE chunk (512 samples, 256 on the Mini 3 and Mini), while streaming is on
    /// or a `Wake` is not yet handled.
    Audio {
        epoch: VoiceEpoch,
        pcm: Vec<i16>,
    },
    /// One per 32 ms FFT window while music analysis is on.
    Music(MusicFrame),
    /// Фактически активная модель wake word. `id` указан только в ответ на `set_model`;
    /// `ok` означает успешную смену или восстановление спотера.
    /// `dir` пуст, если спотера нет. На запрос, вытесненный до применения, события нет.
    WakeModel {
        id: Option<ModelId>,
        dir: PathBuf,
        ok: bool,
    },
}

/// Поколение голосового ввода. Нечётные поколения соответствуют отключённым микрофонам.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VoiceEpoch(u32);

impl VoiceEpoch {
    fn enabled(self) -> bool {
        self.0 & 1 == 0
    }
}

/// Запрос смены модели wake word ([`FrontendHandle::set_model`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModelId(pub u64);

/// Counters for frontend_probe.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrontendStats {
    /// Frames read from ALSA.
    pub captured_frames: u64,
    /// VQE chunks processed.
    pub chunks: u64,
    /// Frames waiting in the FIFO for the processing thread.
    pub fifo_frames: u64,
    /// Frames dropped because processing fell more than 1 s behind.
    pub dropped_frames: u64,
}

/// Controls of the front-end. Clones share it; the threads stop when the last one is dropped.
#[derive(Clone)]
pub struct FrontendHandle {
    inner: Arc<Inner>,
}

/// Запускает фронтенд: dlopen, VQE по пресету модели, спотер wake word из первого загрузившегося
/// каталога `wake_model_dirs` (например, .../spotter_models/activation/alisa) и, если задан,
/// командный спотер (.../spotter_models/command), затем потоки захвата и обработки. Отсутствие
/// модели активации не мешает ручному запросу. Начальное состояние — `initial_wake_model()`.
/// При отказе фронтенда handle работает без событий. Захват переоткрывается каждые 2 с.
pub fn spawn(
    model: &'static Model,
    wake_model_dirs: Vec<PathBuf>,
    command_model_dir: Option<PathBuf>,
    voice_enabled: bool,
) -> (FrontendHandle, UnboundedReceiver<FrontendEvent>) {
    let (tx, rx) = unbounded_channel();
    let mut inner = Inner {
        shared: Arc::new(Shared::new(voice_enabled)),
        pipe: None,
        threads: Vec::new(),
        frame: 0,
        initial_wake_model: PathBuf::new(),
        _events: tx.clone(),
    };
    let command_dir = command_model_dir.filter(|d| !d.as_os_str().is_empty());
    // OpenWakeWord takes over detection when its models are installed; the VQE (echo
    // cancellation) and the command spotter stay Yandex. The Yandex wake spotter is still
    // started — an empty model path crashes its C wrapper — but it is never fed while
    // OpenWakeWord runs.
    let oww = match oww::Oww::load(std::path::Path::new(oww::DIR)) {
        Ok(o) => {
            info!(
                "wake engine: openWakeWord '{}' (yandex spotter off)",
                o.name
            );
            Some(o)
        }
        Err(e) => {
            info!("wake engine: yandex spotter ({e})");
            None
        }
    };
    let started = match Engine::start(model, &wake_model_dirs, command_dir.as_deref()) {
        Some(eng) => {
            inner.frame = eng.frame();
            inner.initial_wake_model = eng.wake_dir().to_path_buf();
            inner
                .start_threads(model, eng, oww, tx)
                .inspect_err(|e| error!("{}", msg::audio_threads(language(), e)))
                .is_ok()
        }
        None => false,
    };
    if !started {
        inner.stop();
        inner.frame = 0;
        inner.initial_wake_model = PathBuf::new();
        error!("{}", msg::frontend_start_failed(language()));
    }
    (
        FrontendHandle {
            inner: Arc::new(inner),
        },
        rx,
    )
}

impl FrontendHandle {
    /// Смена модели wake word (поток обработки применяет её перед следующим чанком); итог
    /// приходит событием [`FrontendEvent::WakeModel`] с возвращённым id. Новый запрос до
    /// применения вытесняет прежний; пустой путь отменяет ожидающий запрос, события нет.
    pub fn set_model(&self, dir: PathBuf) -> ModelId {
        let s = &self.inner.shared;
        let id = ModelId(s.next_model.fetch_add(1, Relaxed));
        *lock(&s.pending_model) = (!dir.as_os_str().is_empty()).then_some((id, dir));
        id
    }

    /// Whether OpenWakeWord hits become wake words (the Yandex spotter is unaffected).
    pub fn set_oww(&self, on: bool) {
        // Only a real change invalidates what the detector already heard.
        if self.inner.shared.oww_on.swap(on, Relaxed) != on {
            self.inner.shared.oww_gen.fetch_add(1, Relaxed);
        }
    }

    /// Блокирует голосовой ввод; события и пре-ролл из предыдущего поколения недействительны.
    pub fn set_detection(&self, on: bool) {
        // Anything the detector heard before this point belongs to the previous state.
        if self.inner.shared.voice_epoch().enabled() != on {
            self.inner.shared.oww_gen.fetch_add(1, Relaxed);
        }
        self.inner.shared.set_detection(on);
    }

    /// Устаревший Wake нужно сбросить вместе с удержанием потока, которое он открыл.
    pub fn discard_stale_voice(&self, event: &FrontendEvent) -> bool {
        self.inner.shared.discard_stale_voice(event)
    }

    /// Command spotter on/off (commands without the wake word).
    pub fn set_commands(&self, on: bool) {
        self.inner.shared.commands.store(on, Relaxed);
    }

    /// While on, cleaned 16 kHz audio comes as [`FrontendEvent::Audio`].
    pub fn set_streaming(&self, on: bool) {
        self.inner.shared.stream.store(on, Relaxed);
    }

    /// The owner handled one [`FrontendEvent::Wake`]: ends the stream hold it started. Call it
    /// after `set_streaming` for that wake word.
    pub fn wake_handled(&self) {
        self.inner.shared.wake_handled();
    }

    /// Сдвиг начала пре-ролла от точки хита спотера, мс: плюс — позже, минус — раньше. По
    /// умолчанию 0.
    pub fn set_command_offset(&self, ms: i32) {
        self.inner.shared.command_offset_ms.store(ms, Relaxed);
    }

    /// Усиление звука для HA (`Audio` и пре-ролл), дБ; 0 — выход VQE как есть. По умолчанию 0.
    pub fn set_mic_gain(&self, db: u32) {
        self.inner.shared.mic_gain_db.store(db, Relaxed);
    }

    /// While on, music features of the speaker reference come as [`FrontendEvent::Music`].
    pub fn set_music_analysis(&self, on: bool) {
        self.inner.shared.music.store(on, Relaxed);
    }

    /// Counters of the capture and processing threads (frontend_probe).
    pub fn stats(&self) -> FrontendStats {
        let s = &self.inner.shared;
        FrontendStats {
            captured_frames: s.captured_frames.load(Relaxed),
            chunks: s.chunks.load(Relaxed),
            fifo_frames: s.fifo_frames.load(Relaxed),
            dropped_frames: s.dropped_frames.load(Relaxed),
        }
    }

    /// Samples per [`FrontendEvent::Audio`] chunk (`Engine::frame`); 0 when the front-end did not
    /// start.
    pub fn frame(&self) -> usize {
        self.inner.frame
    }

    /// Каталог модели, загруженной синхронно при запуске, или пустой путь без спотера.
    pub fn initial_wake_model(&self) -> &Path {
        &self.inner.initial_wake_model
    }

    /// Every block read from ALSA, interleaved as captured (`capture_channels` per frame), goes
    /// to `tap` while one is set (frontend_probe --record).
    pub fn set_raw_tap(&self, tap: Option<UnboundedSender<Vec<i16>>>) {
        let s = &self.inner.shared;
        let mut t = lock(&s.tap);
        s.tap_on.store(tap.is_some(), Relaxed);
        *t = tap;
    }

    /// Freeze ambient noise estimation while the station is actively interacting / playing TTS.
    pub fn set_ambient_freeze(&self, freeze: bool) {
        self.inner.shared.ambient_freeze.store(freeze, Relaxed);
    }

    /// Notify frontend of active TTS speaking loudness (`0` = idle, `1` = speaking <8.5/10,
    /// `2` = loud speaking >=8.5/10) to harden OWW barge-in against self-interrupts.
    pub fn set_speaking_mode(&self, mode: u8) {
        self.inner.shared.speaking_mode.store(mode, Relaxed);
    }

    /// Latest room ambient noise estimate (for diagnostics and non-wake triggers).
    pub fn ambient_estimate(&self) -> Option<pulsar_core::speech_policy::AmbientEstimate> {
        *lock(&self.inner.shared.ambient)
    }

    /// Current ambient tracker epoch (invalidated on mic mute / voice epoch change).
    pub fn ambient_epoch(&self) -> u32 {
        self.inner.shared.ambient_epoch.load(Relaxed)
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Message sent from the audio processing loop to the OpenWakeWord worker thread.
struct OwwMsg {
    seq: u32,
    discontinuity_id: u32,
    end_sample: u64,
    pcm: Vec<f32>,
}

/// Candidate wake word reported by the OpenWakeWord worker thread, bound to its capture position.
#[derive(Clone, Debug)]
struct OwwCandidate {
    seq: u32,
    discontinuity_id: u32,
    end_sample: u64,
    score: f32,
    phrase: String,
}

/// Written by the handle, read by the threads (and the counters the other way round).
/// A candidate from the detector together with its generation and exact stream sample anchor.
type OwwHit = Arc<Mutex<Option<OwwCandidate>>>;

struct Shared {
    running: AtomicBool,
    // With stop_cv: wakes the capture thread's reopen delay on stop.
    stop_lock: Mutex<()>,
    stop_cv: Condvar,
    voice_epoch: AtomicU32,
    commands: AtomicBool,
    stream: AtomicBool,
    /// `Wake` events sent and not yet handled: audio keeps coming meanwhile, so nothing is lost
    /// between the confirmation and the owner's `set_streaming(true)`.
    wake_pending: AtomicU32,
    command_offset_ms: AtomicI32,
    mic_gain_db: AtomicU32,
    music: AtomicBool,
    /// OpenWakeWord hits count as wake words only while this is set (HA select «Wake engine»).
    oww_on: AtomicBool,
    /// Bumped whenever `detect` or `oww_on` changes: a hit computed under the previous state is
    /// stale (it was heard while muted, or with the engine off) and must not become a Wake.
    oww_gen: AtomicU32,
    /// Freeze ambient noise tracking during active voice dialog / announcements / timers.
    ambient_freeze: AtomicBool,
    /// Active TTS speaking loudness mode (`0` = none, `1` = normal, `2` = loud >=8.5/10).
    speaking_mode: AtomicU8,
    /// Bumped on voice epoch / mute transitions to invalidate stale ambient estimates.
    ambient_epoch: AtomicU32,
    /// Latest periodic room ambient noise snapshot.
    ambient: Mutex<Option<pulsar_core::speech_policy::AmbientEstimate>>,
    pending_model: Mutex<Option<(ModelId, PathBuf)>>,
    next_model: AtomicU64,
    tap_on: AtomicBool,
    tap: Mutex<Option<UnboundedSender<Vec<i16>>>>,
    captured_frames: AtomicU64,
    chunks: AtomicU64,
    fifo_frames: AtomicU64,
    dropped_frames: AtomicU64,
}

impl Shared {
    fn new(voice_enabled: bool) -> Self {
        Shared {
            running: AtomicBool::new(false),
            oww_on: AtomicBool::new(false),
            oww_gen: AtomicU32::new(0),
            ambient_freeze: AtomicBool::new(false),
            speaking_mode: AtomicU8::new(0),
            ambient_epoch: AtomicU32::new(1),
            ambient: Mutex::new(None),
            stop_lock: Mutex::new(()),
            stop_cv: Condvar::new(),
            voice_epoch: AtomicU32::new(u32::from(!voice_enabled)),
            commands: AtomicBool::new(false),
            stream: AtomicBool::new(false),
            wake_pending: AtomicU32::new(0),
            command_offset_ms: AtomicI32::new(0),
            mic_gain_db: AtomicU32::new(0),
            music: AtomicBool::new(false),
            pending_model: Mutex::new(None),
            next_model: AtomicU64::new(1),
            tap_on: AtomicBool::new(false),
            tap: Mutex::new(None),
            captured_frames: AtomicU64::new(0),
            chunks: AtomicU64::new(0),
            fifo_frames: AtomicU64::new(0),
            dropped_frames: AtomicU64::new(0),
        }
    }

    fn running(&self) -> bool {
        self.running.load(Relaxed)
    }

    fn set_detection(&self, on: bool) {
        let _ = self.voice_epoch.try_update(Relaxed, Relaxed, |v| {
            (VoiceEpoch(v).enabled() != on).then(|| v.wrapping_add(1))
        });
    }

    fn voice_epoch(&self) -> VoiceEpoch {
        VoiceEpoch(self.voice_epoch.load(Relaxed))
    }

    fn accepts_voice(&self, epoch: VoiceEpoch) -> bool {
        epoch.enabled() && self.voice_epoch() == epoch
    }

    fn discard_stale_voice(&self, event: &FrontendEvent) -> bool {
        match event {
            FrontendEvent::Wake { epoch, oww_gen, .. }
                if !self.accepts_voice(*epoch)
                    || oww_gen.is_some_and(|g| {
                        !self.oww_on.load(Relaxed) || self.oww_gen.load(Relaxed) != g
                    }) =>
            {
                self.wake_handled();
                true
            }
            FrontendEvent::Audio { epoch, .. } | FrontendEvent::Command { epoch, .. } => {
                !self.accepts_voice(*epoch)
            }
            _ => false,
        }
    }

    fn wake_handled(&self) {
        let _ = self
            .wake_pending
            .try_update(AcqRel, Acquire, |v| v.checked_sub(1));
    }

    /// Sleeps `d` or until stopped.
    fn pause(&self, d: Duration) {
        let g = lock(&self.stop_lock);
        let _ = self
            .stop_cv
            .wait_timeout_while(g, d, |_| self.running())
            .unwrap_or_else(PoisonError::into_inner);
    }
}

/// The FIFO between the threads with its wake-up.
struct Pipe {
    fifo: Mutex<Fifo>,
    ready: Condvar,
}

struct Inner {
    shared: Arc<Shared>,
    pipe: Option<Arc<Pipe>>,
    threads: Vec<JoinHandle<()>>,
    /// Samples per VQE output chunk; 0 without a running engine.
    frame: usize,
    initial_wake_model: PathBuf,
    // Keeps the event channel open: without a front-end, recv() waits forever instead of
    // returning None.
    _events: UnboundedSender<FrontendEvent>,
}

impl Inner {
    fn start_threads(
        &mut self,
        model: &'static Model,
        eng: Engine,
        oww: Option<oww::Oww>,
        tx: UnboundedSender<FrontendEvent>,
    ) -> std::io::Result<()> {
        let nch = model.capture_channels as usize;
        let period = eng.chunk;
        let pipe = Arc::new(Pipe {
            // 1 s of audio.
            fifo: Mutex::new(Fifo::new(nch, period, model.capture_rate as usize)),
            ready: Condvar::new(),
        });
        self.pipe = Some(pipe.clone());
        self.shared.running.store(true, Relaxed);
        let (shared, p) = (self.shared.clone(), pipe.clone());
        self.threads.push(
            std::thread::Builder::new()
                .name("audio-capture".into())
                .spawn(move || capture(model, period, &shared, &p))?,
        );
        let shared = self.shared.clone();
        self.threads.push(
            std::thread::Builder::new()
                .name("audio-process".into())
                .stack_size(PROCESSING_STACK)
                .spawn(move || processing(model, eng, oww, &shared, &pipe, &tx))?,
        );
        Ok(())
    }

    fn stop(&mut self) {
        {
            let _g = lock(&self.shared.stop_lock);
            self.shared.running.store(false, Relaxed);
        }
        self.shared.stop_cv.notify_all();
        if let Some(pipe) = &self.pipe {
            drop(lock(&pipe.fifo));
            pipe.ready.notify_all();
        }
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Interleaved capture frames, oldest first, at most `max` samples.
pub(crate) struct Fifo {
    buf: VecDeque<i16>,
    epoch: VoiceEpoch,
    nch: usize,
    chunk: usize,
    max: usize,
}

impl Fifo {
    /// `nch` channels per frame, chunks of `chunk_frames`, at most `max_frames` queued.
    pub(crate) fn new(nch: usize, chunk_frames: usize, max_frames: usize) -> Self {
        Fifo {
            buf: VecDeque::new(),
            epoch: VoiceEpoch::default(),
            nch,
            chunk: chunk_frames * nch,
            max: max_frames * nch,
        }
    }

    fn push_captured(&mut self, samples: &[i16], epoch: VoiceEpoch) -> Option<usize> {
        if self.epoch != epoch {
            // Целый чанк VQE должен принадлежать одному поколению микрофонного ввода.
            self.buf.clear();
            self.epoch = epoch;
        }
        self.push(samples)
    }

    /// Appends whole frames; past the limit the oldest are dropped: returns how many frames.
    pub(crate) fn push(&mut self, samples: &[i16]) -> Option<usize> {
        self.buf.extend(samples);
        let over = self.buf.len().checked_sub(self.max).filter(|&n| n > 0)?;
        self.buf.drain(..over);
        Some(over / self.nch)
    }

    /// After a capture error: the chunk being assembled has a gap in it. The processing thread
    /// takes whole chunks from the front, so the partial one is the tail.
    pub(crate) fn drop_partial(&mut self) {
        let keep = self.buf.len() - self.buf.len() % self.chunk;
        self.buf.truncate(keep);
    }

    pub(crate) fn has_chunk(&self) -> bool {
        self.buf.len() >= self.chunk
    }

    /// Moves exactly one chunk into `out` (its length); false if there is not one yet.
    pub(crate) fn take_chunk(&mut self, out: &mut [i16]) -> bool {
        if !self.has_chunk() || out.len() != self.chunk {
            return false;
        }
        let (a, b) = self.buf.as_slices();
        let na = a.len().min(self.chunk);
        out[..na].copy_from_slice(&a[..na]);
        out[na..].copy_from_slice(&b[..self.chunk - na]);
        self.buf.drain(..self.chunk);
        true
    }

    pub(crate) fn frames(&self) -> usize {
        self.buf.len() / self.nch
    }
}

/// Capture buffer per sample format.
enum CaptureBuf {
    S16(Vec<i16>),
    /// Raw S32 frames and their 16-bit conversion.
    S32 {
        raw: Vec<i32>,
        out: Vec<i16>,
        shift: u32,
    },
}

impl CaptureBuf {
    fn new(format: CaptureFormat, samples: usize) -> Self {
        match format {
            CaptureFormat::S16 => Self::S16(vec![0; samples]),
            CaptureFormat::S32 { shift } => Self::S32 {
                raw: vec![0; samples],
                out: vec![0; samples],
                shift,
            },
        }
    }

    fn read(&mut self, pcm: &mut Pcm, frames: usize) -> Result<usize, i32> {
        match self {
            Self::S16(buf) => pcm.readi(buf, frames),
            Self::S32 { raw, .. } => pcm.readi_s32(raw, frames),
        }
    }

    /// The first `samples` samples read, as the VQE's 16-bit input.
    fn samples(&mut self, samples: usize) -> &[i16] {
        match self {
            Self::S16(buf) => &buf[..samples],
            Self::S32 { raw, out, shift } => {
                s32_to_s16(&raw[..samples], *shift, &mut out[..samples]);
                &out[..samples]
            }
        }
    }
}

/// S32_LE carries a right-justified 24-bit sample on the Mini: shifting out the low `shift` bits
/// keeps the sign extension and gives the VQE's 16-bit input; anything wider saturates.
fn s32_to_s16(src: &[i32], shift: u32, dst: &mut [i16]) {
    for (d, &s) in dst.iter_mut().zip(src) {
        *d = (s >> shift).clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16;
    }
}

fn capture(model: &'static Model, period: usize, shared: &Shared, pipe: &Pipe) {
    let nch = model.capture_channels as usize;
    let mut pcm: Option<Pcm> = None;
    let mut hw_period = period;
    let mut buf = CaptureBuf::new(model.capture_format, period * nch);
    let mut capture_epoch = VoiceEpoch::default();
    while shared.running() {
        let Some(p) = pcm.as_mut() else {
            let opening_epoch = shared.voice_epoch();
            match open_capture(model, period) {
                Some((p, per)) => {
                    pcm = Some(p);
                    hw_period = per;
                    capture_epoch = opening_epoch;
                }
                None => shared.pause(REOPEN_DELAY),
            }
            continue;
        };
        let epoch = shared.voice_epoch();
        if epoch != capture_epoch && epoch.enabled() {
            // Буфер ALSA ещё может хранить кадры, записанные до снятия блокировки.
            if let Err(e) = p.drop_frames().and_then(|()| p.prepare()) {
                warn!(
                    "{}",
                    msg::capture_flush(language(), pulsar_alsa::strerror(e))
                );
                pcm = None;
                continue;
            }
        }
        capture_epoch = epoch;
        let mut r = buf.read(p, hw_period);
        if r == Err(-libc::EAGAIN) {
            match p.wait(READ_WAIT_MS) {
                // Ready, or timeout (re-checks running).
                Ok(_) => continue,
                Err(e) => r = Err(e),
            }
        }
        let n = match r {
            Ok(n) => n,
            Err(e) => {
                warn!(
                    "{}",
                    msg::capture_recover(language(), pulsar_alsa::strerror(e))
                );
                lock(&pipe.fifo).drop_partial();
                if p.recover(e, true).is_err() {
                    pcm = None;
                }
                continue;
            }
        };
        let block = buf.samples(n * nch);
        shared.captured_frames.fetch_add(n as u64, Relaxed);
        if shared.tap_on.load(Relaxed)
            && let Some(tap) = lock(&shared.tap).as_ref()
        {
            let _ = tap.send(block.to_vec());
        }
        let dropped = {
            let mut f = lock(&pipe.fifo);
            let dropped = f.push_captured(block, epoch);
            shared.fifo_frames.store(f.frames() as u64, Relaxed);
            dropped
        };
        pipe.ready.notify_one();
        if let Some(d) = dropped {
            shared.dropped_frames.fetch_add(d as u64, Relaxed);
            warn!("{}", msg::capture_overrun(language(), d));
        }
    }
}

/// The C++ name of a failed hw_params step and its error, or the rate the device offered
/// instead of the model's.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HwFail {
    Step(&'static str, i32),
    Rate(u32),
}

/// Outcome of the capture hw_params in the order the C++ daemon checked them: the rate right
/// after set_rate_near, then period, buffer, apply (the period / buffer read back afterwards were
/// not checked there). Ok = the period and buffer the device chose.
pub(crate) fn hw_outcome(t: &HwTrace, rate: u32) -> Result<(u64, u64), HwFail> {
    let cxx = |step| match step {
        "any" => "hw_params_any",
        "access" => "set_access",
        "format" => "set_format",
        "channels" => "set_channels",
        "rate" => "set_rate_near",
        "period" => "set_period_size_near",
        "buffer" => "set_buffer_size_near",
        _ => "snd_pcm_hw_params",
    };
    match t.failed {
        Some((step @ ("any" | "access" | "format" | "channels" | "rate"), e)) => {
            Err(HwFail::Step(cxx(step), e))
        }
        _ if t.near.rate != rate => Err(HwFail::Rate(t.near.rate)),
        Some((step @ ("period" | "buffer" | "apply"), e)) => Err(HwFail::Step(cxx(step), e)),
        _ => Ok((t.near.period_frames, t.near.buffer_frames)),
    }
}

/// Opens the model's capture PCM: its sample width (S16 or S32), channels, exactly its rate (a
/// silent rate mismatch would feed the VQE and spotters wrongly timed audio), period = one VQE
/// chunk, buffer = 8. The period may differ (the FIFO decouples ALSA periods from VQE chunks).
/// Returns the PCM and the frames to read at once.
fn open_capture(model: &Model, period: usize) -> Option<(Pcm, usize)> {
    let dev = model.capture_pcm;
    let format = match model.capture_format {
        CaptureFormat::S16 => Format::S16Le,
        CaptureFormat::S32 { .. } => Format::S32Le,
    };
    // Non-blocking: reads never wait inside ALSA, so a stop never hangs in snd_pcm_readi.
    let mut pcm = match Pcm::open(dev, Stream::Capture, true) {
        Ok(p) => p,
        Err(e) => {
            error!("snd_pcm_open {dev}: {}", pulsar_alsa::strerror(e));
            return None;
        }
    };
    let t = pcm.set_hw_params_traced(&HwRequest {
        format,
        channels: model.capture_channels,
        rate: model.capture_rate,
        rate_exact: false,
        period_frames: Some(period as u64),
        buffer_frames: Some(period as u64 * BUFFER_CHUNKS),
    });
    match hw_outcome(&t, model.capture_rate) {
        Ok((per, buf)) => {
            info!(
                "{}",
                msg::capture_config(
                    language(),
                    dev,
                    t.near.rate,
                    model.capture_channels,
                    model.capture_format.bits(),
                    per,
                    buf
                )
            );
            let per = usize::try_from(per).unwrap_or(usize::MAX);
            Some((pcm, per.min(period)))
        }
        Err(HwFail::Step(what, e)) => {
            error!(
                "{}",
                msg::capture_step(language(), dev, what, pulsar_alsa::strerror(e))
            );
            None
        }
        Err(HwFail::Rate(got)) => {
            error!(
                "{}",
                msg::capture_rate(language(), dev, got, model.capture_rate)
            );
            error!("{}", msg::capture_rate_unexpected(language(), dev));
            None
        }
    }
}

/// Capture frames -> VQE input: `mics` / `spk` frame-interleaved, scaled to [-1, 1].
pub(crate) fn deinterleave(
    input: &[i16],
    nch: usize,
    mic_ch: &[u32],
    spk_ch: &[u32],
    mics: &mut [f32],
    spk: &mut [f32],
) {
    let (nmic, nspk) = (mic_ch.len(), spk_ch.len());
    for (i, f) in input.chunks_exact(nch).enumerate() {
        for (c, &ch) in mic_ch.iter().enumerate() {
            mics[i * nmic + c] = f32::from(f[ch as usize]) * (1.0 / 32768.0);
        }
        for (c, &ch) in spk_ch.iter().enumerate() {
            spk[i * nspk + c] = f32::from(f[ch as usize]) * (1.0 / 32768.0);
        }
    }
}

/// Mean of the 8 loudest of the last 47 frames (mean squares), in dBFS clamped to -100..0 and
/// rounded to 0.1 dB: stations compare levels received as "%.1f" text, so ours must be the same
/// number the peers see, or ties could resolve differently on each side.
pub(crate) fn wake_level_db(h: &[f32; LEVEL_CHUNKS]) -> f32 {
    let mut s = *h;
    s.sort_unstable_by(|a, b| b.total_cmp(a));
    let mut sum = 0.0f32;
    for &v in &s[..LEVEL_TOP] {
        sum += v;
    }
    let db = (10.0 * (sum / LEVEL_TOP as f32 + 1e-10).log10()).clamp(-100.0, 0.0);
    (db * 10.0).round() / 10.0
}

pub(crate) fn wake_floor_db(h: &[f32; LEVEL_CHUNKS]) -> f32 {
    let mut s = *h;
    s.sort_unstable_by(|a, b| a.total_cmp(b));
    let mut sum = 0.0f32;
    for &v in &s[..LEVEL_FLOOR_BOTTOM] {
        sum += v;
    }
    let db = (10.0 * (sum / LEVEL_FLOOR_BOTTOM as f32 + 1e-10).log10()).clamp(-100.0, 0.0);
    (db * 10.0).round() / 10.0
}

#[cfg(test)]
pub(crate) fn oww_level_accepted(level_db: f32, floor_db: f32) -> bool {
    if level_db < OWW_HARD_FLOOR_DB {
        return false;
    }
    if level_db >= OWW_CLEAR_SPEECH_DB {
        return true;
    }
    (level_db - floor_db) >= OWW_MIN_SNR_DB
}

/// Full acoustic gate over the candidate's 47-block window: rejects silence, steady hum,
/// single-block impulsive clicks, and ultra-short room bursts in quiet rooms without blocking
/// continuous speech or noisy TV barge-in.
/// Narrow high-confidence far-field lane (adjacent rooms in a quiet house, outside local
/// playback/TTS): allows `-83..-77 dB` only when `floor <= -90 dB`, `score >= 0.98`,
/// `snr >= 12 dB`, `active_blocks >= 4`, and `impulse_ratio <= 0.68`.
const OWW_FAR_QUIET_FLOOR_DB: f32 = -83.0;
const OWW_FAR_QUIET_ROOM_MAX_DB: f32 = -90.0;
const OWW_FAR_QUIET_MIN_SCORE: f32 = 0.98;
const OWW_FAR_QUIET_MIN_SNR_DB: f32 = 12.0;

pub(crate) fn oww_window_accepted(
    h: &[f32; LEVEL_CHUNKS],
    score: f32,
    allow_far_quiet: bool,
) -> Result<(f32, f32, bool), &'static str> {
    let level_db = wake_level_db(h);
    let floor_db = wake_floor_db(h);
    let mut sum_e = 0.0f64;
    let mut max_e = 0.0f64;
    for &v in h {
        let e = f64::from(v.max(0.0));
        sum_e += e;
        if e > max_e {
            max_e = e;
        }
    }
    if sum_e > 0.0 && (max_e / sum_e) as f32 > OWW_MAX_IMPULSE_RATIO {
        return Err("impulse");
    }
    let snr_db = level_db - floor_db;
    if level_db < OWW_HARD_FLOOR_DB {
        if allow_far_quiet
            && level_db >= OWW_FAR_QUIET_FLOOR_DB
            && floor_db <= OWW_FAR_QUIET_ROOM_MAX_DB
            && score >= OWW_FAR_QUIET_MIN_SCORE
            && snr_db >= OWW_FAR_QUIET_MIN_SNR_DB
        {
            let active_thresh_db = (floor_db + 8.0).max(-85.0);
            let active_thresh_e = 10f32.powf(active_thresh_db / 10.0);
            let active_blocks = h.iter().filter(|&&e| e >= active_thresh_e).count();
            if active_blocks < OWW_QUIET_MIN_ACTIVE_BLOCKS {
                return Err("short_burst");
            }
            return Ok((level_db, floor_db, true));
        }
        return Err("quiet");
    }
    if level_db < OWW_CLEAR_SPEECH_DB && snr_db < OWW_MIN_SNR_DB {
        return Err("low_snr");
    }
    if floor_db < OWW_QUIET_FLOOR_DB {
        let active_thresh_db = (floor_db + 8.0).max(OWW_HARD_FLOOR_DB);
        let active_thresh_e = 10f32.powf(active_thresh_db / 10.0);
        let active_blocks = h.iter().filter(|&&e| e >= active_thresh_e).count();
        if active_blocks < OWW_QUIET_MIN_ACTIVE_BLOCKS {
            return Err("short_burst");
        }
    }
    Ok((level_db, floor_db, false))
}

/// Relaxed acoustic pre-filter used ONLY when server-side verification (`domovoy-verify`) is
/// enforcing. Still rejects single-block impulsive clicks, dead silence, and steady flat hum to
/// avoid needless LAN requests, while forwarding quiet far-room speech (`-86..-77 dB`, SNR >= 7 dB)
/// and speech over active local playback (`-80 dB`, SNR >= 3 dB) to GigaAM-v3-CTC.
const OWW_VERIFY_QUIET_FLOOR_DB: f32 = -86.0;
const OWW_VERIFY_QUIET_MIN_SNR_DB: f32 = 7.0;
const OWW_VERIFY_QUIET_MIN_ACTIVE_BLOCKS: usize = 3;
const OWW_VERIFY_SPK_FLOOR_DB: f32 = -80.0;
const OWW_VERIFY_SPK_MIN_SNR_DB: f32 = 3.0;

pub(crate) fn oww_window_accepted_for_verify(
    h: &[f32; LEVEL_CHUNKS],
    spk_quiet: bool,
) -> Result<(f32, f32, bool), &'static str> {
    let level_db = wake_level_db(h);
    let floor_db = wake_floor_db(h);
    let mut sum_e = 0.0f64;
    let mut max_e = 0.0f64;
    for &v in h {
        let e = f64::from(v.max(0.0));
        sum_e += e;
        if e > max_e {
            max_e = e;
        }
    }
    if sum_e > 0.0 && (max_e / sum_e) as f32 > OWW_MAX_IMPULSE_RATIO {
        return Err("impulse");
    }
    let snr_db = level_db - floor_db;
    if spk_quiet {
        if level_db < OWW_VERIFY_QUIET_FLOOR_DB {
            return Err("quiet");
        }
        let far_quiet = level_db < OWW_HARD_FLOOR_DB;
        if far_quiet {
            if snr_db < OWW_VERIFY_QUIET_MIN_SNR_DB {
                return Err("low_snr");
            }
            let active_thresh_db = (floor_db + 6.0).max(-88.0);
            let active_thresh_e = 10f32.powf(active_thresh_db / 10.0);
            let active_blocks = h.iter().filter(|&&e| e >= active_thresh_e).count();
            if active_blocks < OWW_VERIFY_QUIET_MIN_ACTIVE_BLOCKS {
                return Err("short_burst");
            }
        } else if level_db < OWW_CLEAR_SPEECH_DB && snr_db < OWW_MIN_SNR_DB {
            return Err("low_snr");
        }
        Ok((level_db, floor_db, far_quiet))
    } else {
        if level_db < OWW_VERIFY_SPK_FLOOR_DB {
            return Err("quiet");
        }
        if level_db < OWW_CLEAR_SPEECH_DB && snr_db < OWW_VERIFY_SPK_MIN_SNR_DB {
            return Err("low_snr");
        }
        Ok((level_db, floor_db, false))
    }
}

fn mean_square(d: &[f32]) -> f32 {
    if d.is_empty() {
        return 0.0;
    }
    let mut sq = 0.0f64;
    for &v in d {
        // `sq += (double)d[i] * d[i]`: fused on the stations (clang -ffp-contract=on).
        sq = f64::from(v).mul_add(f64::from(v), sq);
    }
    (sq / d.len() as f64) as f32
}

fn energy_to_dbfs(e: f32) -> f32 {
    let db = (10.0 * (e + 1e-10).log10()).clamp(-100.0, 0.0);
    (db * 10.0).round() / 10.0
}

/// 2nd-order Butterworth biquad (Direct Form II Transposed) used for parallel speech-band
/// (250–3400 Hz) ambient telemetry on 16 kHz VQE_OMNI without altering STT/OWW audio.
#[derive(Clone, Copy)]
struct Biquad {
    b0: f32,
    b1: f32,
    b2: f32,
    a1: f32,
    a2: f32,
    z1: f32,
    z2: f32,
}

impl Biquad {
    fn hpf(fc: f32, fs: f32) -> Self {
        let w0 = 2.0 * std::f32::consts::PI * fc / fs;
        let cos = w0.cos();
        let alpha = w0.sin() / std::f32::consts::SQRT_2;
        let a0 = 1.0 + alpha;
        Self {
            b0: ((1.0 + cos) * 0.5) / a0,
            b1: -(1.0 + cos) / a0,
            b2: ((1.0 + cos) * 0.5) / a0,
            a1: (-2.0 * cos) / a0,
            a2: (1.0 - alpha) / a0,
            z1: 0.0,
            z2: 0.0,
        }
    }

    fn lpf(fc: f32, fs: f32) -> Self {
        let w0 = 2.0 * std::f32::consts::PI * fc / fs;
        let cos = w0.cos();
        let alpha = w0.sin() / std::f32::consts::SQRT_2;
        let a0 = 1.0 + alpha;
        Self {
            b0: ((1.0 - cos) * 0.5) / a0,
            b1: (1.0 - cos) / a0,
            b2: ((1.0 - cos) * 0.5) / a0,
            a1: (-2.0 * cos) / a0,
            a2: (1.0 - alpha) / a0,
            z1: 0.0,
            z2: 0.0,
        }
    }

    #[inline]
    fn reset(&mut self) {
        self.z1 = 0.0;
        self.z2 = 0.0;
    }

    #[inline]
    fn process(&mut self, x: f32) -> f32 {
        let y = self.b0 * x + self.z1;
        self.z1 = self.b1 * x - self.a1 * y + self.z2;
        self.z2 = self.b2 * x - self.a2 * y;
        y
    }
}

/// Maximum age (in 16 kHz samples, 6.5 s) of ambient blocks included in an estimate so
/// old pre-TTS silence never pollutes a fresh post-transfer/post-reply reading.
const AMBIENT_MAX_SPAN_SAMPLES: u64 = 104_000;

/// Barge-in hardening while assistant TTS is playing (`speaking_mode`: 0 = off, 1 = <8.5/10,
/// 2 = >=8.5/10). Prevents loud SmartVolume TTS + TV mix from self-interrupting responses.
pub(crate) fn barge_in_accepted(
    speaking_mode: u8,
    elapsed_samples: u64,
    score: f32,
    snr_db: f32,
) -> Result<(), &'static str> {
    match speaking_mode {
        0 => Ok(()),
        1 => {
            if elapsed_samples < 5_600 {
                return Err("barge_in_holdoff");
            }
            if score < 0.85 {
                return Err("barge_in_score");
            }
            if snr_db < 6.0 {
                return Err("barge_in_snr");
            }
            Ok(())
        }
        _ => {
            if elapsed_samples < 12_800 {
                return Err("barge_in_holdoff_loud");
            }
            if score < 0.90 {
                return Err("barge_in_score_loud");
            }
            if snr_db < 8.0 {
                return Err("barge_in_snr_loud");
            }
            Ok(())
        }
    }
}

/// Rolling ambient noise tracker over VQE_OMNI 32 ms blocks (~6.1 s).
/// Frozen while the station plays audio or runs an active voice dialog (plus 0.35 s reverb tail)
/// so self-sound never inflates the ambient estimate. Tracks fullband energy and parallel
/// 250–3400 Hz speech-band energy for diagnostics.
pub(crate) struct AmbientNoiseTracker {
    entries: [(u64, f32, f32); AMBIENT_BLOCKS],
    pos: usize,
    len: usize,
    hpf: Biquad,
    lpf: Biquad,
}

impl AmbientNoiseTracker {
    pub(crate) fn new() -> Self {
        Self {
            entries: [(0, 0.0, 0.0); AMBIENT_BLOCKS],
            pos: 0,
            len: 0,
            hpf: Biquad::hpf(250.0, 16_000.0),
            lpf: Biquad::lpf(3_400.0, 16_000.0),
        }
    }

    pub(crate) fn clear(&mut self) {
        self.pos = 0;
        self.len = 0;
        self.hpf.reset();
        self.lpf.reset();
    }

    /// Filter a 32 ms VQE_OMNI block continuously through the 250–3400 Hz speech-band filter and
    /// return its mean-square energy (always called to keep continuous biquad state).
    pub(crate) fn speech_band_energy(&mut self, block: &[f32]) -> f32 {
        if block.is_empty() {
            return 0.0;
        }
        let mut sum = 0.0f32;
        for &x in block {
            let y = self.lpf.process(self.hpf.process(x));
            sum += y * y;
        }
        sum / block.len() as f32
    }

    pub(crate) fn push_block(
        &mut self,
        end_sample: u64,
        fullband_energy: f32,
        speech_band_energy: f32,
    ) {
        self.entries[self.pos] = (end_sample, fullband_energy, speech_band_energy);
        self.pos = (self.pos + 1) % AMBIENT_BLOCKS;
        if self.len < AMBIENT_BLOCKS {
            self.len += 1;
        }
    }

    /// Compute p15/p50/p80 fullband and p15 speech-band ambient noise over valid blocks ending
    /// at or before `cutoff_sample`.
    pub(crate) fn estimate_before(
        &self,
        cutoff_sample: u64,
        now_ms: i64,
        epoch: u32,
    ) -> Option<pulsar_core::speech_policy::AmbientEstimate> {
        let mut vals = [0.0f32; AMBIENT_BLOCKS];
        let mut sb_vals = [0.0f32; AMBIENT_BLOCKS];
        let mut n = 0usize;
        for i in 0..self.len {
            let (s, e, sb) = self.entries[i];
            if s <= cutoff_sample && cutoff_sample.saturating_sub(s) <= AMBIENT_MAX_SPAN_SAMPLES {
                vals[n] = e;
                sb_vals[n] = sb;
                n += 1;
            }
        }
        if n < usize::from(pulsar_core::speech_policy::AMBIENT_MIN_VALID_FRAMES) {
            return None;
        }
        let slice = &mut vals[..n];
        slice.sort_unstable_by(|a, b| a.total_cmp(b));
        let sb_slice = &mut sb_vals[..n];
        sb_slice.sort_unstable_by(|a, b| a.total_cmp(b));
        let q = |arr: &[f32], p: f32| -> f32 {
            let idx = ((n - 1) as f32 * p).round() as usize;
            energy_to_dbfs(arr[idx.min(n - 1)])
        };
        Some(pulsar_core::speech_policy::AmbientEstimate {
            p15_dbfs: q(slice, 0.30),
            p50_dbfs: q(slice, 0.50),
            p80_dbfs: q(slice, 0.80),
            speech_band_p15_dbfs: q(sb_slice, 0.30),
            captured_at_ms: now_ms,
            valid_frames: n as u16,
            epoch,
        })
    }
}

/// Mean squares of the last LEVEL_CHUNKS blocks of LEVEL_SAMPLES samples, whatever the VQE
/// chunk: the Mini 3's and Mini's VQE give 16 ms chunks, the window stays 47 × 32 ms on every
/// model. Tracks exact stream sample end positions so asynchronous OWW hits are gated against
/// their actual capture window rather than later audio.
struct LevelHistory {
    values: [f32; LEVEL_CHUNKS],
    end_samples: [u64; LEVEL_CHUNKS],
    pos: usize,
    pending: [f32; LEVEL_SAMPLES],
    used: usize,
    total_samples: u64,
}

impl LevelHistory {
    fn new() -> Self {
        Self {
            values: [0.0; LEVEL_CHUNKS],
            end_samples: [0; LEVEL_CHUNKS],
            pos: 0,
            pending: [0.0; LEVEL_SAMPLES],
            used: 0,
            total_samples: 0,
        }
    }

    fn clear(&mut self) {
        self.values.fill(0.0);
        self.end_samples.fill(0);
        self.pos = 0;
        self.used = 0;
    }

    /// Push VQE_OMNI samples; calls `on_block(end_sample, energy, &block)` on each completed 32 ms block.
    fn push(&mut self, mut samples: &[f32], mut on_block: impl FnMut(u64, f32, &[f32])) {
        while !samples.is_empty() {
            let n = samples.len().min(LEVEL_SAMPLES - self.used);
            self.pending[self.used..self.used + n].copy_from_slice(&samples[..n]);
            self.used += n;
            self.total_samples = self.total_samples.saturating_add(n as u64);
            samples = &samples[n..];
            if self.used == LEVEL_SAMPLES {
                let e = mean_square(&self.pending);
                self.values[self.pos] = e;
                self.end_samples[self.pos] = self.total_samples;
                self.pos = (self.pos + 1) % LEVEL_CHUNKS;
                self.used = 0;
                on_block(self.total_samples, e, &self.pending);
            }
        }
    }

    /// Extract the energy window ending at or before `target_end_sample` (falls back to current
    /// values if every block is already newer, e.g. under extreme backlog).
    fn window_at(&self, target_end_sample: u64) -> [f32; LEVEL_CHUNKS] {
        let mut out = [0.0f32; LEVEL_CHUNKS];
        let mut count = 0usize;
        let mut min_e = f32::MAX;
        for i in 0..LEVEL_CHUNKS {
            if self.end_samples[i] > 0 && self.end_samples[i] <= target_end_sample {
                let e = self.values[i];
                out[count] = e;
                if e < min_e {
                    min_e = e;
                }
                count += 1;
            }
        }
        if count < LEVEL_TOP {
            return self.values;
        }
        // Pad any missing future-excluded slots with the observed minimum energy so floor/top stay unbiased.
        for slot in &mut out[count..] {
            *slot = min_e;
        }
        out
    }

    /// Миллисекунд от самого нового сэмпла назад до конца речи (`speech_end_chunks` считает
    /// блоки; сэмплы недособранного блока тоже считаются).
    fn speech_end_ms(&self) -> Option<usize> {
        let newest = (self.pos + LEVEL_CHUNKS - 1) % LEVEL_CHUNKS;
        speech_end_chunks(&self.values, newest)
            .map(|k| (k * LEVEL_SAMPLES + self.used) / SAMPLES_PER_MS)
    }
}

/// The last VQE chunks as s16, for the pre-roll after a wake word.
pub(crate) struct PrerollRing {
    buf: Vec<i16>,
    epoch: VoiceEpoch,
    frame: usize,
    /// Slot the next chunk goes to.
    next: usize,
    filled: usize,
    /// Monotonic generation bumped on every `clear()` so async verifiers detect discontinuities.
    clear_gen: u64,
}

impl PrerollRing {
    pub(crate) fn new(chunks: usize, frame: usize) -> Self {
        PrerollRing {
            buf: vec![0; chunks * frame],
            epoch: VoiceEpoch::default(),
            frame,
            next: 0,
            filled: 0,
            clear_gen: 0,
        }
    }

    fn start_epoch(&mut self, epoch: VoiceEpoch) -> bool {
        if self.epoch == epoch {
            return false;
        }
        self.epoch = epoch;
        self.clear();
        true
    }

    fn chunks(&self) -> usize {
        self.buf.len() / self.frame.max(1)
    }

    /// Кладёт один чанк, умноженный на `gain` (с насыщением), и возвращает его как s16. Чанк
    /// другой длины рвёт шкалу времени: кольцо очищается, ничего не сохраняется.
    pub(crate) fn push(&mut self, d: &[f32], gain: f32) -> Option<&[i16]> {
        if d.len() != self.frame || self.frame == 0 || self.buf.is_empty() {
            self.clear();
            return None;
        }
        let at = self.next * self.frame;
        let slot = &mut self.buf[at..at + self.frame];
        for (o, &v) in slot.iter_mut().zip(d) {
            *o = to_s16(v * gain);
        }
        self.next = (self.next + 1) % self.chunks();
        self.filled = (self.filled + 1).min(self.chunks());
        Some(&self.buf[at..at + self.frame])
    }

    pub(crate) fn clear(&mut self) {
        self.next = 0;
        self.filled = 0;
        self.clear_gen = self.clear_gen.wrapping_add(1);
    }

    pub(crate) fn clear_gen(&self) -> u64 {
        self.clear_gen
    }

    /// Сэмплов в кольце.
    pub(crate) fn stored(&self) -> usize {
        self.filled * self.frame
    }

    /// Последние `samples` сэмплов (не больше сохранённых), старые первыми.
    pub(crate) fn tail(&self, samples: usize) -> Vec<i16> {
        let n = samples.min(self.stored());
        if n == 0 {
            return Vec::new();
        }
        let total = self.chunks();
        let k = n.div_ceil(self.frame);
        let mut out = Vec::with_capacity(k * self.frame);
        for c in (1..=k).rev() {
            let at = (self.next + total - c) % total * self.frame;
            out.extend_from_slice(&self.buf[at..at + self.frame]);
        }
        out.drain(..out.len() - n);
        out
    }
}

/// Chunks from the newest entry of the level window back to the last one within
/// `SPEECH_END_RATIO` of its loudest (0 = the newest itself); None for a silent window.
fn speech_end_chunks(h: &[f32; LEVEL_CHUNKS], newest: usize) -> Option<usize> {
    let peak = h.iter().copied().fold(0.0f32, f32::max);
    if peak <= 0.0 {
        return None;
    }
    let floor = SPEECH_END_RATIO * peak;
    (0..LEVEL_CHUNKS).find(|&k| h[(newest + LEVEL_CHUNKS - k) % LEVEL_CHUNKS] >= floor)
}

/// Сэмплов пре-ролла: звук после точки хита со сдвигом `shift_ms`. Якорь старше кольца —
/// 0: так значение ошибочно, и в кольце было бы само слово.
fn preroll_samples(after: Option<usize>, shift_ms: i32, stored: usize) -> usize {
    let Some(a) = after.filter(|&a| a <= stored) else {
        return 0;
    };
    let n = a as i64 - i64::from(shift_ms) * SAMPLES_PER_MS as i64;
    n.clamp(0, stored as i64) as usize
}

/// Computes pre-roll length for an asynchronously verified OWW wake, keeping the anchor tied to
/// `cand.end_sample` across OWW queue lag + HTTP RTT and safely clamping to a short continuous
/// ring instead of returning 0.
pub(crate) fn verified_preroll_samples(
    default_after: usize,
    age_samples: u64,
    offset_ms: i32,
    stored: usize,
) -> usize {
    let desired = default_after as i64 + age_samples.min(usize::MAX as u64) as i64
        - i64::from(offset_ms) * SAMPLES_PER_MS as i64;
    desired.clamp(0, stored as i64) as usize
}

/// Значение или "-" для None в строке лога "wake anchor".
struct Opt<T>(Option<T>);

impl<T: std::fmt::Display> std::fmt::Display for Opt<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(n) => write!(f, "{n}"),
            None => f.write_str("-"),
        }
    }
}

fn update_spotter_epoch(
    previous: &mut Option<VoiceEpoch>,
    current: VoiceEpoch,
    tx: &UnboundedSender<FrontendEvent>,
    restart: impl FnOnce() -> Option<PathBuf>,
) {
    // Иначе первое подтверждение после mute может закончить фразу из старой эпохи.
    if previous
        .replace(current)
        .is_some_and(|epoch| epoch != current)
        && let Some(dir) = restart()
    {
        let _ = tx.send(FrontendEvent::WakeModel {
            id: None,
            ok: !dir.as_os_str().is_empty(),
            dir,
        });
    }
}

fn processing(
    model: &'static Model,
    mut eng: Engine,
    mut oww: Option<oww::Oww>,
    shared: &Shared,
    pipe: &Pipe,
    tx: &UnboundedSender<FrontendEvent>,
) {
    let period = eng.chunk;
    let nch = model.capture_channels as usize;
    let (mic_ch, spk_ch) = (model.mic_channels, model.spk_channels);
    let nspk = spk_ch.len();
    let mut input = vec![0i16; period * nch];
    let mut mics = vec![0f32; period * mic_ch.len()];
    let mut spk = vec![0f32; period * nspk];
    let mut level_hist = LevelHistory::new();
    let mut ambient_tracker = AmbientNoiseTracker::new();
    let mut ambient_unfreeze_at_sample: u64 = 0;
    let mut last_ambient_publish_ms: i64 = 0;
    let mut last_speaking_mode: u8 = 0;
    let mut speaking_started_sample: u64 = 0;
    let mut ana = SpectrumAnalyzer::new(model.capture_rate, period);
    if !ana.ok() {
        warn!("{}", msg::music_layout_unsupported(language()));
    }
    let mut music_was_on = false;
    let frame = eng.frame();
    let mut ring = PrerollRing::new(PREROLL_SAMPLES / frame.max(1), frame);
    let mut spotter_epoch = None;
    let mut gain_db = shared.mic_gain_db.load(Relaxed);
    let mut gain = db_to_gain(gain_db);
    let mut ha_ch = match std::fs::read_to_string("/data/pulsar/vqe_ha_channel") {
        Ok(raw) if raw.trim().eq_ignore_ascii_case("bnr") => VQE_BNR,
        _ => VQE_OMNI,
    };
    if ha_ch != VQE_OMNI && !eng.has_output(ha_ch) {
        warn!(
            "vqe_ha_channel: requested channel {ha_ch} unavailable in VQE preset, falling back to VQE_OMNI ({VQE_OMNI})"
        );
        ha_ch = VQE_OMNI;
    }
    info!(
        "vqe_ha_channel: {} (id={ha_ch})",
        if ha_ch == VQE_BNR { "bnr" } else { "omni" }
    );

    // Independent OWW front-end config:
    // - `/data/pulsar/oww/gain_db`: decoupled from HA `mic_gain_db` (default 0.0 dB prevents hard
    //   clipping of loud/near speech inside openWakeWord's mel frontend).
    // - `/data/pulsar/oww/channel`: `omni` (default) or `bnr` (for A/B testing Yandex VQE_GTCRN).
    // - `/data/pulsar/oww/verify_url` (+ optional `verify_shadow`): silent LAN ASR verification.
    let oww_dir = Path::new(oww::DIR);
    let oww_gain_db = std::fs::read_to_string(oww_dir.join("gain_db"))
        .ok()
        .and_then(|s| s.trim().parse::<f32>().ok())
        .filter(|v| v.is_finite() && (0.0..=30.0).contains(v))
        .unwrap_or(0.0);
    let oww_gain = 10f32.powf(oww_gain_db / 20.0);
    let mut oww_ch = match std::fs::read_to_string(oww_dir.join("channel")) {
        Ok(raw) if raw.trim().eq_ignore_ascii_case("bnr") => VQE_BNR,
        _ => VQE_OMNI,
    };
    if oww_ch != VQE_OMNI && !eng.has_output(oww_ch) {
        warn!(
            "oww channel: requested channel {oww_ch} unavailable in VQE preset, falling back to VQE_OMNI ({VQE_OMNI})"
        );
        oww_ch = VQE_OMNI;
    }
    let verify_mode = VerifyMode::load(oww_dir);
    let mut verify_enforcing = false;
    let mut verify_enforcing_broken = false;
    let mut verify_shadow = false;
    let verify_worker = match verify_mode {
        VerifyMode::Off => None,
        VerifyMode::Enforcing(ep) => match VerifyWorker::spawn(ep.clone()) {
            Ok(w) => {
                verify_enforcing = true;
                info!("oww: server verifier active url={} mode=enforcing", ep.raw);
                Some(w)
            }
            Err(e) => {
                verify_enforcing_broken = true;
                error!(
                    "oww: mandatory server verifier failed to start ({e}); suppressing OWW wakes (fail-closed)"
                );
                None
            }
        },
        VerifyMode::Shadow(ep) => match VerifyWorker::spawn(ep.clone()) {
            Ok(w) => {
                verify_shadow = true;
                info!("oww: server verifier active url={} mode=shadow", ep.raw);
                Some(w)
            }
            Err(e) => {
                warn!("oww: shadow server verifier failed to start ({e}); shadow disabled");
                None
            }
        },
        VerifyMode::Broken { reason, shadow } => {
            if shadow {
                warn!("oww: shadow server verifier misconfigured ({reason}); shadow disabled");
            } else {
                verify_enforcing_broken = true;
                error!(
                    "oww: mandatory server verifier misconfigured ({reason}); suppressing OWW wakes (fail-closed)"
                );
            }
            None
        }
    };
    let mut verify_ring = FloatRing::new(verify::VERIFY_RING_SAMPLES);
    let mut verify_cand_id: u64 = 0;
    info!(
        "oww: gain_db={oww_gain_db:.1} channel={} (id={oww_ch}) verify={}",
        if oww_ch == VQE_BNR { "bnr" } else { "omni" },
        if verify_enforcing {
            "enforcing"
        } else if verify_enforcing_broken {
            "broken_fail_closed"
        } else if verify_shadow {
            "shadow"
        } else {
            "off"
        }
    );

    // OpenWakeWord runs on its own thread: this loop only copies chunks into a bounded channel, so
    // a slow detector can never starve capture (which showed up as "processing behind, dropping
    // frames"). A hit arrives as a phrase in `oww_hit` and is turned into a Wake here, where the
    // pre-roll ring lives.
    let mut oww_hit: Option<OwwHit> = None;
    let mut oww_tx: Option<SyncSender<OwwMsg>> = None;
    let mut oww_dropped: u64 = 0;
    let mut oww_discontinuity_id: u32 = 0;
    let mut last_accepted_wake_sample: Option<u64> = None;
    let mut last_rejected_log_sample: Option<u64> = None;
    if let Some(owwm) = oww.take() {
        let name = owwm.name.clone();
        let hit = Arc::new(Mutex::new(None::<OwwCandidate>));
        let (txq, rxq) = sync_channel::<OwwMsg>(8);
        let slot = hit.clone();
        match std::thread::Builder::new()
            .name("oww".into())
            .spawn(move || {
                let mut o = owwm;
                let mut last_seq: Option<u32> = None;
                let mut last_disc: Option<u32> = None;
                while let Ok(msg) = rxq.recv() {
                    // Reset context on mute/engine switch OR dropped PCM discontinuity so the
                    // detector never stitches non-contiguous audio across a gap.
                    if last_seq != Some(msg.seq) || last_disc != Some(msg.discontinuity_id) {
                        o.reset();
                        last_seq = Some(msg.seq);
                        last_disc = Some(msg.discontinuity_id);
                    }
                    if let Some((score, hit_end_sample)) = o.push_timed(&msg.pcm, msg.end_sample) {
                        info!(
                            "oww: score={score:.3} (max={:.3}, thr={:.2}) '{}'",
                            o.max_score, o.threshold, o.name
                        );
                        let mut g = lock(&slot);
                        if g.is_none() {
                            *g = Some(OwwCandidate {
                                seq: msg.seq,
                                discontinuity_id: msg.discontinuity_id,
                                end_sample: hit_end_sample,
                                score,
                                phrase: o.name.clone(),
                            });
                        }
                    }
                    if let Some(e) = o.error.take() {
                        error!("oww: graph error: {e}");
                    }
                }
            }) {
            Ok(_) => {
                info!(
                    "wake engine: openWakeWord '{name}' on its own thread (yandex spotter still fed)"
                );
                oww_hit = Some(hit);
                oww_tx = Some(txq);
            }
            Err(e) => error!("oww: thread failed to start ({e}); wake word stays Yandex only"),
        }
    }

    while shared.running() {
        let pending = lock(&shared.pending_model).take();
        if let Some((id, requested)) = pending {
            let ok = eng.set_wake_model(&requested);
            if !ok {
                error!(
                    "{}",
                    msg::wake_switch_failed(language(), requested.display())
                );
            }
            let dir = eng.wake_dir().to_path_buf();
            let _ = tx.send(FrontendEvent::WakeModel {
                id: Some(id),
                dir,
                ok,
            });
        }
        // Exactly one VQE chunk.
        let epoch = {
            let f = lock(&pipe.fifo);
            let (mut f, _) = pipe
                .ready
                .wait_timeout_while(f, CHUNK_WAIT, |f| !f.has_chunk() && shared.running())
                .unwrap_or_else(PoisonError::into_inner);
            if !f.take_chunk(&mut input) {
                continue;
            }
            shared.fifo_frames.store(f.frames() as u64, Relaxed);
            f.epoch
        };
        shared.chunks.fetch_add(1, Relaxed);

        let voice_on = shared.accepts_voice(epoch);
        let channels = if voice_on { mic_ch } else { &[] };
        deinterleave(&input, nch, channels, spk_ch, &mut mics, &mut spk);
        let music_on = shared.music.load(Relaxed) && ana.ok();
        if music_on && !music_was_on {
            ana.reset();
        }
        music_was_on = music_on;
        let mut mf = MusicFrame::default();
        if music_on && ana.process(&spk, nspk, &mut mf) {
            let _ = tx.send(FrontendEvent::Music(mf));
        }
        if ring.start_epoch(epoch) {
            level_hist.clear();
            ambient_tracker.clear();
            verify_ring.clear();
            if let Some(w) = verify_worker.as_ref() {
                w.clear_pending();
            }
            shared.ambient_epoch.fetch_add(1, Relaxed);
            *lock(&shared.ambient) = None;
        }
        if voice_on {
            update_spotter_epoch(&mut spotter_epoch, epoch, tx, || eng.restart_spotters());
        }
        if !voice_on {
            mics.fill(0.0);
        }
        if !eng.process(&mics, &spk) {
            ring.clear();
            verify_ring.clear();
            continue;
        }
        if !voice_on {
            continue;
        }

        // Track TTS speaking start sample for barge-in holdoff.
        let cur_speaking_mode = shared.speaking_mode.load(Relaxed);
        if cur_speaking_mode > 0 && last_speaking_mode == 0 {
            speaking_started_sample = level_hist.total_samples;
        }
        last_speaking_mode = cur_speaking_mode;

        // Ветка A (всегда VQE_OMNI): уровень для арбитража/OWW-гейта, трекер фонового шума и OWW.
        let omni = eng.output(VQE_OMNI);
        let spk_quiet = mean_square(&spk) < AMBIENT_SPK_ACTIVE_MSQ;
        let frozen_now = !spk_quiet || shared.ambient_freeze.load(Relaxed);
        if frozen_now {
            // 0.35 s room-reverb tail guard after station playback/dialog ends prevents self-boost
            // while allowing fast ambient re-acquisition after quick follow-ups or transfers.
            ambient_unfreeze_at_sample = level_hist.total_samples.saturating_add(5_600);
        }
        if let Some(d) = omni
            && !d.is_empty()
        {
            if verify_worker.is_some() {
                verify_ring.push(d);
            }
            level_hist.push(d, |end_s, e, blk| {
                let sb_e = ambient_tracker.speech_band_energy(blk);
                if !frozen_now && end_s > ambient_unfreeze_at_sample {
                    ambient_tracker.push_block(end_s, e, sb_e);
                }
            });
            let now = pulsar_core::now_ms();
            if now - last_ambient_publish_ms >= 500 {
                last_ambient_publish_ms = now;
                let a_epoch = shared.ambient_epoch.load(Relaxed);
                let est = ambient_tracker.estimate_before(level_hist.total_samples, now, a_epoch);
                *lock(&shared.ambient) = est;
            }
        }

        // Смена усиления очищает кольцо: в пре-ролле одной команды уровень не скачет.
        let db = shared.mic_gain_db.load(Relaxed);
        if db != gain_db {
            gain_db = db;
            gain = db_to_gain(db);
            ring.clear();
        }

        let oww_pcm = if oww_ch == VQE_OMNI {
            omni
        } else {
            match eng.output(oww_ch) {
                Some(d) if d.len() == frame => Some(d),
                other => {
                    warn!(
                        "oww channel: channel {oww_ch} returned len={:?} (expected {frame}), falling back to VQE_OMNI ({VQE_OMNI})",
                        other.map(|s| s.len())
                    );
                    oww_ch = VQE_OMNI;
                    omni
                }
            }
        };

        if let Some(d) = oww_pcm
            && let Some(q) = oww_tx.as_ref()
            && shared.oww_on.load(Relaxed)
        {
            let seq = shared.oww_gen.load(Relaxed);
            // Keep openWakeWord in PCM16 float scale without integer rounding noise at 0 dB gain
            // (so -83 dBFS quiet speech retains full mantissa precision while loud speech stays
            // unclipped, completely decoupled from HA STT `mic_gain_db`).
            let pcm: Vec<f32> = d
                .iter()
                .map(|&v| {
                    if v.is_finite() {
                        (v * oww_gain * 32768.0).clamp(-32768.0, 32767.0)
                    } else {
                        0.0
                    }
                })
                .collect();
            let msg = OwwMsg {
                seq,
                discontinuity_id: oww_discontinuity_id,
                end_sample: level_hist.total_samples,
                pcm,
            };
            match q.try_send(msg) {
                Ok(()) => {}
                Err(std::sync::mpsc::TrySendError::Full(_)) => {
                    oww_dropped += 1;
                    oww_discontinuity_id = oww_discontinuity_id.wrapping_add(1);
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {}
            }
        }

        // Ветка B (речь в кольцо пре-ролла и HA Assist): VQE_OMNI или экспериментальный VQE_BNR.
        // При некорректном кадре не-OMNI канала однократно переключаемся на VQE_OMNI на всю сессию.
        let ha_pcm = if ha_ch == VQE_OMNI {
            omni
        } else {
            match eng.output(ha_ch) {
                Some(d) if d.len() == frame => Some(d),
                other => {
                    warn!(
                        "vqe_ha_channel: channel {ha_ch} returned len={:?} (expected {frame}), falling back to VQE_OMNI ({VQE_OMNI})",
                        other.map(|s| s.len())
                    );
                    ha_ch = VQE_OMNI;
                    ring.clear();
                    omni
                }
            }
        };

        // Every chunk goes into the ring, so a pre-roll never spans a gap. A `Wake` not yet
        // handled holds the stream open: the owner switches streaming on only when it handles
        // the event, and the chunks in between continue the pre-roll. `wake_pending` is read
        // first: its Acquire pairs with `wake_handled`, after the owner's `set_streaming(true)`.
        match ha_pcm {
            Some(d) => {
                if shared.accepts_voice(epoch) {
                    if let Some(slot) = ring.push(d, gain)
                        && (shared.wake_pending.load(Acquire) > 0 || shared.stream.load(Relaxed))
                    {
                        let _ = tx.send(FrontendEvent::Audio {
                            epoch,
                            pcm: slot.to_vec(),
                        });
                    }
                } else {
                    // Muted: nothing heard now may survive into a pre-roll or an STT stream.
                    ring.clear();
                    verify_ring.clear();
                }
            }
            None => {
                ring.clear();
                verify_ring.clear();
            }
        }

        // Poll completed server-side verification decisions before processing any new OWW candidate.
        if let Some(worker) = verify_worker.as_ref() {
            while let Some(dec) = worker.try_recv() {
                if verify_shadow {
                    info!(
                        "oww: '{}' verify SHADOW cand_id={} local_accepted={} server_accept={} text='{}' reason={} http={}ms infer={:?}ms score={:.3} level={:.1} dB floor={:.1} dB snr={:.1} dB spk_quiet={}",
                        dec.meta.phrase,
                        dec.meta.cand_id,
                        dec.meta.local_accepted,
                        dec.accept,
                        dec.text,
                        dec.reason,
                        dec.http_ms,
                        dec.infer_ms,
                        dec.meta.score,
                        dec.meta.level_db,
                        dec.meta.floor_db,
                        dec.meta.snr_db,
                        dec.meta.spk_quiet,
                    );
                    continue;
                }
                if !dec.accept {
                    info!(
                        "oww: '{}' verify REJECT cand_id={} text='{}' reason={} http={}ms infer={:?}ms score={:.3} level={:.1} dB floor={:.1} dB snr={:.1} dB spk_quiet={}",
                        dec.meta.phrase,
                        dec.meta.cand_id,
                        dec.text,
                        dec.reason,
                        dec.http_ms,
                        dec.infer_ms,
                        dec.meta.score,
                        dec.meta.level_db,
                        dec.meta.floor_db,
                        dec.meta.snr_db,
                        dec.meta.spk_quiet,
                    );
                    continue;
                }
                let age_samples = level_hist
                    .total_samples
                    .saturating_sub(dec.meta.cand_end_sample);
                let in_accepted_cooldown = last_accepted_wake_sample.is_some_and(|prev| {
                    level_hist.total_samples.saturating_sub(prev) < OWW_ACCEPTED_COOLDOWN_SAMPLES
                });
                let tts_elapsed = if cur_speaking_mode > 0
                    && speaking_started_sample > dec.meta.cand_end_sample
                {
                    0
                } else {
                    dec.meta
                        .cand_end_sample
                        .saturating_sub(speaking_started_sample)
                };
                let barge_ok = barge_in_accepted(
                    cur_speaking_mode,
                    tts_elapsed,
                    dec.meta.score,
                    dec.meta.snr_db,
                );
                let state_ok = dec.meta.epoch == epoch
                    && dec.meta.seq == shared.oww_gen.load(Relaxed)
                    && dec.meta.discontinuity_id == oww_discontinuity_id
                    && dec.meta.ring_gen == ring.clear_gen()
                    && shared.accepts_voice(epoch)
                    && shared.oww_on.load(Relaxed)
                    && age_samples <= verify::VERIFY_MAX_STALE_SAMPLES
                    && !in_accepted_cooldown
                    && barge_ok.is_ok();
                if !state_ok {
                    info!(
                        "oww: '{}' verify ACCEPT discarded (cand_id={} stale/cooldown/state/barge={:?}: age={}ms text='{}' http={}ms)",
                        dec.meta.phrase,
                        dec.meta.cand_id,
                        barge_ok.err(),
                        age_samples / SAMPLES_PER_MS as u64,
                        dec.text,
                        dec.http_ms,
                    );
                    continue;
                }
                last_accepted_wake_sample = Some(level_hist.total_samples);
                worker.clear_pending();
                let n = verified_preroll_samples(
                    dec.meta.default_after_samples,
                    age_samples,
                    dec.meta.offset_ms,
                    ring.stored(),
                );
                let preroll = ring.tail(n);
                info!(
                    "oww: '{}' fired (verified cand_id={} text='{}' http={}ms infer={:?}ms age={}ms) score={:.3} preroll={} ms speech_end={} ms level={:.1} dB floor={:.1} dB spk_quiet={} ambient_p15={:?} dropped={oww_dropped}",
                    dec.meta.phrase,
                    dec.meta.cand_id,
                    dec.text,
                    dec.http_ms,
                    dec.infer_ms,
                    age_samples / SAMPLES_PER_MS as u64,
                    dec.meta.score,
                    n / SAMPLES_PER_MS,
                    Opt(dec.meta.speech_end),
                    dec.meta.level_db,
                    dec.meta.floor_db,
                    dec.meta.spk_quiet,
                    dec.meta.ambient.map(|a| a.p15_dbfs),
                );
                shared.wake_pending.fetch_add(1, Relaxed);
                let _ = tx.send(FrontendEvent::Wake {
                    epoch,
                    oww_gen: Some(dec.meta.seq),
                    phrase: dec.meta.phrase,
                    level_db: dec.meta.level_db,
                    ambient: dec.meta.ambient,
                    preroll,
                });
            }
        }

        // OpenWakeWord's hit is reported by its thread; build the Wake here so the pre-roll comes
        // from the ring this loop owns.
        // The slot is taken unconditionally: a hit from before a mute or an engine switch is
        // dropped here instead of firing on the first frame after the state changes.
        if let Some(slot) = oww_hit.as_ref()
            && let Some(cand) = lock(slot).take()
            && cand.seq == shared.oww_gen.load(Relaxed)
            && cand.discontinuity_id == oww_discontinuity_id
            && shared.accepts_voice(epoch)
            && shared.oww_on.load(Relaxed)
        {
            if verify_enforcing_broken {
                let dup_reject = last_rejected_log_sample.is_some_and(|prev| {
                    cand.end_sample.saturating_sub(prev) < OWW_REJECT_DEDUP_SAMPLES
                });
                if !dup_reject {
                    last_rejected_log_sample = Some(cand.end_sample);
                    warn!(
                        "oww: '{}' suppressed (mandatory verifier broken/fail-closed, score={:.3})",
                        cand.phrase, cand.score
                    );
                }
            } else {
                let in_accepted_cooldown = last_accepted_wake_sample.is_some_and(|prev| {
                    cand.end_sample.saturating_sub(prev) < OWW_ACCEPTED_COOLDOWN_SAMPLES
                });
                if !in_accepted_cooldown {
                    let win = level_hist.window_at(cand.end_sample);
                    let allow_far_quiet = cur_speaking_mode == 0 && spk_quiet;
                    let tts_elapsed =
                        if cur_speaking_mode > 0 && speaking_started_sample > cand.end_sample {
                            0
                        } else {
                            cand.end_sample.saturating_sub(speaking_started_sample)
                        };
                    let verify_gate = oww_window_accepted_for_verify(&win, spk_quiet).and_then(
                        |(level_db, floor_db, far_quiet)| {
                            barge_in_accepted(
                                cur_speaking_mode,
                                tts_elapsed,
                                cand.score,
                                level_db - floor_db,
                            )
                            .map(|()| (level_db, floor_db, far_quiet))
                        },
                    );
                    let local_gate = oww_window_accepted(&win, cand.score, allow_far_quiet)
                        .and_then(|(level_db, floor_db, far_quiet)| {
                            barge_in_accepted(
                                cur_speaking_mode,
                                tts_elapsed,
                                cand.score,
                                level_db - floor_db,
                            )
                            .map(|()| (level_db, floor_db, far_quiet))
                        });

                    const OWW_PREROLL_MS: usize = 320;
                    const OWW_PREROLL_SPK_ACTIVE_MS: usize = 96;
                    let preroll_ms = if spk_quiet {
                        OWW_PREROLL_MS
                    } else {
                        OWW_PREROLL_SPK_ACTIVE_MS
                    };
                    let default_after_raw = preroll_ms * SAMPLES_PER_MS;
                    let speech_end = level_hist.speech_end_ms();
                    let offset_ms = shared.command_offset_ms.load(Relaxed);
                    let now = pulsar_core::now_ms();
                    let a_epoch = shared.ambient_epoch.load(Relaxed);
                    let pre_wake_cutoff = cand
                        .end_sample
                        .saturating_sub(AMBIENT_PRE_WAKE_GUARD_SAMPLES);
                    let ambient = ambient_tracker
                        .estimate_before(pre_wake_cutoff, now, a_epoch)
                        .or_else(|| *lock(&shared.ambient));

                    // In shadow mode, submit candidates that pass the future enforcing pre-filter
                    // so shadow logs accurately cover quiet far-room speech too.
                    if verify_shadow
                        && let Ok((v_level_db, v_floor_db, _)) = verify_gate
                        && let Some(worker) = verify_worker.as_ref()
                    {
                        let lag = level_hist.total_samples.saturating_sub(cand.end_sample);
                        if lag <= verify::VERIFY_MAX_STALE_SAMPLES {
                            let pcm16_le = verify_ring.snapshot_normalized_pcm16_ending_ago(
                                verify::VERIFY_CLIP_SAMPLES,
                                lag as usize,
                            );
                            if !pcm16_le.is_empty() {
                                verify_cand_id = verify_cand_id.wrapping_add(1);
                                worker.submit(VerifyJob {
                                    meta: VerifyMeta {
                                        cand_id: verify_cand_id,
                                        epoch,
                                        seq: cand.seq,
                                        discontinuity_id: cand.discontinuity_id,
                                        ring_gen: ring.clear_gen(),
                                        cand_end_sample: cand.end_sample,
                                        score: cand.score,
                                        level_db: v_level_db,
                                        floor_db: v_floor_db,
                                        snr_db: v_level_db - v_floor_db,
                                        spk_quiet,
                                        speech_end,
                                        ambient,
                                        phrase: cand.phrase.clone(),
                                        default_after_samples: default_after_raw,
                                        offset_ms,
                                        local_accepted: local_gate.is_ok(),
                                    },
                                    pcm16_le,
                                });
                            }
                        }
                    }

                    let active_gate = if verify_enforcing {
                        verify_gate
                    } else {
                        local_gate
                    };
                    match active_gate {
                        Err(reason) => {
                            let dup_reject = last_rejected_log_sample.is_some_and(|prev| {
                                cand.end_sample.saturating_sub(prev) < OWW_REJECT_DEDUP_SAMPLES
                            });
                            if !dup_reject {
                                last_rejected_log_sample = Some(cand.end_sample);
                                let level_db = wake_level_db(&win);
                                let floor_db = wake_floor_db(&win);
                                let snr_db = level_db - floor_db;
                                info!(
                                    "oww: '{}' ignored ({reason}: score={:.3} level={level_db:.1} dB floor={floor_db:.1} dB snr={snr_db:.1} dB)",
                                    cand.phrase, cand.score
                                );
                            }
                        }
                        Ok((level_db, floor_db, far_quiet)) => {
                            if verify_enforcing && let Some(worker) = verify_worker.as_ref() {
                                let lag = level_hist.total_samples.saturating_sub(cand.end_sample);
                                if lag > verify::VERIFY_MAX_STALE_SAMPLES {
                                    info!(
                                        "oww: '{}' verify skipped (stale before submit: lag={}ms score={:.3})",
                                        cand.phrase,
                                        lag / SAMPLES_PER_MS as u64,
                                        cand.score
                                    );
                                } else {
                                    let pcm16_le = verify_ring
                                        .snapshot_normalized_pcm16_ending_ago(
                                            verify::VERIFY_CLIP_SAMPLES,
                                            lag as usize,
                                        );
                                    if pcm16_le.is_empty() {
                                        info!(
                                            "oww: '{}' verify skipped (empty audio window, score={:.3})",
                                            cand.phrase, cand.score
                                        );
                                    } else {
                                        verify_cand_id = verify_cand_id.wrapping_add(1);
                                        worker.submit(VerifyJob {
                                            meta: VerifyMeta {
                                                cand_id: verify_cand_id,
                                                epoch,
                                                seq: cand.seq,
                                                discontinuity_id: cand.discontinuity_id,
                                                ring_gen: ring.clear_gen(),
                                                cand_end_sample: cand.end_sample,
                                                score: cand.score,
                                                level_db,
                                                floor_db,
                                                snr_db: level_db - floor_db,
                                                spk_quiet,
                                                speech_end,
                                                ambient,
                                                phrase: cand.phrase,
                                                default_after_samples: default_after_raw,
                                                offset_ms,
                                                local_accepted: local_gate.is_ok(),
                                            },
                                            pcm16_le,
                                        });
                                    }
                                }
                            } else {
                                last_accepted_wake_sample = Some(cand.end_sample);
                                let default_after = default_after_raw.min(ring.stored());
                                let n =
                                    preroll_samples(Some(default_after), offset_ms, ring.stored());
                                let preroll = ring.tail(n);
                                info!(
                                    "oww: '{}' fired score={:.3} preroll={} ms speech_end={} ms level={level_db:.1} dB floor={floor_db:.1} dB far_quiet={far_quiet} ambient_p15={:?} dropped={oww_dropped}",
                                    cand.phrase,
                                    cand.score,
                                    n / SAMPLES_PER_MS,
                                    Opt(speech_end),
                                    ambient.map(|a| a.p15_dbfs),
                                );
                                shared.wake_pending.fetch_add(1, Relaxed);
                                let _ = tx.send(FrontendEvent::Wake {
                                    epoch,
                                    oww_gen: Some(cand.seq),
                                    phrase: cand.phrase,
                                    level_db,
                                    ambient,
                                    preroll,
                                });
                            }
                        }
                    }
                }
            }
        }

        // When OWW custom wake word is active, do not fire stock Yandex spotter ("Алиса") on TV/noise.
        if shared.accepts_voice(epoch) && !shared.oww_on.load(Relaxed) {
            let hits = eng.feed_wake();
            if !hits.is_empty() {
                let level_db = wake_level_db(&level_hist.values);
                let speech_end = level_hist.speech_end_ms();
                let offset_ms = shared.command_offset_ms.load(Relaxed);
                for hit in hits {
                    // ring.push выше в этой же итерации: конец кольца = конец поданного спотеру,
                    // так что ring.tail(after) начинается в точке хита.
                    let stored = ring.stored();
                    if let Some(a) = hit.after.filter(|&a| a > stored) {
                        warn!("{}", msg::wake_anchor_outside_ring(language(), a, stored));
                    }
                    let n = preroll_samples(hit.after, offset_ms, stored);
                    let preroll = ring.tail(n);
                    info!(
                        "wake anchor: unhandled={} preroll={} ms speech_end={} ms",
                        Opt(hit.unhandled),
                        n / SAMPLES_PER_MS,
                        Opt(speech_end)
                    );
                    let now = pulsar_core::now_ms();
                    let a_epoch = shared.ambient_epoch.load(Relaxed);
                    let pre_wake_cutoff = level_hist
                        .total_samples
                        .saturating_sub(AMBIENT_PRE_WAKE_GUARD_SAMPLES);
                    let ambient = ambient_tracker
                        .estimate_before(pre_wake_cutoff, now, a_epoch)
                        .or_else(|| *lock(&shared.ambient));
                    shared.wake_pending.fetch_add(1, Relaxed);
                    let _ = tx.send(FrontendEvent::Wake {
                        epoch,
                        oww_gen: None,
                        phrase: hit.phrase,
                        level_db,
                        ambient,
                        preroll,
                    });
                }
            }
        }
        if shared.commands.load(Relaxed) {
            for word in eng.feed_command() {
                let _ = tx.send(FrontendEvent::Command { epoch, word });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulsar_alsa::HwResult;
    use pulsar_core::model::model_from_compatible;

    #[test]
    fn spotter_restart_reports_loss_and_recovery_without_request_id() {
        let (tx, mut rx) = unbounded_channel();
        let mut previous = None;
        update_spotter_epoch(&mut previous, VoiceEpoch(0), &tx, || {
            panic!("initial epoch already has a fresh spotter")
        });
        update_spotter_epoch(&mut previous, VoiceEpoch(2), &tx, || Some(PathBuf::new()));
        update_spotter_epoch(&mut previous, VoiceEpoch(2), &tx, || {
            panic!("same epoch must not restart the spotter")
        });
        let model = PathBuf::from("alisa");
        update_spotter_epoch(&mut previous, VoiceEpoch(4), &tx, || Some(model.clone()));
        assert!(matches!(
            rx.try_recv().unwrap(),
            FrontendEvent::WakeModel { id: None, dir, ok: false } if dir.as_os_str().is_empty()
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            FrontendEvent::WakeModel { id: None, dir, ok: true } if dir == model
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn unmute_rejects_queued_voice_and_does_not_replay_captured_pcm() {
        let shared = Shared::new(true);
        let mut fifo = Fifo::new(1, 2, 8);
        let prior_wake = shared.voice_epoch();
        fifo.push_captured(&[10, 11], prior_wake);

        shared.set_detection(false);
        let muted = shared.voice_epoch();
        fifo.push_captured(&[20, 21, 22], muted);
        assert!(!shared.accepts_voice(muted));
        shared.set_detection(true);
        assert!(!shared.accepts_voice(prior_wake));
        assert!(!shared.accepts_voice(muted));

        let resumed = shared.voice_epoch();
        fifo.push_captured(&[30], resumed);
        let mut samples = [0; 2];
        assert!(!fifo.take_chunk(&mut samples));
        fifo.push_captured(&[31], resumed);
        assert!(fifo.take_chunk(&mut samples));
        assert!(shared.accepts_voice(fifo.epoch));
        assert_eq!(samples, [30, 31]);
    }

    #[test]
    fn mute_boundary_invalidates_queued_events_and_preroll() {
        let shared = Shared::new(false);
        assert!(!shared.accepts_voice(shared.voice_epoch()));
        shared.set_detection(true);
        let before_mute = shared.voice_epoch();
        let mut ring = PrerollRing::new(3, 2);
        ring.start_epoch(before_mute);
        ring.push(&[0.5, 0.75], 1.0).unwrap();
        let wake = FrontendEvent::Wake {
            epoch: before_mute,
            oww_gen: None,
            phrase: "Алиса".to_owned(),
            level_db: -20.0,
            ambient: None,
            preroll: ring.tail(2),
        };
        shared.wake_pending.fetch_add(1, Relaxed);
        assert!(!shared.discard_stale_voice(&wake));

        shared.set_detection(false);
        shared.set_detection(true);
        for event in [
            wake,
            FrontendEvent::Command {
                epoch: before_mute,
                word: "стоп".to_owned(),
            },
            FrontendEvent::Audio {
                epoch: before_mute,
                pcm: vec![7, 8],
            },
        ] {
            assert!(shared.discard_stale_voice(&event));
        }
        assert_eq!(shared.wake_pending.load(Acquire), 0);

        let resumed = shared.voice_epoch();
        ring.start_epoch(resumed);
        let pcm = ring.push(&[-0.5, -0.75], 1.0).unwrap().to_vec();
        assert_eq!(ring.tail(4), pcm);
        assert!(!shared.discard_stale_voice(&FrontendEvent::Audio {
            epoch: resumed,
            pcm,
        }));
    }

    #[test]
    fn s32_capture_keeps_the_top_16_of_24_bits() {
        // Right-justified 24-bit samples (the Mini, shift 8): the sign survives the shift, and
        // a value outside 24 bits saturates instead of wrapping.
        let src = [
            -1 << 8,
            0x007F_FF00,
            -0x0080_0000,
            0x0000_00FF,
            -1,
            0x0100_0000,
            i32::MIN,
        ];
        let mut dst = [0i16; 7];
        s32_to_s16(&src, 8, &mut dst);
        assert_eq!(dst, [-1, 32767, -32768, 0, -1, 32767, -32768]);
    }

    #[test]
    fn level_is_the_mean_of_the_8_loudest_rounded_to_a_tenth() {
        assert_eq!(wake_level_db(&[0.0; LEVEL_CHUNKS]), -100.0);
        // 8 frames at 0.01 (-20 dB) among quiet ones, anywhere in the ring.
        let mut h = [1e-6f32; LEVEL_CHUNKS];
        for i in [0, 5, 13, 20, 30, 40, 45, 46] {
            h[i] = 0.01;
        }
        assert_eq!(wake_level_db(&h), -20.0);
        // Only the top 8 count: a ninth loud frame changes nothing, a louder one does.
        h[1] = 0.01;
        assert_eq!(wake_level_db(&h), -20.0);
        h[2] = 0.09;
        // (0.09 + 7 * 0.01) / 8 = 0.02 -> -16.99 dB
        assert_eq!(wake_level_db(&h), -17.0);
        // Rounded half away from zero to 0.1 dB: -32.46 -> -32.5, -32.44 -> -32.4.
        let at = |db: f64| [10f64.powf(db / 10.0) as f32; LEVEL_CHUNKS];
        assert_eq!(wake_level_db(&at(-32.46)), -32.5);
        assert_eq!(wake_level_db(&at(-32.44)), -32.4);
        // Clamped to -100..0.
        assert_eq!(wake_level_db(&at(3.0)), 0.0);
        assert_eq!(wake_level_db(&at(-120.0)), -100.0);
    }

    #[test]
    fn level_window_is_independent_of_vqe_chunk_size() {
        let mut full = LevelHistory::new();
        let mut mini3 = LevelHistory::new();
        let mut old = [0.0; LEVEL_CHUNKS];
        for block in 0..LEVEL_CHUNKS + 5 {
            let samples: Vec<f32> = (0..LEVEL_SAMPLES)
                .map(|i| ((block * 17 + i * 3) % 97) as f32 / 128.0)
                .collect();
            let before = mini3.values.map(f32::to_bits);
            mini3.push(&samples[..256], |_, _, _| {});
            assert_eq!(mini3.values.map(f32::to_bits), before);
            mini3.push(&samples[256..], |_, _, _| {});
            full.push(&samples, |_, _, _| {});
            old[block % LEVEL_CHUNKS] = mean_square(&samples);
            assert_eq!(full.values.map(f32::to_bits), old.map(f32::to_bits));
            assert_eq!(mini3.values.map(f32::to_bits), old.map(f32::to_bits));
            assert_eq!(mini3.pos, full.pos);
            assert_eq!(wake_level_db(&mini3.values), wake_level_db(&old));
        }
    }

    #[test]
    fn preroll_ring_keeps_the_last_samples_oldest_first() {
        // 3 chunks of 2 samples; chunk k holds the samples k, k.
        let mut r = PrerollRing::new(3, 2);
        let chunk = |k: i16| [f32::from(k) / 32768.0; 2];
        assert!(r.tail(2).is_empty());
        assert_eq!(r.push(&chunk(1), 1.0), Some(&[1i16, 1][..]));
        // Asked for more than stored: what there is.
        assert_eq!(r.tail(3), [1, 1]);
        for k in 2..=5 {
            r.push(&chunk(k), 1.0);
        }
        // Wrapped twice: chunks 3, 4, 5 remain.
        assert_eq!(r.stored(), 6);
        assert_eq!(r.tail(3), [4, 5, 5]);
        assert_eq!(r.tail(6), [3, 3, 4, 4, 5, 5]);
        assert_eq!(r.tail(99), [3, 3, 4, 4, 5, 5]);
        assert!(r.tail(0).is_empty());
        // A chunk of another length breaks the timeline: nothing older survives it.
        assert_eq!(r.push(&[0.0; 3], 1.0), None);
        assert!(r.tail(3).is_empty());
        r.push(&chunk(6), 1.0);
        assert_eq!(r.tail(3), [6, 6]);
        // Усиление применяется до перевода в s16 и насыщается на его границах.
        assert_eq!(
            r.push(&chunk(100), db_to_gain(34)),
            Some(&[5012i16, 5012][..])
        );
        assert_eq!(
            r.push(&[0.5, -0.5], db_to_gain(34)),
            Some(&[32767i16, -32768][..])
        );
    }

    #[test]
    fn speech_end_is_the_newest_chunk_within_20_db_of_the_peak() {
        let mut h = [0f32; LEVEL_CHUNKS];
        assert_eq!(speech_end_chunks(&h, 10), None);
        // Word in chunks 3..=8, newest = 12: 4 quiet chunks after it.
        for v in &mut h[3..=8] {
            *v = 1.0;
        }
        h[9] = 0.009;
        assert_eq!(speech_end_chunks(&h, 12), Some(4));
        // Exactly 20 dB down still counts as speech.
        h[9] = 0.01;
        assert_eq!(speech_end_chunks(&h, 12), Some(3));
        // The window is a ring: newest = 1 reaches back over the end to the word.
        assert_eq!(speech_end_chunks(&h, 1), Some(LEVEL_CHUNKS - 9 + 1));
        assert_eq!(speech_end_chunks(&h, 9), Some(0));
    }

    #[test]
    fn preroll_from_the_anchor_with_shift() {
        assert_eq!(preroll_samples(Some(800), 0, 16384), 800);
        // Плюс — позже, минус — раньше: 16 мс = 256 сэмплов.
        assert_eq!(preroll_samples(Some(800), 16, 16384), 544);
        assert_eq!(preroll_samples(Some(800), -16, 16384), 1056);
        assert_eq!(preroll_samples(Some(100), 16, 16384), 0);
        // Сдвиг назад упирается в кольцо.
        assert_eq!(preroll_samples(Some(16000), -160, 16384), 16384);
        // Якорь старше кольца: пусто, а не всё кольцо со словом.
        assert_eq!(preroll_samples(Some(20000), 0, 16384), 0);
        // Якорь ровно на начале кольца — ещё внутри.
        assert_eq!(preroll_samples(Some(16384), 0, 16384), 16384);
        assert_eq!(preroll_samples(None, -16, 16384), 0);
    }

    #[test]
    fn deinterleave_supported_layouts() {
        let midi = model_from_compatible(b"yandex,cucumber\0").unwrap();
        let lite2 = model_from_compatible(b"yandex,plum\0").unwrap();
        let mini3 = model_from_compatible(b"yandex,bergamot\0").unwrap();
        let station2 = model_from_compatible(b"yandex,station-midi\0").unwrap();
        // Лайт: склейка multi — микрофоны 0–3, референс 4–5.
        let lite = model_from_compatible(b"yandex,station-micro\0").unwrap();
        for m in [midi, lite2, mini3, station2, lite] {
            let nch = m.capture_channels as usize;
            let frames = 4;
            // Sample = frame * 100 + channel.
            let input: Vec<i16> = (0..frames * nch)
                .map(|s| ((s / nch) * 100 + s % nch) as i16)
                .collect();
            let mut mics = vec![0.0; frames * m.mic_channels.len()];
            let mut spk = vec![0.0; frames * m.spk_channels.len()];
            deinterleave(
                &input,
                nch,
                m.mic_channels,
                m.spk_channels,
                &mut mics,
                &mut spk,
            );
            let v = |frame: usize, ch: u32| (frame * 100 + ch as usize) as f32 / 32768.0;
            for i in 0..frames {
                for (c, &ch) in m.mic_channels.iter().enumerate() {
                    assert_eq!(mics[i * m.mic_channels.len() + c], v(i, ch));
                }
                for (c, &ch) in m.spk_channels.iter().enumerate() {
                    assert_eq!(spk[i * m.spk_channels.len() + c], v(i, ch));
                }
            }
        }
        // Lite 2: mic 0 on ch 0, mic 1 on ch 2, speaker feedback on ch 6.
        let input: Vec<i16> = vec![
            -32768, 1, 16384, 3, 4, 5, 32767, 7, //
            8, 9, 10, 11, 12, 13, 14, 15,
        ];
        let (mut mics, mut spk) = ([0.0; 4], [0.0; 2]);
        deinterleave(
            &input,
            8,
            lite2.mic_channels,
            lite2.spk_channels,
            &mut mics,
            &mut spk,
        );
        assert_eq!(mics, [-1.0, 0.5, 8.0 / 32768.0, 10.0 / 32768.0]);
        assert_eq!(spk, [32767.0 / 32768.0, 14.0 / 32768.0]);
    }

    #[test]
    fn fifo_takes_whole_chunks_in_order() {
        // 2 channels, chunks of 3 frames, at most 10 frames.
        let mut f = Fifo::new(2, 3, 10);
        let mut out = [0i16; 6];
        assert!(!f.take_chunk(&mut out));
        assert_eq!(f.push(&[1, 1, 2, 2]), None);
        assert!(!f.has_chunk());
        assert_eq!(f.push(&[3, 3, 4, 4]), None);
        assert_eq!(f.frames(), 4);
        assert!(f.take_chunk(&mut out));
        assert_eq!(out, [1, 1, 2, 2, 3, 3]);
        assert_eq!(f.frames(), 1);
        // Wrong output size: nothing taken.
        assert_eq!(f.push(&[5, 5, 6, 6]), None);
        assert!(!f.take_chunk(&mut [0; 4]));
        assert!(f.take_chunk(&mut out));
        assert_eq!(out, [4, 4, 5, 5, 6, 6]);
        assert_eq!(f.frames(), 0);
    }

    #[test]
    fn fifo_drops_the_oldest_past_one_second() {
        let mut f = Fifo::new(2, 3, 10);
        let block: Vec<i16> = (0..16).collect();
        assert_eq!(f.push(&block), None);
        // 8 + 4 frames: 2 over the limit, the 2 oldest go.
        let block: Vec<i16> = (16..24).collect();
        assert_eq!(f.push(&block), Some(2));
        assert_eq!(f.frames(), 10);
        let mut out = [0i16; 6];
        assert!(f.take_chunk(&mut out));
        assert_eq!(out, [4, 5, 6, 7, 8, 9]);
        // Exactly at the limit: nothing dropped.
        let mut f = Fifo::new(2, 3, 10);
        assert_eq!(f.push(&[0; 20]), None);
    }

    #[test]
    fn fifo_drops_the_partial_chunk_after_an_error() {
        let mut f = Fifo::new(1, 4, 100);
        f.push(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        f.drop_partial();
        assert_eq!(f.frames(), 8);
        f.drop_partial();
        assert_eq!(f.frames(), 8);
        let mut out = [0i16; 4];
        assert!(f.take_chunk(&mut out));
        assert!(f.take_chunk(&mut out));
        assert_eq!(out, [5, 6, 7, 8]);
        f.push(&[11, 12]);
        f.drop_partial();
        assert_eq!(f.frames(), 0);
    }

    fn trace(rate: u32, failed: Option<(&'static str, i32)>) -> HwTrace {
        let r = HwResult {
            rate,
            period_frames: 1536,
            buffer_frames: 12288,
        };
        HwTrace {
            near: r,
            actual: r,
            failed,
        }
    }

    #[test]
    fn hw_params_checked_in_cxx_order() {
        assert_eq!(hw_outcome(&trace(48000, None), 48000), Ok((1536, 12288)));
        // The rate is checked right after set_rate_near, before period / buffer / apply.
        assert_eq!(
            hw_outcome(&trace(44100, None), 48000),
            Err(HwFail::Rate(44100))
        );
        assert_eq!(
            hw_outcome(&trace(44100, Some(("apply", -5))), 48000),
            Err(HwFail::Rate(44100))
        );
        assert_eq!(
            hw_outcome(&trace(44100, Some(("channels", -22))), 48000),
            Err(HwFail::Step("set_channels", -22))
        );
        assert_eq!(
            hw_outcome(&trace(48000, Some(("rate", -22))), 48000),
            Err(HwFail::Step("set_rate_near", -22))
        );
        assert_eq!(
            hw_outcome(&trace(48000, Some(("buffer", -22))), 48000),
            Err(HwFail::Step("set_buffer_size_near", -22))
        );
        assert_eq!(
            hw_outcome(&trace(48000, Some(("apply", -16))), 48000),
            Err(HwFail::Step("snd_pcm_hw_params", -16))
        );
        // Reading the sizes back was not a C++ step: the near values count.
        assert_eq!(
            hw_outcome(&trace(48000, Some(("get period", -5))), 48000),
            Ok((1536, 12288))
        );
    }

    #[test]
    fn without_the_yandex_library_the_handle_is_degraded() {
        // No /system/vendor/quasar/libs on the build host: dlopen fails.
        let midi = model_from_compatible(b"yandex,cucumber\0").unwrap();
        let (h, mut rx) = spawn(midi, vec![PathBuf::from("/nonexistent")], None, true);
        assert!(h.initial_wake_model().as_os_str().is_empty());
        h.set_streaming(true);
        h.set_model(PathBuf::from("/nonexistent/2"));
        let h2 = h.clone();
        drop(h);
        h2.set_music_analysis(true);
        assert_eq!(h2.stats(), FrontendStats::default());
        // No event, and the channel stays open while a handle lives.
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        drop(h2);
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn oww_adaptive_gate_blocks_silence_and_allows_quiet_speech() {
        let p = |db: f32| 10f32.powf(db / 10.0);

        // Flat room silence at -78 dB -> rejected (SNR ~0 dB).
        let silence = [p(-78.0); LEVEL_CHUNKS];
        assert!(!oww_level_accepted(
            wake_level_db(&silence),
            wake_floor_db(&silence)
        ));

        // Flat steady hum at -70 dB -> rejected (SNR ~0 dB, below OWW_CLEAR_SPEECH_DB).
        let hum = [p(-70.0); LEVEL_CHUNKS];
        assert!(!oww_level_accepted(
            wake_level_db(&hum),
            wake_floor_db(&hum)
        ));

        // Quiet room creak/phantom at -81.3 dB over -91.6 dB floor -> rejected (below -77 dB).
        let mut silence_creak = [p(-91.6); LEVEL_CHUNKS];
        for v in &mut silence_creak[..12] {
            *v = p(-81.3);
        }
        assert!(!oww_level_accepted(
            wake_level_db(&silence_creak),
            wake_floor_db(&silence_creak)
        ));

        // Music leaking through AEC at -62.4 dB over -64.6 dB floor (SNR 2.2 dB) -> rejected.
        let mut music_leak = [p(-64.6); LEVEL_CHUNKS];
        for v in &mut music_leak[..12] {
            *v = p(-62.4);
        }
        assert!(!oww_level_accepted(
            wake_level_db(&music_leak),
            wake_floor_db(&music_leak)
        ));

        // Quiet speech at -74 dB over -82 dB room floor -> accepted (SNR 8 dB).
        let mut quiet_speech = [p(-82.0); LEVEL_CHUNKS];
        for v in &mut quiet_speech[..16] {
            *v = p(-74.0);
        }
        assert!(oww_level_accepted(
            wake_level_db(&quiet_speech),
            wake_floor_db(&quiet_speech)
        ));

        // Mom's quietest real phrase at -72.3 dB over -94.2 dB room floor -> accepted.
        let mut soft_speech = [p(-94.2); LEVEL_CHUNKS];
        for v in &mut soft_speech[..12] {
            *v = p(-72.3);
        }
        assert!(oww_level_accepted(
            wake_level_db(&soft_speech),
            wake_floor_db(&soft_speech)
        ));

        // Loud barge-in speech (-53 dB) over loud music (-55 dB) -> accepted.
        let mut barge_in = [p(-55.0); LEVEL_CHUNKS];
        for v in &mut barge_in[..12] {
            *v = p(-53.0);
        }
        assert!(oww_level_accepted(
            wake_level_db(&barge_in),
            wake_floor_db(&barge_in)
        ));
        assert!(oww_window_accepted(&barge_in, 0.95, false).is_ok());

        // Single 32 ms room click (-58 dB in 1 block over -91.5 dB silence) -> rejected as impulse!
        let mut click = [p(-91.5); LEVEL_CHUNKS];
        click[20] = p(-58.0);
        assert_eq!(oww_window_accepted(&click, 0.99, true), Err("impulse"));

        // Very short 2-block room noise burst (-67 dB over -91.5 dB) -> rejected as short_burst!
        let mut burst = [p(-91.5); LEVEL_CHUNKS];
        burst[10] = p(-67.0);
        burst[11] = p(-67.0);
        assert_eq!(oww_window_accepted(&burst, 0.99, true), Err("short_burst"));

        // Real quiet speech (12 blocks at -72.3 dB over -94.2 dB) -> accepted on standard lane!
        assert_eq!(
            oww_window_accepted(&soft_speech, 0.95, true).map(|(_, _, fq)| fq),
            Ok(false)
        );

        // Adjacent-room voice (-81.0 dB over -94.5 dB floor, SNR 13.5 dB, 10 active blocks):
        // accepted on far_quiet lane when score >= 0.98 and no local playback, rejected otherwise.
        let mut far_room = [p(-94.5); LEVEL_CHUNKS];
        for v in &mut far_room[..10] {
            *v = p(-81.0);
        }
        assert_eq!(
            oww_window_accepted(&far_room, 0.996, true).map(|(_, _, fq)| fq),
            Ok(true)
        );
        assert_eq!(oww_window_accepted(&far_room, 0.95, true), Err("quiet"));
        assert_eq!(oww_window_accepted(&far_room, 0.996, false), Err("quiet"));
        // Even with score=1.0, a 3-block far-room burst (-74.0 dB -> top-mean ~-80.0 dB,
        // SNR ~14.5 dB) is rejected as short_burst (<4 active blocks).
        let mut far_click = [p(-94.5); LEVEL_CHUNKS];
        far_click[10] = p(-74.0);
        far_click[11] = p(-74.0);
        far_click[12] = p(-74.0);
        assert_eq!(
            oww_window_accepted(&far_click, 1.0, true),
            Err("short_burst")
        );

        // AmbientNoiseTracker computes p15 excluding post-cutoff samples and attenuates 60 Hz hum
        // in the parallel 250–3400 Hz speech-band metric.
        let mut tr = AmbientNoiseTracker::new();
        for i in 1..=60u64 {
            tr.push_block(i * 512, p(-68.0), p(-70.0));
        }
        // User wake speech right after sample 60*512 must not affect pre-wake ambient estimate.
        for i in 61..=90u64 {
            tr.push_block(i * 512, p(-40.0), p(-42.0));
        }
        let est = tr
            .estimate_before(60 * 512, 5_000, 1)
            .expect("fresh estimate");
        assert!((est.p15_dbfs - (-68.0)).abs() < 0.2);
        assert!((est.speech_band_p15_dbfs - (-70.0)).abs() < 0.2);
        assert_eq!(est.valid_frames, 60);

        // Speech-band filter preserves 1 kHz tone (~0 dB) and suppresses 60 Hz hum (>15 dB).
        let mut tr_f = AmbientNoiseTracker::new();
        let make_sine = |freq: f32| -> Vec<f32> {
            (0..2048)
                .map(|n| (2.0 * std::f32::consts::PI * freq * n as f32 / 16_000.0).sin() * 0.1)
                .collect()
        };
        let tone_1k = make_sine(1_000.0);
        let e_1k_in = mean_square(&tone_1k[1024..]);
        let _ = tr_f.speech_band_energy(&tone_1k[..1024]);
        let e_1k_out = tr_f.speech_band_energy(&tone_1k[1024..]);
        assert!(
            e_1k_out > e_1k_in * 0.75,
            "1 kHz attenuated too much: {e_1k_out} vs {e_1k_in}"
        );

        tr_f.clear();
        let hum_60 = make_sine(60.0);
        let e_60_in = mean_square(&hum_60[1024..]);
        let _ = tr_f.speech_band_energy(&hum_60[..1024]);
        let e_60_out = tr_f.speech_band_energy(&hum_60[1024..]);
        assert!(
            e_60_out < e_60_in * 0.03,
            "60 Hz hum not suppressed: {e_60_out} vs {e_60_in}"
        );

        // Stale pre-TTS blocks older than 6.5 s (104_000 samples) must be excluded.
        let mut tr_age = AmbientNoiseTracker::new();
        for i in 1..=60u64 {
            tr_age.push_block(i * 512, p(-95.0), p(-95.0));
        }
        // Jump forward 20 s (320_000 samples) after TTS and add 35 fresh TV blocks (-65 dB).
        for i in 1..=35u64 {
            tr_age.push_block(320_000 + i * 512, p(-65.0), p(-66.0));
        }
        let est_fresh = tr_age
            .estimate_before(320_000 + 35 * 512, 25_000, 1)
            .expect("fresh post-TTS estimate");
        assert!(
            (est_fresh.p15_dbfs - (-65.0)).abs() < 0.2,
            "got {}",
            est_fresh.p15_dbfs
        );
        assert_eq!(est_fresh.valid_frames, 35);

        // Barge-in hardening rejects the 18:30:42 self-interrupt (0.815, 5.5 dB, 700 ms at >=8.5/10)
        // and accepts clear intentional interrupts.
        assert!(barge_in_accepted(0, 0, 0.70, 4.5).is_ok());
        assert_eq!(
            barge_in_accepted(2, 11_200, 0.815, 5.5),
            Err("barge_in_holdoff_loud")
        );
        assert_eq!(
            barge_in_accepted(2, 16_000, 0.815, 9.0),
            Err("barge_in_score_loud")
        );
        assert_eq!(
            barge_in_accepted(2, 16_000, 0.95, 5.5),
            Err("barge_in_snr_loud")
        );
        assert!(barge_in_accepted(2, 16_000, 0.95, 10.0).is_ok());
        assert_eq!(
            barge_in_accepted(1, 3_000, 0.95, 10.0),
            Err("barge_in_holdoff")
        );
        assert!(barge_in_accepted(1, 6_400, 0.88, 7.0).is_ok());

        // Verify-mode acoustic pre-filter:
        // 1) Exact Dec 24 13:48:57 missed quiet voice (-83.3 dB over -95.8 dB floor, SNR 12.5 dB):
        //    forwarded to domovoy-verify when spk_quiet=true.
        let mut dec24_quiet = [p(-95.8); LEVEL_CHUNKS];
        for v in &mut dec24_quiet[..10] {
            *v = p(-83.3);
        }
        assert_eq!(
            oww_window_accepted_for_verify(&dec24_quiet, true).map(|(_, _, fq)| fq),
            Ok(true)
        );
        // 2) Speech during active playback (-63 dB over -66.5 dB floor, SNR 3.5 dB): forwarded!
        let mut music_voice = [p(-66.5); LEVEL_CHUNKS];
        for v in &mut music_voice[..12] {
            *v = p(-63.0);
        }
        assert!(oww_window_accepted_for_verify(&music_voice, false).is_ok());
        // 3) Steady AEC music leak (-62.4 dB over -64.6 dB floor, SNR 2.2 dB): still blocked locally!
        assert_eq!(
            oww_window_accepted_for_verify(&music_leak, false),
            Err("low_snr")
        );
        // 4) Single-block room click: still blocked locally without HTTP round-trip!
        assert_eq!(oww_window_accepted_for_verify(&click, true), Err("impulse"));
        // 5) Verified preroll anchor math with simulated OWW lag + HTTP lag, both offset signs,
        //    and short continuous ring clamping (never drops to 0).
        let default_after = 320 * SAMPLES_PER_MS; // 5120
        let oww_lag = 80 * SAMPLES_PER_MS as u64; // 1280
        let http_lag = 140 * SAMPLES_PER_MS as u64; // 2240
        let total_age = oww_lag + http_lag; // 3520 (220 ms)
        assert_eq!(
            verified_preroll_samples(default_after, total_age, 0, PREROLL_SAMPLES),
            540 * SAMPLES_PER_MS
        );
        assert_eq!(
            verified_preroll_samples(default_after, total_age, 50, PREROLL_SAMPLES),
            490 * SAMPLES_PER_MS
        );
        assert_eq!(
            verified_preroll_samples(default_after, total_age, -50, PREROLL_SAMPLES),
            590 * SAMPLES_PER_MS
        );
        // Short continuous ring (300 ms = 4800 samples): clamps to available 4800 instead of 0.
        assert_eq!(
            verified_preroll_samples(default_after, total_age, 0, 300 * SAMPLES_PER_MS),
            300 * SAMPLES_PER_MS
        );

        // 6) PCM marker alignment test: verify the exact command-start sample is preserved across
        //    OWW lag + HTTP verification RTT.
        let mut pr = PrerollRing::new(48, 512);
        let cmd_start_sample = 20 * 512usize; // 640 ms mark
        let mut total_pushed = 0usize;
        for blk in 0..30usize {
            let mut chunk = [0.0f32; 512];
            for (j, s) in chunk.iter_mut().enumerate() {
                let idx = blk * 512 + j;
                *s = if idx >= cmd_start_sample { 0.5 } else { 0.1 };
            }
            pr.push(&chunk, 1.0);
            total_pushed += 512;
        }
        // Candidate ended at cmd_start_sample (20*512); now at 30*512 -> total_age = 10*512 (320 ms).
        let n_zero =
            verified_preroll_samples(0, (total_pushed - cmd_start_sample) as u64, 0, pr.stored());
        let tail = pr.tail(n_zero);
        assert_eq!(tail.len(), 10 * 512);
        assert!(
            tail.iter().all(|&s| s > 10_000),
            "first command syllable lost!"
        );

        // 7) Engine switch (`oww_gen` bump or `oww_on` off) discards queued OWW Wake and calls
        //    `wake_handled()` properly.
        let sh = Shared::new(false);
        sh.set_detection(true);
        sh.oww_on.store(true, Relaxed);
        sh.oww_gen.store(5, Relaxed);
        let ep = sh.voice_epoch();
        let oww_wake = FrontendEvent::Wake {
            epoch: ep,
            oww_gen: Some(5),
            phrase: "domovoy".to_owned(),
            level_db: -70.0,
            ambient: None,
            preroll: Vec::new(),
        };
        sh.wake_pending.fetch_add(1, Relaxed);
        assert!(!sh.discard_stale_voice(&oww_wake));
        sh.oww_gen.fetch_add(1, Relaxed);
        assert!(sh.discard_stale_voice(&oww_wake));
        assert_eq!(sh.wake_pending.load(Acquire), 0);

        // 8) TTS starting during HTTP verify (`speaking_started_sample > cand_end_sample` -> 0)
        //    is caught by `barge_in_accepted` holdoff.
        assert_eq!(barge_in_accepted(1, 0, 0.99, 15.0), Err("barge_in_holdoff"));
        assert_eq!(
            barge_in_accepted(2, 0, 0.99, 15.0),
            Err("barge_in_holdoff_loud")
        );
    }
}
