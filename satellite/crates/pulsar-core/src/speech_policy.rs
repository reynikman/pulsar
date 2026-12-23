//! Unified policy for assistant speech response gain.
//!
//! Single owner of speech loudness decisions inside Pulsar: combines user trim, explicit night
//! mode, temporary quiet-reply (whisper), and conservative ambient-noise adaptation (`SmartVolume`)
//! without mutating persistent settings or hardware ALSA Master.

use crate::model::Model;
use crate::volume::to_raw;

/// Maximum positive boost SmartVolume may apply in v0.5.0 (conservative, zero-clipping budget).
pub const SMART_VOLUME_MAX_BOOST_DB: f32 = 3.0;
/// Below this `p15_dbfs` ambient floor the room is considered quiet (0 dB boost).
pub const SMART_VOLUME_QUIET_FLOOR_DBFS: f32 = -82.0;
/// Ambient floor at which SmartVolume reaches `SMART_VOLUME_MAX_BOOST_DB`.
pub const SMART_VOLUME_LOUD_FLOOR_DBFS: f32 = -56.0;
/// Minimum valid 32 ms frames required in the ambient window before SmartVolume trusts it.
pub const AMBIENT_MIN_VALID_FRAMES: u16 = 30;
/// Maximum age (ms) of an ambient estimate before it is treated as stale.
pub const AMBIENT_MAX_AGE_MS: i64 = 30_000;

/// Night mode ceiling in dB (never louder than this relative to calibrated TTS).
pub const NIGHT_CEILING_DB: f32 = -6.0;
/// Temporary quiet-reply (whisper) ceiling in dB.
pub const QUIET_REPLY_CEILING_DB: f32 = -12.0;

/// Real ALSA softvol dB range on Station Mini 2 (`amixer contents`: -51.0..0.0 dB).
pub const MINI2_MASTER_DB_RANGE: f32 = 51.0;

/// Snapshot of room ambient noise measured before wake word (excluding station playback).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AmbientEstimate {
    /// 15th percentile of 32 ms VQE_OMNI frames (dBFS): tracks steady background (TV, kitchen).
    pub p15_dbfs: f32,
    /// 50th percentile (median, diagnostic).
    pub p50_dbfs: f32,
    /// 80th percentile (diagnostic).
    pub p80_dbfs: f32,
    /// Monotonic capture timestamp (ms).
    pub captured_at_ms: i64,
    /// Number of valid (unfrozen) frames contributing to this estimate.
    pub valid_frames: u16,
    /// Monotonic epoch incremented on mic mute / VQE restart.
    pub epoch: u32,
}

impl AmbientEstimate {
    pub fn is_fresh(&self, now_ms: i64, current_epoch: u32) -> bool {
        self.epoch == current_epoch
            && self.valid_frames >= AMBIENT_MIN_VALID_FRAMES
            && self.p15_dbfs.is_finite()
            && now_ms >= self.captured_at_ms
            && (now_ms - self.captured_at_ms) <= AMBIENT_MAX_AGE_MS
    }
}

/// Inputs to the speech loudness policy for a single TTS utterance.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SpeechPolicyInput {
    /// Persistent user trim (`assist_gain_db`, -12..+12 dB).
    pub user_trim_db: i32,
    /// Explicit night mode switch (no SmartVolume boost, ceiling `NIGHT_CEILING_DB`).
    pub night_mode: bool,
    /// Temporary one-shot quiet reply (whisper); never persisted, never stacks with night mode.
    pub quiet_reply: bool,
    /// Whether SmartVolume adaptive boost is enabled.
    pub smart_volume: bool,
    /// Current speaker mute flag.
    pub muted: bool,
    /// Current logical volume (0..1).
    pub volume: f32,
    /// Ambient noise estimate captured prior to wake word.
    pub ambient: Option<AmbientEstimate>,
    /// Current monotonic timestamp (ms) for freshness check.
    pub now_ms: i64,
    /// Current audio frontend epoch for invalidation check.
    pub ambient_epoch: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpeechReason {
    Silent,
    QuietReply,
    NightMode,
    SmartVolume,
    BaseTrim,
}

/// Resolved per-utterance gain decision.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SpeechDecision {
    /// Effective digital gain in dB for `play_speech` (`None` = silent / muted).
    pub gain_db: Option<f32>,
    /// Unclamped SmartVolume boost requested by the ambient floor (for diagnostics).
    pub requested_boost_db: f32,
    /// Actual SmartVolume boost applied after mode & headroom constraints.
    pub applied_boost_db: f32,
    pub reason: SpeechReason,
}

/// Linear gain factor `10^(db/20)` for a resolved decision (`0.0` when silent).
pub fn decision_linear_gain(d: SpeechDecision) -> f32 {
    match d.gain_db {
        Some(db) if db.is_finite() => 10f32.powf(db / 20.0),
        _ => 0.0,
    }
}

/// Compute the Master ALSA attenuation (<= 0 dB) for a model at hardware volume `hw_vol`.
pub fn master_db(model: &Model, hw_vol: f32) -> f32 {
    if model.software_volume {
        return 0.0;
    }
    let raw = to_raw(model, hw_vol);
    let range = if model.codename == "station-mini2" {
        MINI2_MASTER_DB_RANGE
    } else {
        60.0
    };
    -range + range * (raw as f32) / 255.0
}

/// Decide the speech gain for one TTS utterance.
///
/// Guarantees:
/// - `muted || volume <= 0.0` => always silent.
/// - `quiet_reply` => `min(user_trim, -12 dB)`, SmartVolume boost = 0, never stacks with night.
/// - `night_mode` => `min(user_trim, -6 dB)`, SmartVolume boost = 0.
/// - Otherwise `user_trim + applied_boost`, clamped to `[-12, +12]` and capped so
///   `master_db(hw_vol) + target_db <= -1.0 dB` (no runaway boost at 95-100% volume).
pub fn decide_speech_gain(model: &Model, input: &SpeechPolicyInput) -> SpeechDecision {
    if input.muted || input.volume <= 0.0 {
        return SpeechDecision {
            gain_db: None,
            requested_boost_db: 0.0,
            applied_boost_db: 0.0,
            reason: SpeechReason::Silent,
        };
    }

    let user_trim = (input.user_trim_db as f32).clamp(-12.0, 12.0);

    // Compute diagnostic requested boost even if suppressed by night/quiet/disabled.
    let requested_boost_db = match input.ambient {
        Some(est) if est.is_fresh(input.now_ms, input.ambient_epoch) => {
            let span = SMART_VOLUME_LOUD_FLOOR_DBFS - SMART_VOLUME_QUIET_FLOOR_DBFS;
            let t = ((est.p15_dbfs - SMART_VOLUME_QUIET_FLOOR_DBFS) / span).clamp(0.0, 1.0);
            (t * SMART_VOLUME_MAX_BOOST_DB * 10.0).round() / 10.0
        }
        _ => 0.0,
    };

    if input.quiet_reply {
        return SpeechDecision {
            gain_db: Some(user_trim.min(QUIET_REPLY_CEILING_DB)),
            requested_boost_db,
            applied_boost_db: 0.0,
            reason: SpeechReason::QuietReply,
        };
    }

    if input.night_mode {
        return SpeechDecision {
            gain_db: Some(user_trim.min(NIGHT_CEILING_DB)),
            requested_boost_db,
            applied_boost_db: 0.0,
            reason: SpeechReason::NightMode,
        };
    }

    let (hw_vol, _) = crate::volume::mini2_volume_split(model, input.volume);
    let m_db = master_db(model, hw_vol);
    // Physical output ceiling: keep total master + positive speech boost <= -1.0 dB.
    let headroom_for_boost = (-1.0 - (m_db + user_trim)).max(0.0);

    let applied_boost_db = if input.smart_volume && requested_boost_db > 0.0 {
        requested_boost_db
            .min(SMART_VOLUME_MAX_BOOST_DB)
            .min(headroom_for_boost)
            .min((12.0 - user_trim).max(0.0))
    } else {
        0.0
    };
    let applied_boost_db = (applied_boost_db * 10.0).round() / 10.0;

    let final_db = (user_trim + applied_boost_db).clamp(-12.0, 12.0);
    let reason = if applied_boost_db > 0.0 {
        SpeechReason::SmartVolume
    } else {
        SpeechReason::BaseTrim
    };

    SpeechDecision {
        gain_db: Some(final_db),
        requested_boost_db,
        applied_boost_db,
        reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::model_from_compatible;

    fn mini2() -> &'static Model {
        model_from_compatible(b"yandex,station-mini2\0").unwrap()
    }

    fn loud_tv_ambient(now_ms: i64) -> AmbientEstimate {
        AmbientEstimate {
            p15_dbfs: -66.0,
            p50_dbfs: -62.0,
            p80_dbfs: -58.0,
            captured_at_ms: now_ms - 500,
            valid_frames: 120,
            epoch: 1,
        }
    }

    #[test]
    fn muted_or_zero_volume_is_always_silent() {
        let m = mini2();
        let mut inp = SpeechPolicyInput {
            user_trim_db: 6,
            night_mode: false,
            quiet_reply: false,
            smart_volume: true,
            muted: true,
            volume: 0.5,
            ambient: Some(loud_tv_ambient(10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp);
        assert_eq!(d.gain_db, None);
        assert_eq!(d.reason, SpeechReason::Silent);

        inp.muted = false;
        inp.volume = 0.0;
        let d2 = decide_speech_gain(m, &inp);
        assert_eq!(d2.gain_db, None);
        assert_eq!(d2.reason, SpeechReason::Silent);
    }

    #[test]
    fn night_mode_blocks_smart_volume_and_caps_at_minus_6() {
        let m = mini2();
        let inp = SpeechPolicyInput {
            user_trim_db: 2,
            night_mode: true,
            quiet_reply: false,
            smart_volume: true,
            muted: false,
            volume: 0.5,
            ambient: Some(loud_tv_ambient(10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp);
        assert_eq!(d.gain_db, Some(-6.0));
        assert_eq!(d.applied_boost_db, 0.0);
        assert!(d.requested_boost_db > 0.0);
        assert_eq!(d.reason, SpeechReason::NightMode);
    }

    #[test]
    fn quiet_reply_does_not_stack_with_night_mode() {
        let m = mini2();
        let inp = SpeechPolicyInput {
            user_trim_db: 0,
            night_mode: true,
            quiet_reply: true,
            smart_volume: true,
            muted: false,
            volume: 0.5,
            ambient: Some(loud_tv_ambient(10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp);
        assert_eq!(d.gain_db, Some(-12.0));
        assert_eq!(d.applied_boost_db, 0.0);
        assert_eq!(d.reason, SpeechReason::QuietReply);
    }

    #[test]
    fn smart_volume_boosts_on_tv_noise_and_stays_zero_in_silence() {
        let m = mini2();
        let quiet_est = AmbientEstimate {
            p15_dbfs: -92.0,
            p50_dbfs: -90.0,
            p80_dbfs: -88.0,
            captured_at_ms: 9_500,
            valid_frames: 150,
            epoch: 1,
        };
        let inp_quiet = SpeechPolicyInput {
            user_trim_db: 0,
            night_mode: false,
            quiet_reply: false,
            smart_volume: true,
            muted: false,
            volume: 0.1,
            ambient: Some(quiet_est),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let dq = decide_speech_gain(m, &inp_quiet);
        assert_eq!(dq.gain_db, Some(0.0));
        assert_eq!(dq.applied_boost_db, 0.0);
        assert_eq!(dq.reason, SpeechReason::BaseTrim);

        let inp_tv = SpeechPolicyInput {
            ambient: Some(loud_tv_ambient(10_000)),
            ..inp_quiet
        };
        let dtv = decide_speech_gain(m, &inp_tv);
        // (-66 + 82) / 26 * 3.0 = 1.846 -> 1.8 dB
        assert_eq!(dtv.gain_db, Some(1.8));
        assert_eq!(dtv.applied_boost_db, 1.8);
        assert_eq!(dtv.reason, SpeechReason::SmartVolume);
    }

    #[test]
    fn stale_or_wrong_epoch_ambient_gives_zero_boost() {
        let m = mini2();
        let stale = AmbientEstimate {
            captured_at_ms: 1_000,
            ..loud_tv_ambient(50_000)
        };
        let inp = SpeechPolicyInput {
            user_trim_db: 0,
            night_mode: false,
            quiet_reply: false,
            smart_volume: true,
            muted: false,
            volume: 0.3,
            ambient: Some(stale),
            now_ms: 50_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp);
        assert_eq!(d.applied_boost_db, 0.0);
        assert_eq!(d.gain_db, Some(0.0));

        let wrong_epoch = SpeechPolicyInput {
            ambient: Some(loud_tv_ambient(50_000)),
            ambient_epoch: 2,
            ..inp
        };
        assert_eq!(decide_speech_gain(m, &wrong_epoch).applied_boost_db, 0.0);
    }

    #[test]
    fn full_volume_caps_smart_boost_at_physical_headroom() {
        let m = mini2();
        let inp = SpeechPolicyInput {
            user_trim_db: 0,
            night_mode: false,
            quiet_reply: false,
            smart_volume: true,
            muted: false,
            volume: 1.0, // master_db = 0.0 dB => headroom = 0
            ambient: Some(loud_tv_ambient(10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp);
        assert_eq!(d.applied_boost_db, 0.0);
        assert_eq!(d.gain_db, Some(0.0));
    }
}
