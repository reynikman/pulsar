//! Unified policy for assistant speech response gain.
//!
//! Single owner of speech loudness decisions inside Pulsar: combines user trim, explicit night
//! mode, temporary quiet-reply (whisper), and multi-level continuous ambient-noise adaptation
//! (`SmartVolume`) without mutating persistent settings or hardware ALSA Master.

use crate::model::Model;
use crate::volume::{MINI2_EARCON_FLOOR, to_raw};

/// Real ALSA softvol dB range on Station Mini 2 (`amixer contents`: -51.0..0.0 dB).
pub const MINI2_MASTER_DB_RANGE: f32 = 51.0;

/// Multi-level continuous target speech floor curve for Station Mini 2:
/// `(ambient_p30_dbfs, target_speech_db_below_full_scale)`.
///
/// Calibrated to live Mini 2 room measurements (`-98..-93 dBFS` silence, `-70.6..-70.1 dBFS` TV
/// at vol 15–20, `-64.7 dBFS` loud rock on TV). Linearly interpolated in dB between breakpoints
/// so speech smoothly tracks levels 6.5 -> 7.2 -> 8.1 -> 8.9 -> 9.5 -> 9.6 / 10 without jitter.
pub const SMART_VOLUME_CURVE: &[(f32, f32)] = &[
    (-84.0, -17.8), // Quiet room (measured -98..-93 dBFS) -> ~6.5 / 10 (+0.0 dB)
    (-78.0, -14.2), // Soft background / distant talk       -> ~7.2 / 10 (+3.6 dB)
    (-70.0, -9.5),  // Medium TV vol 15-20 (-70 dBFS)       -> ~8.1 / 10 (+8.3 dB)
    (-64.0, -5.5),  // Loud TV / music (-64.7 dBFS)         -> ~8.9 / 10 (+12.3 dB)
    (-56.0, -2.5),  // Very loud room                       -> ~9.5 / 10 (+15.3 dB)
    (-50.0, -2.0),  // Extreme noise ceiling                -> ~9.6 / 10 (+15.8 dB)
];

/// Absolute ceiling for SmartVolume automatic speech target (even with positive user trim),
/// preserving full headroom ahead of `dmix` alongside ducked music (`0.794 * 0.736 + 0.15 = 0.734 < 1.0`).
pub const SMART_VOLUME_CEILING_DB: f32 = -2.0;

/// Minimum valid 32 ms frames required in the ambient window before SmartVolume trusts it.
pub const AMBIENT_MIN_VALID_FRAMES: u16 = 30;
/// Maximum age (ms) of an ambient estimate before it is treated as stale.
pub const AMBIENT_MAX_AGE_MS: i64 = 30_000;

/// Night mode relative attenuation (dB) and absolute ceiling (dB) so night replies stay genuinely
/// quiet (~4.9/10, -26 dB) even after raising daytime floor to 6.5/10 or leaving volume high.
pub const NIGHT_ATTENUATION_DB: f32 = 8.0;
pub const NIGHT_ABS_CEILING_DB: f32 = -26.0;

/// Temporary quiet-reply (whisper) relative attenuation (dB) and absolute ceiling (dB).
pub const QUIET_REPLY_ATTENUATION_DB: f32 = 12.0;
pub const QUIET_REPLY_ABS_CEILING_DB: f32 = -30.0;

/// Snapshot of room ambient noise measured before wake word (excluding station playback).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AmbientEstimate {
    /// 15th percentile of fullband 32 ms VQE_OMNI frames (dBFS): tracks steady background (TV).
    pub p15_dbfs: f32,
    /// 50th percentile (median, diagnostic).
    pub p50_dbfs: f32,
    /// 80th percentile (diagnostic).
    pub p80_dbfs: f32,
    /// Parallel 15th percentile in the 250–3400 Hz speech-masking band (dBFS, diagnostic).
    pub speech_band_p15_dbfs: f32,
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
    /// Explicit night mode switch (no SmartVolume boost, capped by night ceiling).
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
    /// Relative digital gain in dB passed to `play_speech_with_gain_db` (applied on top of
    /// `earcon_gain` in a single multiply before the limiter). `None` = silent / muted.
    pub gain_db: Option<f32>,
    /// Absolute target speech level relative to full scale (dB, `-51..0`, informational).
    pub effective_db: f32,
    /// Human-readable equivalent speaker level on a 0..10 scale (informational).
    pub effective_level_10: f32,
    /// Unclamped SmartVolume boost requested over the base speech floor (for diagnostics).
    pub requested_boost_db: f32,
    /// Actual SmartVolume boost applied after mode & ceiling constraints.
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

/// Compute the Master ALSA attenuation (`<= 0 dB`) for a model at logical volume `vol`.
pub fn master_db(model: &Model, vol: f32) -> f32 {
    let raw = to_raw(model, vol);
    let range = if model.codename == "station-mini2" {
        MINI2_MASTER_DB_RANGE
    } else {
        60.0
    };
    -range + range * (raw as f32) / 255.0
}

/// Piecewise-linear interpolation of `SMART_VOLUME_CURVE` in dB with endpoint saturation.
pub fn smart_volume_target_db(ambient_p15_dbfs: f32) -> f32 {
    let curve = SMART_VOLUME_CURVE;
    if !ambient_p15_dbfs.is_finite() || ambient_p15_dbfs <= curve[0].0 {
        return curve[0].1;
    }
    let last = curve[curve.len() - 1];
    if ambient_p15_dbfs >= last.0 {
        return last.1;
    }
    for w in curve.windows(2) {
        let (x0, y0) = w[0];
        let (x1, y1) = w[1];
        if ambient_p15_dbfs <= x1 {
            let t = (ambient_p15_dbfs - x0) / (x1 - x0);
            return y0 + t * (y1 - y0);
        }
    }
    last.1
}

/// Convert an absolute Mini 2 dB level (`-51..0`) to approximate equivalent `0..10` volume level.
fn db_to_level_10(model: &Model, db: f32) -> f32 {
    let range = if model.codename == "station-mini2" {
        MINI2_MASTER_DB_RANGE
    } else {
        60.0
    };
    let frac = ((db + range) / range).clamp(0.0, 1.0);
    (frac * 100.0).round() / 10.0
}

fn round1(v: f32) -> f32 {
    (v * 10.0).round() / 10.0
}

/// Decide the speech gain for one TTS utterance.
///
/// Guarantees:
/// - `muted || volume <= 0.0` => always silent.
/// - On Mini 2 (`Master = 1.0`), `earcon_gain` holds `base_db = master_db(max(v, 0.55))`.
///   `gain_db` is the exact relative offset `effective_db - base_db` so `pcm_out` computes
///   `10^(base_db/20) * 10^((effective_db - base_db)/20) = 10^(effective_db/20) <= 1.0` in a
///   single float multiplication before the limiter — zero compression, zero clipping.
/// - `quiet_reply` => `min(manual_db, min(base_db - 12 dB, -29 dB))`, SmartVolume OFF, never
///   stacks with night mode.
/// - `night_mode` => `min(manual_db, min(base_db - 6 dB, -23 dB))`, SmartVolume OFF.
/// - Otherwise `effective_db = max(manual_db, min(SMART_VOLUME_CEILING_DB, target_db + user_trim))`
///   clamped to `[-51, 0]`, so an already loud manual volume is never unnecessarily boosted.
pub fn decide_speech_gain(model: &Model, input: &SpeechPolicyInput) -> SpeechDecision {
    if input.muted || input.volume <= 0.0 {
        return SpeechDecision {
            gain_db: None,
            effective_db: -MINI2_MASTER_DB_RANGE,
            effective_level_10: 0.0,
            requested_boost_db: 0.0,
            applied_boost_db: 0.0,
            reason: SpeechReason::Silent,
        };
    }

    let is_mini2 = model.codename == "station-mini2" && !model.software_volume;
    let range = if is_mini2 {
        MINI2_MASTER_DB_RANGE
    } else {
        60.0
    };
    let base_vol = if is_mini2 {
        input.volume.max(MINI2_EARCON_FLOOR)
    } else {
        input.volume
    };
    let base_db = master_db(model, base_vol);
    let user_trim = (input.user_trim_db as f32).clamp(-12.0, 12.0);
    let manual_db = (base_db + user_trim).clamp(-range, 0.0);

    // Compute diagnostic requested boost over base_db even if suppressed by night/quiet/disabled.
    let fresh_target_db = input
        .ambient
        .filter(|est| est.is_fresh(input.now_ms, input.ambient_epoch))
        .map(|est| smart_volume_target_db(est.p15_dbfs));
    let requested_boost_db = fresh_target_db
        .map(|t| round1((t - base_db).max(0.0)))
        .unwrap_or(0.0);

    if input.quiet_reply {
        let cap = (base_db - QUIET_REPLY_ATTENUATION_DB).min(QUIET_REPLY_ABS_CEILING_DB);
        let eff = manual_db.min(cap).clamp(-range, 0.0);
        return SpeechDecision {
            gain_db: Some(round1(eff - base_db)),
            effective_db: round1(eff),
            effective_level_10: db_to_level_10(model, eff),
            requested_boost_db,
            applied_boost_db: 0.0,
            reason: SpeechReason::QuietReply,
        };
    }

    if input.night_mode {
        let cap = (base_db - NIGHT_ATTENUATION_DB).min(NIGHT_ABS_CEILING_DB);
        let eff = manual_db.min(cap).clamp(-range, 0.0);
        return SpeechDecision {
            gain_db: Some(round1(eff - base_db)),
            effective_db: round1(eff),
            effective_level_10: db_to_level_10(model, eff),
            requested_boost_db,
            applied_boost_db: 0.0,
            reason: SpeechReason::NightMode,
        };
    }

    let (eff, applied_boost_db, reason) = if input.smart_volume {
        if let Some(target_db) = fresh_target_db {
            // Non-Mini2 models without full-headroom Master still cap at +3 dB.
            let smart_db = if is_mini2 {
                (target_db + user_trim).min(SMART_VOLUME_CEILING_DB)
            } else {
                (base_db + user_trim + (target_db - base_db).clamp(0.0, 3.0)).min(-1.0)
            };
            let eff = manual_db.max(smart_db).clamp(-range, 0.0);
            let boost = round1((eff - manual_db).max(0.0));
            let reason = if boost > 0.0 {
                SpeechReason::SmartVolume
            } else {
                SpeechReason::BaseTrim
            };
            (eff, boost, reason)
        } else {
            (manual_db, 0.0, SpeechReason::BaseTrim)
        }
    } else {
        (manual_db, 0.0, SpeechReason::BaseTrim)
    };

    SpeechDecision {
        gain_db: Some(round1(eff - base_db)),
        effective_db: round1(eff),
        effective_level_10: db_to_level_10(model, eff),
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

    fn ambient_at(p15: f32, now_ms: i64) -> AmbientEstimate {
        AmbientEstimate {
            p15_dbfs: p15,
            p50_dbfs: p15 + 3.0,
            p80_dbfs: p15 + 6.0,
            speech_band_p15_dbfs: p15 - 2.0,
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
            ambient: Some(ambient_at(-66.0, 10_000)),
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
    fn night_mode_blocks_smart_volume_and_caps_both_low_and_high_volume() {
        let m = mini2();
        let inp_low = SpeechPolicyInput {
            user_trim_db: 2,
            night_mode: true,
            quiet_reply: false,
            smart_volume: true,
            muted: false,
            volume: 0.1,
            ambient: Some(ambient_at(-60.0, 10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp_low);
        assert_eq!(d.gain_db, Some(-8.2));
        assert_eq!(d.effective_db, -26.0);
        assert_eq!(d.applied_boost_db, 0.0);
        assert_eq!(d.reason, SpeechReason::NightMode);

        // Even if volume was left at 1.0 (0 dB), night mode enforces absolute cap -26 dB.
        let d_hi = decide_speech_gain(m, &SpeechPolicyInput { volume: 1.0, ..inp_low });
        assert!(d_hi.effective_db <= NIGHT_ABS_CEILING_DB);
        assert_eq!(d_hi.applied_boost_db, 0.0);
    }

    #[test]
    fn quiet_reply_overrides_night_and_guarantees_quiet_ceiling_at_high_volume() {
        let m = mini2();
        let inp = SpeechPolicyInput {
            user_trim_db: 0,
            night_mode: true,
            quiet_reply: true,
            smart_volume: true,
            muted: false,
            volume: 0.1,
            ambient: Some(ambient_at(-60.0, 10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };
        let d = decide_speech_gain(m, &inp);
        assert_eq!(d.gain_db, Some(-12.2));
        assert_eq!(d.effective_db, -30.0);
        assert_eq!(d.applied_boost_db, 0.0);
        assert_eq!(d.reason, SpeechReason::QuietReply);

        let d_hi = decide_speech_gain(m, &SpeechPolicyInput { volume: 1.0, ..inp });
        assert!(d_hi.effective_db <= QUIET_REPLY_ABS_CEILING_DB);
    }

    #[test]
    fn smart_volume_multi_level_curve_cuts_through_tv_without_clipping() {
        let m = mini2();
        let base_inp = SpeechPolicyInput {
            user_trim_db: 0,
            night_mode: false,
            quiet_reply: false,
            smart_volume: true,
            muted: false,
            volume: 0.1, // base_db = -17.8 dB (65%)
            ambient: Some(ambient_at(-95.0, 10_000)),
            now_ms: 10_000,
            ambient_epoch: 1,
        };

        // Quiet room (-95 dBFS): 0 dB boost, stays at -17.8 dB (~6.5/10).
        let dq = decide_speech_gain(m, &base_inp);
        assert_eq!(dq.gain_db, Some(0.0));
        assert_eq!(dq.effective_db, -17.8);
        assert_eq!(dq.reason, SpeechReason::BaseTrim);

        // Medium TV (-70.0 dBFS, live room measurement at TV vol 15-20): +8.3 dB -> -9.5 dB (~8.1/10).
        let dtv = decide_speech_gain(
            m,
            &SpeechPolicyInput {
                ambient: Some(ambient_at(-70.0, 10_000)),
                ..base_inp
            },
        );
        assert_eq!(dtv.reason, SpeechReason::SmartVolume);
        assert_eq!(dtv.effective_db, -9.5);
        assert_eq!(dtv.applied_boost_db, 8.3);
        assert!(dtv.effective_level_10 >= 8.0 && dtv.effective_level_10 <= 8.2, "{dtv:?}");

        // Loud TV / rock (-64.0 dBFS): +12.3 dB -> -5.5 dB (~8.9/10).
        let dloud = decide_speech_gain(
            m,
            &SpeechPolicyInput {
                ambient: Some(ambient_at(-64.0, 10_000)),
                ..base_inp
            },
        );
        assert_eq!(dloud.effective_db, -5.5);
        assert_eq!(dloud.applied_boost_db, 12.3);

        // Extreme noise (-40 dBFS) + positive trim (+6 dB): SmartVolume stays capped at -2.0 dB.
        let dmax = decide_speech_gain(
            m,
            &SpeechPolicyInput {
                user_trim_db: 6,
                ambient: Some(ambient_at(-40.0, 10_000)),
                ..base_inp
            },
        );
        assert_eq!(dmax.effective_db, SMART_VOLUME_CEILING_DB);

        // When user already set speaker to 8.5/10 (-7.6 dB) and TV only needs 8.1/10 (-9.5 dB),
        // SmartVolume adds 0 dB (target floor, never stacks on top of already-loud volume).
        let dalready_loud = decide_speech_gain(
            m,
            &SpeechPolicyInput {
                volume: 0.85,
                ambient: Some(ambient_at(-70.0, 10_000)),
                ..base_inp
            },
        );
        assert_eq!(dalready_loud.applied_boost_db, 0.0);
        assert_eq!(dalready_loud.gain_db, Some(0.0));
        assert_eq!(dalready_loud.reason, SpeechReason::BaseTrim);
    }

    #[test]
    fn stale_or_wrong_epoch_ambient_gives_zero_boost() {
        let m = mini2();
        let stale = AmbientEstimate {
            captured_at_ms: 1_000,
            ..ambient_at(-60.0, 50_000)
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
            ambient: Some(ambient_at(-60.0, 50_000)),
            ambient_epoch: 2,
            ..inp
        };
        assert_eq!(decide_speech_gain(m, &wrong_epoch).applied_boost_db, 0.0);
    }

    #[test]
    fn pcm_gain_never_exceeds_unity_across_all_volumes() {
        let m = mini2();
        for v in [0.05, 0.10, 0.55, 0.80, 1.0] {
            let (_, _, earcon_gain) = crate::volume::mini2_channel_gains(m, v);
            for amb in [-95.0, -76.0, -68.0, -60.0, -45.0] {
                let d = decide_speech_gain(
                    m,
                    &SpeechPolicyInput {
                        user_trim_db: 0,
                        night_mode: false,
                        quiet_reply: false,
                        smart_volume: true,
                        muted: false,
                        volume: v,
                        ambient: Some(ambient_at(amb, 10_000)),
                        now_ms: 10_000,
                        ambient_epoch: 1,
                    },
                );
                let pcm_gain = earcon_gain * decision_linear_gain(d);
                assert!(
                    pcm_gain <= 1.001,
                    "v={v} amb={amb} pcm_gain={pcm_gain} decision={d:?}"
                );
            }
        }
    }
}
