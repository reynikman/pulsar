//! Volume, mute, ducking, the HA media player and the Sendspin hooks (controller.cpp "media").

use log::debug;
use pulsar_core::i18n::language;
use pulsar_core::{ClockShot, now_ms};
use pulsar_esphome::{MediaCommand, MediaCommandRequest};
use pulsar_media::{Channel, MusicTelemetry, PlayState, SeekMode};
use pulsar_sendspin::SendspinEvent;

use super::logic::{self, Phase, cxx_max, cxx_min};
use super::{Controller, DUCK_GAIN, Pending, SOUNDS};
use crate::messages;

/// Listening-phase music ceiling (-40 dB = 0.01) for moderate volumes (< 70%).
const LISTENING_MUSIC_CEILING: f32 = 0.01;
/// At or above 70% (7/10), mute local music completely during `Phase::Listening` so heavy
/// speaker excursion / AEC residual cannot degrade Whisper or `speaker_id`.
const LISTENING_MUTE_VOLUME_THRESHOLD: f32 = 0.70;

impl Controller {
    pub(super) fn update_duck(&mut self) {
        let want = logic::want_duck(
            self.phase,
            self.announcing,
            self.timer_ringing,
            self.closing_earcon,
            self.thinking.is_playing(),
        );
        let want_listening = self.phase == Phase::Listening;
        // Freeze ambient estimation during active user speech (Listening), TTS (Speaking),
        // announcements, timers, earcons, or thinking cues — NOT during silent Processing so
        // fresh room noise can still be sampled if wake followed immediately after a prior reply.
        let freeze_ambient = !matches!(self.phase, Phase::Idle | Phase::Processing)
            || self.announcing
            || self.timer_ringing
            || self.closing_earcon
            || self.thinking.is_playing();
        self.mic.set_ambient_freeze(freeze_ambient);
        if self.phase != Phase::Speaking {
            self.mic.set_speaking_mode(0);
        }
        if want == self.ducked && want_listening == self.listening_ducked {
            return;
        }
        self.ducked = want;
        self.listening_ducked = want_listening;
        self.apply_gains();
    }

    /// Mute: softvol raw 0 is the bottom of its dB range (-60 dB on the Midi), still audible, so
    /// mute also zeroes the software gains of both playback channels and Sendspin. On models
    /// without a usable ALSA master (the Mini) this is also where the master volume is applied.
    pub(super) fn apply_gains(&self) {
        let (_, eff_gain, earcon_base) =
            pulsar_core::volume::mini2_channel_gains(self.model, self.st.volume);
        let silent = self.st.muted || self.st.volume <= 0.0;
        let music = if silent {
            0.0
        } else if self.listening_ducked {
            if self.st.volume >= LISTENING_MUTE_VOLUME_THRESHOLD {
                0.0
            } else {
                (eff_gain * DUCK_GAIN).min(LISTENING_MUSIC_CEILING)
            }
        } else {
            eff_gain * if self.ducked { DUCK_GAIN } else { 1.0 }
        };
        let announce = if silent { 0.0 } else { eff_gain };
        let earcon = if silent { 0.0 } else { earcon_base };
        self.player.set_channel_gain(Channel::Music, music);
        self.player.set_channel_gain(Channel::Announce, announce);
        self.player.set_earcon_gain(earcon);
        if let Some(ss) = &self.sendspin {
            ss.set_duck_gain(music);
        }
        if let Some(bt) = &self.bt {
            bt.set_gain(music);
        }
    }

    pub(super) fn bluetooth_yields_audio(&mut self, order: u64) {
        self.audio_start = order;
        if let Some(bt) = &self.bt {
            bt.preempt_before(order);
        }
    }

    pub(super) fn local_music_takes_audio(&mut self, order: u64) {
        self.bluetooth_yields_audio(order);
        if let Some(ss) = &self.sendspin {
            ss.yield_to_music(order);
        }
    }

    pub(super) fn bluetooth_takes_audio(&mut self) {
        self.take_audio_from_music(self.audio_start);
        if let Some(ss) = &self.sendspin {
            ss.pause_for_bluetooth(self.audio_start);
        }
    }

    fn take_audio_from_music(&mut self, order: u64) {
        if let Some(id) = self.player.stop_music_before(order)
            && self.music_play_id == Some(id)
        {
            self.music_play_id = None;
        }
    }

    fn stop_local_music(&mut self) {
        self.music_play_id = None;
        self.player.stop(Channel::Music);
    }

    pub(super) fn resume_local_music(&self) {
        self.player.resume(Channel::Music);
    }

    pub(super) fn set_muted(&mut self, m: bool) {
        self.st.muted = m;
        if m {
            self.interrupt_thinking_cue();
        }
        self.mixer.set_muted(m);
        self.apply_gains();
        if let Some(ss) = &self.sendspin {
            ss.report_volume(self.st.volume, self.st.muted);
        }
        self.publish_media();
        self.persist();
    }

    /// `feedback`: a local change (buttons, voice), shown on the ring and the clock; it also
    /// unmutes.
    pub(super) fn set_volume(&mut self, v: f32, feedback: bool) {
        let before = (self.st.volume, self.st.muted);
        self.st.volume = cxx_min(1.0, cxx_max(0.0, v));
        let (hw_vol, _) = pulsar_core::volume::mini2_volume_split(self.model, self.st.volume);
        self.mixer.set_volume(hw_vol);
        if self.st.muted && feedback {
            self.st.muted = false;
            self.mixer.set_muted(false);
        }
        self.apply_gains();
        if feedback {
            self.leds.show_volume(self.st.volume);
            // mul_add: the station C++ fuses `volume * 100 + 0.5` (fmadd on aarch64, vfma.f32 on
            // armhf, checked in the -O2 asm of Controller::set_volume); the rounding follows it.
            self.clock
                .flash_number(self.st.volume.mul_add(100.0, 0.5) as i32);
            self.volume_click(before);
        }
        if let Some(ss) = &self.sendspin {
            ss.report_volume(self.st.volume, self.st.muted);
        }
        self.publish_media();
        self.persist();
    }

    /// Stock click after a local change (keys, voice words); `before` = (volume, muted) before it.
    fn volume_click(&self, before: (f32, bool)) {
        if !logic::want_volume_click(
            before,
            (self.st.volume, self.st.muted),
            self.phase,
            self.arbitrating,
            self.announcing,
            self.timer_ringing,
            self.closing_earcon,
        ) {
            return;
        }
        // Music is not ducked under it; its Done has no Pending entry and is ignored.
        let sound = format!("{SOUNDS}{}", self.model.volume_sound);
        self.player.play(Channel::Announce, vec![sound]);
    }

    pub(super) fn play_bluetooth_cue(&self, connected: bool) {
        if self.st.muted
            || self.phase != logic::Phase::Idle
            || self.arbitrating
            || self.announcing
            || self.timer_ringing
            || self.closing_earcon
            || self.player.state(Channel::Announce) != PlayState::Idle
        {
            return;
        }
        // Джинглы лежат в прошивке, на части моделей их может не быть.
        let direction = if connected { "on" } else { "off" };
        let tone = format!("{SOUNDS}common/bluetooth_turning_{direction}_jingle.opus");
        if std::path::Path::new(&tone).is_file() {
            self.player.play(Channel::Announce, vec![tone]);
        }
    }

    /// Reads the player state as it is now: right after a command to the player it is still the
    /// previous one (as in C++); the change comes as `PlayerEvent::State`, which publishes again.
    pub(super) fn publish_media(&self) {
        let s = logic::media_state(
            self.announcing,
            self.player.state(Channel::Music),
            self.sendspin_streaming(),
        );
        self.api.publish_media(s, self.st.volume, self.st.muted);
        self.update_music();
    }

    pub(super) fn update_music(&self) {
        let ps = self.player.state(Channel::Music);
        let media =
            matches!(ps, PlayState::Playing | PlayState::Loading) || self.sendspin_streaming();
        self.leds.set_media_playing(media);
        self.clock.set_media_playing(media);
        // The speaker-reference analysis only runs while its result can be shown.
        self.mic.set_music_analysis(
            media
                && ((self.st.music_viz != "Off" && !self.st.light.on)
                    || (self.st.clock_music != "Off" && self.st.clock_on)),
        );
    }

    pub(super) fn on_media_command(&mut self, cmd: MediaCommandRequest) {
        if let Some(url) = cmd.media_url {
            if cmd.announcement == Some(true) {
                // Media-player announcements report completion through state only.
                self.announcing = true;
                self.announce_seq += 1;
                let seq = self.announce_seq;
                self.update_duck();
                self.update_ui();
                let id = self.player.play(Channel::Announce, vec![url]);
                self.pending.insert(id, Pending::MediaAnnounce { seq });
            } else {
                self.music_play_id = Some(self.player.play(Channel::Music, vec![url]));
            }
        }
        if let Some(v) = cmd.volume {
            self.set_volume(v, false);
        }
        if let Some(c) = cmd.command {
            let ss_on = self.sendspin_streaming();
            let music_state = self.player.state(Channel::Music);
            let music = || music_state;
            match c {
                MediaCommand::Play => self.resume_local_music(),
                MediaCommand::Pause => {
                    if ss_on || matches!(music(), PlayState::Playing | PlayState::Loading) {
                        self.clock.play(ClockShot::Pause);
                    }
                    // Когда играет Music, пауза относится к нему. Иначе она отменяет
                    // и ожидающий записи запуск Sendspin, а не только слышимый поток.
                    if music() != PlayState::Playing
                        && let Some(ss) = &self.sendspin
                    {
                        ss.yield_to_local();
                    }
                    self.player.pause(Channel::Music);
                }
                MediaCommand::Toggle => {
                    if music() == PlayState::Playing {
                        self.clock.play(ClockShot::Pause);
                        self.player.pause(Channel::Music);
                    } else if self.sendspin.as_ref().is_some_and(|ss| ss.yield_to_local()) {
                        self.clock.play(ClockShot::Pause);
                    } else {
                        self.resume_local_music();
                    }
                }
                MediaCommand::Stop => {
                    self.stop_local_music();
                    if let Some(ss) = &self.sendspin {
                        ss.yield_to_local();
                    }
                }
                MediaCommand::Mute | MediaCommand::Unmute => {
                    self.set_muted(c == MediaCommand::Mute);
                }
                MediaCommand::VolumeUp | MediaCommand::VolumeDown => {
                    let up = c == MediaCommand::VolumeUp;
                    self.set_volume(
                        pulsar_core::volume::step_level(self.model, self.st.volume, up),
                        false,
                    );
                }
                _ => debug!("{}", messages::ignored_media_command(language(), c as u32)),
            }
        }
        self.publish_media();
    }

    pub(super) fn on_sendspin(&mut self, ev: SendspinEvent) {
        match ev {
            SendspinEvent::Stream(order) => {
                let active = order.is_some();
                if let Some(order) = order {
                    if order <= self.audio_start
                        || !self
                            .sendspin
                            .as_ref()
                            .is_some_and(|ss| ss.stream_is_current(order))
                    {
                        return;
                    }
                    self.bluetooth_yields_audio(order);
                    self.take_audio_from_music(order);
                }
                // The HA media channel playing here took the speaker over (yield_to_local): not a
                // pause in Music Assistant. on_player clears the stamp if its state comes later.
                let taken_over = matches!(
                    self.player.state(Channel::Music),
                    PlayState::Playing | PlayState::Loading
                );
                self.sendspin_ended_ms = (!active && !taken_over).then(now_ms);
                self.publish_media();
            }
            SendspinEvent::Volume(v) => self.set_volume(v, false),
            SendspinEvent::Mute(m) => self.set_muted(m),
            SendspinEvent::PairingCode(code) => {
                if code.is_empty() {
                    self.clock.clear_code();
                } else {
                    self.clock.show_code(code);
                }
            }
            SendspinEvent::PairingWindow(open) => {
                self.sendspin_pairing_prompt = open;
                if open {
                    self.clock.show_code("----".into());
                } else {
                    self.clock.clear_code();
                }
            }
            SendspinEvent::Music(f) => {
                self.leds.music_frame(f, true);
                self.clock.music_frame(f, true);
            }
        }
    }

    pub(super) fn on_media_seek(
        &mut self,
        mode: &str,
        value_ms: i32,
        request_id: String,
        playback_id: String,
    ) {
        let seek_mode = if mode.eq_ignore_ascii_case("relative") {
            SeekMode::Relative
        } else if mode.eq_ignore_ascii_case("absolute") {
            SeekMode::Absolute
        } else {
            SeekMode::Invalid
        };
        self.player
            .seek_music(seek_mode, i64::from(value_ms), request_id, playback_id);
    }

    pub(super) fn publish_music_status(&mut self, t: &MusicTelemetry) {
        self.music_status_seq = self.music_status_seq.wrapping_add(1);
        let state = if t.seeking {
            "seek"
        } else {
            match t.state {
                PlayState::Idle | PlayState::Error => "idle",
                PlayState::Loading => "load",
                PlayState::Playing => "play",
                PlayState::Paused => "pause",
            }
        };
        // request_id уже проверен на входе в seek_music (<= 24 ASCII [A-Za-z0-9._-]);
        // здесь проверяем инвариант без мутации, чтобы ключ дедупликации и поле rq совпадали 1-в-1.
        let safe_req = if t.last_seek_req.len() <= 24
            && t.last_seek_req
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            t.last_seek_req.as_str()
        } else {
            ""
        };
        let json = format!(
            "{{\"v\":1,\"b\":\"{}\",\"q\":{},\"p\":{},\"s\":\"{}\",\"pos\":{},\"dur\":{},\"sk\":{},\"end\":\"{}\",\"rq\":\"{}\",\"rok\":{},\"rerr\":\"{}\",\"rpos\":{}}}",
            self.boot_id,
            self.music_status_seq,
            t.play_id,
            state,
            t.position_ms,
            t.duration_ms,
            u8::from(t.seekable),
            t.end_reason.as_str(),
            safe_req,
            u8::from(t.last_seek_ok),
            t.last_seek_err,
            t.last_seek_pos_ms,
        );
        self.music_status_json = json;
        self.api.publish_text_sensor(
            pulsar_esphome::TextSensorId::MusicStatus,
            &self.music_status_json,
        );
    }
}
