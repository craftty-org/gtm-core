// Copyright (c) 2026
// Author: prjctimg <prjctimg@outlook.com>
// Dedicated decode thread that reads audio files, applies EQ/reverb,
// and writes decoded samples into a lock-free SPSC ring buffer.
//
// This is free software released under the GPL-3.0 license.

use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use fundsp::audiounit::AudioUnit;
use fundsp::prelude32::*;
use rodio::Source;

use crate::shared::global::{EQ_DEFAULT_Q, EQ_FREQUENCIES};
use crate::shared::log::log_vars;

use crate::audio::buffer::{DecodeControl, SharedRingBuffer};
use crate::audio::eq::{EqGains, PreGain};
use crate::audio::symphonia::{StreamingReopen, SymphoniaSource};

// ---------------------------------------------------------------------------
// EQ helpers (moved from eq.rs EqSource: processing on decode thread)
// ---------------------------------------------------------------------------

fn build_eq_boxed(sr: f64) -> Box<dyn AudioUnit> {
    let mut chain = pipei::<U15, _, _>(|_i: u64| bell_hz(0.0_f32, 1.0, 0.0));
    chain.set_sample_rate(sr);
    Box::new(chain)
}

fn apply_band(unit: &mut dyn AudioUnit, band: usize, freq: f32, gain_db: f32) {
    unit.set(Setting::center_q_gain(freq, EQ_DEFAULT_Q as f32, db_amp(gain_db)).index(band));
}

/// Anti-clip stage: trims the filtered sample by the preset headroom so band
/// boosts can never push past full scale, then hard-clamps as a final safety
/// net. With headroom compensation the clamp rarely engages.
fn apply_headroom(sample: f32, headroom_mult: f32) -> f32 {
    (sample * headroom_mult).clamp(-1.0, 1.0)
}

// ---------------------------------------------------------------------------
// Reverb helper: standalone processing function (no Source wrapper needed)
// ---------------------------------------------------------------------------

struct ReverbState {
    reverb: Box<dyn FnMut(f32, f32) -> (f32, f32) + Send>,
}

impl ReverbState {
    fn new(sr: f64, room_size: f32) -> Self {
        let mut rev = reverb_stereo(room_size, 2.0, 0.5);
        rev.set_sample_rate(sr);
        Self {
            reverb: Box::new(move |l: f32, r: f32| rev.filter_stereo(l, r)),
        }
    }

    /// Process a stereo pair.
    fn process_stereo(&mut self, left: f32, right: f32) -> (f32, f32) {
        (self.reverb)(left, right)
    }
}

/// Best-effort bump of the current thread above the CFS default so a busy
/// desktop (rendering, builds, the network stack) can't preempt decoding.
/// Tries SCHED_FIFO first (needs CAP_SYS_NICE / rtkit), then SCHED_RR, then
/// a moderated nice value.  All failures are intentional and ignored — this
/// is an optimization, never a requirement.
#[cfg(target_os = "linux")]
fn boost_thread_priority() {
    unsafe {
        // glibc exposes only `sched_priority` (private rest), while musl
        // exposes the POSIX sporadic-scheduling fields too — zero-initialise
        // so the literal works on every libc variant.
        let mut param: libc::sched_param = std::mem::zeroed();
        param.sched_priority = 1;
        let allowed_sched = [
            libc::SCHED_FIFO,
            libc::SCHED_RR,
            libc::sched_getscheduler(0),
        ];
        for sched in allowed_sched {
            if libc::pthread_setschedparam(libc::pthread_self(), sched, &param) == 0 {
                return;
            }
        }
        // SCHED_OTHER twist: keep the thread out of the top of the CFS queue;
        // lowering below the parent's nice needs privilege, but nudging the
        // process doesn't hurt when permitted.
        let _ = libc::setpriority(libc::PRIO_PROCESS, 0, -10);
    }
}

// Other unix platforms (macOS, BSDs): sched_param/FIFO/RR are Linux-only, so
// fall back to a nice-value nudge.
#[cfg(all(unix, not(target_os = "linux")))]
fn boost_thread_priority() {
    unsafe {
        let _ = libc::setpriority(libc::PRIO_PROCESS, 0, -10);
    }
}

#[cfg(not(unix))]
fn boost_thread_priority() {}

// ---------------------------------------------------------------------------
// DecodeThread owns a dedicated std::thread
// ---------------------------------------------------------------------------

pub struct DecodeThread {
    source: DecodeSource,
    shared: SharedRingBuffer,
    control: Arc<DecodeControl>,
    eq_gains: EqGains,
    eq_enabled: Arc<AtomicBool>,
    pre_gain: PreGain,
    reverb_enabled: Arc<AtomicBool>,
    reverb_room_size: Arc<Mutex<f32>>,
    pause_dry_gain: Arc<AtomicU32>,
    pause_tail_active: Arc<AtomicBool>,
    prebuffer_samples: usize,
}

/// What the decode thread reads its samples from. Local files reopen on seek;
/// live transport byte streams are consumed once (seeks are reported as
/// not-supported and the request is dropped); a provider that hands over
/// already-decoded samples is likewise consumed once.
enum DecodeSource {
    /// Local file opened with `SymphoniaSource::from_file` (seek = reopen).
    File { path: String },
    /// Live byte stream handed to `SymphoniaSource::from_reader`, with the
    /// re-opener that lets a seek restart the transport. `reopen` is `None`
    /// only for a genuinely one-shot reader, and then the seek is dropped as
    /// before.
    Reader {
        reader: Option<Box<dyn Read + Send>>,
        reopen: Option<Box<dyn StreamingReopen>>,
    },
    /// An already-decoded sample source, used for remote providers that decode
    /// outside the mixer (Spotify via librespot). It carries no seek support
    /// of its own, so it is declared one-shot for the same reason as
    /// [`Self::Reader`].
    Stream(Option<Box<dyn Source<Item = f32> + Send>>),
}

impl DecodeThread {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: String,
        shared: SharedRingBuffer,
        control: Arc<DecodeControl>,
        eq_gains: EqGains,
        eq_enabled: Arc<AtomicBool>,
        pre_gain: PreGain,
        reverb_enabled: Arc<AtomicBool>,
        reverb_room_size: Arc<Mutex<f32>>,
        pause_dry_gain: Arc<AtomicU32>,
        pause_tail_active: Arc<AtomicBool>,
        prebuffer_samples: usize,
    ) -> Self {
        Self {
            source: DecodeSource::File { path },
            shared,
            control,
            eq_gains,
            eq_enabled,
            pre_gain,
            reverb_enabled,
            reverb_room_size,
            pause_dry_gain,
            pause_tail_active,
            prebuffer_samples,
        }
    }

    /// Same as [`DecodeThread::new`] but samples come from a live byte
    /// transport (radio/HTTP stream) instead of a seekable file. The reader
    /// is owned and drained by this thread; seeking a live source is
    /// unsupported and logged as a no-op.
    #[allow(clippy::too_many_arguments)]
    pub fn new_reader(
        reader: Box<dyn Read + Send>,
        reopen: Option<Box<dyn StreamingReopen>>,
        shared: SharedRingBuffer,
        control: Arc<DecodeControl>,
        eq_gains: EqGains,
        eq_enabled: Arc<AtomicBool>,
        pre_gain: PreGain,
        reverb_enabled: Arc<AtomicBool>,
        reverb_room_size: Arc<Mutex<f32>>,
        pause_dry_gain: Arc<AtomicU32>,
        pause_tail_active: Arc<AtomicBool>,
        prebuffer_samples: usize,
    ) -> Self {
        Self {
            source: DecodeSource::Reader {
                reader: Some(reader),
                reopen,
            },
            shared,
            control,
            eq_gains,
            eq_enabled,
            pre_gain,
            reverb_enabled,
            reverb_room_size,
            pause_dry_gain,
            pause_tail_active,
            prebuffer_samples,
        }
    }

    /// Same as [`DecodeThread::new_reader`] but the samples are already
    /// decoded by the provider rather than arriving as a byte transport. This
    /// is the path a remote provider takes when it owns its own decoder (e.g.
    /// librespot for Spotify): the source may block waiting on the network, so
    /// it must be drained here, on a thread that is allowed to wait, and never
    /// on the output callback.
    #[allow(clippy::too_many_arguments)]
    pub fn new_stream(
        stream: Box<dyn Source<Item = f32> + Send>,
        shared: SharedRingBuffer,
        control: Arc<DecodeControl>,
        eq_gains: EqGains,
        eq_enabled: Arc<AtomicBool>,
        pre_gain: PreGain,
        reverb_enabled: Arc<AtomicBool>,
        reverb_room_size: Arc<Mutex<f32>>,
        pause_dry_gain: Arc<AtomicU32>,
        pause_tail_active: Arc<AtomicBool>,
        prebuffer_samples: usize,
    ) -> Self {
        Self {
            source: DecodeSource::Stream(Some(stream)),
            shared,
            control,
            eq_gains,
            eq_enabled,
            pre_gain,
            reverb_enabled,
            reverb_room_size,
            pause_dry_gain,
            pause_tail_active,
            prebuffer_samples,
        }
    }

    pub fn spawn(self) -> Result<JoinHandle<()>, String> {
        std::thread::Builder::new()
            .name("gtm-decode".into())
            .spawn(move || {
                boost_thread_priority();
                self.run()
            })
            .map_err(|e| format!("failed to spawn decode thread: {e}"))
    }
}

impl DecodeThread {
    fn run(mut self) {
        let mut start_pos = 0.0_f64;

        loop {
            if !self.control.running.load(Ordering::Acquire) {
                break;
            }

            // Create decoder for current position
            let raw = match &mut self.source {
                DecodeSource::File { path } => match SymphoniaSource::from_file(path, start_pos) {
                    Ok(s) => {
                        log_vars!(path, start_pos, s.sample_rate(), s.channels());
                        s
                    }
                    Err(e) => {
                        log::error!("decode thread: failed to open {}: {e}", path);
                        self.shared.set_finished(true);
                        self.control.ready.store(true, Ordering::Release);
                        break;
                    }
                },
                DecodeSource::Reader { reader, reopen } => {
                    // Live transport: consume the reader once. A probe or
                    // read failure terminates the thread (the ring signals
                    // finished so the consumer can end cleanly); `ready` stays
                    // false so the launching mixer surfaces a clean error
                    // instead of appending an empty source.
                    let Some(r) = reader.take() else {
                        log::error!("decode thread: live reader already consumed");
                        self.shared.set_finished(true);
                        self.control.finished.store(true, Ordering::Release);
                        return;
                    };
                    let reopen = reopen.take();
                    match SymphoniaSource::from_reader(r, reopen, start_pos) {
                        Ok(s) => Box::new(s) as Box<dyn Source<Item = f32> + Send>,
                        Err(e) => {
                            log::error!("decode thread: failed to open live stream: {e}");
                            self.shared.set_finished(true);
                            self.control.finished.store(true, Ordering::Release);
                            return;
                        }
                    }
                }
                DecodeSource::Stream(stream) => {
                    // Provider-decoded samples: take ownership and use as-is.
                    // There is nothing to open, so a missing source is the only
                    // failure, and it fails the same way a dead reader does.
                    let Some(s) = stream.take() else {
                        log::error!("decode thread: stream source already consumed");
                        self.shared.set_finished(true);
                        self.control.finished.store(true, Ordering::Release);
                        return;
                    };
                    s
                }
            };

            let sr = raw.sample_rate().get() as f64;
            let channels = raw.channels().get();

            // Store channel/rate info for RingBufferSource
            self.control.sample_rate.store(sr as u32, Ordering::Relaxed);
            self.control.channels.store(channels, Ordering::Relaxed);

            // Build EQ processing state
            let mut eq_left = build_eq_boxed(sr);
            let mut eq_right = build_eq_boxed(sr);
            let mut prev_gains = [0.0_f32; 15];
            for i in 0..15 {
                let v = self.eq_gains.load(i);
                prev_gains[i] = v;
                apply_band(&mut *eq_left, i, EQ_FREQUENCIES[i] as f32, v);
                apply_band(&mut *eq_right, i, EQ_FREQUENCIES[i] as f32, v);
            }
            let mut gain_check: usize = 0;
            let mut headroom_mult = db_amp(self.eq_gains.headroom());

            // Build reverb state
            let mut reverb_state = {
                let room = *self.reverb_room_size.lock().unwrap();
                Some(ReverbState::new(sr, room))
            };

            let mut sample_count: usize = 0;
            let mut prebuffered = false;

            // Decode loop: read from SymphoniaSource, process, write to ring buffer
            // Use an explicit loop over the iterator so we can check seek/running flags.
            let mut source_iter = raw;

            loop {
                // Check for stop
                if !self.control.running.load(Ordering::Acquire) {
                    self.control.seeking.store(false, Ordering::Release);
                    self.shared.set_finished(true);
                    return;
                }

                // Check for seek request
                if let Some(target_secs) = self.control.consume_seek() {
                    self.control.seeking.store(false, Ordering::Release);
                    match &self.source {
                        DecodeSource::Reader { reopen, .. } if reopen.is_none() => {
                            // A transport with no way back to the start cannot
                            // seek: the request is dropped so a stale seek can
                            // never mask EOF or strand the consumer on the
                            // seeking flag.
                            log::debug!("decode thread: seek ignored on live stream");
                        }
                        DecodeSource::Reader { .. } => {
                            // Reconnectable: same restart as a file, with the
                            // re-opener below re-issuing the GET.
                            log::info!("decode thread: seek to {target_secs:.2}s on stream");
                            start_pos = target_secs;
                            self.shared.flush();
                            break;
                        }
                        DecodeSource::Stream(_) => {
                            log::debug!("decode thread: seek ignored on provider stream");
                        }
                        DecodeSource::File { .. } => {
                            log::info!("decode thread: seek to {target_secs:.2}s");
                            start_pos = target_secs;
                            self.shared.flush();
                            break; // restart decoder at new position
                        }
                    }
                }

                // Check ring buffer space: when nearly full, sleep briefly so
                // the consumer can drain — spinning burns a core under load.
                if self.shared.free_space() < 1024 {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    continue;
                }

                let pause_dry = f32::from_bits(self.pause_dry_gain.load(Ordering::Relaxed));
                let pause_tail = self.pause_tail_active.load(Ordering::Relaxed);
                // During pause tail, stop consuming source and feed silence so the
                // reverb can ring out without advancing the track position.
                let (sample, from_source) = if pause_tail && pause_dry <= 0.0 {
                    (0.0f32, false)
                } else {
                    match source_iter.next() {
                        Some(s) => (s, true),
                        None => {
                            // EOF: drain ring buffer then signal finished
                            while self.shared.available() > 0 {
                                std::thread::sleep(std::time::Duration::from_micros(50));
                                if !self.control.running.load(Ordering::Acquire) {
                                    self.control.seeking.store(false, Ordering::Release);
                                    return;
                                }
                            }
                            self.control.seeking.store(false, Ordering::Release);
                            self.shared.set_finished(true);
                            self.control.ready.store(true, Ordering::Release);
                            return;
                        }
                    }
                };

                // Pre-gain, before anything else touches the sample, so the EQ
                // and reverb see the level it produced. Read per sample rather
                // than hoisted: a relaxed atomic load is one instruction, and
                // hoisting would freeze the gain for the length of a track,
                // which is the opposite of what the control is for.
                let sample = sample * self.pre_gain.amp();
                let sample = if from_source { sample * pause_dry } else { 0.0 };

                // Apply EQ
                let eq_sample = if self.eq_enabled.load(Ordering::Relaxed) {
                    gain_check += 1;
                    if gain_check.is_multiple_of(128) {
                        for i in 0..15 {
                            let v = self.eq_gains.load(i);
                            if v != prev_gains[i] {
                                apply_band(&mut *eq_left, i, EQ_FREQUENCIES[i] as f32, v);
                                apply_band(&mut *eq_right, i, EQ_FREQUENCIES[i] as f32, v);
                                prev_gains[i] = v;
                            }
                        }
                        headroom_mult = db_amp(self.eq_gains.headroom());
                    }
                    let ch = sample_count % channels as usize;
                    let filtered = if ch == 0 {
                        eq_left.filter_mono(sample)
                    } else {
                        eq_right.filter_mono(sample)
                    };
                    apply_headroom(filtered, headroom_mult)
                } else {
                    sample
                };

                // Apply reverb (also active during pause tail so the echo rings out)
                let reverb_on = self.reverb_enabled.load(Ordering::Relaxed)
                    || self.pause_tail_active.load(Ordering::Relaxed);
                let final_sample = if reverb_on {
                    if channels == 2 {
                        let ch = sample_count % 2;
                        if ch == 0 {
                            // This is a left sample: we need the right sample too
                            let right_raw_opt = if from_source {
                                source_iter.next()
                            } else {
                                Some(0.0)
                            };
                            match right_raw_opt {
                                Some(right_raw) => {
                                    let right_raw = right_raw * self.pre_gain.amp();
                                    let right_raw = if from_source {
                                        right_raw * pause_dry
                                    } else {
                                        0.0
                                    };
                                    let right_eq = if self.eq_enabled.load(Ordering::Relaxed) {
                                        apply_headroom(
                                            eq_right.filter_mono(right_raw),
                                            headroom_mult,
                                        )
                                    } else {
                                        right_raw
                                    };
                                    sample_count += 1; // count the right sample too
                                    if let Some(ref mut rev) = reverb_state {
                                        let (out_l, out_r) =
                                            rev.process_stereo(eq_sample, right_eq);
                                        // Write left now, push right to ring buffer
                                        self.shared.push_blocking(
                                            out_l,
                                            &self.control.running,
                                            &self.control.dropped,
                                        );
                                        self.shared.push_blocking(
                                            out_r,
                                            &self.control.running,
                                            &self.control.dropped,
                                        );
                                        sample_count += 1;
                                        prebuffer_check(
                                            &self.shared,
                                            &self.control,
                                            &mut prebuffered,
                                            self.prebuffer_samples,
                                        );
                                        continue; // both channels written
                                    } else {
                                        self.shared.push_blocking(
                                            eq_sample,
                                            &self.control.running,
                                            &self.control.dropped,
                                        );
                                        self.shared.push_blocking(
                                            right_eq,
                                            &self.control.running,
                                            &self.control.dropped,
                                        );
                                        sample_count += 1;
                                        prebuffer_check(
                                            &self.shared,
                                            &self.control,
                                            &mut prebuffered,
                                            self.prebuffer_samples,
                                        );
                                        continue;
                                    }
                                }
                                None => {
                                    self.shared.push_blocking(
                                        eq_sample,
                                        &self.control.running,
                                        &self.control.dropped,
                                    );
                                    self.shared.set_finished(true);
                                    self.control.ready.store(true, Ordering::Release);
                                    return;
                                }
                            }
                        } else {
                            // Odd sample: should be right, but we handle in pairs above
                            eq_sample
                        }
                    } else {
                        if let Some(ref mut rev) = reverb_state {
                            let (out_l, _out_r) = rev.process_stereo(eq_sample, eq_sample);
                            out_l
                        } else {
                            eq_sample
                        }
                    }
                } else {
                    eq_sample
                };

                self.shared.push_blocking(
                    final_sample,
                    &self.control.running,
                    &self.control.dropped,
                );
                sample_count += 1;

                prebuffer_check(
                    &self.shared,
                    &self.control,
                    &mut prebuffered,
                    self.prebuffer_samples,
                );
            }
        }

        self.shared.set_finished(true);
    }
}

fn prebuffer_check(
    shared: &SharedRingBuffer,
    control: &DecodeControl,
    prebuffered: &mut bool,
    prebuffer_samples: usize,
) {
    if !*prebuffered && shared.available() >= prebuffer_samples {
        *prebuffered = true;
        control.ready.store(true, Ordering::Release);
        log::info!(
            "decode thread: prebuffer ready ({} samples in buffer)",
            shared.available()
        );
    }
}

