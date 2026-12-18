//! Detected keys from libKeyFinder, built from source in build.rs. `KeyFinderSession` is
//! the safe wrapper over the C functions in native/kf_shim.cpp, the only place where Rust
//! calls into C++.

use std::ptr::NonNull;

use crate::harmonic::{camelot_from_keyfinder, CamelotKey};

/// The key analyzer ID stored with each detected key. A new ID re-queues detected keys.
pub const KEY_ANALYZER_ID: &str = "libkeyfinder-2.2.8";

/// The shim's session object, opaque to Rust.
#[repr(C)]
struct KfSession {
    _private: [u8; 0],
}

extern "C" {
    fn kf_new(sample_rate: u32) -> *mut KfSession;
    fn kf_feed(session: *mut KfSession, mono: *const f32, frames: u32);
    fn kf_finish(session: *mut KfSession) -> i32;
    fn kf_free(session: *mut KfSession);
}

/// Samples per call into libKeyFinder. Its low-pass filter starts from zero on every call,
/// so the session collects small decoder blocks into larger chunks. This also bounds the
/// copy libKeyFinder makes of each call's samples.
const FEED_CHUNK: usize = 1 << 16;

/// libKeyFinder downsamples by the sample rate over about 4,346 Hz, rounded down. Below
/// that rate the factor is 0: libKeyFinder divides by it, and its downsampling loop never
/// advances. 8 kHz is the lowest rate in common use.
const MIN_SAMPLE_RATE: u32 = 8_000;

/// One file's key analysis. Feed it the whole file as mono samples, then call `finish`.
/// libKeyFinder keeps one chroma vector of 72 doubles per 0.93 s of audio, about 4 MB for a
/// two-hour mix.
pub struct KeyFinderSession {
    handle: NonNull<KfSession>,
    pending: Vec<f32>,
}

impl KeyFinderSession {
    pub fn new(sample_rate: u32) -> Result<Self, String> {
        if sample_rate < MIN_SAMPLE_RATE {
            return Err(format!(
                "key analysis needs a sample rate of at least {MIN_SAMPLE_RATE} Hz, not {sample_rate} Hz"
            ));
        }
        // SAFETY: kf_new takes no pointers and returns an owned session or null.
        let handle = NonNull::new(unsafe { kf_new(sample_rate) })
            .ok_or_else(|| "libKeyFinder could not allocate a session".to_string())?;
        Ok(Self {
            handle,
            pending: Vec::with_capacity(FEED_CHUNK),
        })
    }

    /// Adds mono samples at the session's sample rate. Blocks of any size give the same key.
    pub fn feed(&mut self, mono: &[f32]) {
        let mut rest = mono;
        while !rest.is_empty() {
            let take = (FEED_CHUNK - self.pending.len()).min(rest.len());
            self.pending.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            if self.pending.len() == FEED_CHUNK {
                self.flush();
            }
        }
    }

    /// The detected key, or `None` for silence, no audio, or an error inside libKeyFinder.
    pub fn finish(mut self) -> Option<CamelotKey> {
        self.flush();
        // SAFETY: the handle is a live session that only this value owns.
        camelot_from_keyfinder(unsafe { kf_finish(self.handle.as_ptr()) })
    }

    fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        // SAFETY: the handle is live, and the pointer and length describe `pending`, which
        // stays borrowed for the call. The length is at most FEED_CHUNK, so it fits in u32.
        unsafe {
            kf_feed(
                self.handle.as_ptr(),
                self.pending.as_ptr(),
                self.pending.len() as u32,
            )
        };
        self.pending.clear();
    }
}

impl Drop for KeyFinderSession {
    fn drop(&mut self) {
        // SAFETY: the handle came from kf_new and is freed only here, once.
        unsafe { kf_free(self.handle.as_ptr()) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RATE: u32 = 44_100;

    /// Ten seconds of three equal sine tones, mixed to half of full scale.
    fn triad(frequencies: [f64; 3]) -> Vec<f32> {
        (0..RATE as usize * 10)
            .map(|i| {
                let t = i as f64 / f64::from(RATE);
                let sum: f64 = frequencies
                    .iter()
                    .map(|f| (std::f64::consts::TAU * f * t).sin())
                    .sum();
                (sum / 6.0) as f32
            })
            .collect()
    }

    #[test]
    fn a_minor_triad_gives_8a() {
        // A3, C4 and E4, fed in blocks the size of an MP3 frame.
        let mut session = KeyFinderSession::new(RATE).unwrap();
        for block in triad([220.0, 261.63, 329.63]).chunks(1152) {
            session.feed(block);
        }
        assert_eq!(session.finish().map(|k| k.code()).as_deref(), Some("8A"));
    }

    #[test]
    fn c_major_triad_gives_8b() {
        // C4, E4 and G4, fed in one call.
        let mut session = KeyFinderSession::new(RATE).unwrap();
        session.feed(&triad([261.63, 329.63, 392.0]));
        assert_eq!(session.finish().map(|k| k.code()).as_deref(), Some("8B"));
    }

    #[test]
    fn empty_input_gives_none_without_panicking() {
        assert_eq!(
            KeyFinderSession::new(RATE).unwrap().finish(),
            None,
            "no feed"
        );

        let mut session = KeyFinderSession::new(RATE).unwrap();
        session.feed(&[]);
        assert_eq!(session.finish(), None, "empty slice");

        // Fewer samples than libKeyFinder's downsampling step.
        let mut session = KeyFinderSession::new(RATE).unwrap();
        session.feed(&[0.5]);
        assert_eq!(session.finish(), None, "one sample");

        // A session dropped without finish, as when a decode fails partway.
        drop(KeyFinderSession::new(RATE).unwrap());
    }

    #[test]
    fn sample_rates_below_8_khz_are_refused() {
        for rate in [0, 1, 4_000, 7_999] {
            assert!(KeyFinderSession::new(rate).is_err(), "{rate} Hz");
        }
        assert!(KeyFinderSession::new(8_000).is_ok());
    }

    #[test]
    fn silence_gives_none() {
        let mut session = KeyFinderSession::new(RATE).unwrap();
        session.feed(&vec![0.0; RATE as usize * 10]);
        assert_eq!(session.finish(), None);
    }
}
