//! Detected BPM, from a Rust port of Hendrik Schreiber's tempo-cnn "fcn" model (tempocnn
//! 0.0.8, AGPL-3.0, see ADR 0002).
//!
//! It follows `tempo -m fcn --interpolate`: resample to 11,025 Hz, take a mel spectrogram
//! like `tempocnn/feature.py`, cut 256-frame windows, run each window through the model in
//! `vendor/tempocnn-fcn.onnx` with tract, average the softmax outputs and interpolate around
//! the peak like `quad_interpol_argmax` in `tempocnn/classifier.py`. It replaced stratum-dsp
//! after it passed an accuracy gate.

use std::f64::consts::PI;
use std::sync::{Arc, OnceLock};

use rustfft::num_complex::Complex32;
use rustfft::FftPlanner;
use tract_onnx::prelude::*;

/// The BPM analyzer ID stored with each detected BPM. A new ID re-queues detected BPMs.
/// `-2` reads the whole file instead of a 180 s window.
pub const BPM_ANALYZER_ID: &str = "tempo-cnn-fcn-onnx-2";

/// The fcn model, converted from `tempocnn/models/fcn.h5` by `vendor/convert_tempocnn_fcn.py`.
const MODEL_ONNX: &[u8] = include_bytes!("../../vendor/tempocnn-fcn.onnx");

const MODEL_RATE: u32 = 11_025;
const N_FFT: usize = 1024;
const HOP: usize = 512;
const BINS: usize = N_FFT / 2 + 1;
const MELS: usize = 40;
const FMIN: f64 = 20.0;
const FMAX: f64 = 5000.0;
const WINDOW_FRAMES: usize = 256;
const WINDOW_HOP: usize = 128;
/// Model class `i` is `30 + i` BPM.
const CLASSES: usize = 256;
const LOWEST_BPM: f32 = 30.0;

/// The detected BPM of mono samples, unrounded, or `None` for empty or silent input.
pub fn estimate_bpm(mono: &[f32], sample_rate: u32) -> Option<f32> {
    let distribution = tempo_distribution(mono, sample_rate)?;
    let peak = interpolated_peak(&distribution);
    let bpm = LOWEST_BPM + peak as f32;
    bpm.is_finite().then_some(bpm)
}

/// The model's softmax output averaged over all windows: entry `i` is the weight of
/// `30 + i` BPM. `None` for empty or silent input.
fn tempo_distribution(mono: &[f32], sample_rate: u32) -> Option<Vec<f32>> {
    if mono.is_empty() || sample_rate == 0 {
        return None;
    }
    let resampled = resample(mono, sample_rate, MODEL_RATE);
    let mut mel = mel_spectrogram(&resampled);
    // Python zero-pads to one full window, so short input still gets a result.
    if mel.len() < WINDOW_FRAMES {
        mel.resize(WINDOW_FRAMES, [0.0; MELS]);
    }
    let windows = (mel.len() - WINDOW_FRAMES) / WINDOW_HOP + 1;
    let covered = &mel[..(windows - 1) * WINDOW_HOP + WINDOW_FRAMES];
    // `max_normalizer` divides all windows of a file by one maximum.
    let max = covered.iter().flatten().fold(0.0f32, |m, &v| m.max(v));
    if !(max > 0.0 && max.is_finite()) {
        return None;
    }

    let model = model()?;
    let mut sum = vec![0.0f64; CLASSES];
    let mut input = vec![0.0f32; MELS * WINDOW_FRAMES];
    for w in 0..windows {
        let frames = &covered[w * WINDOW_HOP..w * WINDOW_HOP + WINDOW_FRAMES];
        for (band, row) in input
            .as_chunks_mut::<WINDOW_FRAMES>()
            .0
            .iter_mut()
            .enumerate()
        {
            for (value, frame) in row.iter_mut().zip(frames) {
                *value = frame[band] / max;
            }
        }
        let tensor = Tensor::from_shape(&[1, MELS, WINDOW_FRAMES, 1], &input).ok()?;
        let outputs = model.run(tvec!(tensor.into())).ok()?;
        let view = outputs.first()?.to_plain_array_view::<f32>().ok()?;
        let softmax = view.as_slice()?;
        if softmax.len() != CLASSES {
            return None;
        }
        for (s, &p) in sum.iter_mut().zip(softmax) {
            *s += f64::from(p);
        }
    }
    Some(sum.iter().map(|s| (s / windows as f64) as f32).collect())
}

type Plan = Arc<TypedRunnableModel>;

/// The optimized model, loaded once per process and shared by all analysis workers.
fn model() -> Option<&'static Plan> {
    static MODEL: OnceLock<Option<Plan>> = OnceLock::new();
    MODEL.get_or_init(|| load_model().ok()).as_ref()
}

fn load_model() -> TractResult<Plan> {
    tract_onnx::onnx()
        .model_for_read(&mut std::io::Cursor::new(MODEL_ONNX))?
        .with_input_fact(0, f32::fact([1, MELS, WINDOW_FRAMES, 1]).into())?
        .into_optimized()?
        .into_runnable()
}

/// The fractional index of the highest value, from a parabola through it and its two
/// neighbours. The first and last index stay as they are.
fn interpolated_peak(y: &[f32]) -> f64 {
    let x = y
        .iter()
        .enumerate()
        .fold(0, |best, (i, &v)| if v > y[best] { i } else { best });
    if x == 0 || x + 1 == y.len() {
        return x as f64;
    }
    let (a, b, c) = (f64::from(y[x - 1]), f64::from(y[x]), f64::from(y[x + 1]));
    let curvature = a - 2.0 * b + c;
    if curvature == 0.0 {
        return x as f64;
    }
    x as f64 + (a - c) / (2.0 * curvature)
}

/// Kaiser-windowed sinc resampling. The passband reaches 91.3% of the lower Nyquist
/// frequency, like soxr's high-quality setting that librosa uses, and aliases fold only
/// above 5,000 Hz at 11,025 Hz, outside the top mel band. The output has
/// `ceil(len * to / from)` samples, as librosa's `fix_length` gives.
fn resample(input: &[f32], from: u32, to: u32) -> Vec<f32> {
    let out_len = (input.len() as u64 * u64::from(to)).div_ceil(u64::from(from)) as usize;
    if from == to {
        return input.to_vec();
    }
    let ratio = f64::from(to) / f64::from(from);
    // The cutoff and transition, in cycles per input sample.
    let cutoff = 0.5 * ratio.min(1.0);
    let transition = 0.174 * cutoff;
    let attenuation_db = 80.0;
    let beta = 0.1102 * (attenuation_db - 8.7);
    let order = ((attenuation_db - 8.0) / (2.285 * 2.0 * PI * transition)).ceil() as usize;
    let half = order / 2 + 1;
    let taps = 2 * half;

    // Each output sample falls between two input samples. Its fractional position picks one
    // of `phases` precomputed rows of taps; exact for common rates, within 1/1024 of an input
    // sample otherwise.
    let g = gcd(from, to);
    let phases = ((to / g) as usize).min(1024);
    let i0_bessel = bessel_i0(beta);
    let table: Vec<f32> = (0..phases)
        .flat_map(|p| {
            let frac = p as f64 / phases as f64;
            (0..taps).map(move |k| {
                // Distance in input samples from the output position to tap k.
                let t = k as f64 - (half as f64 - 1.0) - frac;
                let x = 2.0 * cutoff * t;
                let sinc = if x == 0.0 {
                    1.0
                } else {
                    (PI * x).sin() / (PI * x)
                };
                let edge = t / half as f64;
                let window = if edge.abs() >= 1.0 {
                    0.0
                } else {
                    bessel_i0(beta * (1.0 - edge * edge).sqrt()) / i0_bessel
                };
                (2.0 * cutoff * sinc * window) as f32
            })
        })
        .collect();

    let step = f64::from(from) / f64::from(to);
    (0..out_len)
        .map(|n| {
            let pos = n as f64 * step;
            let mut base = pos.floor() as isize;
            let mut phase = ((pos - pos.floor()) * phases as f64).round() as usize;
            if phase == phases {
                phase = 0;
                base += 1;
            }
            let row = &table[phase * taps..(phase + 1) * taps];
            let start = base - (half as isize - 1);
            if start >= 0 && start as usize + taps <= input.len() {
                dot(&input[start as usize..start as usize + taps], row)
            } else {
                row.iter()
                    .enumerate()
                    .filter_map(|(k, &h)| {
                        let i = start + k as isize;
                        (i >= 0 && (i as usize) < input.len()).then(|| input[i as usize] * h)
                    })
                    .sum()
            }
        })
        .collect()
}

/// A dot product in eight lanes, which the compiler turns into SIMD.
fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut lanes = [0.0f32; 8];
    let ((a8, a_tail), (b8, b_tail)) = (a.as_chunks::<8>(), b.as_chunks::<8>());
    let tail: f32 = a_tail.iter().zip(b_tail).map(|(x, y)| x * y).sum();
    for (x, y) in a8.iter().zip(b8) {
        for i in 0..8 {
            lanes[i] += x[i] * y[i];
        }
    }
    lanes.iter().sum::<f32>() + tail
}

fn gcd(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

/// The modified Bessel function of the first kind, order 0, for the Kaiser window.
fn bessel_i0(x: f64) -> f64 {
    let (mut sum, mut term, mut k) = (1.0, 1.0, 1.0);
    while term > sum * 1e-12 {
        term *= (x / (2.0 * k)) * (x / (2.0 * k));
        sum += term;
        k += 1.0;
    }
    sum
}

/// Mel spectrogram frames of 11,025 Hz samples, as librosa's `melspectrogram` gives them for
/// tempo-cnn: a centered 1,024-point STFT with zero padding, hop 512, a periodic Hann window,
/// magnitudes with power 1, and 40 Slaney mel bands from 20 to 5,000 Hz.
fn mel_spectrogram(samples: &[f32]) -> Vec<[f32; MELS]> {
    let frames = 1 + samples.len() / HOP;
    let window: Vec<f32> = (0..N_FFT)
        .map(|n| (0.5 - 0.5 * (2.0 * PI * n as f64 / N_FFT as f64).cos()) as f32)
        .collect();
    let filters = mel_filters();
    let fft = FftPlanner::<f32>::new().plan_fft_forward(N_FFT);
    let mut buffer = vec![Complex32::new(0.0, 0.0); N_FFT];
    let mut scratch = vec![Complex32::new(0.0, 0.0); fft.get_inplace_scratch_len()];
    let mut magnitudes = [0.0f32; BINS];
    (0..frames)
        .map(|f| {
            // Frame f is centered on sample f * HOP; samples outside the input are zero.
            let start = (f * HOP) as isize - (N_FFT / 2) as isize;
            for (n, slot) in buffer.iter_mut().enumerate() {
                let i = start + n as isize;
                let sample = if i >= 0 && (i as usize) < samples.len() {
                    samples[i as usize]
                } else {
                    0.0
                };
                *slot = Complex32::new(sample * window[n], 0.0);
            }
            fft.process_with_scratch(&mut buffer, &mut scratch);
            for (m, c) in magnitudes.iter_mut().zip(&buffer) {
                *m = c.norm();
            }
            let mut mel = [0.0f32; MELS];
            for (value, (first_bin, weights)) in mel.iter_mut().zip(&filters) {
                *value = dot(&magnitudes[*first_bin..first_bin + weights.len()], weights);
            }
            mel
        })
        .collect()
}

/// librosa's `filters.mel(sr=11025, n_fft=1024, n_mels=40, fmin=20, fmax=5000)` with the
/// default Slaney scale and Slaney area normalization. Each band is its first FFT bin and
/// its nonzero weights.
fn mel_filters() -> Vec<(usize, Vec<f32>)> {
    let (mel_lo, mel_hi) = (hz_to_mel(FMIN), hz_to_mel(FMAX));
    let edges: Vec<f64> = (0..MELS + 2)
        .map(|i| mel_to_hz(mel_lo + (mel_hi - mel_lo) * i as f64 / (MELS + 1) as f64))
        .collect();
    let bin_hz = |k: usize| k as f64 * f64::from(MODEL_RATE) / N_FFT as f64;
    (0..MELS)
        .map(|band| {
            let (lo, mid, hi) = (edges[band], edges[band + 1], edges[band + 2]);
            let norm = 2.0 / (hi - lo);
            let weights: Vec<(usize, f32)> = (0..BINS)
                .filter_map(|k| {
                    let f = bin_hz(k);
                    let w = ((f - lo) / (mid - lo)).min((hi - f) / (hi - mid)).max(0.0);
                    (w > 0.0).then_some((k, (w * norm) as f32))
                })
                .collect();
            let first = weights.first().map_or(0, |&(k, _)| k);
            (first, weights.into_iter().map(|(_, w)| w).collect())
        })
        .collect()
}

/// The Slaney mel scale: linear below 1,000 Hz, logarithmic above.
fn hz_to_mel(hz: f64) -> f64 {
    let (f_sp, min_log_hz) = (200.0 / 3.0, 1000.0);
    let min_log_mel = min_log_hz / f_sp;
    let logstep = 6.4f64.ln() / 27.0;
    if hz >= min_log_hz {
        min_log_mel + (hz / min_log_hz).ln() / logstep
    } else {
        hz / f_sp
    }
}

fn mel_to_hz(mel: f64) -> f64 {
    let (f_sp, min_log_hz) = (200.0 / 3.0, 1000.0);
    let min_log_mel = min_log_hz / f_sp;
    let logstep = 6.4f64.ln() / 27.0;
    if mel >= min_log_mel {
        min_log_hz * (logstep * (mel - min_log_mel)).exp()
    } else {
        f_sp * mel
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RATE: u32 = 44_100;

    /// `seconds` of 10 ms clicks at `bpm` and `rate`.
    fn clicks_at(bpm: f32, rate: u32, seconds: u32) -> Vec<f32> {
        let period = (f64::from(rate) * 60.0 / f64::from(bpm)).round() as usize;
        let click = rate as usize / 100;
        (0..(rate * seconds) as usize)
            .map(|i| if i % period < click { 0.8 } else { 0.0 })
            .collect()
    }

    #[test]
    fn a_120_bpm_click_track_gives_a_bpm_within_1_of_120() {
        let bpm = estimate_bpm(&clicks_at(120.0, RATE, 30), RATE).expect("a BPM");
        assert!((bpm - 120.0).abs() <= 1.0, "got {bpm}");
    }

    // Expected values come from `tempo -m fcn --interpolate` (tempocnn 0.0.8) on the same
    // signals written as float WAV files.

    #[test]
    fn a_48_khz_click_track_gives_the_bpm_tempo_cnn_gives() {
        let bpm = estimate_bpm(&clicks_at(123.4, 48_000, 40), 48_000).expect("a BPM");
        assert!((bpm - 123.979).abs() <= 0.01, "got {bpm}");
    }

    #[test]
    fn a_clip_shorter_than_one_model_window_gives_the_bpm_tempo_cnn_gives() {
        let bpm = estimate_bpm(&clicks_at(97.0, RATE, 8), RATE).expect("a BPM");
        assert!((bpm - 96.9823).abs() <= 0.01, "got {bpm}");
    }

    #[test]
    fn silence_and_empty_input_give_none() {
        assert_eq!(estimate_bpm(&[], RATE), None);
        assert_eq!(estimate_bpm(&vec![0.0; RATE as usize * 10], RATE), None);
    }
}
