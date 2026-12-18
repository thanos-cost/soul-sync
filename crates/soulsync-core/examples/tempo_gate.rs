//! Measures the tempo-cnn BPM analyzer against stratum-dsp, the analyzer it replaced, for the
//! accuracy gate.
//!
//!     cargo run --release --example tempo_gate -- FILE... > rust.tsv
//!
//! For each file it decodes the whole file with the app's decoder, then runs both BPM
//! analyzers twice: on the whole file, which is what `tempo -m fcn` reads, and on the window
//! the app analyzed before, 180 s from 60 s, or from 0 s in files under 4 minutes. Times cover
//! the BPM estimate only, not the decode. Each analyzer runs once untimed first, so the
//! one-time model load does not count against any track.

use std::path::Path;
use std::time::Instant;

use soulsync_core::analysis::tempo;
use soulsync_core::audio_decode::decode_mono_with_rate;
use stratum_dsp::{analyze_bpm, AnalysisConfig};

/// The body `estimate_bpm` had with stratum-dsp 2.2.0, analyzer ID "stratum-dsp-2.2.0".
fn stratum_bpm(mono: &[f32], sample_rate: u32) -> Option<f32> {
    let mut config = AnalysisConfig::default();
    config.tempo.min_bpm = 70.0;
    config.tempo.max_bpm = 180.0;
    let bpm = analyze_bpm(mono, sample_rate, &config).ok()?.bpm;
    (bpm.is_finite() && bpm > 0.0).then_some(bpm)
}

/// The 180 s window the app analyzed before BPM analyzer ID `tempo-cnn-fcn-onnx-2`.
fn app_window(samples: &[f32], rate: u32) -> &[f32] {
    let seconds = samples.len() as f64 / f64::from(rate);
    let start = if seconds < 240.0 {
        0
    } else {
        60 * rate as usize
    };
    let end = (start + 180 * rate as usize).min(samples.len());
    &samples[start.min(end)..end]
}

fn timed(f: impl Fn() -> Option<f32>) -> (Option<f32>, f64) {
    let start = Instant::now();
    let bpm = f();
    (bpm, start.elapsed().as_secs_f64() * 1000.0)
}

fn show(bpm: Option<f32>) -> String {
    bpm.map_or_else(|| "none".to_string(), |b| format!("{b:.4}"))
}

fn main() {
    let files: Vec<String> = std::env::args().skip(1).collect();
    let warm: Vec<f32> = (0..44_100 * 20)
        .map(|i| if i % 22_050 < 441 { 0.8 } else { 0.0 })
        .collect();
    let _ = tempo::estimate_bpm(&warm, 44_100);
    let _ = stratum_bpm(&warm, 44_100);

    println!(
        "file\tseconds\trate\tcnn_full_bpm\tcnn_full_ms\tcnn_window_bpm\tcnn_window_ms\t\
         stratum_full_bpm\tstratum_full_ms\tstratum_window_bpm\tstratum_window_ms"
    );
    for file in files {
        let mut samples = Vec::new();
        let mut rate = 0;
        if let Err(err) = decode_mono_with_rate(Path::new(&file), &mut |block, block_rate| {
            rate = block_rate;
            samples.extend_from_slice(block);
        }) {
            eprintln!("{file}: {err}");
            continue;
        }
        let window = app_window(&samples, rate);
        let (cnn_full, cnn_full_ms) = timed(|| tempo::estimate_bpm(&samples, rate));
        let (cnn_window, cnn_window_ms) = timed(|| tempo::estimate_bpm(window, rate));
        let (st_full, st_full_ms) = timed(|| stratum_bpm(&samples, rate));
        let (st_window, st_window_ms) = timed(|| stratum_bpm(window, rate));
        let name = Path::new(&file).file_name().unwrap().to_string_lossy();
        println!(
            "{name}\t{:.1}\t{rate}\t{}\t{cnn_full_ms:.1}\t{}\t{cnn_window_ms:.1}\t{}\t{st_full_ms:.1}\t{}\t{st_window_ms:.1}",
            samples.len() as f64 / f64::from(rate),
            show(cnn_full),
            show(cnn_window),
            show(st_full),
            show(st_window),
        );
    }
}
