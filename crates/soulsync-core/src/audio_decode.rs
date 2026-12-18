//! Streaming symphonia decode to mono `f32`, shared by waveforms and analysis.
//!
//! Each frame becomes the average of its channels. Non-finite samples count as silence.

use std::fs::File;
use std::io::ErrorKind;
use std::path::Path;

use symphonia::core::audio::SampleBuffer;
use symphonia::core::codecs::{DecoderOptions, CODEC_TYPE_NULL};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::Hint;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeInfo {
    pub sample_rate: u32,
    pub frames: u64,
}

/// Decode `path` once and hand mono samples to `sink`, one decoded block at a time.
///
/// Returns an error when the file has no decodable audio or yields zero frames.
pub fn decode_mono(path: &Path, sink: &mut dyn FnMut(&[f32])) -> Result<DecodeInfo, String> {
    decode_mono_with_rate(path, &mut |block, _sample_rate| sink(block))
}

/// `decode_mono`, with each block's sample rate passed alongside it. Analysis needs the rate
/// before the first block, and the codec parameters do not always give it.
pub fn decode_mono_with_rate(
    path: &Path,
    sink: &mut dyn FnMut(&[f32], u32),
) -> Result<DecodeInfo, String> {
    let file = File::open(path).map_err(|e| format!("open failed: {e}"))?;
    let mss = MediaSourceStream::new(Box::new(file), Default::default());

    let mut hint = Hint::new();
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        hint.with_extension(&ext.to_ascii_lowercase());
    }

    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            mss,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .map_err(|e| format!("probe failed: {e}"))?;

    let mut format = probed.format;

    let track = format
        .default_track()
        .filter(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        .or_else(|| {
            format
                .tracks()
                .iter()
                .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        })
        .ok_or_else(|| "no decodable audio track found".to_string())?;

    let track_id = track.id;
    let codec_params = track.codec_params.clone();

    let mut decoder = symphonia::default::get_codecs()
        .make(&codec_params, &DecoderOptions::default())
        .map_err(|e| format!("decoder init failed: {e}"))?;

    let mut sample_rate = codec_params.sample_rate.unwrap_or(0);
    let mut total_frames: u64 = 0;
    let mut sample_buf: Option<SampleBuffer<f32>> = None;
    let mut mono: Vec<f32> = Vec::new();

    loop {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymphoniaError::IoError(err)) if err.kind() == ErrorKind::UnexpectedEof => break,
            Err(SymphoniaError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(_) => break,
        };

        if packet.track_id() != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            Err(SymphoniaError::DecodeError(_)) => continue,
            Err(SymphoniaError::IoError(err)) if err.kind() == ErrorKind::UnexpectedEof => break,
            Err(SymphoniaError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(e) => return Err(format!("decode error: {e}")),
        };

        let spec = *decoded.spec();
        let channels = spec.channels.count().max(1);
        let frames = decoded.frames();
        if frames == 0 {
            continue;
        }
        sample_rate = spec.rate;

        let needed_samples = decoded.capacity() * channels;
        let needs_alloc = match &sample_buf {
            Some(buf) => buf.capacity() < needed_samples,
            None => true,
        };
        if needs_alloc {
            sample_buf = Some(SampleBuffer::<f32>::new(decoded.capacity() as u64, spec));
        }

        let buf = sample_buf.as_mut().expect("sample buffer initialized");
        buf.copy_interleaved_ref(decoded);
        let interleaved = buf.samples();

        mono.clear();
        if channels == 1 {
            mono.extend(
                interleaved
                    .iter()
                    .map(|&s| if s.is_finite() { s } else { 0.0 }),
            );
        } else {
            let inv_ch = 1.0f32 / (channels as f32);
            mono.extend(interleaved.chunks_exact(channels).map(|frame| {
                let sum: f32 = frame.iter().filter(|s| s.is_finite()).sum();
                sum * inv_ch
            }));
        }

        total_frames += mono.len() as u64;
        sink(&mono, sample_rate);
    }

    if total_frames == 0 {
        return Err("audio stream contained zero decoded frames".to_string());
    }

    Ok(DecodeInfo {
        sample_rate,
        frames: total_frames,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sink_receives_every_frame_of_golden_wav_and_info_reports_rate_and_frames() {
        let wav_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures/waveform_golden.wav");

        let mut received = 0u64;
        let info = decode_mono(&wav_path, &mut |block| received += block.len() as u64)
            .unwrap_or_else(|e| panic!("decode failed for {}: {e}", wav_path.display()));

        // waveform_golden.wav is 1.6 s of mono audio at 16 kHz.
        assert_eq!(received, 25_600);
        assert_eq!(
            info,
            DecodeInfo {
                sample_rate: 16_000,
                frames: 25_600
            }
        );
    }
}
