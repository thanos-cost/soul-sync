//! Fill-empty writes: a detected key or detected BPM goes into a file's tags only where that
//! field is an empty field, never over a value the file already has (ADR 0003). The one
//! exception is a BPM field that still holds the exact BPM the app recorded writing earlier.
//!
//! The write never touches the original file. It clones the file into the app's temp folder,
//! edits the clone, flushes it to disk, and only then does the caller rename the clone over the
//! original. A crash or an unplugged disk at any step leaves the original whole.
//!
//! The edit works on the bytes of the tag itself, one module per container: `flac` for the
//! Vorbis comment block, `id3v2` for MP3, AIFF and WAV, `mp4` for `ilst`. It adds the key or BPM
//! entry, or sets an empty one in place, and every other entry, frame, atom and block keeps its
//! bytes and its order. Padding absorbs the size change where there is enough. lofty only
//! probes the format and checks that the file parses: every lofty writer re-encodes the whole
//! tag, which turned TRACKNUMBER "05/39" into "5" plus TRACKTOTAL, moved FLAC blocks, dropped
//! an empty ID3v2 lyrics frame and trailing NULs, and reset MP4 data locales.

use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};

use lofty::config::ParseOptions;
use lofty::error::FileParseError;
use lofty::file::{AudioFile, FileType};
use lofty::flac::FlacFile;
use lofty::iff::aiff::AiffFile;
use lofty::iff::wav::WavFile;
use lofty::mp4::Mp4File;
use lofty::mpeg::MpegFile;
use lofty::probe::Probe;

use crate::file_ops::{clone_into, ensure_temp_dir, full_fsync};
use crate::harmonic::CamelotKey;

mod flac;
mod id3v2;
mod mp4;
mod splice;

/// A clone of a file with the empty fields written, flushed to disk and ready to replace the
/// original. Dropping it without `commit_over` deletes the clone.
#[derive(Debug)]
pub struct PreparedWrite {
    pub temp_path: PathBuf,
    /// The original file's inode, size and mtime when the clone was made. Any difference at
    /// commit means another program replaced the file or edited it in place, and the clone is
    /// stale.
    pub source: SourceStamp,
    /// The key text written, a Camelot key such as "8A".
    pub written_key: Option<String>,
    /// The BPM written, rounded.
    pub written_bpm: Option<u16>,
    committed: bool,
}

/// A file's inode, size and mtime in nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceStamp {
    pub inode: u64,
    pub size_bytes: u64,
    pub mtime_ns: i64,
}

impl SourceStamp {
    pub fn of(meta: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            inode: meta.ino(),
            size_bytes: meta.size(),
            mtime_ns: meta
                .mtime()
                .saturating_mul(1_000_000_000)
                .saturating_add(meta.mtime_nsec()),
        }
    }
}

impl PreparedWrite {
    /// Rename the clone over `target` in one `rename(2)`, which leaves either the old file or
    /// the new one at `target` even if the machine crashes mid-call.
    pub fn commit_over(mut self, target: &Path) -> std::io::Result<()> {
        std::fs::rename(&self.temp_path, target)?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for PreparedWrite {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_file(&self.temp_path);
        }
    }
}

#[derive(Debug)]
pub enum PrepareOutcome {
    Ready(PreparedWrite),
    /// Every field the detected values would go into already holds a value.
    NothingToWrite,
    /// The app cannot write this file: lofty cannot read it, the format has no writer here, or
    /// the temp folder cannot be made or sits on another volume. The values stay in the app
    /// database.
    Unsupported(String),
}

/// Prepare a fill-empty write of `key` and `bpm` into the file at `path`, with the clone in the
/// temp folder `temp_dir`. The key goes in as a Camelot key such as "8A" and the BPM as a
/// rounded integer. `replace_bpm` is the BPM the app recorded writing into the file earlier: a
/// BPM field that still holds exactly that value takes `bpm` as well. Errors are I/O failures,
/// such as a file that vanished.
pub fn prepare_fill_empty(
    path: &Path,
    temp_dir: &Path,
    key: Option<CamelotKey>,
    bpm: Option<f32>,
    replace_bpm: Option<u16>,
) -> Result<PrepareOutcome, String> {
    let wanted = Values {
        key: key.map(|k| k.code()),
        bpm: bpm.and_then(rounded_bpm),
    };
    if wanted.is_empty() {
        return Ok(PrepareOutcome::NothingToWrite);
    }
    let source = SourceStamp::of(
        &std::fs::metadata(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?,
    );

    // Decide from a fresh read of the original, opened read-only.
    let mut original =
        File::open(path).map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    let plan = match fill_empty_fields(&mut original, &wanted, replace_bpm, Mode::Plan) {
        Ok(plan) => plan,
        Err(Refusal::Unsupported(reason)) => return Ok(PrepareOutcome::Unsupported(reason)),
        Err(Refusal::Failed(message)) => return Err(message),
    };
    drop(original);
    if plan.is_empty() {
        return Ok(PrepareOutcome::NothingToWrite);
    }

    if let Err(reason) = ensure_temp_dir(temp_dir, path) {
        return Ok(PrepareOutcome::Unsupported(reason));
    }
    let temp_path = clone_into(path, temp_dir)
        .map_err(|e| format!("clone of {} failed: {e}", path.display()))?;
    let mut prepared = PreparedWrite {
        temp_path,
        source,
        written_key: None,
        written_bpm: None,
        committed: false,
    };

    // Write into the clone, deciding again from the clone's own read.
    let mut clone = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&prepared.temp_path)
        .map_err(|e| format!("cannot open the clone: {e}"))?;
    let written = match fill_empty_fields(&mut clone, &wanted, replace_bpm, Mode::Write) {
        Ok(written) => written,
        Err(Refusal::Unsupported(reason)) => return Ok(PrepareOutcome::Unsupported(reason)),
        Err(Refusal::Failed(message)) => return Err(message),
    };
    if written.is_empty() {
        return Ok(PrepareOutcome::NothingToWrite);
    }
    full_fsync(&clone).map_err(|e| format!("flush of the clone failed: {e}"))?;
    prepared.written_key = written.key;
    prepared.written_bpm = written.bpm;
    Ok(PrepareOutcome::Ready(prepared))
}

/// A key text and a BPM: the values to write, or the values a write put in.
#[derive(Debug, Default)]
struct Values {
    key: Option<String>,
    bpm: Option<u16>,
}

impl Values {
    fn is_empty(&self) -> bool {
        self.key.is_none() && self.bpm.is_none()
    }

    /// The values whose field is empty.
    fn into_empty(self, empty: Empty) -> Values {
        Values {
            key: self.key.filter(|_| empty.key),
            bpm: self.bpm.filter(|_| empty.bpm),
        }
    }

    /// A copy of the values whose field is empty.
    fn for_fields(&self, empty: Empty) -> Values {
        Values {
            key: self.key.clone(),
            bpm: self.bpm,
        }
        .into_empty(empty)
    }
}

/// What a fill-empty write puts in a file: the values, and the byte ranges of the file it
/// replaces to put them in.
struct Edit {
    values: Values,
    splices: Vec<splice::Splice>,
}

impl Edit {
    fn nothing() -> Self {
        Self {
            values: Values::default(),
            splices: Vec::new(),
        }
    }
}

fn as_strs(values: &[String]) -> Vec<&str> {
    values.iter().map(String::as_str).collect()
}

/// Which fields of a file take the values to write: empty fields, and a BPM field that holds
/// the BPM the app wrote earlier.
#[derive(Debug, Clone, Copy)]
struct Empty {
    key: bool,
    bpm: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Read the file and report what a write would put in.
    Plan,
    Write,
}

enum Refusal {
    Unsupported(String),
    Failed(String),
}

/// A BPM as the rounded integer the file gets. None for a BPM that rounds to 0 or is not a
/// number.
fn rounded_bpm(bpm: f32) -> Option<u16> {
    let rounded = bpm.round();
    (rounded.is_finite() && rounded >= 1.0 && rounded <= f32::from(u16::MAX))
        .then_some(rounded as u16)
}

/// A key field is empty when every value it holds is blank. Key text the app cannot parse is
/// not empty and stays in the file.
fn key_values_empty<'a>(mut values: impl Iterator<Item = &'a str>) -> bool {
    values.all(|v| v.trim().is_empty())
}

/// A BPM field is empty when every value it holds is blank or 0, since 0 carries no tempo.
fn bpm_values_empty<'a>(mut values: impl Iterator<Item = &'a str>) -> bool {
    values.all(|v| {
        let text = v.trim();
        text.is_empty() || text.parse::<f32>().is_ok_and(|bpm| bpm == 0.0)
    })
}

/// Whether a BPM field holding `values` takes the BPM `bpm`: when it is empty, or when its
/// values are `replace`, the BPM the app wrote earlier, and `bpm` differs from it.
fn bpm_field_takes(values: &[&str], bpm: Option<u16>, replace: Option<u16>) -> bool {
    let empty = |v: &str| bpm_values_empty(std::iter::once(v));
    let replaceable = |old: u16| {
        values
            .iter()
            .all(|v| empty(v) || v.trim().parse::<f32>().is_ok_and(|n| n == f32::from(old)))
    };
    values.iter().all(|v| empty(v))
        || matches!((replace, bpm), (Some(old), Some(new)) if new != old && replaceable(old))
}

/// Check that lofty reads `file` with its type for the format, find which target fields are
/// empty, and in `Mode::Write` write `wanted` into those fields only. Returns the values
/// written, or in `Mode::Plan` the values a write would put in.
fn fill_empty_fields(
    file: &mut File,
    wanted: &Values,
    replace_bpm: Option<u16>,
    mode: Mode,
) -> Result<Values, Refusal> {
    let file_type = Probe::new(&mut *file)
        .guess_file_type()
        .map_err(|e| Refusal::Failed(format!("probe failed: {e}")))?
        .file_type()
        .ok_or_else(|| Refusal::Unsupported("unknown audio format".to_string()))?;
    file.seek(SeekFrom::Start(0))
        .map_err(|e| Refusal::Failed(format!("seek failed: {e}")))?;
    let options = ParseOptions::new();
    let unreadable =
        |e: FileParseError| Refusal::Unsupported(format!("lofty cannot read the file: {e}"));
    let edit = match file_type {
        FileType::Mpeg => {
            let parsed = MpegFile::read_from(file, options).map_err(unreadable)?;
            id3v2::plan_mpeg(file, parsed.id3v2().is_some(), wanted, replace_bpm)?
        }
        FileType::Aiff => {
            let parsed = AiffFile::read_from(file, options).map_err(unreadable)?;
            id3v2::plan_chunked(file, parsed.id3v2().is_some(), wanted, replace_bpm)?
        }
        FileType::Wav => {
            let parsed = WavFile::read_from(file, options).map_err(unreadable)?;
            id3v2::plan_chunked(file, parsed.id3v2().is_some(), wanted, replace_bpm)?
        }
        FileType::Flac => {
            FlacFile::read_from(file, options).map_err(unreadable)?;
            flac::plan(file, wanted, replace_bpm)?
        }
        FileType::Mp4 => {
            Mp4File::read_from(file, options).map_err(unreadable)?;
            mp4::plan(file, wanted, replace_bpm)?
        }
        other => {
            return Err(Refusal::Unsupported(format!(
                "no fill-empty writer for {other:?} files"
            )))
        }
    };
    if mode == Mode::Write {
        splice::apply(file, edit.splices)
            .map_err(|e| Refusal::Failed(format!("fill-empty write failed: {e}")))?;
    }
    Ok(edit.values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harmonic::KeyMode;
    use std::collections::BTreeMap;
    use std::fs;
    use std::time::{Duration, SystemTime};

    const A_MINOR: CamelotKey = CamelotKey {
        number: 8,
        mode: KeyMode::Minor,
    };

    fn fixture(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../shared/fixtures/tags")
            .join(name)
    }

    /// A temp folder holding a library folder with a copy of `fixture` and an empty temp
    /// folder beside it, on the same volume.
    struct Scene {
        _tmp: tempfile::TempDir,
        file: PathBuf,
        temp_dir: PathBuf,
    }

    fn scene(fixture_name: &str) -> Scene {
        scene_with(fixture_name, &fs::read(fixture(fixture_name)).unwrap())
    }

    /// A scene whose library file is named `name` and holds `bytes`.
    fn scene_with(name: &str, bytes: &[u8]) -> Scene {
        let tmp = tempfile::tempdir().unwrap();
        let library = tmp.path().join("library");
        fs::create_dir_all(&library).unwrap();
        let file = library.join(name);
        fs::write(&file, bytes).unwrap();
        let temp_dir = tmp.path().join(".soulsync-desktop-tmp");
        Scene {
            _tmp: tmp,
            file,
            temp_dir,
        }
    }

    fn write(scene: &Scene, key: Option<CamelotKey>, bpm: Option<f32>) -> PrepareOutcome {
        prepare_fill_empty(&scene.file, &scene.temp_dir, key, bpm, None).unwrap()
    }

    fn ready(outcome: PrepareOutcome) -> PreparedWrite {
        match outcome {
            PrepareOutcome::Ready(prepared) => prepared,
            other => panic!("expected a prepared write, got {other:?}"),
        }
    }

    fn temp_files(scene: &Scene) -> Vec<PathBuf> {
        fs::read_dir(&scene.temp_dir)
            .map(|rd| rd.flatten().map(|e| e.path()).collect())
            .unwrap_or_default()
    }

    // ----- Raw parsers, independent of lofty, for comparing bytes before and after -----

    fn be32(b: &[u8]) -> usize {
        u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize
    }

    fn syncsafe(b: &[u8]) -> usize {
        b.iter()
            .take(4)
            .fold(0, |n, &x| (n << 7) | (x & 0x7f) as usize)
    }

    fn syncsafe_bytes(n: usize) -> [u8; 4] {
        [
            (n >> 21) as u8 & 0x7f,
            (n >> 14) as u8 & 0x7f,
            (n >> 7) as u8 & 0x7f,
            n as u8 & 0x7f,
        ]
    }

    /// An ID3v2 frame with no flags: syncsafe size in version 2.4, plain size in 2.3.
    fn id3_frame(major: u8, id: &str, body: &[u8]) -> Vec<u8> {
        let mut frame = id.as_bytes().to_vec();
        match major {
            4 => frame.extend_from_slice(&syncsafe_bytes(body.len())),
            _ => frame.extend_from_slice(&(body.len() as u32).to_be_bytes()),
        }
        frame.extend_from_slice(&[0, 0]);
        frame.extend_from_slice(body);
        frame
    }

    /// An ID3v2 tag: header with `major` and `flags`, the frames, then `padding` zero bytes.
    fn id3v2_bytes(major: u8, flags: u8, frames: &[Vec<u8>], padding: usize) -> Vec<u8> {
        let body: Vec<u8> = [frames.concat(), vec![0; padding]].concat();
        let mut tag = vec![b'I', b'D', b'3', major, 0, flags];
        tag.extend_from_slice(&syncsafe_bytes(body.len()));
        tag.extend_from_slice(&body);
        tag
    }

    /// An ID3v2 tag's 10-byte header, its frames as raw bytes with their headers, in tag order,
    /// and the length of its padding.
    fn id3_raw(tag: &[u8]) -> (Vec<u8>, Vec<Vec<u8>>, usize) {
        let size = syncsafe(&tag[6..10]);
        let body = &tag[10..10 + size];
        let mut frames = Vec::new();
        let mut i = 0;
        while i + 10 <= body.len() && body[i] != 0 {
            let len = if tag[3] == 4 {
                syncsafe(&body[i + 4..i + 8])
            } else {
                be32(&body[i + 4..i + 8])
            };
            frames.push(body[i..i + 10 + len].to_vec());
            i += 10 + len;
        }
        assert!(body[i..].iter().all(|&b| b == 0), "padding is zero bytes");
        (tag[..10].to_vec(), frames, body.len() - i)
    }

    /// The ID3v2 tag at the start of an MP3 and the bytes after it.
    fn mp3_parts(bytes: &[u8]) -> (&[u8], &[u8]) {
        let end = 10 + syncsafe(&bytes[6..10]);
        (&bytes[..end], &bytes[end..])
    }

    /// The decoded mono samples. symphonia's AIFF reader reads 8 bytes past the end of the
    /// SSND chunk, the next chunk's header, as 4 extra 16-bit samples. For an AIFF this keeps
    /// only the frame count its COMM chunk declares, so a grown ID3 chunk after SSND does not
    /// count as changed audio.
    fn decoded(path: &Path) -> Vec<f32> {
        let mut samples = Vec::new();
        crate::audio_decode::decode_mono(path, &mut |block| samples.extend_from_slice(block))
            .unwrap();
        let bytes = fs::read(path).unwrap();
        if &bytes[..4] == b"FORM" {
            let comm = iff_chunks(&bytes)
                .into_iter()
                .find(|(id, _)| id == "COMM")
                .unwrap()
                .1;
            samples.truncate(be32(&comm[2..6]));
        }
        samples
    }

    // ----- macOS file metadata -----

    fn xattrs(path: &Path) -> BTreeMap<String, Vec<u8>> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c = CString::new(path.as_os_str().as_bytes()).unwrap();
        let mut names = vec![0u8; 4096];
        // SAFETY: buffers outlive the calls and their lengths are passed alongside.
        let len = unsafe { libc::listxattr(c.as_ptr(), names.as_mut_ptr().cast(), names.len(), 0) };
        assert!(len >= 0, "listxattr failed");
        names.truncate(len as usize);
        names
            .split(|&b| b == 0)
            .filter(|n| !n.is_empty())
            .map(|name| {
                let cname = CString::new(name).unwrap();
                let mut value = vec![0u8; 4096];
                let n = unsafe {
                    libc::getxattr(
                        c.as_ptr(),
                        cname.as_ptr(),
                        value.as_mut_ptr().cast(),
                        value.len(),
                        0,
                        0,
                    )
                };
                assert!(n >= 0, "getxattr failed");
                value.truncate(n as usize);
                (String::from_utf8_lossy(name).into_owned(), value)
            })
            .collect()
    }

    fn set_xattr(path: &Path, name: &str, value: &[u8]) {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c = CString::new(path.as_os_str().as_bytes()).unwrap();
        let cname = CString::new(name).unwrap();
        // SAFETY: all pointers are live for the call.
        let rc = unsafe {
            libc::setxattr(
                c.as_ptr(),
                cname.as_ptr(),
                value.as_ptr().cast(),
                value.len(),
                0,
                0,
            )
        };
        assert_eq!(rc, 0, "setxattr failed");
    }

    /// Give a file a Finder tag, a custom xattr and a birth time of 2020-01-02.
    fn add_finder_metadata(path: &Path) -> SystemTime {
        use std::os::macos::fs::FileTimesExt;
        set_xattr(
            path,
            "com.apple.metadata:_kMDItemUserTags",
            b"bplist00\xa1\x01UGreen\n2",
        );
        set_xattr(path, "com.soulsync.test", b"keep me");
        let born = SystemTime::UNIX_EPOCH + Duration::from_secs(1_577_923_200);
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_times(fs::FileTimes::new().set_created(born))
            .unwrap();
        born
    }

    fn birth_time(path: &Path) -> SystemTime {
        fs::metadata(path).unwrap().created().unwrap()
    }

    /// Write key 8A and BPM 123.4 into the scene's file and commit. Checks what every
    /// fill-empty write keeps: decoded PCM, xattrs including a Finder tag, and birth time.
    /// Returns the file's bytes before and after, and the key and BPM written.
    fn write_and_commit(scene: &Scene) -> (Vec<u8>, Vec<u8>, Written) {
        let born = add_finder_metadata(&scene.file);
        let before = fs::read(&scene.file).unwrap();
        let attrs_before = xattrs(&scene.file);
        let pcm_before = decoded(&scene.file);

        let prepared = ready(write(scene, Some(A_MINOR), Some(123.4)));
        let written = (prepared.written_key.clone(), prepared.written_bpm);
        assert_eq!(
            fs::read(&scene.file).unwrap(),
            before,
            "the original is untouched"
        );
        prepared.commit_over(&scene.file).unwrap();

        assert_eq!(decoded(&scene.file), pcm_before, "decoded PCM is equal");
        assert_eq!(xattrs(&scene.file), attrs_before);
        assert_eq!(birth_time(&scene.file), born);
        assert!(temp_files(scene).is_empty(), "the clone became the file");
        (before, fs::read(&scene.file).unwrap(), written)
    }

    /// The key text and BPM a write put in.
    type Written = (Option<String>, Option<u16>);

    /// `write_and_commit` for a file whose key and BPM fields are both empty.
    fn write_8a_123_and_commit(scene: &Scene) -> (Vec<u8>, Vec<u8>) {
        let (before, after, written) = write_and_commit(scene);
        assert_eq!(written, (Some("8A".to_string()), Some(123)));
        (before, after)
    }

    /// The chunks of a RIFF (little-endian sizes) or AIFF (big-endian sizes) file, as
    /// (chunk ID, body).
    fn iff_chunks(bytes: &[u8]) -> Vec<(String, Vec<u8>)> {
        let little = &bytes[..4] == b"RIFF";
        let size = |b: &[u8]| {
            let n = [b[0], b[1], b[2], b[3]];
            (if little {
                u32::from_le_bytes(n)
            } else {
                u32::from_be_bytes(n)
            }) as usize
        };
        let mut chunks = Vec::new();
        let mut i = 12;
        while i + 8 <= bytes.len() {
            let id = String::from_utf8_lossy(&bytes[i..i + 4]).into_owned();
            let len = size(&bytes[i + 4..i + 8]);
            chunks.push((id, bytes[i + 8..i + 8 + len].to_vec()));
            i += 8 + len + (len % 2);
        }
        chunks
    }

    /// A RIFF or AIFF file with the header of `like` and the chunks `chunks`.
    fn iff_file(like: &[u8], chunks: &[(String, Vec<u8>)]) -> Vec<u8> {
        let little = &like[..4] == b"RIFF";
        let size = |n: usize| {
            if little {
                (n as u32).to_le_bytes()
            } else {
                (n as u32).to_be_bytes()
            }
        };
        let mut body = like[8..12].to_vec();
        for (id, data) in chunks {
            body.extend_from_slice(id.as_bytes());
            body.extend_from_slice(&size(data.len()));
            body.extend_from_slice(data);
            if data.len() % 2 == 1 {
                body.push(0);
            }
        }
        [&like[..4], &size(body.len())[..], &body].concat()
    }

    fn is_id3_chunk(id: &str) -> bool {
        id.eq_ignore_ascii_case("id3 ")
    }

    /// The metadata blocks of a FLAC file as (block type, body), and its audio frames.
    fn flac_blocks(bytes: &[u8]) -> (Vec<(u8, Vec<u8>)>, Vec<u8>) {
        assert_eq!(&bytes[..4], b"fLaC");
        let mut blocks = Vec::new();
        let mut i = 4;
        loop {
            let last = bytes[i] & 0x80 != 0;
            let kind = bytes[i] & 0x7f;
            let len = be32(&[0, bytes[i + 1], bytes[i + 2], bytes[i + 3]]);
            blocks.push((kind, bytes[i + 4..i + 4 + len].to_vec()));
            i += 4 + len;
            if last {
                return (blocks, bytes[i..].to_vec());
            }
        }
    }

    const VORBIS_COMMENT: u8 = 4;
    const PADDING: u8 = 1;

    /// The vendor string and fields of a Vorbis comment block.
    fn vorbis_fields(block: &[u8]) -> (String, Vec<String>) {
        let le = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        let vendor_len = le(block);
        let vendor = String::from_utf8_lossy(&block[4..4 + vendor_len]).into_owned();
        let mut i = 4 + vendor_len;
        let count = le(&block[i..]);
        i += 4;
        let mut fields = Vec::new();
        for _ in 0..count {
            let len = le(&block[i..]);
            fields.push(String::from_utf8_lossy(&block[i + 4..i + 4 + len]).into_owned());
            i += 4 + len;
        }
        fields.sort();
        (vendor, fields)
    }

    /// The vendor string and entries of a Vorbis comment block as raw bytes, in block order.
    fn vorbis_entries(block: &[u8]) -> (Vec<u8>, Vec<Vec<u8>>) {
        let le = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        let vendor_len = le(block);
        let vendor = block[4..4 + vendor_len].to_vec();
        let mut i = 4 + vendor_len;
        let count = le(&block[i..]);
        i += 4;
        let mut entries = Vec::new();
        for _ in 0..count {
            let len = le(&block[i..]);
            entries.push(block[i + 4..i + 4 + len].to_vec());
            i += 4 + len;
        }
        assert_eq!(i, block.len(), "no bytes after the last entry");
        (vendor, entries)
    }

    /// A Vorbis comment block body with lengths in little-endian.
    fn vorbis_block(vendor: &[u8], entries: &[&[u8]]) -> Vec<u8> {
        let mut body = (vendor.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(vendor);
        body.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for entry in entries {
            body.extend_from_slice(&(entry.len() as u32).to_le_bytes());
            body.extend_from_slice(entry);
        }
        body
    }

    /// A FLAC file from metadata blocks and audio frames. Only the final block has the last flag.
    fn flac_file(blocks: &[(u8, Vec<u8>)], audio: &[u8]) -> Vec<u8> {
        let mut bytes = b"fLaC".to_vec();
        for (i, (kind, body)) in blocks.iter().enumerate() {
            let last = if i + 1 == blocks.len() { 0x80 } else { 0 };
            bytes.push(last | kind);
            bytes.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
            bytes.extend_from_slice(body);
        }
        bytes.extend_from_slice(audio);
        bytes
    }

    /// The fixture writer_empty.flac with its Vorbis comments replaced by `entries`.
    fn flac_with_entries(vendor: &[u8], entries: &[&[u8]]) -> Vec<u8> {
        let (blocks, audio) = flac_blocks(&fs::read(fixture("writer_empty.flac")).unwrap());
        let blocks: Vec<_> = blocks
            .into_iter()
            .map(|(kind, body)| match kind {
                VORBIS_COMMENT => (kind, vorbis_block(vendor, entries)),
                _ => (kind, body),
            })
            .collect();
        flac_file(&blocks, &audio)
    }

    /// The child atoms of a container atom's body as (type, whole atom bytes).
    fn mp4_children(body: &[u8]) -> Vec<(String, Vec<u8>)> {
        let mut atoms = Vec::new();
        let mut i = 0;
        while i + 8 <= body.len() {
            let len = be32(&body[i..]);
            atoms.push((
                String::from_utf8_lossy(&body[i + 4..i + 8]).into_owned(),
                body[i..i + len].to_vec(),
            ));
            i += len;
        }
        atoms
    }

    fn mp4_child<'a>(atoms: &'a [(String, Vec<u8>)], kind: &str) -> &'a [u8] {
        let atom = &atoms.iter().find(|(k, _)| k == kind).unwrap().1;
        &atom[8..]
    }

    /// The ilst atoms of an MP4 file, and the body of its mdat atom.
    fn mp4_ilst_and_mdat(bytes: &[u8]) -> (Vec<(String, Vec<u8>)>, Vec<u8>) {
        let top = mp4_children(bytes);
        let moov = mp4_children(mp4_child(&top, "moov"));
        let udta = mp4_children(mp4_child(&moov, "udta"));
        // `meta` is a full box: 4 bytes of version and flags come before its children.
        let meta = mp4_children(&mp4_child(&udta, "meta")[4..]);
        let ilst = mp4_children(mp4_child(&meta, "ilst"));
        (ilst, mp4_child(&top, "mdat").to_vec())
    }

    /// The child atoms of the container at `path` (empty: the top level) as (start, end, type),
    /// with offsets in the file.
    fn mp4_children_at(bytes: &[u8], path: &[&str]) -> Vec<(usize, usize, String)> {
        let (mut start, mut end) = (0, bytes.len());
        for kind in path {
            let (s, e, _) = mp4_children_at_range(bytes, start, end)
                .into_iter()
                .find(|(_, _, k)| k == kind)
                .unwrap();
            // `meta` is a full box: 4 bytes of version and flags come before its children.
            start = s + 8 + if *kind == "meta" { 4 } else { 0 };
            end = e;
        }
        mp4_children_at_range(bytes, start, end)
    }

    fn mp4_children_at_range(
        bytes: &[u8],
        start: usize,
        end: usize,
    ) -> Vec<(usize, usize, String)> {
        mp4_children(&bytes[start..end])
            .into_iter()
            .scan(start, |at, (kind, atom)| {
                let s = *at;
                *at += atom.len();
                Some((s, s + atom.len(), kind))
            })
            .collect()
    }

    /// Rename every child atom of type `from` in the container at `path` to `to`.
    fn mp4_rename(bytes: &mut [u8], path: &[&str], from: &str, to: &[u8; 4]) {
        for (start, _, kind) in mp4_children_at(bytes, path) {
            if kind == from {
                bytes[start + 4..start + 8].copy_from_slice(to);
            }
        }
    }

    /// The chunk offsets in the first track's `stco` atom.
    fn mp4_chunk_offsets(bytes: &[u8]) -> Vec<u32> {
        let (start, end, _) = mp4_children_at(bytes, &["moov", "trak", "mdia", "minf", "stbl"])
            .into_iter()
            .find(|(_, _, k)| k == "stco")
            .unwrap();
        let body = &bytes[start + 8..end];
        let count = be32(&body[4..]);
        (0..count)
            .map(|i| be32(&body[8 + 4 * i..]) as u32)
            .collect()
    }

    fn mp4_atom(kind: &[u8], body: &[u8]) -> Vec<u8> {
        let mut atom = ((8 + body.len()) as u32).to_be_bytes().to_vec();
        atom.extend_from_slice(kind);
        atom.extend_from_slice(body);
        atom
    }

    /// An ilst data atom: type indicator, 4 bytes of locale, then the value.
    fn mp4_data(type_code: u32, value: &[u8]) -> Vec<u8> {
        let mut body = type_code.to_be_bytes().to_vec();
        body.extend_from_slice(&[0, 0, 0, 0]);
        body.extend_from_slice(value);
        mp4_atom(b"data", &body)
    }

    fn mp4_full_box(kind: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut body = vec![0, 0, 0, 0];
        body.extend_from_slice(payload);
        mp4_atom(kind, &body)
    }

    #[test]
    fn an_id3v23_mp3_gets_only_tkey_and_tbpm_and_stays_v23_with_audio_xattrs_and_birth_time_kept() {
        let scene = scene("writer_empty_v23.mp3");
        let born = add_finder_metadata(&scene.file);
        let before = fs::read(&scene.file).unwrap();
        let attrs_before = xattrs(&scene.file);
        let pcm_before = decoded(&scene.file);

        let prepared = ready(write(&scene, Some(A_MINOR), Some(123.4)));
        assert_eq!(prepared.written_key.as_deref(), Some("8A"));
        assert_eq!(prepared.written_bpm, Some(123));
        assert_eq!(
            fs::read(&scene.file).unwrap(),
            before,
            "the original is untouched"
        );
        assert!(prepared.temp_path.starts_with(&scene.temp_dir));
        prepared.commit_over(&scene.file).unwrap();

        let after = fs::read(&scene.file).unwrap();
        let (tag_before, audio_before) = mp3_parts(&before);
        let (tag_after, audio_after) = mp3_parts(&after);
        let (header_before, frames_before, _) = id3_raw(tag_before);
        let (header_after, frames_after, _) = id3_raw(tag_after);
        assert_eq!(header_after[3], 3, "ID3v2.3 stays v2.3");
        assert_eq!(
            header_after, header_before,
            "the padding absorbs the new frames"
        );
        let mut expected = frames_before.clone();
        expected.push(id3_frame(3, "TKEY", b"\x008A"));
        expected.push(id3_frame(3, "TBPM", b"\x00123"));
        assert_eq!(
            frames_after, expected,
            "every other frame keeps its bytes and place"
        );
        assert_eq!(audio_after, audio_before, "audio frames are byte-identical");
        assert_eq!(decoded(&scene.file), pcm_before);
        assert_eq!(xattrs(&scene.file), attrs_before);
        assert_eq!(birth_time(&scene.file), born);
        assert!(temp_files(&scene).is_empty(), "the clone became the file");
    }

    #[test]
    fn an_id3v24_mp3_write_keeps_every_other_frame_byte_for_byte_in_order_including_an_empty_lyrics_frame(
    ) {
        let png = [b"\x89PNG\r\n\x1a\n".as_slice(), &[7; 24]].concat();
        let frames_before = vec![
            id3_frame(4, "TIT2", b"\x03Video 1\x00"),
            id3_frame(4, "TPE1", b"\x01\xff\xfeJ\x00F\x00\x00\x00"),
            id3_frame(4, "TRCK", b"\x0005/39\x00"),
            id3_frame(4, "TBPM", b"\x000\x00"),
            // Lyrics with an empty description and empty text, as the real file has.
            id3_frame(4, "USLT", b"\x03XXX\x00"),
            id3_frame(
                4,
                "APIC",
                &[b"\x00image/png\x00\x03\x00".as_slice(), &png].concat(),
            ),
            id3_frame(
                4,
                "GEOB",
                b"\x00application/octet-stream\x00\x00Serato Markers_\x00\x02\x05\x00\x01",
            ),
            id3_frame(
                4,
                "PRIV",
                b"www.native-instruments.de\x00TRAKTOR4\x00\x01\x02",
            ),
            id3_frame(4, "TXXX", b"\x03EnergyLevel\x007\x00"),
            id3_frame(4, "UFID", b"http://musicbrainz.org\x00ab12"),
        ];
        let audio = mp3_parts(&fs::read(fixture("writer_empty_v23.mp3")).unwrap())
            .1
            .to_vec();
        let file = [id3v2_bytes(4, 0, &frames_before, 300), audio].concat();
        let scene = scene_with("track.mp3", &file);

        let (before, after, written) = write_and_commit(&scene);
        assert_eq!(written, (Some("8A".to_string()), Some(123)));
        let (tag_before, audio_before) = mp3_parts(&before);
        let (tag_after, audio_after) = mp3_parts(&after);
        assert_eq!(audio_after, audio_before, "audio frames are byte-identical");
        let (header_before, _, padding_before) = id3_raw(tag_before);
        let (header_after, frames_after, padding_after) = id3_raw(tag_after);
        assert_eq!(header_after, header_before, "version, flags and size stay");
        let mut expected = frames_before.clone();
        // TBPM held 0, an empty field: it takes the BPM where it stands.
        expected[3] = id3_frame(4, "TBPM", b"\x00123");
        expected.push(id3_frame(4, "TKEY", b"\x008A"));
        assert_eq!(frames_after, expected);
        // TBPM grows by 1 byte and TKEY takes 13: a 10-byte header, the encoding and "8A".
        assert_eq!(
            padding_after,
            padding_before - 1 - 13,
            "the padding absorbs the change"
        );
    }

    #[test]
    fn an_id3v2_tag_with_unsynchronisation_an_extended_header_or_a_footer_is_unsupported_and_unchanged(
    ) {
        let audio = mp3_parts(&fs::read(fixture("writer_empty_v23.mp3")).unwrap())
            .1
            .to_vec();
        let title = |major| vec![id3_frame(major, "TIT2", b"\x00Title")];
        for (major, flags, what) in [
            (4, 0x80, "unsynchronisation"),
            (3, 0x80, "unsynchronisation"),
            (3, 0x40, "an extended header"),
            (4, 0x40, "an extended header"),
            (4, 0x10, "a footer"),
        ] {
            let scene = scene_with(
                "track.mp3",
                &[id3v2_bytes(major, flags, &title(major), 64), audio.clone()].concat(),
            );
            let before = fs::read(&scene.file).unwrap();
            let outcome = write(&scene, Some(A_MINOR), Some(123.0));
            assert!(
                matches!(outcome, PrepareOutcome::Unsupported(_)),
                "v2.{major} with {what}: {outcome:?}"
            );
            assert_eq!(
                fs::read(&scene.file).unwrap(),
                before,
                "v2.{major} with {what}"
            );
            assert!(temp_files(&scene).is_empty());
        }
    }

    #[test]
    fn an_mp3_with_two_stacked_id3v2_tags_is_unsupported_and_unchanged() {
        let audio = mp3_parts(&fs::read(fixture("writer_empty_v23.mp3")).unwrap())
            .1
            .to_vec();
        let first = id3v2_bytes(4, 0, &[id3_frame(4, "TIT2", b"\x00Title")], 64);
        let second = id3v2_bytes(4, 0, &[id3_frame(4, "TKEY", b"\x009A")], 64);
        let scene = scene_with("track.mp3", &[first, second, audio].concat());
        let before = fs::read(&scene.file).unwrap();
        let outcome = write(&scene, Some(A_MINOR), Some(123.0));
        assert!(
            matches!(outcome, PrepareOutcome::Unsupported(_)),
            "{outcome:?}"
        );
        assert_eq!(fs::read(&scene.file).unwrap(), before);
        assert!(temp_files(&scene).is_empty());
    }

    #[test]
    fn an_m4a_whose_meta_atom_is_too_short_for_its_version_and_flags_is_unsupported_and_unchanged()
    {
        let mut bytes = fs::read(fixture("writer_empty.m4a")).unwrap();
        let (start, end, _) = mp4_children_at(&bytes, &["moov", "udta"])
            .into_iter()
            .find(|(_, _, kind)| kind == "meta")
            .unwrap();
        // An empty 8-byte meta atom, then a free atom filling the rest, so no size changes.
        let mut replacement = mp4_atom(b"meta", &[]);
        replacement.extend(mp4_atom(b"free", &vec![0; end - start - 16]));
        bytes[start..end].copy_from_slice(&replacement);
        let scene = scene_with("track.m4a", &bytes);
        let before = fs::read(&scene.file).unwrap();
        let outcome = write(&scene, Some(A_MINOR), Some(123.0));
        assert!(
            matches!(outcome, PrepareOutcome::Unsupported(_)),
            "{outcome:?}"
        );
        assert_eq!(fs::read(&scene.file).unwrap(), before);
        assert!(temp_files(&scene).is_empty());
    }

    #[test]
    fn an_m4a_with_a_damaged_64_bit_atom_size_after_moov_is_unsupported_and_unchanged() {
        let mut bytes = fs::read(fixture("writer_empty.m4a")).unwrap();
        bytes.extend_from_slice(&1u32.to_be_bytes());
        bytes.extend_from_slice(b"free");
        bytes.extend_from_slice(&u64::MAX.to_be_bytes());
        let scene = scene_with("track.m4a", &bytes);
        let before = fs::read(&scene.file).unwrap();
        let outcome = write(&scene, Some(A_MINOR), Some(123.0));
        assert!(
            matches!(outcome, PrepareOutcome::Unsupported(_)),
            "{outcome:?}"
        );
        assert_eq!(fs::read(&scene.file).unwrap(), before);
        assert!(temp_files(&scene).is_empty());
    }

    #[test]
    fn aiff_and_wav_get_only_tkey_and_tbpm_in_their_id3_chunk_and_keep_every_other_chunk() {
        for name in ["writer_empty.aiff", "writer_empty.wav"] {
            let scene = scene(name);
            let (before, after) = write_8a_123_and_commit(&scene);
            let (chunks_before, chunks_after) = (iff_chunks(&before), iff_chunks(&after));
            let others = |chunks: &[(String, Vec<u8>)]| {
                chunks
                    .iter()
                    .filter(|(id, _)| !is_id3_chunk(id))
                    .cloned()
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                others(&chunks_after),
                others(&chunks_before),
                "{name}: other chunks"
            );
            let id3 = |chunks: &[(String, Vec<u8>)]| {
                let found: Vec<_> = chunks.iter().filter(|(id, _)| is_id3_chunk(id)).collect();
                assert_eq!(found.len(), 1, "{name}: one ID3 chunk");
                (found[0].0.clone(), id3_raw(&found[0].1))
            };
            let kinds = |chunks: &[(String, Vec<u8>)]| {
                chunks.iter().map(|c| c.0.clone()).collect::<Vec<_>>()
            };
            assert_eq!(
                kinds(&chunks_after),
                kinds(&chunks_before),
                "{name}: chunks keep their order"
            );
            assert_eq!(
                after.len(),
                before.len(),
                "{name}: the padding absorbs the new frames"
            );
            let (chunk_before, (header_before, frames_before, _)) = id3(&chunks_before);
            let (chunk_after, (header_after, frames_after, _)) = id3(&chunks_after);
            assert_eq!(
                chunk_after, chunk_before,
                "{name}: the ID3 chunk keeps its name"
            );
            assert_eq!(header_after[3], 4, "{name}: v2.4 stays v2.4");
            assert_eq!(
                header_after, header_before,
                "{name}: version, flags and size stay"
            );
            let mut expected = frames_before.clone();
            expected.push(id3_frame(4, "TKEY", b"\x008A"));
            expected.push(id3_frame(4, "TBPM", b"\x00123"));
            assert_eq!(
                frames_after, expected,
                "{name}: every other frame keeps its bytes and place"
            );
        }
    }

    #[test]
    fn a_flac_gets_only_initialkey_and_bpm_and_keeps_its_cover_and_every_other_block() {
        let scene = scene("writer_empty.flac");
        let (before, after) = write_8a_123_and_commit(&scene);
        let (blocks_before, audio_before) = flac_blocks(&before);
        let (blocks_after, audio_after) = flac_blocks(&after);
        assert_eq!(audio_after, audio_before, "audio frames are byte-identical");
        let others = |blocks: &[(u8, Vec<u8>)]| {
            blocks
                .iter()
                .filter(|(kind, _)| *kind != VORBIS_COMMENT && *kind != PADDING)
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(
            others(&blocks_after),
            others(&blocks_before),
            "STREAMINFO, PICTURE and the rest"
        );
        assert!(
            others(&blocks_after).iter().any(|(kind, _)| *kind == 6),
            "the cover stays"
        );
        let comments = |blocks: &[(u8, Vec<u8>)]| {
            vorbis_fields(
                &blocks
                    .iter()
                    .find(|(kind, _)| *kind == VORBIS_COMMENT)
                    .unwrap()
                    .1,
            )
        };
        let (vendor_before, mut expected) = comments(&blocks_before);
        let (vendor_after, fields_after) = comments(&blocks_after);
        assert_eq!(vendor_after, vendor_before);
        expected.push("INITIALKEY=8A".to_string());
        expected.push("BPM=123".to_string());
        expected.sort();
        assert_eq!(fields_after, expected);
    }

    #[test]
    fn a_flac_write_changes_only_its_own_entries_and_keeps_every_other_entry_and_block_in_place() {
        // Mixed In Key's base64 KEY field, with the line feed it ends with in real files.
        let mik_key: &[u8] =
            b"KEY=eyJhbGdvcml0aG0iOjk0LCJrZXkiOiI0QSIsInNvdXJjZSI6Im1peGVkaW5rZXkifQ==\n";
        let common: [&[u8]; 4] = [
            b"ALBUM=As Heard On Radio Soulwax Pt. 5",
            b"Title=Elle Et Moi",
            b"TRACKNUMBER=05/39",
            b"Organization=Waxedsoul Recordings;As Heard On Radio Soulwax",
        ];
        type Case<'a> = (Vec<&'a [u8]>, Vec<&'a [u8]>, (Option<&'a str>, Option<u16>));
        let cases: [Case; 3] = [
            // No key and no BPM: both fields go after the last entry.
            (
                [&common[..], &[b"DISCNUMBER=02".as_slice()]].concat(),
                [
                    &common[..],
                    &[b"DISCNUMBER=02".as_slice(), b"INITIALKEY=8A", b"BPM=123"],
                ]
                .concat(),
                (Some("8A"), Some(123)),
            ),
            // Mixed In Key's KEY is a key field, so only BPM goes in.
            (
                [&common[..], &[mik_key]].concat(),
                [&common[..], &[mik_key, b"BPM=123".as_slice()]].concat(),
                (None, Some(123)),
            ),
            // A BPM of 0 takes the new value where it stands, in the field name's own case.
            (
                vec![
                    b"Title=Stars And Bars",
                    b"TRACKNUMBER=02",
                    b"INITIALKEY=G# minor",
                    b"bpm=0",
                    b"DATE=1989",
                ],
                vec![
                    b"Title=Stars And Bars",
                    b"TRACKNUMBER=02",
                    b"INITIALKEY=G# minor",
                    b"bpm=123",
                    b"DATE=1989",
                ],
                (None, Some(123)),
            ),
        ];
        let vendor = b"reference libFLAC 1.2.1 20070917";
        for (entries, expected, (key, bpm)) in cases {
            let scene = scene_with("track.flac", &flac_with_entries(vendor, &entries));
            let (before, after, written) = write_and_commit(&scene);
            assert_eq!(written, (key.map(str::to_string), bpm));
            let (blocks_before, audio_before) = flac_blocks(&before);
            let (blocks_after, audio_after) = flac_blocks(&after);
            assert_eq!(audio_after, audio_before, "audio frames are byte-identical");
            assert_eq!(
                after.len(),
                before.len(),
                "the padding block absorbs the new entries"
            );
            let kinds =
                |blocks: &[(u8, Vec<u8>)]| blocks.iter().map(|(k, _)| *k).collect::<Vec<_>>();
            assert_eq!(
                kinds(&blocks_after),
                kinds(&blocks_before),
                "blocks keep their order"
            );
            for ((kind, body_before), (_, body_after)) in blocks_before.iter().zip(&blocks_after) {
                match *kind {
                    VORBIS_COMMENT => {
                        let (vendor_after, entries_after) = vorbis_entries(body_after);
                        assert_eq!(vendor_after, vendor);
                        let expected: Vec<Vec<u8>> = expected.iter().map(|e| e.to_vec()).collect();
                        assert_eq!(entries_after, expected);
                    }
                    PADDING => assert!(body_after.len() < body_before.len()),
                    _ => assert_eq!(body_after, body_before, "block {kind} is byte-identical"),
                }
            }
        }
    }

    #[test]
    fn a_file_without_a_tag_gets_one_holding_only_the_key_and_bpm_and_keeps_every_other_byte() {
        // FLAC with neither a Vorbis comment block nor padding: a new block goes last.
        let (blocks, audio) = flac_blocks(&fs::read(fixture("writer_empty.flac")).unwrap());
        let blocks: Vec<_> = blocks
            .into_iter()
            .filter(|(k, _)| *k != VORBIS_COMMENT && *k != PADDING)
            .collect();
        let scene = scene_with("track.flac", &flac_file(&blocks, &audio));
        let (_, after) = write_8a_123_and_commit(&scene);
        let mut expected = blocks.clone();
        expected.push((
            VORBIS_COMMENT,
            vorbis_block(b"", &[b"INITIALKEY=8A", b"BPM=123"]),
        ));
        assert_eq!(flac_blocks(&after), (expected, audio), "FLAC");

        // MP3 without an ID3v2 tag: a version 2.4 tag goes first.
        let audio = mp3_parts(&fs::read(fixture("writer_empty_v23.mp3")).unwrap())
            .1
            .to_vec();
        let scene = scene_with("track.mp3", &audio);
        let (_, after) = write_8a_123_and_commit(&scene);
        let tag = id3v2_bytes(
            4,
            0,
            &[
                id3_frame(4, "TKEY", b"\x008A"),
                id3_frame(4, "TBPM", b"\x00123"),
            ],
            0,
        );
        assert_eq!(after, [tag, audio].concat(), "MP3");

        // AIFF and WAV without an ID3 chunk: a chunk named "ID3 " goes last, and the tag in it
        // has an even length, padded with one zero byte here.
        for name in ["writer_empty.aiff", "writer_empty.wav"] {
            let bytes = fs::read(fixture(name)).unwrap();
            let chunks: Vec<_> = iff_chunks(&bytes)
                .into_iter()
                .filter(|(id, _)| !is_id3_chunk(id))
                .collect();
            let scene = scene_with(name, &iff_file(&bytes, &chunks));
            let (_, after) = write_8a_123_and_commit(&scene);
            let mut expected = chunks.clone();
            let tag = id3v2_bytes(
                4,
                0,
                &[
                    id3_frame(4, "TKEY", b"\x008A"),
                    id3_frame(4, "TBPM", b"\x00123"),
                ],
                1,
            );
            expected.push(("ID3 ".to_string(), tag));
            assert_eq!(iff_chunks(&after), expected, "{name}");
            assert_eq!(
                after,
                iff_file(&bytes, &expected),
                "{name}: sizes in the headers"
            );
        }
    }

    #[test]
    fn an_alac_m4a_gets_initialkey_and_tmpo_after_its_last_atom_and_keeps_every_other_atom_in_place(
    ) {
        // Type 1 is UTF-8 text and type 21 a big-endian signed integer, here 2 bytes.
        let initialkey = mp4_atom(
            b"----",
            &[
                mp4_full_box(b"mean", b"com.apple.iTunes"),
                mp4_full_box(b"name", b"initialkey"),
                mp4_data(1, b"8A"),
            ]
            .concat(),
        );
        let tmpo = mp4_atom(b"tmpo", &mp4_data(21, &123u16.to_be_bytes()));
        let mut fixture_bytes = fs::read(fixture("writer_empty.m4a")).unwrap();
        // Give the title's data atom a locale other than 0. The locale follows the 8-byte data
        // atom header and the 4-byte type.
        let (title, _, _) = mp4_children_at(&fixture_bytes, &["moov", "udta", "meta", "ilst"])
            .into_iter()
            .find(|(_, _, kind)| kind.ends_with("nam"))
            .unwrap();
        fixture_bytes[title + 20..title + 24].copy_from_slice(&[0, 0, 0x15, 0xc7]);
        // With every free atom renamed, nothing absorbs the growth: moov grows, the audio
        // after it moves, and the chunk offsets must move with it.
        let mut no_free_space = fixture_bytes.clone();
        mp4_rename(
            &mut no_free_space,
            &["moov", "udta", "meta"],
            "free",
            b"jUNK",
        );
        mp4_rename(&mut no_free_space, &[], "free", b"jUNK");
        // With the ilst atom renamed to free, the file has no ilst and gets a new one.
        let mut no_ilst = fixture_bytes.clone();
        mp4_rename(&mut no_ilst, &["moov", "udta", "meta"], "ilst", b"free");

        for (name, bytes, keeps_ilst, keeps_size) in [
            ("free space after ilst", fixture_bytes, true, true),
            ("no free space", no_free_space, true, false),
            ("no ilst", no_ilst, false, true),
        ] {
            let scene = scene_with("track.m4a", &bytes);
            let (before, after) = write_8a_123_and_commit(&scene);
            let (ilst_after, mdat_after) = mp4_ilst_and_mdat(&after);
            let mut expected = if keeps_ilst {
                mp4_ilst_and_mdat(&before).0
            } else {
                Vec::new()
            };
            expected.push(("----".to_string(), initialkey.clone()));
            expected.push(("tmpo".to_string(), tmpo.clone()));
            assert_eq!(
                ilst_after, expected,
                "{name}: every other atom keeps its bytes and place"
            );
            let mdat_before = mp4_child(&mp4_children(&before), "mdat").to_vec();
            assert_eq!(mdat_after, mdat_before, "{name}: audio is byte-identical");

            let growth = after.len() as i64 - before.len() as i64;
            assert_eq!(growth == 0, keeps_size, "{name}: grew by {growth}");
            let shifted: Vec<u32> = mp4_chunk_offsets(&before)
                .into_iter()
                .map(|offset| (i64::from(offset) + growth) as u32)
                .collect();
            assert_eq!(
                mp4_chunk_offsets(&after),
                shifted,
                "{name}: chunk offsets follow the audio"
            );
            let others = |bytes: &[u8]| -> Vec<Vec<u8>> {
                let moov = mp4_children_at(bytes, &["moov"]);
                moov.iter()
                    .filter(|(_, _, kind)| kind != "udta" && kind != "trak")
                    .map(|(s, e, _)| bytes[*s..*e].to_vec())
                    .collect()
            };
            assert_eq!(
                others(&after),
                others(&before),
                "{name}: mvhd and the rest of moov stay"
            );
        }
    }

    #[test]
    fn a_file_whose_key_and_bpm_fields_hold_values_stays_byte_identical() {
        for name in [
            "golden_tkey_7m_tbpm_124.wav",
            "golden_initialkey_10m_key_gm_bpm_122_5.flac",
            "golden_initialkey_abm_tmpo_126.m4a",
        ] {
            let scene = scene(name);
            let before = fs::read(&scene.file).unwrap();
            let outcome = write(&scene, Some(A_MINOR), Some(123.4));
            assert!(
                matches!(outcome, PrepareOutcome::NothingToWrite),
                "{name}: {outcome:?}"
            );
            assert_eq!(fs::read(&scene.file).unwrap(), before, "{name}");
            assert!(temp_files(&scene).is_empty(), "{name}: no clone left");
        }
    }

    #[test]
    fn a_bpm_field_that_still_holds_the_bpm_the_app_wrote_takes_a_new_bpm_in_every_format() {
        for name in [
            "writer_empty_v23.mp3",
            "writer_empty.aiff",
            "writer_empty.wav",
            "writer_empty.flac",
            "writer_empty.m4a",
        ] {
            let scene = scene(name);
            let replace = |bpm: f32, old: u16| {
                prepare_fill_empty(&scene.file, &scene.temp_dir, None, Some(bpm), Some(old))
                    .unwrap()
            };
            ready(write(&scene, Some(A_MINOR), Some(123.0)))
                .commit_over(&scene.file)
                .unwrap();

            // The same BPM, or a field that holds another value, needs no write.
            assert!(
                matches!(replace(123.4, 123), PrepareOutcome::NothingToWrite),
                "{name}"
            );
            assert!(
                matches!(replace(126.0, 120), PrepareOutcome::NothingToWrite),
                "{name}"
            );

            let prepared = ready(replace(125.6, 123));
            assert_eq!(
                (prepared.written_key.clone(), prepared.written_bpm),
                (None, Some(126))
            );
            prepared.commit_over(&scene.file).unwrap();
            // The field now holds 126, so a write that may replace only 123 leaves it.
            assert!(
                matches!(replace(130.0, 123), PrepareOutcome::NothingToWrite),
                "{name}"
            );
            assert!(
                matches!(replace(130.0, 126), PrepareOutcome::Ready(_)),
                "{name}"
            );
            assert!(matches!(
                write(&scene, None, Some(130.0)),
                PrepareOutcome::NothingToWrite
            ));
            assert!(temp_files(&scene).is_empty(), "{name}: no clone left");
        }
    }

    #[test]
    fn a_bpm_of_0_is_filled_while_mixed_in_keys_key_field_and_unparseable_key_text_stay() {
        // FLAC: Mixed In Key's KEY holds F#m and BPM holds 0. Only BPM changes.
        let flac = scene("golden_mik_key_fsharpm_bpm_0.flac");
        let before = fs::read(&flac.file).unwrap();
        let prepared = ready(write(&flac, Some(A_MINOR), Some(126.6)));
        assert_eq!(
            (prepared.written_key.clone(), prepared.written_bpm),
            (None, Some(127))
        );
        prepared.commit_over(&flac.file).unwrap();
        let comments = |bytes: &[u8]| {
            let (blocks, _) = flac_blocks(bytes);
            vorbis_fields(
                &blocks
                    .into_iter()
                    .find(|(k, _)| *k == VORBIS_COMMENT)
                    .unwrap()
                    .1,
            )
            .1
        };
        let mut expected: Vec<String> = comments(&before)
            .into_iter()
            .map(|f| {
                if f == "BPM=0" {
                    "BPM=127".to_string()
                } else {
                    f
                }
            })
            .collect();
        expected.sort();
        assert_eq!(comments(&fs::read(&flac.file).unwrap()), expected);

        // MP3: TKEY holds "Energy 7", key text the app cannot parse. Only TBPM is added.
        let mp3 = scene("writer_unparseable_key.mp3");
        let before = fs::read(&mp3.file).unwrap();
        let prepared = ready(write(&mp3, Some(A_MINOR), Some(123.4)));
        assert_eq!(
            (prepared.written_key.clone(), prepared.written_bpm),
            (None, Some(123))
        );
        prepared.commit_over(&mp3.file).unwrap();
        let after = fs::read(&mp3.file).unwrap();
        let (_, frames_before, _) = id3_raw(mp3_parts(&before).0);
        let (_, frames_after, _) = id3_raw(mp3_parts(&after).0);
        let mut expected = frames_before.clone();
        expected.push(id3_frame(4, "TBPM", b"\x00123"));
        assert_eq!(frames_after, expected);
    }

    #[test]
    fn nothing_to_write_without_detected_values_and_a_dropped_write_deletes_its_clone() {
        let scene = scene("writer_empty.flac");
        assert!(matches!(
            write(&scene, None, None),
            PrepareOutcome::NothingToWrite
        ));
        assert!(matches!(
            write(&scene, None, Some(0.3)),
            PrepareOutcome::NothingToWrite
        ));

        let before = fs::read(&scene.file).unwrap();
        let prepared = ready(write(&scene, Some(A_MINOR), None));
        assert_eq!(temp_files(&scene), vec![prepared.temp_path.clone()]);
        drop(prepared);
        assert!(temp_files(&scene).is_empty());
        assert_eq!(fs::read(&scene.file).unwrap(), before);
    }

    /// An existing folder on a volume other than the temp folder's. `/dev` is devfs.
    fn folder_on_another_volume(than: &Path) -> PathBuf {
        use std::os::unix::fs::MetadataExt;
        let dev = fs::metadata(than).unwrap().dev();
        let other = PathBuf::from("/dev");
        assert_ne!(
            fs::metadata(&other).unwrap().dev(),
            dev,
            "/dev is its own volume"
        );
        other
    }

    #[test]
    fn a_temp_dir_on_another_volume_or_one_that_cannot_be_made_gives_unsupported() {
        let scene = scene("writer_empty.flac");
        let before = fs::read(&scene.file).unwrap();

        let elsewhere = folder_on_another_volume(&scene.file);
        let outcome =
            prepare_fill_empty(&scene.file, &elsewhere, Some(A_MINOR), Some(123.0), None).unwrap();
        assert!(
            matches!(&outcome, PrepareOutcome::Unsupported(reason) if reason.contains("another volume")),
            "{outcome:?}"
        );

        let locked = scene
            .file
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("locked");
        fs::create_dir(&locked).unwrap();
        fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o555)).unwrap();
        let outcome = prepare_fill_empty(
            &scene.file,
            &locked.join(".soulsync-desktop-tmp"),
            Some(A_MINOR),
            Some(123.0),
            None,
        )
        .unwrap();
        fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        assert!(
            matches!(&outcome, PrepareOutcome::Unsupported(reason) if reason.contains("cannot create")),
            "{outcome:?}"
        );
        assert_eq!(fs::read(&scene.file).unwrap(), before);
    }

    #[test]
    fn a_file_lofty_cannot_parse_is_unsupported_and_stays_unchanged() {
        let scene = scene("writer_empty.flac");
        let broken = scene.file.with_file_name("broken.flac");
        let bytes = [b"fLaC".as_slice(), &[0x80, 0x00, 0x00, 0x05], b"junk!"].concat();
        fs::write(&broken, &bytes).unwrap();
        let outcome =
            prepare_fill_empty(&broken, &scene.temp_dir, Some(A_MINOR), Some(123.0), None).unwrap();
        assert!(
            matches!(outcome, PrepareOutcome::Unsupported(_)),
            "{outcome:?}"
        );
        assert_eq!(fs::read(&broken).unwrap(), bytes);
        assert!(temp_files(&scene).is_empty());
    }
}
