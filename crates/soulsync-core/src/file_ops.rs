//! macOS file primitives for folder changes: an exclusive mkdir and an exclusive rename that
//! refuse instead of replacing, and the legacy setup's folder name rules, ported byte for byte
//! from `shared/soulsync_core/track_id.py`.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use unicase::UniCase;
use unicode_normalization::UnicodeNormalization;

/// The longest file or folder name APFS stores, in UTF-8 bytes.
const MAX_SEGMENT_BYTES: usize = 255;

/// Why the file system refused a create or rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsError {
    /// Something already uses the name, including a name that differs only by case on a
    /// case-insensitive volume.
    NameTaken,
    CrossVolume,
    NotFound,
    PermissionDenied,
    Other(String),
}

impl From<io::Error> for FsError {
    fn from(err: io::Error) -> Self {
        match err.raw_os_error() {
            Some(libc::EEXIST) | Some(libc::ENOTEMPTY) => FsError::NameTaken,
            Some(libc::EXDEV) => FsError::CrossVolume,
            Some(libc::ENOENT) => FsError::NotFound,
            Some(libc::EACCES) | Some(libc::EPERM) => FsError::PermissionDenied,
            _ => FsError::Other(err.to_string()),
        }
    }
}

impl fmt::Display for FsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FsError::NameTaken => write!(f, "That name is already taken"),
            FsError::CrossVolume => write!(f, "The target is on another volume"),
            FsError::NotFound => write!(f, "The folder is no longer on disk"),
            FsError::PermissionDenied => write!(f, "macOS denied permission"),
            FsError::Other(message) => write!(f, "{message}"),
        }
    }
}

/// Create one folder. Fails with `NameTaken` when anything already uses the path.
pub fn create_dir_exclusive(path: &Path) -> Result<(), FsError> {
    std::fs::create_dir(path).map_err(FsError::from)
}

/// Rename `from` to `to` with `renamex_np(RENAME_EXCL)`, which refuses instead of replacing
/// an existing file or folder. On a case-insensitive volume it also refuses a name that
/// differs only by case from another entry, and allows a case-only rename of `from` itself.
#[cfg(target_os = "macos")]
pub fn rename_exclusive(from: &Path, to: &Path) -> Result<(), FsError> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = |p: &Path| {
        CString::new(p.as_os_str().as_bytes())
            .map_err(|_| FsError::Other("path holds a NUL byte".to_string()))
    };
    let (from_c, to_c) = (c_path(from)?, c_path(to)?);
    // SAFETY: both pointers come from live NUL-terminated CStrings.
    let rc = unsafe { libc::renamex_np(from_c.as_ptr(), to_c.as_ptr(), libc::RENAME_EXCL) };
    if rc == 0 {
        Ok(())
    } else {
        Err(FsError::from(io::Error::last_os_error()))
    }
}

#[cfg(not(target_os = "macos"))]
pub fn rename_exclusive(_from: &Path, _to: &Path) -> Result<(), FsError> {
    Err(FsError::Other("exclusive rename needs macOS".to_string()))
}

/// Characters Python's `re` `\s` matches once control characters are already spaces.
fn is_python_space(c: char) -> bool {
    c.is_whitespace()
}

/// The legacy setup's rules for one file or folder name: NFC, forbidden characters to `-`,
/// control characters to a space, whitespace runs to one space, dot runs to one dot, no
/// leading dot or space, no trailing dot or space, at most 255 UTF-8 bytes. Returns an empty
/// string when nothing is left, where Python would return its fallback.
pub fn sanitize_segment(name: &str) -> String {
    let mut s = String::with_capacity(name.len());
    let mut prev: Option<char> = None;
    for c in name.nfc() {
        let mapped = match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '-',
            '\u{0}'..='\u{1f}' | '\u{7f}' => ' ',
            c if is_python_space(c) => ' ',
            c => c,
        };
        if (mapped == ' ' || mapped == '.') && prev == Some(mapped) {
            continue;
        }
        s.push(mapped);
        prev = Some(mapped);
    }

    let mut s = trim_dots_and_spaces(&s).to_string();
    if s.len() > MAX_SEGMENT_BYTES {
        let mut end = MAX_SEGMENT_BYTES;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
        s = trim_dots_and_spaces(&s).to_string();
    }
    s
}

fn trim_dots_and_spaces(s: &str) -> &str {
    s.trim_matches(|c| c == '.' || c == ' ')
}

/// The key two folder names collide by: the NFC casefold, as in Python's `folder_key`.
pub fn folder_key(name: &str) -> String {
    let nfc: String = name.nfc().collect();
    UniCase::new(nfc.as_str()).to_folded_case()
}

/// The app's temp folder name at the mount point of non-boot volumes, outside every container
/// mount, the Soulseek share and both automator cleanup roots. Its files never use the automator's
/// `.soulsync.tmp.` prefix.
pub const DESKTOP_TEMP_DIR_NAME: &str = ".soulsync-desktop-tmp";

/// Subfolder inside `$TMPDIR` used for boot-volume fill-empty clones when the data folder
/// override sits on another volume.
pub const BOOT_FALLBACK_TEMP_DIR_NAME: &str = "soulsync-desktop-tmp";

const DEFAULT_FALLBACK_TMPDIR: &str = "/tmp";

/// Opaque identifier of a mounted filesystem volume (`st_dev` on Unix).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VolumeId(pub u64);

/// Inputs to the pure fill-empty write temp folder selection rule [`resolve_desktop_temp_dir`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TempDirInputs<'a> {
    /// Volume that holds the target file or library root.
    pub file_volume: VolumeId,
    /// Mount point of the volume that holds the target file or library root.
    pub file_mount: &'a Path,
    /// Resolved durable data folder (`AppPaths::data_dir`).
    pub data_dir: &'a Path,
    /// Volume that holds `data_dir`, or `None` when `data_dir` is unavailable.
    pub data_dir_volume: Option<VolumeId>,
    /// Volume identity of the macOS boot volume.
    pub boot_volume: VolumeId,
    /// Value of `$TMPDIR`, when set.
    pub tmpdir: Option<&'a Path>,
}

/// Pure selection rule for the fill-empty write temp folder:
///
/// 1. Target on the boot volume and data folder on the boot volume: `<data_dir>/tmp`.
/// 2. Target on the boot volume and data folder on another volume (or unavailable):
///    `$TMPDIR/soulsync-desktop-tmp`, falling back to `/tmp/soulsync-desktop-tmp` when `$TMPDIR`
///    is unset, blank, or relative.
/// 3. Target on any other volume: `<mount>/.soulsync-desktop-tmp`.
///
/// Performs no filesystem I/O. Callers must still pass the chosen folder to [`ensure_temp_dir`],
/// which creates it when absent and verifies it sits on the same volume as the target file.
pub fn resolve_desktop_temp_dir(inputs: TempDirInputs<'_>) -> PathBuf {
    if inputs.file_volume == inputs.boot_volume {
        if inputs.data_dir_volume == Some(inputs.boot_volume)
            && !inputs.data_dir.as_os_str().is_empty()
        {
            return crate::app_paths::AppPaths::temp_dir_in(inputs.data_dir);
        }
        let base =
            usable_tmpdir(inputs.tmpdir).unwrap_or_else(|| Path::new(DEFAULT_FALLBACK_TMPDIR));
        return base.join(BOOT_FALLBACK_TEMP_DIR_NAME);
    }
    inputs.file_mount.join(DESKTOP_TEMP_DIR_NAME)
}

fn usable_tmpdir(tmpdir: Option<&Path>) -> Option<&Path> {
    let dir = tmpdir?;
    if dir.as_os_str().is_empty() || !dir.is_absolute() {
        return None;
    }
    if dir.to_str().is_some_and(|s| s.trim().is_empty()) {
        return None;
    }
    Some(dir)
}

/// `clonefile` flag that copies the ACL too, from the macOS SDK header `sys/clonefile.h`.
#[cfg(target_os = "macos")]
const CLONE_ACL: u32 = 0x0004;

#[cfg(target_os = "macos")]
fn c_path(path: &Path) -> io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path holds a NUL byte"))
}

#[cfg(target_os = "macos")]
fn statfs_mount_point(path: &Path) -> io::Result<PathBuf> {
    use std::ffi::CStr;
    use std::os::unix::ffi::OsStrExt;

    let c = c_path(path)?;
    // SAFETY: `c` is a live NUL-terminated string and `stat` is a zeroed out-parameter.
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(c.as_ptr(), &mut stat) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the kernel NUL-terminates `f_mntonname`.
    let mount = unsafe { CStr::from_ptr(stat.f_mntonname.as_ptr()) };
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(mount.to_bytes())))
}

#[cfg(target_os = "macos")]
fn boot_volume_id() -> io::Result<VolumeId> {
    use std::os::unix::fs::MetadataExt;

    let meta = std::fs::metadata("/System/Volumes/Data").or_else(|_| std::fs::metadata("/"))?;
    Ok(VolumeId(meta.dev()))
}

/// The app's fill-empty write temp folder for `path`, given the app's resolved `data_dir`
/// (`AppPaths::data_dir`).
///
/// Queries the OS for the file's volume and mount point, the boot volume, the data folder's
/// volume, and `$TMPDIR`, then delegates to the pure rule [`resolve_desktop_temp_dir`].
#[cfg(target_os = "macos")]
pub fn desktop_temp_dir(path: &Path, data_dir: &Path) -> io::Result<PathBuf> {
    use std::os::unix::fs::MetadataExt;

    let file_volume = VolumeId(std::fs::metadata(path)?.dev());
    let file_mount = statfs_mount_point(path)?;
    let boot_volume = boot_volume_id()?;
    let data_dir_volume = std::fs::metadata(data_dir)
        .ok()
        .filter(|meta| meta.is_dir())
        .map(|meta| VolumeId(meta.dev()));
    let tmpdir_env = std::env::var_os("TMPDIR");
    let tmpdir = tmpdir_env.as_deref().map(Path::new);

    Ok(resolve_desktop_temp_dir(TempDirInputs {
        file_volume,
        file_mount: &file_mount,
        data_dir,
        data_dir_volume,
        boot_volume,
        tmpdir,
    }))
}

#[cfg(not(target_os = "macos"))]
pub fn desktop_temp_dir(_path: &Path, _data_dir: &Path) -> io::Result<PathBuf> {
    Err(io::Error::other("the desktop temp folder needs macOS"))
}

/// Make the temp folder `dir` when it is missing, and check that it sits on the same volume as
/// `file`, since a rename across volumes fails. The error says why the folder cannot be used.
pub fn ensure_temp_dir(dir: &Path, file: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let file_meta =
        std::fs::metadata(file).map_err(|err| format!("cannot read {}: {err}", file.display()))?;

    if std::fs::symlink_metadata(dir).is_err() {
        if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            if let Ok(parent_meta) = std::fs::metadata(parent) {
                if parent_meta.dev() != file_meta.dev() {
                    return Err(format!(
                        "temp folder {} is on another volume than {}",
                        dir.display(),
                        file.display()
                    ));
                }
            }
        }
        match std::fs::create_dir(dir) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(format!(
                    "cannot create temp folder {}: {err}",
                    dir.display()
                ))
            }
        }
    }

    let dir_meta = std::fs::symlink_metadata(dir)
        .map_err(|err| format!("cannot read temp folder {}: {err}", dir.display()))?;
    if !dir_meta.is_dir() {
        return Err(format!("temp folder {} is not a folder", dir.display()));
    }
    if dir_meta.dev() != file_meta.dev() {
        return Err(format!(
            "temp folder {} is on another volume than {}",
            dir.display(),
            file.display()
        ));
    }
    Ok(())
}

/// Clone `src` into the folder `dir` under a new random name with `clonefile(CLONE_ACL)`. The
/// clone shares data blocks with `src` and keeps its extended attributes, Finder tags,
/// timestamps including birth time, mode and ACL.
#[cfg(target_os = "macos")]
pub fn clone_into(src: &Path, dir: &Path) -> io::Result<std::path::PathBuf> {
    let ext = src
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| format!(".{e}"))
        .unwrap_or_default();
    let dst = dir.join(format!("fill-{:016x}{ext}", rand::random::<u64>()));
    let (src_c, dst_c) = (c_path(src)?, c_path(&dst)?);
    // SAFETY: both pointers come from live NUL-terminated CStrings.
    if unsafe { libc::clonefile(src_c.as_ptr(), dst_c.as_ptr(), CLONE_ACL) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(dst)
}

#[cfg(not(target_os = "macos"))]
pub fn clone_into(_src: &Path, _dir: &Path) -> io::Result<std::path::PathBuf> {
    Err(io::Error::other("clonefile needs macOS"))
}

/// Move `path` into the macOS Trash with `NSFileManager trashItemAtURL`, the call Finder's
/// Move to Trash uses, so the user can put it back. It never deletes the file. Returns where
/// the file landed, such as `~/.Trash/name` or `/Volumes/External/.Trashes/501/name`.
#[cfg(target_os = "macos")]
pub fn move_to_trash(path: &Path) -> Result<std::path::PathBuf, FsError> {
    use objc2_foundation::{NSFileManager, NSString, NSURL};

    std::fs::symlink_metadata(path)?;
    let url = NSURL::fileURLWithPath(&NSString::from_str(&path.to_string_lossy()));
    let mut landed = None;
    NSFileManager::defaultManager()
        .trashItemAtURL_resultingItemURL_error(&url, Some(&mut landed))
        .map_err(|err| match err.code() {
            // NSFileNoSuchFileError and NSFileWriteNoPermissionError.
            4 => FsError::NotFound,
            513 => FsError::PermissionDenied,
            _ => FsError::Other(err.localizedDescription().to_string()),
        })?;
    landed
        .and_then(|url| url.path())
        .map(|p| std::path::PathBuf::from(p.to_string()))
        .ok_or_else(|| FsError::Other("macOS did not say where the file went".to_string()))
}

#[cfg(not(target_os = "macos"))]
pub fn move_to_trash(_path: &Path) -> Result<std::path::PathBuf, FsError> {
    Err(FsError::Other("the Trash needs macOS".to_string()))
}

/// Flush a file all the way to the disk's platters or flash with `F_FULLFSYNC`, which plain
/// `fsync` does not do on macOS.
#[cfg(target_os = "macos")]
pub fn full_fsync(file: &std::fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: the descriptor belongs to a live `File`.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
pub fn full_fsync(file: &std::fs::File) -> io::Result<()> {
    file.sync_all()
}

/// Flush a folder's entries, so a rename inside it survives a power cut.
pub fn fsync_dir(dir: &Path) -> io::Result<()> {
    full_fsync(&std::fs::File::open(dir)?)
}

/// Extract `/Volumes/<vol>` when `path` is an absolute path under macOS `/Volumes`, collapsing
/// lexical `.` and `..` segments before checking the prefix.
pub fn volume_mount_point(path: &Path) -> Option<std::path::PathBuf> {
    use std::ffi::OsStr;
    use std::path::Component;

    if !path.is_absolute() {
        return None;
    }

    let mut segments: Vec<&OsStr> = Vec::new();
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir => {
                segments.pop();
            }
            Component::Normal(segment) => segments.push(segment),
            Component::Prefix(_) => return None,
        }
    }

    let first = segments.first()?;
    let second = segments.get(1)?;
    let is_volumes = if cfg!(target_os = "macos") {
        first
            .to_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("Volumes"))
    } else {
        *first == OsStr::new("Volumes")
    };
    if is_volumes {
        Some(std::path::PathBuf::from("/Volumes").join(second))
    } else {
        None
    }
}

/// Return `true` only when the `/Volumes/<vol>` mount point for `path` (or `path` itself when
/// outside `/Volumes`) exists as a directory with a distinct `st_dev` from `/`.
///
/// Rejects missing volumes and local stub folders left on the boot volume when an external volume
/// is unplugged.
#[cfg(unix)]
pub fn is_volume_mounted(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    let root_dev = match std::fs::metadata("/") {
        Ok(meta) => meta.dev(),
        Err(_) => return false,
    };
    let mount_point = volume_mount_point(path).unwrap_or_else(|| path.to_path_buf());
    match std::fs::metadata(&mount_point) {
        Ok(meta) => meta.is_dir() && meta.dev() != root_dev,
        Err(_) => false,
    }
}

#[cfg(not(unix))]
pub fn is_volume_mounted(path: &Path) -> bool {
    let mount_point = volume_mount_point(path).unwrap_or_else(|| path.to_path_buf());
    mount_point.is_dir()
}

/// Delete the files directly inside the temp folder `dir` that have not changed for
/// `max_age`, judged by their status change time, which `clonefile` sets to the moment of the
/// clone. Returns how many it deleted. A missing folder deletes nothing.
pub fn remove_stale_temp_files(dir: &Path, max_age: std::time::Duration) -> usize {
    use std::os::unix::fs::MetadataExt;

    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let mut removed = 0;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else { continue };
        if meta.is_file()
            && now.saturating_sub(meta.ctime()) >= max_age.as_secs() as i64
            && std::fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::io;
    use std::path::Path;

    #[derive(Debug, Deserialize)]
    struct Vector {
        name: String,
        input: String,
        expected: String,
    }

    #[derive(Debug, Deserialize)]
    struct Fixtures {
        sanitise_segment: Vec<Vector>,
        folder_key: Vec<Vector>,
    }

    #[test]
    fn sanitize_segment_and_folder_key_match_the_shared_python_vectors() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../shared/fixtures/sanitise_vectors.json");
        let raw = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let fixtures: Fixtures = serde_json::from_str(&raw).expect("valid fixture JSON");
        assert!(fixtures.sanitise_segment.len() >= 20);
        assert!(fixtures.folder_key.len() >= 5);

        for v in &fixtures.sanitise_segment {
            assert_eq!(
                sanitize_segment(&v.input),
                v.expected,
                "sanitize vector '{}'",
                v.name
            );
        }
        for v in &fixtures.folder_key {
            assert_eq!(
                folder_key(&v.input),
                v.expected,
                "folder key vector '{}'",
                v.name
            );
        }
    }

    #[test]
    fn os_errors_map_to_name_taken_cross_volume_not_found_permission_denied_or_other() {
        let cases = [
            (libc::EEXIST, FsError::NameTaken),
            (libc::ENOTEMPTY, FsError::NameTaken),
            (libc::EXDEV, FsError::CrossVolume),
            (libc::ENOENT, FsError::NotFound),
            (libc::EACCES, FsError::PermissionDenied),
            (libc::EPERM, FsError::PermissionDenied),
        ];
        for (errno, expected) in cases {
            assert_eq!(FsError::from(io::Error::from_raw_os_error(errno)), expected);
        }
        assert!(matches!(
            FsError::from(io::Error::from_raw_os_error(libc::EIO)),
            FsError::Other(_)
        ));
    }

    #[test]
    fn exclusive_create_and_rename_refuse_to_replace_and_allow_a_case_only_rename() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let warmup = tmp.path().join("warmup");
        create_dir_exclusive(&warmup).unwrap();
        std::fs::write(warmup.join("a.wav"), b"a").unwrap();
        assert_eq!(create_dir_exclusive(&warmup), Err(FsError::NameTaken));

        // An empty folder is never replaced, which plain rename(2) would do.
        let empty = tmp.path().join("empty");
        create_dir_exclusive(&empty).unwrap();
        assert_eq!(rename_exclusive(&warmup, &empty), Err(FsError::NameTaken));
        assert!(warmup.join("a.wav").is_file());
        assert!(empty.is_dir());

        let missing = tmp.path().join("missing");
        assert_eq!(
            rename_exclusive(&missing, &tmp.path().join("x")),
            Err(FsError::NotFound)
        );

        rename_exclusive(&warmup, &tmp.path().join("Warmup")).unwrap();
        let names: Vec<String> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n != "empty")
            .collect();
        assert_eq!(names, vec!["Warmup".to_string()]);
        assert!(tmp.path().join("Warmup").join("a.wav").is_file());
    }

    #[test]
    fn resolve_desktop_temp_dir_covers_all_three_volume_branches_and_tmpdir_fallbacks() {
        let boot = VolumeId(100);
        let external = VolumeId(200);
        let other_external = VolumeId(300);

        let boot_data_dir =
            Path::new("/Users/tester/Library/Application Support/com.soulsync.desktop");
        let off_volume_data_dir = Path::new("/Volumes/ExternalData/test-data/run1");
        let system_tmpdir = Path::new("/var/folders/ab/cd/T/");

        // Branch 1: target file on boot volume + data folder on boot volume -> <data_dir>/tmp.
        assert_eq!(
            resolve_desktop_temp_dir(TempDirInputs {
                file_volume: boot,
                file_mount: Path::new("/System/Volumes/Data"),
                data_dir: boot_data_dir,
                data_dir_volume: Some(boot),
                boot_volume: boot,
                tmpdir: Some(system_tmpdir),
            }),
            PathBuf::from("/Users/tester/Library/Application Support/com.soulsync.desktop/tmp")
        );

        // Branch 2: target file on boot volume + data folder on another volume -> $TMPDIR/soulsync-desktop-tmp.
        assert_eq!(
            resolve_desktop_temp_dir(TempDirInputs {
                file_volume: boot,
                file_mount: Path::new("/System/Volumes/Data"),
                data_dir: off_volume_data_dir,
                data_dir_volume: Some(external),
                boot_volume: boot,
                tmpdir: Some(system_tmpdir),
            }),
            PathBuf::from("/var/folders/ab/cd/T/soulsync-desktop-tmp")
        );

        // Branch 2 also applies when the data folder's volume cannot be read.
        assert_eq!(
            resolve_desktop_temp_dir(TempDirInputs {
                file_volume: boot,
                file_mount: Path::new("/System/Volumes/Data"),
                data_dir: off_volume_data_dir,
                data_dir_volume: None,
                boot_volume: boot,
                tmpdir: Some(Path::new("/var/folders/ab/cd/T")),
            }),
            PathBuf::from("/var/folders/ab/cd/T/soulsync-desktop-tmp")
        );

        // Branch 2 falls back to /tmp/soulsync-desktop-tmp when $TMPDIR is absent, blank, or relative.
        for bad_tmpdir in [
            None,
            Some(Path::new("")),
            Some(Path::new("   ")),
            Some(Path::new("relative/tmp")),
        ] {
            assert_eq!(
                resolve_desktop_temp_dir(TempDirInputs {
                    file_volume: boot,
                    file_mount: Path::new("/System/Volumes/Data"),
                    data_dir: off_volume_data_dir,
                    data_dir_volume: Some(external),
                    boot_volume: boot,
                    tmpdir: bad_tmpdir,
                }),
                PathBuf::from("/tmp/soulsync-desktop-tmp"),
                "bad tmpdir {bad_tmpdir:?}"
            );
        }

        // Branch 3: target file on any non-boot volume -> <mount>/.soulsync-desktop-tmp,
        // regardless of which volume holds the data folder.
        for data_vol in [Some(boot), Some(external), Some(other_external), None] {
            assert_eq!(
                resolve_desktop_temp_dir(TempDirInputs {
                    file_volume: external,
                    file_mount: Path::new("/Volumes/MusicDrive"),
                    data_dir: boot_data_dir,
                    data_dir_volume: data_vol,
                    boot_volume: boot,
                    tmpdir: Some(system_tmpdir),
                }),
                PathBuf::from("/Volumes/MusicDrive/.soulsync-desktop-tmp"),
                "data_vol {data_vol:?}"
            );
        }
    }

    #[test]
    fn ensure_temp_dir_creates_same_volume_folder_idempotently_and_rejects_invalid_or_cross_volume_targets(
    ) {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let tmp = tempfile::tempdir().unwrap();
        let audio = tmp.path().join("track.wav");
        std::fs::write(&audio, b"audio").unwrap();

        // Creates missing folder on the same volume and succeeds when called again.
        let same_vol = tmp.path().join("tmp");
        assert!(!same_vol.exists());
        ensure_temp_dir(&same_vol, &audio).unwrap();
        assert!(same_vol.is_dir());
        ensure_temp_dir(&same_vol, &audio).unwrap();

        // Refuses a regular file or symlink at the temp folder path.
        let regular_file = tmp.path().join("not-a-dir");
        std::fs::write(&regular_file, b"x").unwrap();
        let file_err = ensure_temp_dir(&regular_file, &audio).unwrap_err();
        assert!(file_err.contains("not a folder"), "{file_err}");

        let link_path = tmp.path().join("link-to-dir");
        symlink(&same_vol, &link_path).unwrap();
        let link_err = ensure_temp_dir(&link_path, &audio).unwrap_err();
        assert!(link_err.contains("not a folder"), "{link_err}");

        // Refuses an existing folder on another volume (/dev is devfs).
        let other_vol_err = ensure_temp_dir(Path::new("/dev"), &audio).unwrap_err();
        assert!(other_vol_err.contains("another volume"), "{other_vol_err}");

        // Refuses a missing temp folder whose parent sits on another volume before creating it.
        let other_vol_child = Path::new("/dev/soulsync-desktop-tmp-should-not-create");
        let other_vol_child_err = ensure_temp_dir(other_vol_child, &audio).unwrap_err();
        assert!(
            other_vol_child_err.contains("another volume"),
            "{other_vol_child_err}"
        );

        // Missing target audio file fails without creating the temp folder.
        let missing_audio = tmp.path().join("missing.wav");
        let uncreated_tmp = tmp.path().join("should-stay-absent");
        let missing_err = ensure_temp_dir(&uncreated_tmp, &missing_audio).unwrap_err();
        assert!(missing_err.contains("cannot read"), "{missing_err}");
        assert!(!uncreated_tmp.exists());

        // Unwritable same-volume parent reports creation failure.
        let locked = tmp.path().join("locked");
        std::fs::create_dir(&locked).unwrap();
        std::fs::set_permissions(&locked, PermissionsExt::from_mode(0o555)).unwrap();
        let locked_err = ensure_temp_dir(&locked.join("tmp"), &audio).unwrap_err();
        std::fs::set_permissions(&locked, PermissionsExt::from_mode(0o755)).unwrap();
        assert!(locked_err.contains("cannot create"), "{locked_err}");
    }

    #[test]
    fn desktop_temp_dir_applies_the_boot_volume_rule_on_real_volumes_without_external_drives() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        std::fs::create_dir(&data_dir).unwrap();

        // Branch 1: boot-volume path + boot-volume data folder -> <data_dir>/tmp.
        assert_eq!(
            desktop_temp_dir(tmp.path(), &data_dir).unwrap(),
            data_dir.join("tmp")
        );

        // Branch 2: boot-volume path + off-volume data folder (/dev is devfs, read-only stat)
        // -> $TMPDIR/soulsync-desktop-tmp (or /tmp/soulsync-desktop-tmp if $TMPDIR is absent).
        let expected_tmpdir = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .filter(|p| {
                !p.as_os_str().is_empty()
                    && p.is_absolute()
                    && p.to_str().is_none_or(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| PathBuf::from("/tmp"));
        assert_eq!(
            desktop_temp_dir(tmp.path(), Path::new("/dev")).unwrap(),
            expected_tmpdir.join(BOOT_FALLBACK_TEMP_DIR_NAME)
        );

        // Branch 3: non-boot volume path (/dev/null is devfs) -> <mount>/.soulsync-desktop-tmp.
        assert_eq!(
            desktop_temp_dir(Path::new("/dev/null"), &data_dir).unwrap(),
            Path::new("/dev/.soulsync-desktop-tmp")
        );
    }

    #[test]
    fn moving_to_the_trash_keeps_the_file_recoverable_in_the_macos_trash() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("soulsync-trash-test.wav");
        std::fs::write(&file, b"audio").unwrap();

        let trashed = move_to_trash(&file).unwrap();

        // Remove the test file from the Trash before asserting, so a failure leaves nothing.
        let bytes = std::fs::read(&trashed);
        let _ = std::fs::remove_file(&trashed);
        assert!(!file.exists());
        assert!(
            trashed.components().any(|c| c.as_os_str() == ".Trash"),
            "{}",
            trashed.display()
        );
        assert_eq!(bytes.unwrap(), b"audio");
        assert_eq!(move_to_trash(&file), Err(FsError::NotFound));
    }

    #[test]
    fn volume_mount_point_extracts_external_volume_root_and_normalizes_dot_segments() {
        assert_eq!(
            volume_mount_point(Path::new("/Volumes/MusicDrive/SoulseekSync")),
            Some(std::path::PathBuf::from("/Volumes/MusicDrive"))
        );
        assert_eq!(
            volume_mount_point(Path::new("/Volumes/MusicDrive")),
            Some(std::path::PathBuf::from("/Volumes/MusicDrive"))
        );
        assert_eq!(
            volume_mount_point(Path::new("/tmp/../Volumes/Ghost/Music")),
            Some(std::path::PathBuf::from("/Volumes/Ghost"))
        );
        assert_eq!(
            volume_mount_point(Path::new("/Volumes/./Ghost/a/../b")),
            Some(std::path::PathBuf::from("/Volumes/Ghost"))
        );
        assert_eq!(volume_mount_point(Path::new("/Volumes")), None);
        assert_eq!(volume_mount_point(Path::new("/Volumes/Ghost/..")), None);
        assert_eq!(volume_mount_point(Path::new("/Users/test/Music")), None);
        assert_eq!(volume_mount_point(Path::new("Volumes/Ghost/Music")), None);
        #[cfg(target_os = "macos")]
        assert_eq!(
            volume_mount_point(Path::new("/volumes/Ghost/Music")),
            Some(std::path::PathBuf::from("/Volumes/Ghost"))
        );
    }

    #[test]
    fn is_volume_mounted_rejects_unmounted_volumes_and_boot_volume_folders() {
        assert!(!is_volume_mounted(Path::new(
            "/Volumes/soulsync-test-unmounted-volume/Music"
        )));
        assert!(!is_volume_mounted(Path::new(
            "/Volumes/soulsync-test-unmounted-volume"
        )));

        let tmp = tempfile::tempdir().unwrap();
        assert!(!is_volume_mounted(tmp.path()));
        assert!(!is_volume_mounted(Path::new("/")));
    }
}
