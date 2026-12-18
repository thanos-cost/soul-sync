//! Dest sentinel module owning the `.soulsync-dest` file inside a dest root.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared before committing this skeleton.
//!
//! 1. Raw-path helpers accepting `&Path` and `&str` UUIDs, coupled directly into `library/mod.rs`.
//!    That shape lets callers pass a share root or an empty UUID string to sentinel functions and
//!    keeps volume checks tangled with library indexing.
//! 2. One dedicated deep module in `soulsync-core` with branded types (`DestRootPath` and
//!    `SentinelUuid`), a typed error enum (`DestSentinelError`), and three focused functions
//!    (`read_sentinel`, `adopt_or_create`, and `is_dest_available`).
//!
//! This module uses shape 2. It depends only on `app_paths` and `file_ops`, keeping the core
//! module graph acyclic while giving `settings`, `library`, and future `Delivery` one owner for
//! `.soulsync-dest`.
//!
//! # On-disk format and invariants
//!
//! `.soulsync-dest` holds a JSON object compatible with `automator/delivery.py`:
//!
//! ```json
//! {
//!   "volume_uuid": "<non-empty string>",
//!   "created_at": "2026-12-06T00:00:00Z"
//! }
//! ```
//!
//! - `adopt_or_create` never overwrites an existing `.soulsync-dest`. A valid existing file is
//!   adopted unchanged. A corrupt or invalid file returns [`DestSentinelError::Corrupt`] without
//!   modifying disk.
//! - When absent, `adopt_or_create` refuses unmounted `/Volumes/<vol>` paths without creating
//!   stub folders, writes a sibling temp file in the dest root, flushes it with
//!   [`crate::file_ops::full_fsync`], moves it into place with
//!   [`crate::file_ops::rename_exclusive`], and flushes the dest root with
//!   [`crate::file_ops::fsync_dir`]. If `rename_exclusive` reports `NameTaken` from a concurrent
//!   writer, it removes the temp file and adopts the winning valid sentinel.
//! - Volume UUID resolution matches `automator/delivery.py`. Under `/Volumes/<vol>` on macOS it
//!   reads the volume UUID via `diskutil info`, and on other paths it generates a UUID v4.
//! - Neutral `/Volumes/<vol>` mount detection lives in [`crate::file_ops`] so `dest_sentinel`
//!   and `library` share one check without depending on each other.

use std::error::Error;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

pub use crate::app_paths::DestRootPath;
use crate::file_ops;

/// Name of the dest sentinel file stored directly inside a dest root.
pub const SENTINEL_FILENAME: &str = ".soulsync-dest";

const TEMP_SENTINEL_PREFIX: &str = ".soulsync-dest.tmp.";
const MAX_SENTINEL_BYTES: u64 = 64 * 1024;

#[derive(Debug, Deserialize)]
struct RawSentinel {
    volume_uuid: Option<String>,
    created_at: Option<String>,
}

#[derive(Debug, Serialize)]
struct SerializedSentinel<'a> {
    volume_uuid: &'a str,
    created_at: &'a str,
}

/// Return the path to `.soulsync-dest` inside `dest_root`.
pub fn sentinel_path(dest_root: &DestRootPath) -> PathBuf {
    dest_root.as_path().join(SENTINEL_FILENAME)
}

/// Non-empty volume UUID recorded inside `.soulsync-dest` and stored in the `settings` table.
///
/// Validated once at creation so empty or whitespace-only strings can never be persisted or
/// compared as a dest sentinel identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SentinelUuid(String);

impl SentinelUuid {
    /// Parse a raw sentinel UUID string, trimming surrounding whitespace and rejecting blank values.
    pub fn parse(raw: &str) -> Result<Self, DestSentinelError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DestSentinelError::EmptyUuid);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for SentinelUuid {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for SentinelUuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Parsed contents of a `.soulsync-dest` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestSentinel {
    pub volume_uuid: SentinelUuid,
    /// RFC 3339 UTC timestamp recorded when the file was created.
    /// Always `Some` for files written by SoulSync or `automator/delivery.py init-dest`.
    /// `None` is accepted on read if a legacy file omits `created_at`.
    pub created_at: Option<String>,
}

/// Outcome of [`adopt_or_create`] on a chosen dest root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SentinelOutcome {
    /// An existing valid `.soulsync-dest` was adopted without writing to disk.
    Adopted(DestSentinel),
    /// No `.soulsync-dest` existed, so a new sentinel was created atomically.
    Created(DestSentinel),
}

impl SentinelOutcome {
    pub fn sentinel(&self) -> &DestSentinel {
        match self {
            Self::Adopted(sentinel) | Self::Created(sentinel) => sentinel,
        }
    }

    pub fn into_sentinel(self) -> DestSentinel {
        match self {
            Self::Adopted(sentinel) | Self::Created(sentinel) => sentinel,
        }
    }
}

/// Typed errors returned by the dest sentinel module.
#[derive(Debug)]
pub enum DestSentinelError {
    /// The dest root sits under `/Volumes/<vol>` and that external volume is not mounted.
    VolumeNotMounted { mount_point: PathBuf, path: PathBuf },
    /// The dest root path does not exist or is not a folder.
    NotADirectory { path: PathBuf },
    /// A sentinel UUID was empty or contained only whitespace.
    EmptyUuid,
    /// `.soulsync-dest` exists on disk, but could not be parsed or had an invalid `volume_uuid`.
    /// The file on disk is left untouched.
    Corrupt { path: PathBuf, reason: String },
    /// Reading the macOS volume UUID via `diskutil info` failed for a mounted external volume.
    VolumeUuidUnavailable {
        mount_point: PathBuf,
        reason: String,
    },
    /// An underlying filesystem call failed.
    Io { path: PathBuf, source: io::Error },
}

impl fmt::Display for DestSentinelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::VolumeNotMounted { mount_point, path } => write!(
                f,
                "external volume {} is not mounted for dest root {}",
                mount_point.display(),
                path.display()
            ),
            Self::NotADirectory { path } => {
                write!(
                    f,
                    "dest root does not exist or is not a folder: {}",
                    path.display()
                )
            }
            Self::EmptyUuid => write!(f, "dest sentinel volume_uuid cannot be empty"),
            Self::Corrupt { path, reason } => {
                write!(f, "corrupt dest sentinel at {}: {reason}", path.display())
            }
            Self::VolumeUuidUnavailable {
                mount_point,
                reason,
            } => write!(
                f,
                "cannot read macOS volume UUID for {}: {reason}",
                mount_point.display()
            ),
            Self::Io { path, source } => {
                write!(
                    f,
                    "dest sentinel I/O failed at {}: {source}",
                    path.display()
                )
            }
        }
    }
}

impl Error for DestSentinelError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::VolumeNotMounted { .. }
            | Self::NotADirectory { .. }
            | Self::EmptyUuid
            | Self::Corrupt { .. }
            | Self::VolumeUuidUnavailable { .. } => None,
        }
    }
}

fn parse_sentinel_bytes(path: &Path, bytes: &[u8]) -> Result<DestSentinel, DestSentinelError> {
    let raw: RawSentinel =
        serde_json::from_slice(bytes).map_err(|err| DestSentinelError::Corrupt {
            path: path.to_path_buf(),
            reason: err.to_string(),
        })?;
    let Some(raw_uuid) = raw.volume_uuid else {
        return Err(DestSentinelError::Corrupt {
            path: path.to_path_buf(),
            reason: "missing volume_uuid".to_string(),
        });
    };
    let volume_uuid = SentinelUuid::parse(&raw_uuid).map_err(|err| DestSentinelError::Corrupt {
        path: path.to_path_buf(),
        reason: err.to_string(),
    })?;
    let created_at = raw
        .created_at
        .map(|ts| ts.trim().to_string())
        .filter(|ts| !ts.is_empty());
    Ok(DestSentinel {
        volume_uuid,
        created_at,
    })
}

fn read_sentinel_file(path: &Path) -> Result<Option<DestSentinel>, DestSentinelError> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DestSentinelError::Io {
                path: path.to_path_buf(),
                source,
            })
        }
    }

    let meta = match fs::metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(DestSentinelError::Corrupt {
                path: path.to_path_buf(),
                reason: "dest sentinel is a dangling symlink".to_string(),
            });
        }
        Err(source) => {
            return Err(DestSentinelError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    if !meta.is_file() {
        return Err(DestSentinelError::Corrupt {
            path: path.to_path_buf(),
            reason: "dest sentinel path exists but is not a regular file".to_string(),
        });
    }
    if meta.len() > MAX_SENTINEL_BYTES {
        return Err(DestSentinelError::Corrupt {
            path: path.to_path_buf(),
            reason: format!("dest sentinel exceeds {MAX_SENTINEL_BYTES} bytes"),
        });
    }

    let bytes = fs::read(path).map_err(|source| DestSentinelError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    parse_sentinel_bytes(path, &bytes).map(Some)
}

fn generate_uuid_v4() -> SentinelUuid {
    let mut bytes = rand::random::<[u8; 16]>();
    // RFC 4122 section 4.4: version 4 and variant 10xx.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let formatted = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    );
    SentinelUuid(formatted)
}

#[cfg(any(target_os = "macos", test))]
fn parse_diskutil_volume_uuid(stdout: &str) -> Option<SentinelUuid> {
    for line in stdout.lines() {
        if let Some(rest) = line.trim_start().strip_prefix("Volume UUID:") {
            if let Ok(uuid) = SentinelUuid::parse(rest) {
                return Some(uuid);
            }
        }
    }
    None
}

#[cfg(target_os = "macos")]
fn read_macos_volume_uuid(mount_point: &Path) -> Result<SentinelUuid, DestSentinelError> {
    let output = std::process::Command::new("/usr/sbin/diskutil")
        .arg("info")
        .arg(mount_point)
        .output()
        .map_err(|err| DestSentinelError::VolumeUuidUnavailable {
            mount_point: mount_point.to_path_buf(),
            reason: format!("failed to invoke diskutil: {err}"),
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(DestSentinelError::VolumeUuidUnavailable {
            mount_point: mount_point.to_path_buf(),
            reason: if stderr.is_empty() {
                format!("diskutil exited with status {}", output.status)
            } else {
                stderr
            },
        });
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_diskutil_volume_uuid(&stdout).ok_or_else(|| DestSentinelError::VolumeUuidUnavailable {
        mount_point: mount_point.to_path_buf(),
        reason: "diskutil info output did not contain a Volume UUID".to_string(),
    })
}

fn resolve_new_volume_uuid(
    dest_root: &DestRootPath,
    canonical_dest: &Path,
) -> Result<SentinelUuid, DestSentinelError> {
    #[cfg(target_os = "macos")]
    {
        if let Some(mount_point) = file_ops::volume_mount_point(canonical_dest) {
            if !file_ops::is_volume_mounted(&mount_point) {
                return Err(DestSentinelError::VolumeNotMounted {
                    mount_point,
                    path: dest_root.as_path().to_path_buf(),
                });
            }
            return read_macos_volume_uuid(&mount_point);
        }
    }
    let _ = (dest_root, canonical_dest);
    Ok(generate_uuid_v4())
}

fn fs_error_to_io(err: file_ops::FsError) -> io::Error {
    match err {
        file_ops::FsError::NameTaken => {
            io::Error::new(io::ErrorKind::AlreadyExists, err.to_string())
        }
        file_ops::FsError::NotFound => io::Error::new(io::ErrorKind::NotFound, err.to_string()),
        file_ops::FsError::PermissionDenied => {
            io::Error::new(io::ErrorKind::PermissionDenied, err.to_string())
        }
        file_ops::FsError::CrossVolume | file_ops::FsError::Other(_) => {
            io::Error::other(err.to_string())
        }
    }
}

/// Read and validate an existing `.soulsync-dest` file inside `dest_root` without writing to disk.
///
/// Returns `Ok(None)` when `dest_root` is on an unmounted `/Volumes/<vol>` volume, when
/// `dest_root` does not exist, or when `.soulsync-dest` is absent. Returns
/// `Err(DestSentinelError::Corrupt { .. })` when `.soulsync-dest` is present but invalid.
pub fn read_sentinel(dest_root: &DestRootPath) -> Result<Option<DestSentinel>, DestSentinelError> {
    if let Some(mount_point) = file_ops::volume_mount_point(dest_root.as_path()) {
        if !file_ops::is_volume_mounted(&mount_point) {
            return Ok(None);
        }
    }

    let meta = match fs::metadata(dest_root.as_path()) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DestSentinelError::Io {
                path: dest_root.as_path().to_path_buf(),
                source,
            });
        }
    };
    if !meta.is_dir() {
        return Err(DestSentinelError::NotADirectory {
            path: dest_root.as_path().to_path_buf(),
        });
    }

    if let Ok(canonical) = fs::canonicalize(dest_root.as_path()) {
        if let Some(mount_point) = file_ops::volume_mount_point(&canonical) {
            if !file_ops::is_volume_mounted(&mount_point) {
                return Ok(None);
            }
        }
    }

    read_sentinel_file(&sentinel_path(dest_root))
}

/// Adopt an existing valid `.soulsync-dest` on `dest_root`, or atomically create a new one when
/// absent. Never overwrites an existing sentinel and never creates stub folders on an unmounted
/// `/Volumes/<vol>` path.
pub fn adopt_or_create(dest_root: &DestRootPath) -> Result<SentinelOutcome, DestSentinelError> {
    if let Some(mount_point) = file_ops::volume_mount_point(dest_root.as_path()) {
        if !file_ops::is_volume_mounted(&mount_point) {
            return Err(DestSentinelError::VolumeNotMounted {
                mount_point,
                path: dest_root.as_path().to_path_buf(),
            });
        }
    }

    let meta = match fs::metadata(dest_root.as_path()) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(DestSentinelError::NotADirectory {
                path: dest_root.as_path().to_path_buf(),
            });
        }
        Err(source) => {
            return Err(DestSentinelError::Io {
                path: dest_root.as_path().to_path_buf(),
                source,
            });
        }
    };
    if !meta.is_dir() {
        return Err(DestSentinelError::NotADirectory {
            path: dest_root.as_path().to_path_buf(),
        });
    }

    let canonical_dest =
        fs::canonicalize(dest_root.as_path()).map_err(|source| DestSentinelError::Io {
            path: dest_root.as_path().to_path_buf(),
            source,
        })?;
    if let Some(mount_point) = file_ops::volume_mount_point(&canonical_dest) {
        if !file_ops::is_volume_mounted(&mount_point) {
            return Err(DestSentinelError::VolumeNotMounted {
                mount_point,
                path: dest_root.as_path().to_path_buf(),
            });
        }
    }

    let final_path = sentinel_path(dest_root);
    if let Some(existing) = read_sentinel_file(&final_path)? {
        return Ok(SentinelOutcome::Adopted(existing));
    }

    let volume_uuid = resolve_new_volume_uuid(dest_root, &canonical_dest)?;
    let created_at = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let payload = SerializedSentinel {
        volume_uuid: volume_uuid.as_str(),
        created_at: &created_at,
    };
    let mut json = serde_json::to_string_pretty(&payload).map_err(|err| DestSentinelError::Io {
        path: final_path.clone(),
        source: io::Error::other(err),
    })?;
    json.push('\n');

    let tmp_name = format!(
        "{TEMP_SENTINEL_PREFIX}{:016x}{:016x}",
        rand::random::<u64>(),
        rand::random::<u64>()
    );
    let tmp_path = dest_root.as_path().join(tmp_name);
    let mut tmp_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .map_err(|source| DestSentinelError::Io {
            path: tmp_path.clone(),
            source,
        })?;

    let write_res = (|| -> io::Result<()> {
        tmp_file.write_all(json.as_bytes())?;
        file_ops::full_fsync(&tmp_file)?;
        Ok(())
    })();
    drop(tmp_file);
    if let Err(source) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(DestSentinelError::Io {
            path: tmp_path,
            source,
        });
    }

    match file_ops::rename_exclusive(&tmp_path, &final_path) {
        Ok(()) => {
            file_ops::fsync_dir(dest_root.as_path()).map_err(|source| DestSentinelError::Io {
                path: dest_root.as_path().to_path_buf(),
                source,
            })?;
            Ok(SentinelOutcome::Created(DestSentinel {
                volume_uuid,
                created_at: Some(created_at),
            }))
        }
        Err(file_ops::FsError::NameTaken) => {
            let _ = fs::remove_file(&tmp_path);
            match read_sentinel_file(&final_path)? {
                Some(existing) => Ok(SentinelOutcome::Adopted(existing)),
                None => Err(DestSentinelError::Io {
                    path: final_path,
                    source: io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "dest sentinel appeared during exclusive rename and then vanished",
                    ),
                }),
            }
        }
        Err(err) => {
            let _ = fs::remove_file(&tmp_path);
            Err(DestSentinelError::Io {
                path: final_path,
                source: fs_error_to_io(err),
            })
        }
    }
}

/// Return `true` only when `dest_root` is mounted (if under `/Volumes/<vol>`), exists as a folder,
/// contains a valid `.soulsync-dest`, and its `volume_uuid` matches `expected_uuid`.
///
/// Never writes to disk. Fails closed (`false`) on missing, mismatched, corrupt, or unreadable
/// sentinels.
pub fn is_dest_available(dest_root: &DestRootPath, expected_uuid: &SentinelUuid) -> bool {
    matches!(
        read_sentinel(dest_root),
        Ok(Some(sentinel)) if sentinel.volume_uuid == *expected_uuid
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    use std::sync::{Arc, Barrier};
    use std::thread;

    #[test]
    fn adopt_or_create_writes_delivery_compatible_sentinel_and_availability_checks_uuid() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest = DestRootPath::from_path(tmp.path().to_path_buf()).expect("dest root");

        assert_eq!(read_sentinel(&dest).expect("absent sentinel"), None);
        let probe_uuid = SentinelUuid::parse("probe-uuid").expect("probe uuid");
        assert!(!is_dest_available(&dest, &probe_uuid));

        let outcome = adopt_or_create(&dest).expect("create sentinel");
        let created = match outcome {
            SentinelOutcome::Created(sentinel) => sentinel,
            SentinelOutcome::Adopted(other) => {
                panic!("expected Created on empty folder, got Adopted({other:?})")
            }
        };

        // Non-/Volumes paths get a 36-char RFC 4122 v4 UUID and RFC 3339 UTC timestamp.
        let uuid_str = created.volume_uuid.as_str();
        assert_eq!(uuid_str.len(), 36, "expected UUID v4, got {uuid_str:?}");
        assert_eq!(
            uuid_str.as_bytes()[14],
            b'4',
            "expected v4 nibble in {uuid_str:?}"
        );
        let ts = created
            .created_at
            .as_deref()
            .expect("created sentinel must record created_at");
        assert!(
            ts.ends_with('Z'),
            "expected UTC RFC 3339 Z suffix, got {ts:?}"
        );
        chrono::DateTime::parse_from_rfc3339(ts).expect("valid RFC 3339 created_at");

        // On-disk JSON matches automator/delivery.py keys and leaves no temp files behind.
        let path = sentinel_path(&dest);
        let raw = fs::read_to_string(&path).expect("read written sentinel");
        assert!(raw.ends_with('\n'), "expected trailing newline");
        let parsed: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&raw).expect("valid JSON object of string fields");
        assert_eq!(parsed.len(), 2);
        assert_eq!(
            parsed.get("volume_uuid").map(String::as_str),
            Some(uuid_str)
        );
        assert_eq!(parsed.get("created_at").map(String::as_str), Some(ts));

        let entries: Vec<String> = fs::read_dir(dest.as_path())
            .expect("read dest dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec![SENTINEL_FILENAME.to_string()]);

        // Round-trip read and availability check.
        assert_eq!(
            read_sentinel(&dest).expect("read back"),
            Some(created.clone())
        );
        assert!(is_dest_available(&dest, &created.volume_uuid));
        assert!(!is_dest_available(&dest, &probe_uuid));

        // Blank UUIDs are rejected at creation.
        assert!(matches!(
            SentinelUuid::parse(""),
            Err(DestSentinelError::EmptyUuid)
        ));
        assert!(matches!(
            SentinelUuid::parse("  \t\n "),
            Err(DestSentinelError::EmptyUuid)
        ));
    }

    #[test]
    fn adopt_or_create_adopts_existing_valid_sentinel_without_overwriting_bytes_or_inode() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest = DestRootPath::from_path(tmp.path().to_path_buf()).expect("dest root");
        let path = sentinel_path(&dest);
        let original = "{\n  \"volume_uuid\": \"EXISTING-VOL-UUID-1234\",\n  \"created_at\": \"2026-01-15T10:20:30Z\",\n  \"extra_field\": true\n}\n";
        fs::write(&path, original).expect("seed existing sentinel");
        let before_ino = fs::metadata(&path).expect("stat before").ino();

        let outcome = adopt_or_create(&dest).expect("adopt existing sentinel");
        let adopted = match outcome {
            SentinelOutcome::Adopted(sentinel) => sentinel,
            SentinelOutcome::Created(other) => {
                panic!("expected Adopted, got Created({other:?})")
            }
        };
        assert_eq!(adopted.volume_uuid.as_str(), "EXISTING-VOL-UUID-1234");
        assert_eq!(adopted.created_at.as_deref(), Some("2026-01-15T10:20:30Z"));
        assert_eq!(fs::read_to_string(&path).expect("read after"), original);
        assert_eq!(fs::metadata(&path).expect("stat after").ino(), before_ino);
        assert!(is_dest_available(&dest, &adopted.volume_uuid));

        // Legacy sentinel without created_at is also adopted unchanged.
        let legacy_tmp = tempfile::tempdir().expect("legacy tempdir");
        let legacy_dest =
            DestRootPath::from_path(legacy_tmp.path().to_path_buf()).expect("legacy dest");
        let legacy_path = sentinel_path(&legacy_dest);
        let legacy_raw = "{\"volume_uuid\": \"LEGACY-UUID\"}";
        fs::write(&legacy_path, legacy_raw).expect("seed legacy sentinel");

        let legacy_outcome = adopt_or_create(&legacy_dest).expect("adopt legacy sentinel");
        assert_eq!(
            legacy_outcome,
            SentinelOutcome::Adopted(DestSentinel {
                volume_uuid: SentinelUuid::parse("LEGACY-UUID").expect("uuid"),
                created_at: None,
            })
        );
        assert_eq!(
            fs::read_to_string(&legacy_path).expect("read legacy"),
            legacy_raw
        );
        assert!(is_dest_available(
            &legacy_dest,
            &SentinelUuid::parse("LEGACY-UUID").expect("uuid")
        ));
    }

    #[test]
    fn concurrent_adopt_or_create_never_overwrites_and_converges_on_one_uuid() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dest = Arc::new(DestRootPath::from_path(tmp.path().to_path_buf()).expect("dest root"));
        let workers = 8;
        let barrier = Arc::new(Barrier::new(workers));

        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let dest = Arc::clone(&dest);
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    adopt_or_create(&dest).expect("concurrent adopt_or_create")
                })
            })
            .collect();

        let outcomes: Vec<SentinelOutcome> = handles
            .into_iter()
            .map(|h| h.join().expect("join worker"))
            .collect();

        let created_count = outcomes
            .iter()
            .filter(|o| matches!(o, SentinelOutcome::Created(_)))
            .count();
        let adopted_count = outcomes
            .iter()
            .filter(|o| matches!(o, SentinelOutcome::Adopted(_)))
            .count();
        assert_eq!(
            created_count, 1,
            "exactly one writer must create the sentinel"
        );
        assert_eq!(adopted_count, workers - 1, "remaining writers must adopt");

        let winner_uuid = outcomes[0].sentinel().volume_uuid.clone();
        for outcome in &outcomes {
            assert_eq!(outcome.sentinel().volume_uuid, winner_uuid);
        }

        let on_disk = read_sentinel(&dest).expect("read winner").expect("present");
        assert_eq!(on_disk.volume_uuid, winner_uuid);
        let entries: Vec<String> = fs::read_dir(dest.as_path())
            .expect("read dest dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec![SENTINEL_FILENAME.to_string()]);
    }

    #[test]
    fn corrupt_or_invalid_sentinel_returns_typed_error_without_clobbering_disk() {
        let bad_payloads: &[(&str, &[u8])] = &[
            ("truncated_json", b"{not valid json"),
            ("json_array", b"[1, 2, 3]"),
            ("missing_uuid", b"{}"),
            ("empty_uuid", b"{\"volume_uuid\": \"   \"}"),
            ("non_string_uuid", b"{\"volume_uuid\": 42}"),
            (
                "non_string_created_at",
                b"{\"volume_uuid\": \"abc\", \"created_at\": 123}",
            ),
            ("binary_garbage", b"\xff\xfe\x00\x01"),
        ];
        let any_uuid = SentinelUuid::parse("abc").expect("uuid");

        for (label, bytes) in bad_payloads {
            let tmp = tempfile::tempdir().expect("tempdir");
            let dest = DestRootPath::from_path(tmp.path().to_path_buf()).expect("dest root");
            let path = sentinel_path(&dest);
            fs::write(&path, bytes).expect("seed corrupt file");

            let read_err = read_sentinel(&dest).unwrap_err();
            assert!(
                matches!(read_err, DestSentinelError::Corrupt { .. }),
                "{label}: expected Corrupt on read, got {read_err:?}"
            );

            let adopt_err = adopt_or_create(&dest).unwrap_err();
            assert!(
                matches!(adopt_err, DestSentinelError::Corrupt { .. }),
                "{label}: expected Corrupt on adopt_or_create, got {adopt_err:?}"
            );

            assert!(
                !is_dest_available(&dest, &any_uuid),
                "{label}: corrupt sentinel must fail closed"
            );
            assert_eq!(
                fs::read(&path).expect("re-read corrupt bytes"),
                *bytes,
                "{label}: corrupt sentinel on disk must not be modified"
            );
        }

        // A directory named .soulsync-dest is also rejected as corrupt without modifying disk.
        let dir_tmp = tempfile::tempdir().expect("dir tempdir");
        let dir_dest = DestRootPath::from_path(dir_tmp.path().to_path_buf()).expect("dir dest");
        let dir_sentinel = sentinel_path(&dir_dest);
        fs::create_dir(&dir_sentinel).expect("create sentinel dir");

        assert!(matches!(
            read_sentinel(&dir_dest),
            Err(DestSentinelError::Corrupt { .. })
        ));
        assert!(matches!(
            adopt_or_create(&dir_dest),
            Err(DestSentinelError::Corrupt { .. })
        ));
        assert!(!is_dest_available(&dir_dest, &any_uuid));
        assert!(dir_sentinel.is_dir());

        // A dangling symlink at .soulsync-dest is rejected as corrupt without being replaced.
        #[cfg(unix)]
        {
            let link_tmp = tempfile::tempdir().expect("link tempdir");
            let link_dest =
                DestRootPath::from_path(link_tmp.path().to_path_buf()).expect("link dest");
            let link_sentinel = sentinel_path(&link_dest);
            let missing_target = link_tmp.path().join("missing-target");
            std::os::unix::fs::symlink(&missing_target, &link_sentinel)
                .expect("create dangling symlink");

            assert!(matches!(
                read_sentinel(&link_dest),
                Err(DestSentinelError::Corrupt { .. })
            ));
            assert!(matches!(
                adopt_or_create(&link_dest),
                Err(DestSentinelError::Corrupt { .. })
            ));
            assert!(!is_dest_available(&link_dest, &any_uuid));
            assert!(fs::symlink_metadata(&link_sentinel)
                .expect("dangling symlink preserved")
                .file_type()
                .is_symlink());
        }
    }

    #[test]
    fn missing_or_non_directory_dest_root_is_refused_without_creating_folders() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let any_uuid = SentinelUuid::parse("any-uuid").expect("uuid");

        let missing_path = tmp.path().join("does-not-exist").join("nested");
        let missing_dest = DestRootPath::from_path(missing_path.clone()).expect("missing dest");
        assert_eq!(read_sentinel(&missing_dest).expect("missing read"), None);
        let err = adopt_or_create(&missing_dest).unwrap_err();
        assert!(
            matches!(err, DestSentinelError::NotADirectory { ref path } if path == &missing_path),
            "got {err:?}"
        );
        assert!(!missing_path.exists());
        assert!(!is_dest_available(&missing_dest, &any_uuid));

        let file_path = tmp.path().join("not-a-dir");
        fs::write(&file_path, b"file").expect("seed regular file");
        let file_dest = DestRootPath::from_path(file_path.clone()).expect("file dest");
        assert!(matches!(
            read_sentinel(&file_dest),
            Err(DestSentinelError::NotADirectory { ref path }) if path == &file_path
        ));
        assert!(matches!(
            adopt_or_create(&file_dest),
            Err(DestSentinelError::NotADirectory { ref path }) if path == &file_path
        ));
        assert!(!is_dest_available(&file_dest, &any_uuid));
    }

    #[test]
    fn unmounted_volumes_path_is_refused_without_creating_stub_directories() {
        let any_uuid = SentinelUuid::parse("any-uuid").expect("uuid");
        let cases = [
            "/Volumes/soulsync-test-unmounted-volume/Music/SoulseekSync",
            "/tmp/../Volumes/soulsync-test-unmounted-volume/Music/SoulseekSync",
        ];

        for raw in cases {
            let dest = DestRootPath::parse(raw).expect("dest root");
            assert_eq!(read_sentinel(&dest).expect("unmounted read"), None);
            assert!(!is_dest_available(&dest, &any_uuid));
            let err = adopt_or_create(&dest).unwrap_err();
            assert!(
                matches!(
                    err,
                    DestSentinelError::VolumeNotMounted { ref mount_point, .. }
                        if mount_point == Path::new("/Volumes/soulsync-test-unmounted-volume")
                ),
                "{raw}: expected VolumeNotMounted, got {err:?}"
            );
            assert!(
                !Path::new("/Volumes/soulsync-test-unmounted-volume").exists(),
                "must never create stub folders under /Volumes"
            );
        }
    }

    #[test]
    fn parses_diskutil_volume_uuid_ignoring_other_uuid_lines() {
        let sample = "\
   Device Identifier:         disk4s1
   Disk / Partition UUID:     11111111-1111-1111-1111-111111111111
   APFS Snapshot UUID:        22222222-2222-2222-2222-222222222222
   Volume UUID:               859E16B9-BF57-448D-B422-1D254D76D173
   Snapshot UUID:             33333333-3333-3333-3333-333333333333
";
        assert_eq!(
            parse_diskutil_volume_uuid(sample),
            Some(SentinelUuid::parse("859E16B9-BF57-448D-B422-1D254D76D173").expect("uuid"))
        );
        assert_eq!(
            parse_diskutil_volume_uuid("   Disk / Partition UUID:     1111\n"),
            None
        );
        assert_eq!(parse_diskutil_volume_uuid("   Volume UUID:   \n"), None);
    }
}
