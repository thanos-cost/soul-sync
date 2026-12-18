//! Pinned slskd helper release manifest and SHA-256 verification.
//!
//! `webapp/src-tauri/slskd-manifest.json` is the single source of truth read by
//! both this module and `scripts/prepare-slskd.sh`.

use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use sha2::{Digest, Sha256};

const EMBEDDED_MANIFEST_JSON: &str = include_str!("slskd-manifest.json");
const STREAM_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlskdManifest {
    pub version: String,
    pub asset: String,
    pub url: String,
    pub sha256: String,
    pub binary_sha256: String,
    pub license_sha256: String,
    pub codesign_identifier: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlskdManifestError {
    InvalidManifest(String),
    HashMismatch {
        label: String,
        expected: String,
        actual: String,
    },
    Io {
        path: PathBuf,
        message: String,
    },
}

impl fmt::Display for SlskdManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidManifest(message) => write!(f, "invalid slskd manifest: {message}"),
            Self::HashMismatch {
                label,
                expected,
                actual,
            } => write!(f, "{label} has sha256 {actual}, expected {expected}"),
            Self::Io { path, message } => {
                write!(f, "failed to read {}: {message}", path.display())
            }
        }
    }
}

impl std::error::Error for SlskdManifestError {}

impl SlskdManifest {
    pub fn pinned() -> Result<Self, SlskdManifestError> {
        Self::parse(EMBEDDED_MANIFEST_JSON)
    }

    pub fn parse(json: &str) -> Result<Self, SlskdManifestError> {
        let manifest = serde_json::from_str::<Self>(json)
            .map_err(|err| SlskdManifestError::InvalidManifest(err.to_string()))?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn verify_archive_bytes(&self, bytes: &[u8]) -> Result<(), SlskdManifestError> {
        let actual = format!("{:x}", Sha256::digest(bytes));
        check_hash(&self.asset, &self.sha256, actual)
    }

    pub fn verify_archive_file(&self, path: &Path) -> Result<(), SlskdManifestError> {
        let mut file = File::open(path).map_err(|err| io_error(path, err))?;
        let mut hasher = Sha256::new();
        let mut buffer = [0u8; STREAM_BUFFER_BYTES];
        loop {
            let read = file.read(&mut buffer).map_err(|err| io_error(path, err))?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        let actual = format!("{:x}", hasher.finalize());
        check_hash(&self.asset, &self.sha256, actual)
    }

    fn validate(&self) -> Result<(), SlskdManifestError> {
        require_non_empty("version", &self.version)?;
        require_non_empty("asset", &self.asset)?;
        require_non_empty("codesign_identifier", &self.codesign_identifier)?;
        if !self.url.starts_with("https://") {
            return Err(SlskdManifestError::InvalidManifest(format!(
                "url must use https://, got {:?}",
                self.url
            )));
        }
        validate_sha256_hex("sha256", &self.sha256)?;
        validate_sha256_hex("binary_sha256", &self.binary_sha256)?;
        validate_sha256_hex("license_sha256", &self.license_sha256)?;
        Ok(())
    }
}

fn check_hash(label: &str, expected: &str, actual: String) -> Result<(), SlskdManifestError> {
    if actual == expected {
        Ok(())
    } else {
        Err(SlskdManifestError::HashMismatch {
            label: label.to_string(),
            expected: expected.to_string(),
            actual,
        })
    }
}

fn io_error(path: &Path, err: io::Error) -> SlskdManifestError {
    SlskdManifestError::Io {
        path: path.to_path_buf(),
        message: err.to_string(),
    }
}

fn require_non_empty(field: &str, value: &str) -> Result<(), SlskdManifestError> {
    if value.trim().is_empty() {
        Err(SlskdManifestError::InvalidManifest(format!(
            "{field} must not be empty"
        )))
    } else {
        Ok(())
    }
}

fn validate_sha256_hex(field: &str, value: &str) -> Result<(), SlskdManifestError> {
    let valid = value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if valid {
        Ok(())
    } else {
        Err(SlskdManifestError::InvalidManifest(format!(
            "{field} must be 64 lowercase hex characters, got {value:?}"
        )))
    }
}
