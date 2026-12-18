//! Spawn environment builder for the supervised slskd helper (`slskd 0.26.2`).
//!
//! Builds the child environment strictly from an empty map plus the ten variables SoulSync
//! controls, then applies them after `Command::env_clear()` so no inherited `SLSKD_*` variable
//! from the parent shell can leak into slskd.
//!
//! All secret values arrive through [`SlskdLaunchCredentials`] (and [`SlskdApiKey`]) or are
//! generated per launch with [`SlskdWebPassword::generate`], redact themselves in [`fmt::Debug`],
//! and omit `Display`, `Serialize`, and `Deserialize`.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::process::Command;

use rand::rngs::OsRng;
use rand::RngCore;
use soulsync_core::app_paths::AppPaths;
use soulsync_core::secrets::SecretValue;
use soulsync_sync::settings::{SlskdApiKey, SlskdLaunchCredentials};

use super::{SlskdPathError, SlskdPaths};

/// Environment variable names passed to the supervised `slskd` process.
pub const ENV_SLSKD_APP_DIR: &str = "SLSKD_APP_DIR";
pub const ENV_SLSKD_HEADLESS: &str = "SLSKD_HEADLESS";
pub const ENV_SLSKD_SLSK_USERNAME: &str = "SLSKD_SLSK_USERNAME";
pub const ENV_SLSKD_SLSK_PASSWORD: &str = "SLSKD_SLSK_PASSWORD";
pub const ENV_SLSKD_API_KEY: &str = "SLSKD_API_KEY";
pub const ENV_SLSKD_PASSWORD: &str = "SLSKD_PASSWORD";
pub const ENV_DOTNET_BUNDLE_EXTRACT_BASE_DIR: &str = "DOTNET_BUNDLE_EXTRACT_BASE_DIR";

/// .NET garbage collector settings from slskd's own Docker image, without its 2 GiB heap hard
/// limit. The published binary's runtime config turns server GC on, which keeps one heap per core
/// and let the helper grow past 600 MB. The environment variable wins over the runtime config.
pub const ENV_DOTNET_GC_SERVER: &str = "DOTNET_gcServer";
pub const ENV_DOTNET_GC_CONCURRENT: &str = "DOTNET_gcConcurrent";
pub const ENV_DOTNET_GC_CONSERVE_MEMORY: &str = "DOTNET_GCConserveMemory";

const WEB_PASSWORD_RANDOM_BYTES: usize = 16; // 32 lowercase hex characters
const WEB_PASSWORD_MAX_LEN: usize = 255;
const DEFAULT_SLSKD_WEB_PASSWORD: &str = "slskd";

/// Typed errors returned when building the slskd spawn environment or per-launch web password.
///
/// Neither `Display` nor `Debug` ever emits a secret value.
#[derive(Debug)]
pub enum SlskdEnvError {
    /// The resolved data folder path failed validation.
    InvalidDataFolder(SlskdPathError),
    /// A supplied per-launch `SLSKD_PASSWORD` violated slskd 0.26.2 or SoulSync rules.
    InvalidWebPassword(&'static str),
    /// Generating cryptographically random bytes from the operating system failed.
    RandomGenerationFailed(String),
}

impl From<SlskdPathError> for SlskdEnvError {
    fn from(source: SlskdPathError) -> Self {
        Self::InvalidDataFolder(source)
    }
}

impl fmt::Display for SlskdEnvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDataFolder(source) => {
                write!(f, "invalid data folder for slskd environment: {source}")
            }
            Self::InvalidWebPassword(reason) => {
                write!(f, "invalid slskd web password: {reason}")
            }
            Self::RandomGenerationFailed(reason) => {
                write!(f, "failed to generate random slskd web password: {reason}")
            }
        }
    }
}

impl Error for SlskdEnvError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidDataFolder(source) => Some(source),
            Self::InvalidWebPassword(_) | Self::RandomGenerationFailed(_) => None,
        }
    }
}

/// Validated per-launch `SLSKD_PASSWORD` replacing slskd's default web login password.
///
/// Redacts itself in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SlskdWebPassword(SecretValue);

impl SlskdWebPassword {
    /// Validate a supplied web password (`1..=255` non-blank characters, no control characters,
    /// and never slskd's default password).
    pub fn new(raw: impl Into<String>) -> Result<Self, SlskdEnvError> {
        let value = raw.into();
        if value.trim().is_empty() {
            return Err(SlskdEnvError::InvalidWebPassword(
                "password must not be blank",
            ));
        }
        if value.len() > WEB_PASSWORD_MAX_LEN {
            return Err(SlskdEnvError::InvalidWebPassword(
                "password must be at most 255 characters",
            ));
        }
        if value.chars().any(char::is_control) {
            return Err(SlskdEnvError::InvalidWebPassword(
                "password must not contain control characters",
            ));
        }
        if value == DEFAULT_SLSKD_WEB_PASSWORD {
            return Err(SlskdEnvError::InvalidWebPassword(
                "password must not reuse the default slskd password",
            ));
        }
        let secret = SecretValue::new(value).ok_or(SlskdEnvError::InvalidWebPassword(
            "password must not be blank",
        ))?;
        Ok(Self(secret))
    }

    /// Generate a fresh cryptographically random 32-character alphanumeric password using `OsRng`.
    pub fn generate() -> Result<Self, SlskdEnvError> {
        let mut bytes = [0u8; WEB_PASSWORD_RANDOM_BYTES];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|err| SlskdEnvError::RandomGenerationFailed(err.to_string()))?;
        Self::new(hex::encode(bytes))
    }

    /// Expose the raw password text only at the spawn environment seam.
    pub fn expose(&self) -> &str {
        self.0.expose()
    }
}

impl fmt::Debug for SlskdWebPassword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Clone, PartialEq, Eq)]
enum EnvValue {
    Plain(String),
    Secret(SecretValue),
    ApiKey(SlskdApiKey),
    WebPassword(SlskdWebPassword),
}

impl EnvValue {
    fn expose(&self) -> &str {
        match self {
            Self::Plain(value) => value.as_str(),
            Self::Secret(value) => value.expose(),
            Self::ApiKey(value) => value.expose(),
            Self::WebPassword(value) => value.expose(),
        }
    }
}

impl fmt::Debug for EnvValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(value) => fmt::Debug::fmt(value, f),
            Self::Secret(value) => fmt::Debug::fmt(value, f),
            Self::ApiKey(value) => fmt::Debug::fmt(value, f),
            Self::WebPassword(value) => fmt::Debug::fmt(value, f),
        }
    }
}

/// Complete, controlled spawn environment for one `slskd` launch.
///
/// Built from an empty map plus only the ten variables required by SoulSync. Secret entries
/// (`SLSKD_SLSK_USERNAME`, `SLSKD_SLSK_PASSWORD`, `SLSKD_API_KEY`, and `SLSKD_PASSWORD`) are
/// redacted as `[REDACTED]` in [`fmt::Debug`], and the type intentionally omits `Display`,
/// `Serialize`, and `Deserialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SlskdSpawnEnv {
    entries: BTreeMap<&'static str, EnvValue>,
}

impl SlskdSpawnEnv {
    /// Build the controlled spawn environment with a fresh cryptographically random
    /// `SLSKD_PASSWORD` for this launch.
    pub fn build(
        app_paths: &AppPaths,
        credentials: &SlskdLaunchCredentials,
    ) -> Result<Self, SlskdEnvError> {
        let web_password = SlskdWebPassword::generate()?;
        Self::build_with_web_password(app_paths, credentials, web_password)
    }

    /// Pure builder accepting an already-created [`SlskdWebPassword`].
    pub fn build_with_web_password(
        app_paths: &AppPaths,
        credentials: &SlskdLaunchCredentials,
        web_password: SlskdWebPassword,
    ) -> Result<Self, SlskdEnvError> {
        let paths = SlskdPaths::from_app_paths(app_paths)?;

        let mut entries = BTreeMap::new();
        entries.insert(
            ENV_SLSKD_APP_DIR,
            EnvValue::Plain(paths.app_dir_str().to_string()),
        );
        entries.insert(ENV_SLSKD_HEADLESS, EnvValue::Plain("true".to_string()));
        entries.insert(
            ENV_SLSKD_SLSK_USERNAME,
            EnvValue::Secret(credentials.slsk_username().clone()),
        );
        entries.insert(
            ENV_SLSKD_SLSK_PASSWORD,
            EnvValue::Secret(credentials.slsk_password().clone()),
        );
        entries.insert(
            ENV_SLSKD_API_KEY,
            EnvValue::ApiKey(credentials.api_key().clone()),
        );
        entries.insert(ENV_SLSKD_PASSWORD, EnvValue::WebPassword(web_password));
        entries.insert(
            ENV_DOTNET_BUNDLE_EXTRACT_BASE_DIR,
            EnvValue::Plain(paths.dotnet_extract_dir_str().to_string()),
        );
        entries.insert(ENV_DOTNET_GC_SERVER, EnvValue::Plain("0".to_string()));
        entries.insert(ENV_DOTNET_GC_CONCURRENT, EnvValue::Plain("1".to_string()));
        entries.insert(
            ENV_DOTNET_GC_CONSERVE_MEMORY,
            EnvValue::Plain("9".to_string()),
        );

        Ok(Self { entries })
    }

    /// Number of environment variables in the controlled map.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when the map has no entries (always `false` for a constructed instance).
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate over all environment variable names in sorted order without exposing values.
    pub fn keys(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.entries.keys().copied()
    }

    /// Expose the raw key-value map at the spawn boundary or in automated tests.
    pub fn expose_map(&self) -> BTreeMap<&'static str, &str> {
        self.entries
            .iter()
            .map(|(&key, value)| (key, value.expose()))
            .collect()
    }

    /// Clear every inherited and previously set environment variable on `command` and apply only
    /// this controlled map, so no parent `SLSKD_*` variable can reach slskd.
    pub fn apply_to_command(&self, command: &mut Command) {
        command.env_clear();
        for (&key, value) in &self.entries {
            command.env(key, value.expose());
        }
    }
}

impl fmt::Debug for SlskdSpawnEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(&self.entries).finish()
    }
}
