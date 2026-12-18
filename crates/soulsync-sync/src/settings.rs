//! Typed sync engine settings over [`soulsync_core::settings::SettingsStore`] and
//! [`soulsync_core::secrets::SecretStore`].
//!
//! Persistent non-secret settings live under [`SettingNamespace::Engine`] (`engine.*`) in the
//! app database. Secrets live in [`SecretStore`], and callers that only inspect account status
//! never receive raw passwords or the generated slskd API key.

use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use soulsync_core::secrets::{SecretStore, SecretStoreError, SecretValue, Secrets};
use soulsync_core::settings::{
    SettingKey, SettingNamespace, SettingWrite, SettingsError, SettingsStore,
};

const KEY_BUILT_IN_ENGINE_NAME: &str = "built_in_engine";
const KEY_BUILT_IN_ENGINE_FULL: &str = "engine.built_in_engine";
const KEY_YT_DLP_LAST_CHECKED_AT_NAME: &str = "yt_dlp_last_checked_at";
const KEY_YT_DLP_LAST_CHECKED_AT_FULL: &str = "engine.yt_dlp_last_checked_at";
const KEY_SCHEDULED_TIME_NAME: &str = "scheduled_time";
const KEY_SCHEDULED_TIME_FULL: &str = "engine.scheduled_time";
const KEY_NEXT_RUN_AT_NAME: &str = "next_run_at";
const KEY_NEXT_RUN_AT_FULL: &str = "engine.next_run_at";
const KEY_DOWNLOAD_DIR_NAME: &str = "download_dir";
const KEY_DOWNLOAD_DIR_FULL: &str = "engine.download_dir";

const SLSKD_API_KEY_MIN_LEN: usize = 16;
const SLSKD_API_KEY_MAX_LEN: usize = 255;
const SLSKD_API_KEY_RANDOM_BYTES: usize = 32;

/// Serializable snapshot of non-secret sync engine settings stored under `engine.*`.
///
/// Phases 3 to 5 add additional engine settings fields here without changing `built_in_engine`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineSettingsSnapshot {
    /// The built-in engine's on and off switch.
    pub built_in_engine: bool,
}

/// Safe, UI-facing summary of whether a Soulseek account is configured.
///
/// Never holds or exposes the Soulseek password or the generated slskd API key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SoulseekAccountStatus {
    pub username: Option<String>,
    pub password_configured: bool,
}

impl SoulseekAccountStatus {
    /// Return `true` when both a Soulseek username and password are stored.
    pub fn is_configured(&self) -> bool {
        self.username.is_some() && self.password_configured
    }
}

/// Validated `SLSKD_API_KEY` meeting slskd 0.26.2 rules (`16..=255` printable ASCII characters,
/// no `;`, no `role=` or `cidr=` prefix, receiving the default `Administrator` role).
///
/// Redacts itself in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`. Call [`SlskdApiKey::expose`] only at the spawn environment or HTTP header seam.
#[derive(Clone, PartialEq, Eq)]
pub struct SlskdApiKey(SecretValue);

impl SlskdApiKey {
    /// Validate `raw` against slskd 0.26.2 API key rules.
    pub fn new(raw: impl Into<String>) -> Result<Self, EngineSettingsError> {
        let value = raw.into();
        validate_slskd_api_key(&value)?;
        let secret = SecretValue::new(value).ok_or(EngineSettingsError::InvalidSlskdApiKey(
            "slskd API key must not be blank",
        ))?;
        Ok(Self(secret))
    }

    /// Validate an existing [`SecretValue`] against slskd 0.26.2 API key rules.
    pub fn from_secret(secret: SecretValue) -> Result<Self, EngineSettingsError> {
        validate_slskd_api_key(secret.expose())?;
        Ok(Self(secret))
    }

    /// Expose the raw key text at the spawn environment or `X-API-Key` header seam.
    pub fn expose(&self) -> &str {
        self.0.expose()
    }

    fn as_secret_value(&self) -> &SecretValue {
        &self.0
    }
}

impl fmt::Debug for SlskdApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Narrow credential bundle passed from `EngineSettings` to the slskd helper supervisor at spawn.
///
/// Redacts all fields in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SlskdLaunchCredentials {
    slsk_username: SecretValue,
    slsk_password: SecretValue,
    api_key: SlskdApiKey,
}

impl SlskdLaunchCredentials {
    /// Construct a validated launch bundle from its secret components.
    pub fn new(
        slsk_username: SecretValue,
        slsk_password: SecretValue,
        api_key: SlskdApiKey,
    ) -> Result<Self, EngineSettingsError> {
        validate_launch_credentials_non_nul(&slsk_username, &slsk_password)?;
        Ok(Self {
            slsk_username,
            slsk_password,
            api_key,
        })
    }

    /// Soulseek username for `SLSKD_SLSK_USERNAME`.
    pub fn slsk_username(&self) -> &SecretValue {
        &self.slsk_username
    }

    /// Soulseek password for `SLSKD_SLSK_PASSWORD`.
    pub fn slsk_password(&self) -> &SecretValue {
        &self.slsk_password
    }

    /// Generated slskd API key for `SLSKD_API_KEY` and `X-API-Key`.
    pub fn api_key(&self) -> &SlskdApiKey {
        &self.api_key
    }
}

impl fmt::Debug for SlskdLaunchCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlskdLaunchCredentials")
            .field("slsk_username", &self.slsk_username)
            .field("slsk_password", &self.slsk_password)
            .field("api_key", &self.api_key)
            .finish()
    }
}

/// Safe, UI-facing summary of optional external provider credentials stored in the secret store.
///
/// Exposes presence booleans only and never holds or emits any [`SecretValue`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderCredentialsStatus {
    pub anthropic_configured: bool,
    pub discogs_configured: bool,
    pub spotify_client_id_configured: bool,
    pub spotify_client_secret_configured: bool,
    pub spotify_connected: bool,
}

impl ProviderCredentialsStatus {
    fn from_secrets(secrets: &Secrets) -> Self {
        Self {
            anthropic_configured: secrets.anthropic_api_key.is_some(),
            discogs_configured: secrets.discogs_token.is_some(),
            spotify_client_id_configured: secrets.spotify_client_id.is_some(),
            spotify_client_secret_configured: secrets.spotify_client_secret.is_some(),
            spotify_connected: secrets.spotify_refresh_token.is_some(),
        }
    }

    /// Return `true` when both the Spotify client ID and client secret are stored.
    pub fn spotify_app_configured(&self) -> bool {
        self.spotify_client_id_configured && self.spotify_client_secret_configured
    }
}

/// Narrow Spotify credential bundle read from the secret store by the Spotify adapter and OAuth
/// coordinator.
///
/// Redacts all fields in [`fmt::Debug`] and intentionally omits `Display`, `Serialize`, and
/// `Deserialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SpotifyStoredCredentials {
    client_id: SecretValue,
    client_secret: SecretValue,
    refresh_token: Option<SecretValue>,
}

impl SpotifyStoredCredentials {
    /// Construct a validated Spotify credential bundle.
    pub fn new(
        client_id: SecretValue,
        client_secret: SecretValue,
        refresh_token: Option<SecretValue>,
    ) -> Result<Self, EngineSettingsError> {
        validate_header_safe_secret("Spotify", client_id.expose())?;
        if client_id.expose().contains(':') {
            return Err(EngineSettingsError::InvalidProviderCredential {
                provider: "Spotify",
                reason: "client ID must not contain ':'",
            });
        }
        validate_header_safe_secret("Spotify", client_secret.expose())?;
        if let Some(ref token) = refresh_token {
            validate_header_safe_secret("Spotify", token.expose())?;
        }
        Ok(Self {
            client_id,
            client_secret,
            refresh_token,
        })
    }

    /// Spotify Developer Dashboard application client ID.
    pub fn client_id(&self) -> &SecretValue {
        &self.client_id
    }

    /// Spotify Developer Dashboard application client secret.
    pub fn client_secret(&self) -> &SecretValue {
        &self.client_secret
    }

    /// Stored OAuth refresh token, when the user has completed Spotify sign-in.
    pub fn refresh_token(&self) -> Option<&SecretValue> {
        self.refresh_token.as_ref()
    }
}

impl fmt::Debug for SpotifyStoredCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpotifyStoredCredentials")
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret)
            .field("refresh_token", &self.refresh_token)
            .finish()
    }
}

/// Typed errors returned by [`EngineSettings`], [`SlskdApiKey`], [`SlskdLaunchCredentials`], and
/// [`SpotifyStoredCredentials`].
///
/// Neither `Display` nor `Debug` ever emits a secret value.
#[derive(Debug)]
pub enum EngineSettingsError {
    /// Reading or writing `engine.*` rows in [`SettingsStore`] failed.
    Settings(SettingsError),
    /// Reading or writing the [`SecretStore`] failed.
    Secrets(SecretStoreError),
    /// A persisted `engine.*` row could not be parsed into its typed view.
    CorruptSetting { key: String, reason: String },
    /// The supplied Soulseek username was empty, blank, or contained an invalid character.
    InvalidSoulseekUsername(&'static str),
    /// The supplied Soulseek password was empty, blank, or contained an invalid character.
    InvalidSoulseekPassword(&'static str),
    /// Soulseek username or password is not configured in [`SecretStore`].
    MissingSoulseekCredentials,
    /// A `slskd_api_key` violated slskd 0.26.2 key rules.
    InvalidSlskdApiKey(&'static str),
    /// An external provider key, token, or OAuth credential failed validation.
    InvalidProviderCredential {
        provider: &'static str,
        reason: &'static str,
    },
    /// Generating random bytes from the operating system failed.
    RandomGenerationFailed(String),
    /// A daily schedule time was not a 24-hour `"HH:MM"` string.
    InvalidScheduledTime { raw: String },
    /// A staging folder override was relative, empty, or contained a NUL byte.
    InvalidDownloadDir(&'static str),
}

impl From<SettingsError> for EngineSettingsError {
    fn from(source: SettingsError) -> Self {
        Self::Settings(source)
    }
}

impl From<SecretStoreError> for EngineSettingsError {
    fn from(source: SecretStoreError) -> Self {
        Self::Secrets(source)
    }
}

impl fmt::Display for EngineSettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(source) => write!(f, "engine settings store error: {source}"),
            Self::Secrets(source) => write!(f, "engine secret store error: {source}"),
            Self::CorruptSetting { key, reason } => {
                write!(f, "corrupt engine setting \"{key}\": {reason}")
            }
            Self::InvalidSoulseekUsername(reason) => {
                write!(f, "invalid Soulseek username: {reason}")
            }
            Self::InvalidSoulseekPassword(reason) => {
                write!(f, "invalid Soulseek password: {reason}")
            }
            Self::MissingSoulseekCredentials => {
                write!(f, "Soulseek username and password are not configured")
            }
            Self::InvalidSlskdApiKey(reason) => {
                write!(f, "invalid slskd API key: {reason}")
            }
            Self::InvalidProviderCredential { provider, reason } => {
                write!(f, "invalid {provider} credential: {reason}")
            }
            Self::RandomGenerationFailed(reason) => {
                write!(f, "failed to generate random slskd API key: {reason}")
            }
            Self::InvalidScheduledTime { raw } => {
                write!(
                    f,
                    "invalid daily schedule time {raw:?}: expected 24-hour \"HH:MM\""
                )
            }
            Self::InvalidDownloadDir(reason) => {
                write!(f, "invalid staging folder: {reason}")
            }
        }
    }
}

impl Error for EngineSettingsError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Settings(source) => Some(source),
            Self::Secrets(source) => Some(source),
            Self::CorruptSetting { .. }
            | Self::InvalidSoulseekUsername(_)
            | Self::InvalidSoulseekPassword(_)
            | Self::MissingSoulseekCredentials
            | Self::InvalidSlskdApiKey(_)
            | Self::InvalidProviderCredential { .. }
            | Self::RandomGenerationFailed(_)
            | Self::InvalidScheduledTime { .. }
            | Self::InvalidDownloadDir(_) => None,
        }
    }
}

fn parse_bool_setting(full_key: &str, raw: &str) -> Result<bool, EngineSettingsError> {
    match raw {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(EngineSettingsError::CorruptSetting {
            key: full_key.to_string(),
            reason: format!("expected \"true\" or \"false\", found {raw:?}"),
        }),
    }
}

fn validate_launch_credentials_non_nul(
    slsk_username: &SecretValue,
    slsk_password: &SecretValue,
) -> Result<(), EngineSettingsError> {
    if slsk_username.expose().contains('\0') {
        return Err(EngineSettingsError::InvalidSoulseekUsername(
            "username must not contain NUL bytes",
        ));
    }
    if slsk_password.expose().contains('\0') {
        return Err(EngineSettingsError::InvalidSoulseekPassword(
            "password must not contain NUL bytes",
        ));
    }
    Ok(())
}

fn validate_soulseek_username(raw: &str) -> Result<SecretValue, EngineSettingsError> {
    let trimmed = raw.trim();
    if trimmed.contains('\0') {
        return Err(EngineSettingsError::InvalidSoulseekUsername(
            "username must not contain NUL bytes",
        ));
    }
    SecretValue::new(trimmed).ok_or(EngineSettingsError::InvalidSoulseekUsername(
        "username must not be blank",
    ))
}

fn validate_soulseek_password(raw: &str) -> Result<SecretValue, EngineSettingsError> {
    if raw.contains('\0') {
        return Err(EngineSettingsError::InvalidSoulseekPassword(
            "password must not contain NUL bytes",
        ));
    }
    SecretValue::new(raw).ok_or(EngineSettingsError::InvalidSoulseekPassword(
        "password must not be blank",
    ))
}

fn validate_slskd_api_key(raw: &str) -> Result<(), EngineSettingsError> {
    if raw.len() < SLSKD_API_KEY_MIN_LEN {
        return Err(EngineSettingsError::InvalidSlskdApiKey(
            "key must be at least 16 characters",
        ));
    }
    if raw.len() > SLSKD_API_KEY_MAX_LEN {
        return Err(EngineSettingsError::InvalidSlskdApiKey(
            "key must be at most 255 characters",
        ));
    }
    if !raw.bytes().all(|byte| (0x21..=0x7E).contains(&byte)) {
        return Err(EngineSettingsError::InvalidSlskdApiKey(
            "key must contain only printable ASCII characters without spaces",
        ));
    }
    if raw.contains(';') {
        return Err(EngineSettingsError::InvalidSlskdApiKey(
            "key must not contain ';'",
        ));
    }
    let prefix = raw.get(..5).unwrap_or("");
    if prefix.eq_ignore_ascii_case("role=") || prefix.eq_ignore_ascii_case("cidr=") {
        return Err(EngineSettingsError::InvalidSlskdApiKey(
            "key must not start with role= or cidr=",
        ));
    }
    Ok(())
}

fn validate_header_safe_secret(
    provider: &'static str,
    raw: &str,
) -> Result<(), EngineSettingsError> {
    if raw.contains('\0') {
        return Err(EngineSettingsError::InvalidProviderCredential {
            provider,
            reason: "value must not contain NUL bytes",
        });
    }
    if raw.contains('\r') || raw.contains('\n') {
        return Err(EngineSettingsError::InvalidProviderCredential {
            provider,
            reason: "value must not contain newline characters",
        });
    }
    Ok(())
}

fn validate_provider_secret(
    provider: &'static str,
    raw: &str,
) -> Result<SecretValue, EngineSettingsError> {
    let trimmed = raw.trim();
    validate_header_safe_secret(provider, trimmed)?;
    SecretValue::new(trimmed).ok_or(EngineSettingsError::InvalidProviderCredential {
        provider,
        reason: "value must not be blank",
    })
}

fn validate_spotify_client_id(raw: &str) -> Result<SecretValue, EngineSettingsError> {
    let secret = validate_provider_secret("Spotify", raw)?;
    if secret.expose().contains(':') {
        return Err(EngineSettingsError::InvalidProviderCredential {
            provider: "Spotify",
            reason: "client ID must not contain ':'",
        });
    }
    Ok(secret)
}

/// A fresh slskd API key: [`SLSKD_API_KEY_RANDOM_BYTES`] random bytes in hex, checked against
/// slskd's key rules.
pub(crate) fn generate_slskd_api_key() -> Result<SlskdApiKey, EngineSettingsError> {
    let mut bytes = [0u8; SLSKD_API_KEY_RANDOM_BYTES];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|err| EngineSettingsError::RandomGenerationFailed(err.to_string()))?;
    SlskdApiKey::new(hex::encode(bytes))
}

/// A validated daily schedule time in local 24-hour `"HH:MM"` form, stored as
/// `engine.scheduled_time`.
///
/// The legacy setup's default is `"00:00"` (`automator/scheduler.py:181`), which
/// [`ScheduledTime::default`] keeps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScheduledTime {
    hour: u8,
    minute: u8,
}

impl ScheduledTime {
    /// Parse a 24-hour `"HH:MM"` string with exactly two digits on each side (`"00:00"` to
    /// `"23:59"`).
    pub fn parse(raw: &str) -> Result<Self, EngineSettingsError> {
        let invalid = || EngineSettingsError::InvalidScheduledTime {
            raw: raw.to_string(),
        };
        let bytes = raw.as_bytes();
        if bytes.len() != 5 || bytes[2] != b':' {
            return Err(invalid());
        }
        let two_digits = |hi: u8, lo: u8| -> Option<u8> {
            if hi.is_ascii_digit() && lo.is_ascii_digit() {
                Some((hi - b'0') * 10 + (lo - b'0'))
            } else {
                None
            }
        };
        let hour = two_digits(bytes[0], bytes[1]).ok_or_else(invalid)?;
        let minute = two_digits(bytes[3], bytes[4]).ok_or_else(invalid)?;
        if hour > 23 || minute > 59 {
            return Err(invalid());
        }
        Ok(Self { hour, minute })
    }

    pub const fn hour(self) -> u8 {
        self.hour
    }

    pub const fn minute(self) -> u8 {
        self.minute
    }
}

impl fmt::Display for ScheduledTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:02}:{:02}", self.hour, self.minute)
    }
}

/// Deep module owning sync engine settings (`engine.*`) and Soulseek/slskd secret operations.
#[derive(Clone)]
pub struct EngineSettings {
    settings: SettingsStore,
    secrets: Arc<dyn SecretStore>,
}

impl fmt::Debug for EngineSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineSettings")
            .field("settings", &self.settings)
            .field("secrets", &"[REDACTED]")
            .finish()
    }
}

impl EngineSettings {
    pub fn new(settings: SettingsStore, secrets: Arc<dyn SecretStore>) -> Self {
        Self { settings, secrets }
    }

    /// Load all non-secret sync engine settings in one [`SettingsStore::list_namespace`] snapshot.
    pub fn load(&self) -> Result<EngineSettingsSnapshot, EngineSettingsError> {
        let entries = self.settings.list_namespace(SettingNamespace::Engine)?;
        let built_in_engine = match entries.get(KEY_BUILT_IN_ENGINE_NAME) {
            Some(raw) => parse_bool_setting(KEY_BUILT_IN_ENGINE_FULL, raw)?,
            None => false,
        };
        Ok(EngineSettingsSnapshot { built_in_engine })
    }

    /// Persist the experimental built-in engine switch under `engine.built_in_engine`.
    pub fn set_built_in_engine(&self, enabled: bool) -> Result<(), EngineSettingsError> {
        let key = SettingKey::engine(KEY_BUILT_IN_ENGINE_NAME)?;
        let value = if enabled { "true" } else { "false" }.to_string();
        self.settings
            .apply_writes(&[SettingWrite::Set { key, value }])?;
        Ok(())
    }

    /// Read Soulseek account presence without returning the stored password or slskd API key.
    pub fn soulseek_account_status(&self) -> Result<SoulseekAccountStatus, EngineSettingsError> {
        let secrets = self.secrets.load()?;
        Ok(SoulseekAccountStatus {
            username: secrets
                .slsk_username
                .as_ref()
                .map(|value| value.expose().to_string()),
            password_configured: secrets.slsk_password.is_some(),
        })
    }

    /// Validate and atomically persist the Soulseek username and password via
    /// [`SecretStore::update`], preserving all other stored secrets.
    pub fn set_soulseek_credentials(
        &self,
        username: &str,
        password: &str,
    ) -> Result<SoulseekAccountStatus, EngineSettingsError> {
        let username_secret = validate_soulseek_username(username)?;
        let password_secret = validate_soulseek_password(password)?;
        let saved = self.secrets.update(&mut |secrets| {
            secrets.slsk_username = Some(username_secret.clone());
            secrets.slsk_password = Some(password_secret.clone());
        })?;
        Ok(SoulseekAccountStatus {
            username: saved
                .slsk_username
                .as_ref()
                .map(|value| value.expose().to_string()),
            password_configured: saved.slsk_password.is_some(),
        })
    }

    /// Read the narrow credential bundle required by the slskd helper supervisor at spawn.
    ///
    /// Returns [`EngineSettingsError::MissingSoulseekCredentials`] without writing to the secret
    /// store when Soulseek username or password is absent. When credentials exist and
    /// `slskd_api_key` is absent or invalid under slskd 0.26.2 rules, generates a 32-byte random
    /// hex key and persists it atomically via [`SecretStore::update`].
    pub fn slskd_launch_credentials(&self) -> Result<SlskdLaunchCredentials, EngineSettingsError> {
        let current = self.secrets.load()?;
        let (username, password) = match (current.slsk_username, current.slsk_password) {
            (Some(u), Some(p)) => (u, p),
            _ => return Err(EngineSettingsError::MissingSoulseekCredentials),
        };
        validate_launch_credentials_non_nul(&username, &password)?;

        if let Some(existing_key) = current.slskd_api_key {
            if let Ok(api_key) = SlskdApiKey::from_secret(existing_key) {
                return SlskdLaunchCredentials::new(username, password, api_key);
            }
        }

        let candidate_key = generate_slskd_api_key()?;
        let updated = self.secrets.update(&mut |secrets| {
            let has_account = secrets.slsk_username.is_some() && secrets.slsk_password.is_some();
            let key_is_valid = secrets
                .slskd_api_key
                .as_ref()
                .is_some_and(|key| validate_slskd_api_key(key.expose()).is_ok());
            if has_account && !key_is_valid {
                secrets.slskd_api_key = Some(candidate_key.as_secret_value().clone());
            }
        })?;

        let (username, password) = match (updated.slsk_username, updated.slsk_password) {
            (Some(u), Some(p)) => (u, p),
            _ => return Err(EngineSettingsError::MissingSoulseekCredentials),
        };
        let api_key_secret =
            updated
                .slskd_api_key
                .ok_or(EngineSettingsError::InvalidSlskdApiKey(
                    "slskd API key missing after update",
                ))?;
        let api_key = SlskdApiKey::from_secret(api_key_secret)?;
        SlskdLaunchCredentials::new(username, password, api_key)
    }

    /// Read UI-safe presence booleans for Anthropic, Discogs, and Spotify credentials without
    /// returning any raw [`SecretValue`].
    pub fn provider_credentials_status(
        &self,
    ) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let secrets = self.secrets.load()?;
        Ok(ProviderCredentialsStatus::from_secrets(&secrets))
    }

    /// Atomically store or clear the optional Anthropic API key via [`SecretStore::update`],
    /// preserving every sibling secret.
    pub fn set_anthropic_api_key(
        &self,
        api_key: Option<&str>,
    ) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let validated = api_key
            .map(|raw| validate_provider_secret("Anthropic", raw))
            .transpose()?;
        let saved = self.secrets.update(&mut |secrets| {
            secrets.anthropic_api_key = validated.clone();
        })?;
        Ok(ProviderCredentialsStatus::from_secrets(&saved))
    }

    /// Atomically store or clear the optional Discogs personal access token via
    /// [`SecretStore::update`], preserving every sibling secret.
    pub fn set_discogs_token(
        &self,
        token: Option<&str>,
    ) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let validated = token
            .map(|raw| validate_provider_secret("Discogs", raw))
            .transpose()?;
        let saved = self.secrets.update(&mut |secrets| {
            secrets.discogs_token = validated.clone();
        })?;
        Ok(ProviderCredentialsStatus::from_secrets(&saved))
    }

    /// Atomically store or clear the Spotify client ID and client secret pair via
    /// [`SecretStore::update`], preserving every sibling secret (including any stored refresh
    /// token).
    ///
    /// Pass `(Some(id), Some(secret))` to save both, or `(None, None)` to clear both. Passing only
    /// one side returns [`EngineSettingsError::InvalidProviderCredential`].
    pub fn set_spotify_app_credentials(
        &self,
        client_id: Option<&str>,
        client_secret: Option<&str>,
    ) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let next_pair = match (client_id, client_secret) {
            (Some(raw_id), Some(raw_secret)) => {
                let id = validate_spotify_client_id(raw_id)?;
                let secret = validate_provider_secret("Spotify", raw_secret)?;
                Some((id, secret))
            }
            (None, None) => None,
            _ => {
                return Err(EngineSettingsError::InvalidProviderCredential {
                    provider: "Spotify",
                    reason: "client ID and client secret must be provided together or both cleared",
                });
            }
        };
        let saved = self.secrets.update(&mut |secrets| match &next_pair {
            Some((id, secret)) => {
                secrets.spotify_client_id = Some(id.clone());
                secrets.spotify_client_secret = Some(secret.clone());
            }
            None => {
                secrets.spotify_client_id = None;
                secrets.spotify_client_secret = None;
            }
        })?;
        Ok(ProviderCredentialsStatus::from_secrets(&saved))
    }

    /// Atomically persist a Spotify OAuth refresh token via [`SecretStore::update`], preserving
    /// every sibling secret.
    pub fn set_spotify_refresh_token(
        &self,
        refresh_token: &str,
    ) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let validated = validate_provider_secret("Spotify", refresh_token)?;
        let saved = self.secrets.update(&mut |secrets| {
            secrets.spotify_refresh_token = Some(validated.clone());
        })?;
        Ok(ProviderCredentialsStatus::from_secrets(&saved))
    }

    /// Clear `spotify_refresh_token` atomically via [`SecretStore::update`], preserving Spotify
    /// app credentials and all other stored secrets.
    pub fn disconnect_spotify(&self) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let saved = self.secrets.update(&mut |secrets| {
            secrets.spotify_refresh_token = None;
        })?;
        Ok(ProviderCredentialsStatus::from_secrets(&saved))
    }

    /// Clear `spotify_refresh_token` atomically via [`SecretStore::update`] only while it still
    /// equals `rejected`, so a token from a newer sign-in survives. Used after Spotify answers
    /// `invalid_grant`.
    pub(crate) fn clear_spotify_refresh_token_if_stored(
        &self,
        rejected: &SecretValue,
    ) -> Result<ProviderCredentialsStatus, EngineSettingsError> {
        let saved = self.secrets.update(&mut |secrets| {
            if secrets.spotify_refresh_token.as_ref() == Some(rejected) {
                secrets.spotify_refresh_token = None;
            }
        })?;
        Ok(ProviderCredentialsStatus::from_secrets(&saved))
    }

    /// Read the optional Anthropic API key at parse time (`None` triggers heuristic fallback).
    pub fn anthropic_api_key(&self) -> Result<Option<SecretValue>, EngineSettingsError> {
        let secrets = self.secrets.load()?;
        match secrets.anthropic_api_key {
            Some(key) => {
                validate_header_safe_secret("Anthropic", key.expose())?;
                Ok(Some(key))
            }
            None => Ok(None),
        }
    }

    /// Read the optional Discogs personal access token.
    pub fn discogs_token(&self) -> Result<Option<SecretValue>, EngineSettingsError> {
        let secrets = self.secrets.load()?;
        match secrets.discogs_token {
            Some(token) => {
                validate_header_safe_secret("Discogs", token.expose())?;
                Ok(Some(token))
            }
            None => Ok(None),
        }
    }

    /// Read the narrow Spotify credential bundle when both `spotify_client_id` and
    /// `spotify_client_secret` are configured (`refresh_token` is optional before OAuth sign-in).
    pub fn spotify_credentials(
        &self,
    ) -> Result<Option<SpotifyStoredCredentials>, EngineSettingsError> {
        let secrets = self.secrets.load()?;
        match (secrets.spotify_client_id, secrets.spotify_client_secret) {
            (Some(client_id), Some(client_secret)) => Ok(Some(SpotifyStoredCredentials::new(
                client_id,
                client_secret,
                secrets.spotify_refresh_token,
            )?)),
            _ => Ok(None),
        }
    }

    /// Read the persisted RFC 3339 UTC timestamp (`engine.yt_dlp_last_checked_at`) of the last
    /// weekly yt-dlp release check.
    pub fn yt_dlp_last_checked_at(&self) -> Result<Option<DateTime<Utc>>, EngineSettingsError> {
        let key = SettingKey::engine(KEY_YT_DLP_LAST_CHECKED_AT_NAME)?;
        match self.settings.get_entry(&key)? {
            Some(raw) => DateTime::parse_from_rfc3339(&raw)
                .map(|dt| Some(dt.with_timezone(&Utc)))
                .map_err(|err| EngineSettingsError::CorruptSetting {
                    key: KEY_YT_DLP_LAST_CHECKED_AT_FULL.to_string(),
                    reason: format!("invalid RFC 3339 timestamp: {err}"),
                }),
            None => Ok(None),
        }
    }

    /// Persist the RFC 3339 UTC timestamp (`engine.yt_dlp_last_checked_at`) of a completed yt-dlp
    /// release check.
    pub fn set_yt_dlp_last_checked_at(
        &self,
        checked_at: DateTime<Utc>,
    ) -> Result<(), EngineSettingsError> {
        let key = SettingKey::engine(KEY_YT_DLP_LAST_CHECKED_AT_NAME)?;
        let value = checked_at.to_rfc3339_opts(SecondsFormat::Secs, true);
        self.settings
            .apply_writes(&[SettingWrite::Set { key, value }])?;
        Ok(())
    }

    /// Read the daily schedule time (`engine.scheduled_time`), defaulting to `"00:00"` when unset.
    pub fn scheduled_time(&self) -> Result<ScheduledTime, EngineSettingsError> {
        let key = SettingKey::engine(KEY_SCHEDULED_TIME_NAME)?;
        match self.settings.get_entry(&key)? {
            Some(raw) => {
                ScheduledTime::parse(&raw).map_err(|_| EngineSettingsError::CorruptSetting {
                    key: KEY_SCHEDULED_TIME_FULL.to_string(),
                    reason: format!("expected 24-hour \"HH:MM\", found {raw:?}"),
                })
            }
            None => Ok(ScheduledTime::default()),
        }
    }

    /// Persist the daily schedule time as `engine.scheduled_time`.
    pub fn set_scheduled_time(&self, time: ScheduledTime) -> Result<(), EngineSettingsError> {
        let key = SettingKey::engine(KEY_SCHEDULED_TIME_NAME)?;
        self.settings.apply_writes(&[SettingWrite::Set {
            key,
            value: time.to_string(),
        }])?;
        Ok(())
    }

    /// Read the next scheduled pipeline run (`engine.next_run_at`, RFC 3339 UTC).
    pub fn next_run_at(&self) -> Result<Option<DateTime<Utc>>, EngineSettingsError> {
        let key = SettingKey::engine(KEY_NEXT_RUN_AT_NAME)?;
        match self.settings.get_entry(&key)? {
            Some(raw) => DateTime::parse_from_rfc3339(&raw)
                .map(|dt| Some(dt.with_timezone(&Utc)))
                .map_err(|err| EngineSettingsError::CorruptSetting {
                    key: KEY_NEXT_RUN_AT_FULL.to_string(),
                    reason: format!("invalid RFC 3339 timestamp: {err}"),
                }),
            None => Ok(None),
        }
    }

    /// Persist (`Some`) or clear (`None`) the next scheduled pipeline run as `engine.next_run_at`.
    pub fn set_next_run_at(
        &self,
        next_run_at: Option<DateTime<Utc>>,
    ) -> Result<(), EngineSettingsError> {
        let key = SettingKey::engine(KEY_NEXT_RUN_AT_NAME)?;
        let write = match next_run_at {
            Some(at) => SettingWrite::Set {
                key,
                value: at.to_rfc3339_opts(SecondsFormat::Secs, true),
            },
            None => SettingWrite::Remove { key },
        };
        self.settings.apply_writes(&[write])?;
        Ok(())
    }

    /// Read the staging folder override (`engine.download_dir`). `None` means the
    /// default `<data folder>/slskd/downloads` that the slskd helper configures.
    pub fn download_dir(&self) -> Result<Option<PathBuf>, EngineSettingsError> {
        let key = SettingKey::engine(KEY_DOWNLOAD_DIR_NAME)?;
        match self.settings.get_entry(&key)? {
            Some(raw) => {
                let path = PathBuf::from(&raw);
                validate_download_dir(&path).map_err(|reason| {
                    EngineSettingsError::CorruptSetting {
                        key: KEY_DOWNLOAD_DIR_FULL.to_string(),
                        reason: reason.to_string(),
                    }
                })?;
                Ok(Some(path))
            }
            None => Ok(None),
        }
    }

    /// Persist (`Some`) or clear (`None`) the staging folder override. The path must be
    /// absolute, non-empty, and free of NUL bytes. Nothing is created on disk.
    pub fn set_download_dir(&self, dir: Option<&Path>) -> Result<(), EngineSettingsError> {
        let key = SettingKey::engine(KEY_DOWNLOAD_DIR_NAME)?;
        let write = match dir {
            Some(path) => SettingWrite::Set {
                key,
                value: validate_download_dir(path)?.to_string(),
            },
            None => SettingWrite::Remove { key },
        };
        self.settings.apply_writes(&[write])?;
        Ok(())
    }
}

/// Check a staging folder override with the rules [`EngineSettings::set_download_dir`] applies,
/// and return it as the text it stores.
pub(crate) fn validate_download_dir(path: &Path) -> Result<&str, EngineSettingsError> {
    let invalid = EngineSettingsError::InvalidDownloadDir;
    let raw = path.as_os_str();
    if raw.is_empty() {
        return Err(invalid("staging folder must not be empty"));
    }
    if raw.as_encoded_bytes().contains(&0) {
        return Err(invalid("staging folder must not contain NUL bytes"));
    }
    if !path.is_absolute() {
        return Err(invalid("staging folder must be an absolute path"));
    }
    path.to_str()
        .ok_or(invalid("staging folder must be valid UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::secrets::InMemorySecretStore;
    use soulsync_core::settings::{SettingKey, SettingWrite, SettingsStore};

    fn new_engine_settings() -> (SettingsStore, Arc<InMemorySecretStore>, EngineSettings) {
        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings_store = SettingsStore::new(db);
        let secret_store = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings_store.clone(), secret_store.clone());
        (settings_store, secret_store, engine_settings)
    }

    #[test]
    fn clear_spotify_refresh_token_if_stored_keeps_a_token_from_a_newer_sign_in() {
        let (_settings_store, secret_store, engine_settings) = new_engine_settings();
        secret_store
            .save(&Secrets {
                spotify_client_id: SecretValue::new("spotify-client-id"),
                spotify_client_secret: SecretValue::new("spotify-client-secret"),
                spotify_refresh_token: SecretValue::new("newer-refresh-token"),
                ..Default::default()
            })
            .expect("seed spotify secrets");
        let rejected = SecretValue::new("older-refresh-token").expect("non-blank");
        let kept = engine_settings
            .clear_spotify_refresh_token_if_stored(&rejected)
            .expect("compare and clear");
        assert!(kept.spotify_connected);

        let stored = SecretValue::new("newer-refresh-token").expect("non-blank");
        let cleared = engine_settings
            .clear_spotify_refresh_token_if_stored(&stored)
            .expect("compare and clear");
        assert!(!cleared.spotify_connected);
        assert!(cleared.spotify_app_configured());
    }

    #[test]
    fn built_in_engine_defaults_to_false_and_round_trips_under_engine_namespace() {
        let (settings_store, _secrets, engine_settings) = new_engine_settings();

        let initial = engine_settings
            .load()
            .expect("load default engine settings");
        assert_eq!(
            initial,
            EngineSettingsSnapshot {
                built_in_engine: false
            }
        );
        assert_eq!(
            serde_json::to_value(&initial).expect("serialize snapshot"),
            serde_json::json!({ "built_in_engine": false })
        );

        engine_settings
            .set_built_in_engine(true)
            .expect("enable built-in engine");
        assert!(
            engine_settings
                .load()
                .expect("load enabled")
                .built_in_engine
        );

        let key = SettingKey::engine("built_in_engine").expect("valid engine key");
        assert_eq!(
            settings_store
                .get_entry(&key)
                .expect("read raw entry")
                .as_deref(),
            Some("true")
        );

        engine_settings
            .set_built_in_engine(false)
            .expect("disable built-in engine");
        assert!(
            !engine_settings
                .load()
                .expect("load disabled")
                .built_in_engine
        );
    }

    #[test]
    fn scheduled_time_parses_only_24_hour_hh_mm_and_defaults_to_midnight() {
        for (raw, hour, minute) in [("00:00", 0, 0), ("07:05", 7, 5), ("23:59", 23, 59)] {
            let time = ScheduledTime::parse(raw).expect("valid schedule time");
            assert_eq!((time.hour(), time.minute()), (hour, minute));
            assert_eq!(time.to_string(), raw);
        }
        for raw in [
            "", "0:00", "24:00", "12:60", "12-30", "ab:cd", " 12:30", "12:30 ", "123:0", "１2:30",
        ] {
            assert!(
                matches!(
                    ScheduledTime::parse(raw),
                    Err(EngineSettingsError::InvalidScheduledTime { .. })
                ),
                "expected {raw:?} to be rejected"
            );
        }
        assert_eq!(ScheduledTime::default().to_string(), "00:00");
    }

    #[test]
    fn scheduled_time_round_trips_and_rejects_a_corrupt_row() {
        let (settings_store, _secrets, engine_settings) = new_engine_settings();
        assert_eq!(
            engine_settings.scheduled_time().expect("default schedule"),
            ScheduledTime::default()
        );

        let evening = ScheduledTime::parse("21:30").expect("valid time");
        engine_settings
            .set_scheduled_time(evening)
            .expect("persist schedule");
        assert_eq!(
            engine_settings.scheduled_time().expect("read schedule"),
            evening
        );
        let key = SettingKey::engine("scheduled_time").expect("valid key");
        assert_eq!(
            settings_store.get_entry(&key).expect("raw row").as_deref(),
            Some("21:30")
        );

        settings_store
            .apply_writes(&[SettingWrite::Set {
                key,
                value: "9pm".to_string(),
            }])
            .expect("write corrupt row");
        assert!(matches!(
            engine_settings.scheduled_time(),
            Err(EngineSettingsError::CorruptSetting { ref key, .. }) if key == "engine.scheduled_time"
        ));
    }

    #[test]
    fn next_run_at_round_trips_as_utc_and_clears() {
        let (settings_store, _secrets, engine_settings) = new_engine_settings();
        assert_eq!(engine_settings.next_run_at().expect("unset"), None);

        let at = DateTime::parse_from_rfc3339("2026-12-08T23:00:00+01:00")
            .expect("timestamp")
            .with_timezone(&Utc);
        engine_settings
            .set_next_run_at(Some(at))
            .expect("persist next run");
        assert_eq!(engine_settings.next_run_at().expect("read"), Some(at));
        let key = SettingKey::engine("next_run_at").expect("valid key");
        assert_eq!(
            settings_store.get_entry(&key).expect("raw row").as_deref(),
            Some("2026-12-08T22:00:00Z")
        );

        engine_settings
            .set_next_run_at(None)
            .expect("clear next run");
        assert_eq!(engine_settings.next_run_at().expect("cleared"), None);
        assert_eq!(settings_store.get_entry(&key).expect("raw row"), None);
    }

    #[test]
    fn download_dir_accepts_absolute_paths_only_and_clears() {
        let (_settings_store, _secrets, engine_settings) = new_engine_settings();
        assert_eq!(engine_settings.download_dir().expect("unset"), None);

        let dir = Path::new("/Volumes/External/scratch/slskd/downloads");
        engine_settings
            .set_download_dir(Some(dir))
            .expect("persist download dir");
        assert_eq!(
            engine_settings.download_dir().expect("read"),
            Some(dir.to_path_buf())
        );

        for bad in ["", "relative/downloads", "/tmp/with\0nul"] {
            assert!(
                matches!(
                    engine_settings.set_download_dir(Some(Path::new(bad))),
                    Err(EngineSettingsError::InvalidDownloadDir(_))
                ),
                "expected {bad:?} to be rejected"
            );
        }
        assert_eq!(
            engine_settings
                .download_dir()
                .expect("unchanged after refusals"),
            Some(dir.to_path_buf())
        );

        engine_settings.set_download_dir(None).expect("clear");
        assert_eq!(engine_settings.download_dir().expect("cleared"), None);
    }

    #[test]
    fn load_rejects_corrupt_built_in_engine_value() {
        let (settings_store, _secrets, engine_settings) = new_engine_settings();
        let key = SettingKey::engine("built_in_engine").expect("valid engine key");
        settings_store
            .apply_writes(&[SettingWrite::Set {
                key,
                value: "not-a-bool".to_string(),
            }])
            .expect("seed corrupt value");

        let err = engine_settings.load().expect_err("corrupt bool must fail");
        assert!(
            matches!(
                err,
                EngineSettingsError::CorruptSetting { ref key, .. }
                    if key == "engine.built_in_engine"
            ),
            "expected CorruptSetting for engine.built_in_engine, got {err:?}"
        );
    }

    #[test]
    fn soulseek_account_status_reports_presence_without_exposing_secrets() {
        let (_settings_store, secret_store, engine_settings) = new_engine_settings();

        let empty = engine_settings
            .soulseek_account_status()
            .expect("load empty account status");
        assert_eq!(
            empty,
            SoulseekAccountStatus {
                username: None,
                password_configured: false,
            }
        );
        assert!(!empty.is_configured());

        secret_store
            .save(&soulsync_core::secrets::Secrets {
                slsk_username: soulsync_core::secrets::SecretValue::new("dj_example"),
                slsk_password: None,
                slskd_api_key: soulsync_core::secrets::SecretValue::new(
                    "super-secret-api-key-0123456789",
                ),
                ..Default::default()
            })
            .expect("seed username only");
        let username_only = engine_settings
            .soulseek_account_status()
            .expect("load username-only status");
        assert_eq!(username_only.username.as_deref(), Some("dj_example"));
        assert!(!username_only.password_configured);
        assert!(!username_only.is_configured());

        let saved = engine_settings
            .set_soulseek_credentials("  dj_example  ", "  s3cr3t pass  ")
            .expect("save valid credentials");
        assert_eq!(
            saved,
            SoulseekAccountStatus {
                username: Some("dj_example".to_string()),
                password_configured: true,
            }
        );
        assert!(saved.is_configured());

        let serialized = serde_json::to_string(&saved).expect("serialize status");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&serialized).expect("parse json"),
            serde_json::json!({
                "username": "dj_example",
                "password_configured": true,
            })
        );
        assert!(!serialized.contains("s3cr3t"));
        assert!(!serialized.contains("super-secret-api-key"));
    }

    #[test]
    fn set_soulseek_credentials_validates_inputs_and_preserves_other_secrets() {
        let (_settings_store, secret_store, engine_settings) = new_engine_settings();
        secret_store
            .save(&soulsync_core::secrets::Secrets {
                slsk_username: soulsync_core::secrets::SecretValue::new("initial_user"),
                slsk_password: soulsync_core::secrets::SecretValue::new("initial_pass"),
                slskd_api_key: soulsync_core::secrets::SecretValue::new(
                    "preserved-api-key-0123456789abcdef",
                ),
                anthropic_api_key: soulsync_core::secrets::SecretValue::new("sk-ant-fake"),
                discogs_token: soulsync_core::secrets::SecretValue::new("discogs-fake"),
                ..Default::default()
            })
            .expect("seed existing secrets");

        for blank_user in ["", "   ", "\t\n", "bad\0user"] {
            let err = engine_settings
                .set_soulseek_credentials(blank_user, "valid-pass")
                .expect_err("invalid username must fail");
            assert!(
                matches!(err, EngineSettingsError::InvalidSoulseekUsername(_)),
                "expected InvalidSoulseekUsername for {blank_user:?}, got {err:?}"
            );
        }
        for blank_pass in ["", "   ", "\t\n", "bad\0pass"] {
            let err = engine_settings
                .set_soulseek_credentials("valid_user", blank_pass)
                .expect_err("invalid password must fail");
            assert!(
                matches!(err, EngineSettingsError::InvalidSoulseekPassword(_)),
                "expected InvalidSoulseekPassword for {blank_pass:?}, got {err:?}"
            );
        }

        // Rejected calls left existing secrets untouched.
        let after_invalid = secret_store.load().expect("load after invalid");
        assert_eq!(
            after_invalid.slsk_username.as_ref().map(|v| v.expose()),
            Some("initial_user")
        );
        assert_eq!(
            after_invalid.slsk_password.as_ref().map(|v| v.expose()),
            Some("initial_pass")
        );

        // Valid save updates username and password atomically while preserving sibling secrets
        // and keeping significant whitespace in the password.
        engine_settings
            .set_soulseek_credentials("  updated_user ", "  padded pass  ")
            .expect("save updated credentials");
        let after_valid = secret_store.load().expect("load after valid");
        assert_eq!(
            after_valid.slsk_username.as_ref().map(|v| v.expose()),
            Some("updated_user")
        );
        assert_eq!(
            after_valid.slsk_password.as_ref().map(|v| v.expose()),
            Some("  padded pass  ")
        );
        assert_eq!(
            after_valid.slskd_api_key.as_ref().map(|v| v.expose()),
            Some("preserved-api-key-0123456789abcdef")
        );
        assert_eq!(
            after_valid.anthropic_api_key.as_ref().map(|v| v.expose()),
            Some("sk-ant-fake")
        );
        assert_eq!(
            after_valid.discogs_token.as_ref().map(|v| v.expose()),
            Some("discogs-fake")
        );
    }

    #[test]
    fn slskd_launch_credentials_requires_username_and_password_without_mutating_secrets() {
        let (_settings_store, secret_store, engine_settings) = new_engine_settings();

        // Empty store -> MissingSoulseekCredentials, no API key generated.
        let err = engine_settings
            .slskd_launch_credentials()
            .expect_err("empty store must report missing credentials");
        assert!(matches!(
            err,
            EngineSettingsError::MissingSoulseekCredentials
        ));
        assert!(secret_store.load().expect("load").slskd_api_key.is_none());

        // Username only -> still missing credentials, no API key generated.
        secret_store
            .save(&soulsync_core::secrets::Secrets {
                slsk_username: SecretValue::new("only_user"),
                ..Default::default()
            })
            .expect("seed username only");
        let err = engine_settings
            .slskd_launch_credentials()
            .expect_err("missing password must fail");
        assert!(matches!(
            err,
            EngineSettingsError::MissingSoulseekCredentials
        ));
        assert!(secret_store.load().expect("load").slskd_api_key.is_none());

        // Password only -> still missing credentials, no API key generated.
        secret_store
            .save(&soulsync_core::secrets::Secrets {
                slsk_password: SecretValue::new("only_pass"),
                ..Default::default()
            })
            .expect("seed password only");
        let err = engine_settings
            .slskd_launch_credentials()
            .expect_err("missing username must fail");
        assert!(matches!(
            err,
            EngineSettingsError::MissingSoulseekCredentials
        ));
        assert!(secret_store.load().expect("load").slskd_api_key.is_none());
    }

    #[test]
    fn slskd_launch_credentials_generates_valid_api_key_idempotently_and_preserves_siblings() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingSecretStore {
            inner: InMemorySecretStore,
            save_calls: AtomicUsize,
            update_calls: AtomicUsize,
        }

        impl SecretStore for CountingSecretStore {
            fn load(&self) -> Result<soulsync_core::secrets::Secrets, SecretStoreError> {
                self.inner.load()
            }
            fn save(
                &self,
                secrets: &soulsync_core::secrets::Secrets,
            ) -> Result<(), SecretStoreError> {
                self.save_calls.fetch_add(1, Ordering::SeqCst);
                self.inner.save(secrets)
            }
            fn update(
                &self,
                mutate: &mut dyn FnMut(&mut soulsync_core::secrets::Secrets),
            ) -> Result<soulsync_core::secrets::Secrets, SecretStoreError> {
                self.update_calls.fetch_add(1, Ordering::SeqCst);
                self.inner.update(mutate)
            }
        }

        let db = Arc::new(
            AppDb::open_in_memory(&[soulsync_core::core_migrations()])
                .expect("open in-memory app db"),
        );
        let settings_store = SettingsStore::new(db);
        let secret_store = Arc::new(CountingSecretStore {
            inner: InMemorySecretStore::with_secrets(soulsync_core::secrets::Secrets {
                slsk_username: SecretValue::new("dj_slsk"),
                slsk_password: SecretValue::new("hunter2-fake"),
                anthropic_api_key: SecretValue::new("sk-ant-keep"),
                ..Default::default()
            }),
            save_calls: AtomicUsize::new(0),
            update_calls: AtomicUsize::new(0),
        });
        let engine_settings = EngineSettings::new(settings_store, secret_store.clone());

        let first = engine_settings
            .slskd_launch_credentials()
            .expect("generate api key on first launch");
        assert_eq!(first.slsk_username().expose(), "dj_slsk");
        assert_eq!(first.slsk_password().expose(), "hunter2-fake");
        let generated = first.api_key().expose();
        assert_eq!(generated.len(), 64);
        assert!(generated
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
        assert!(!generated.contains(';'));
        assert!(!generated.starts_with("role="));
        assert!(!generated.starts_with("cidr="));
        assert_eq!(secret_store.save_calls.load(Ordering::SeqCst), 0);
        assert_eq!(secret_store.update_calls.load(Ordering::SeqCst), 1);

        // Persisted in secret store alongside untouched sibling secrets.
        let stored = secret_store.load().expect("load persisted secrets");
        assert_eq!(
            stored.slskd_api_key.as_ref().map(|v| v.expose()),
            Some(generated)
        );
        assert_eq!(
            stored.anthropic_api_key.as_ref().map(|v| v.expose()),
            Some("sk-ant-keep")
        );

        // Second call returns the exact same API key without rewriting secrets.
        let second = engine_settings
            .slskd_launch_credentials()
            .expect("reuse persisted api key");
        assert_eq!(second.api_key(), first.api_key());
        assert_eq!(secret_store.update_calls.load(Ordering::SeqCst), 1);

        // A second independent store generates a distinct random key.
        let (_s2, _sec2, other_settings) = new_engine_settings();
        other_settings
            .set_soulseek_credentials("dj_other", "other-pass")
            .expect("set creds");
        let other = other_settings
            .slskd_launch_credentials()
            .expect("generate second key");
        assert_ne!(other.api_key(), first.api_key());
    }

    #[test]
    fn slskd_api_key_enforces_slskd_0262_rules_and_heals_invalid_stored_keys() {
        // Valid keys accepted.
        let min_len = "a".repeat(16);
        let max_len = "b".repeat(255);
        assert!(SlskdApiKey::new(min_len).is_ok());
        assert!(SlskdApiKey::new(max_len).is_ok());
        assert!(SlskdApiKey::new("test-slskd-api-key-0123456789abcdef").is_ok());

        // Invalid keys rejected.
        let too_short = "a".repeat(15);
        let too_long = "a".repeat(256);
        for invalid in [
            too_short.as_str(),
            too_long.as_str(),
            "contains;semicolon-0123456789",
            "contains space 0123456789abcdef",
            "contains\nnewline-0123456789",
            "role=ReadOnly-0123456789abcdef",
            "ROLE=Administrator-0123456789",
            "cidr=127.0.0.1/32-0123456789",
            "CIDR=127.0.0.1/32-0123456789",
            "non-ascii-é-0123456789abcdef",
        ] {
            let err = SlskdApiKey::new(invalid).expect_err("invalid api key must fail");
            assert!(
                matches!(err, EngineSettingsError::InvalidSlskdApiKey(_)),
                "expected InvalidSlskdApiKey for {invalid:?}, got {err:?}"
            );
            // Error output never echoes the invalid key text.
            assert!(!format!("{err:?}").contains(invalid));
            assert!(!err.to_string().contains(invalid));
        }

        // Valid pre-seeded key is preserved unchanged; invalid stored key is replaced.
        let (_settings_store, secret_store, engine_settings) = new_engine_settings();
        secret_store
            .save(&soulsync_core::secrets::Secrets {
                slsk_username: SecretValue::new("dj_preseeded"),
                slsk_password: SecretValue::new("pass-preseeded"),
                slskd_api_key: SecretValue::new("test-slskd-api-key-0123456789abcdef"),
                ..Default::default()
            })
            .expect("seed valid key");
        let preserved = engine_settings
            .slskd_launch_credentials()
            .expect("preserve valid key");
        assert_eq!(
            preserved.api_key().expose(),
            "test-slskd-api-key-0123456789abcdef"
        );

        secret_store
            .update(&mut |s| {
                s.slskd_api_key = SecretValue::new("role=ReadOnly;short");
            })
            .expect("seed invalid stored key");
        let healed = engine_settings
            .slskd_launch_credentials()
            .expect("replace invalid stored key");
        assert_eq!(healed.api_key().expose().len(), 64);
        assert_ne!(healed.api_key().expose(), "role=ReadOnly;short");
    }

    #[test]
    fn debug_output_redacts_all_secret_holding_types() {
        let (_settings_store, _secret_store, engine_settings) = new_engine_settings();
        let secret_user = "unique_user_sentinel_771";
        let secret_pass = "unique_pass_sentinel_882";
        engine_settings
            .set_soulseek_credentials(secret_user, secret_pass)
            .expect("save creds");

        let creds = engine_settings
            .slskd_launch_credentials()
            .expect("load launch creds");
        let secret_key = creds.api_key().expose().to_string();

        let settings_dbg = format!("{engine_settings:?}");
        let creds_dbg = format!("{creds:?}");
        let key_dbg = format!("{:?}", creds.api_key());

        for (label, output) in [
            ("EngineSettings", settings_dbg.as_str()),
            ("SlskdLaunchCredentials", creds_dbg.as_str()),
            ("SlskdApiKey", key_dbg.as_str()),
        ] {
            assert!(
                !output.contains(secret_user),
                "{label} Debug leaked username"
            );
            assert!(
                !output.contains(secret_pass),
                "{label} Debug leaked password"
            );
            assert!(
                !output.contains(&secret_key),
                "{label} Debug leaked api key"
            );
            assert!(
                output.contains("[REDACTED]"),
                "{label} Debug should show [REDACTED], got: {output}"
            );
        }
    }

    #[test]
    fn engine_settings_error_display_and_source_match_variant_contracts() {
        let secret_err = EngineSettingsError::from(SecretStoreError::LockPoisoned);
        assert!(secret_err.source().is_some());
        assert!(secret_err.to_string().contains("secret store"));

        let settings_err = EngineSettingsError::from(SettingsError::CorruptValue {
            key: "engine.built_in_engine".to_string(),
            reason: "bad".to_string(),
        });
        assert!(settings_err.source().is_some());
        assert!(settings_err.to_string().contains("settings store"));

        let corrupt = EngineSettingsError::CorruptSetting {
            key: "engine.built_in_engine".to_string(),
            reason: "bad".to_string(),
        };
        assert!(corrupt.source().is_none());
        assert!(corrupt.to_string().contains("engine.built_in_engine"));

        let missing = EngineSettingsError::MissingSoulseekCredentials;
        assert!(missing.source().is_none());
        assert!(missing.to_string().contains("Soulseek"));

        let rng_err = EngineSettingsError::RandomGenerationFailed("os rng unavailable".to_string());
        assert!(rng_err.source().is_none());
        assert!(rng_err.to_string().contains("os rng unavailable"));

        // Direct SlskdLaunchCredentials::new rejects NUL bytes without leaking values.
        let valid_key = SlskdApiKey::new("test-slskd-api-key-0123456789abcdef").expect("key");
        let nul_user = SecretValue::new("secret\0user").expect("non-blank");
        let ok_pass = SecretValue::new("secret-pass").expect("non-blank");
        let user_err = SlskdLaunchCredentials::new(nul_user, ok_pass, valid_key.clone())
            .expect_err("NUL username must fail");
        assert!(matches!(
            user_err,
            EngineSettingsError::InvalidSoulseekUsername(_)
        ));
        assert!(!user_err.to_string().contains("secret"));

        let ok_user = SecretValue::new("secret-user").expect("non-blank");
        let nul_pass = SecretValue::new("secret\0pass").expect("non-blank");
        let pass_err = SlskdLaunchCredentials::new(ok_user, nul_pass, valid_key)
            .expect_err("NUL password must fail");
        assert!(matches!(
            pass_err,
            EngineSettingsError::InvalidSoulseekPassword(_)
        ));
        assert!(!pass_err.to_string().contains("secret"));
    }

    #[test]
    fn provider_credentials_status_and_atomic_setters_preserve_sibling_secrets_without_leaking() {
        let (_settings_store, secret_store, engine_settings) = new_engine_settings();
        secret_store
            .save(&Secrets {
                slsk_username: SecretValue::new("keep_slsk_user"),
                slsk_password: SecretValue::new("keep_slsk_pass"),
                slskd_api_key: SecretValue::new("keep-slskd-key-0123456789abcdef"),
                ..Default::default()
            })
            .expect("seed soulseek secrets");

        let empty = engine_settings
            .provider_credentials_status()
            .expect("empty provider status");
        assert_eq!(empty, ProviderCredentialsStatus::default());
        assert!(!empty.spotify_app_configured());
        assert!(engine_settings
            .anthropic_api_key()
            .expect("read anthropic")
            .is_none());
        assert!(engine_settings
            .discogs_token()
            .expect("read discogs")
            .is_none());
        assert!(engine_settings
            .spotify_credentials()
            .expect("read spotify")
            .is_none());

        // Set Anthropic key.
        let s1 = engine_settings
            .set_anthropic_api_key(Some("  sk-ant-test-sentinel-901  "))
            .expect("set anthropic key");
        assert!(s1.anthropic_configured);
        assert!(!s1.discogs_configured);
        assert!(!s1.spotify_app_configured());
        assert!(!s1.spotify_connected);
        assert_eq!(
            engine_settings
                .anthropic_api_key()
                .expect("read anthropic")
                .as_ref()
                .map(|v| v.expose()),
            Some("sk-ant-test-sentinel-901")
        );

        // Set Discogs token.
        let s2 = engine_settings
            .set_discogs_token(Some("  discogs-token-sentinel-902  "))
            .expect("set discogs token");
        assert!(s2.anthropic_configured);
        assert!(s2.discogs_configured);
        assert_eq!(
            engine_settings
                .discogs_token()
                .expect("read discogs")
                .as_ref()
                .map(|v| v.expose()),
            Some("discogs-token-sentinel-902")
        );

        // Set Spotify app credentials (no refresh token yet).
        let s3 = engine_settings
            .set_spotify_app_credentials(
                Some("  spotify-cid-sentinel-903 "),
                Some(" spotify-csec-sentinel-904  "),
            )
            .expect("set spotify app credentials");
        assert!(s3.spotify_client_id_configured);
        assert!(s3.spotify_client_secret_configured);
        assert!(s3.spotify_app_configured());
        assert!(!s3.spotify_connected);
        let sp_before_auth = engine_settings
            .spotify_credentials()
            .expect("read spotify creds")
            .expect("spotify app configured");
        assert_eq!(
            sp_before_auth.client_id().expose(),
            "spotify-cid-sentinel-903"
        );
        assert_eq!(
            sp_before_auth.client_secret().expose(),
            "spotify-csec-sentinel-904"
        );
        assert!(sp_before_auth.refresh_token().is_none());

        // Persist Spotify refresh token.
        let s4 = engine_settings
            .set_spotify_refresh_token("  spotify-refresh-sentinel-905  ")
            .expect("set spotify refresh token");
        assert!(s4.spotify_connected);
        let sp_after_auth = engine_settings
            .spotify_credentials()
            .expect("read spotify creds after auth")
            .expect("spotify configured");
        assert_eq!(
            sp_after_auth.refresh_token().map(|v| v.expose()),
            Some("spotify-refresh-sentinel-905")
        );

        // UI status JSON and Debug never leak any secret string, and SpotifyStoredCredentials
        // redacts every field in Debug.
        let status_json = serde_json::to_string(&s4).expect("serialize provider status");
        let status_dbg = format!("{s4:?}");
        let sp_dbg = format!("{sp_after_auth:?}");
        for sentinel in [
            "keep_slsk_user",
            "keep_slsk_pass",
            "keep-slskd-key-0123456789abcdef",
            "sk-ant-test-sentinel-901",
            "discogs-token-sentinel-902",
            "spotify-cid-sentinel-903",
            "spotify-csec-sentinel-904",
            "spotify-refresh-sentinel-905",
        ] {
            assert!(
                !status_json.contains(sentinel),
                "status JSON leaked {sentinel}"
            );
            assert!(
                !status_dbg.contains(sentinel),
                "status Debug leaked {sentinel}"
            );
            assert!(
                !sp_dbg.contains(sentinel),
                "SpotifyStoredCredentials Debug leaked {sentinel}"
            );
        }
        assert!(sp_dbg.contains("[REDACTED]"));

        // Disconnect clears only spotify_refresh_token.
        let s5 = engine_settings
            .disconnect_spotify()
            .expect("disconnect spotify");
        assert!(!s5.spotify_connected);
        assert!(s5.spotify_app_configured());
        assert!(s5.anthropic_configured);
        assert!(s5.discogs_configured);

        // Clearing individual providers preserves Soulseek secrets.
        let s6 = engine_settings
            .set_anthropic_api_key(None)
            .expect("clear anthropic");
        assert!(!s6.anthropic_configured);
        assert!(s6.discogs_configured);
        let s7 = engine_settings
            .set_discogs_token(None)
            .expect("clear discogs");
        assert!(!s7.discogs_configured);
        let s8 = engine_settings
            .set_spotify_app_credentials(None, None)
            .expect("clear spotify app creds");
        assert_eq!(s8, ProviderCredentialsStatus::default());

        let stored = secret_store.load().expect("load final secrets");
        assert_eq!(
            stored.slsk_username.as_ref().map(|v| v.expose()),
            Some("keep_slsk_user")
        );
        assert_eq!(
            stored.slsk_password.as_ref().map(|v| v.expose()),
            Some("keep_slsk_pass")
        );
        assert_eq!(
            stored.slskd_api_key.as_ref().map(|v| v.expose()),
            Some("keep-slskd-key-0123456789abcdef")
        );
    }

    #[test]
    fn provider_credential_validation_rejects_bad_inputs_without_echoing_values() {
        let (_settings_store, _secret_store, engine_settings) = new_engine_settings();

        for bad in ["", "   ", "tok\0en", "tok\nen", "tok\ren"] {
            let err = engine_settings
                .set_anthropic_api_key(Some(bad))
                .expect_err("bad anthropic key must fail");
            assert!(matches!(
                err,
                EngineSettingsError::InvalidProviderCredential {
                    provider: "Anthropic",
                    ..
                }
            ));
            assert!(!err.to_string().contains("tok"));

            let err = engine_settings
                .set_discogs_token(Some(bad))
                .expect_err("bad discogs token must fail");
            assert!(matches!(
                err,
                EngineSettingsError::InvalidProviderCredential {
                    provider: "Discogs",
                    ..
                }
            ));
            assert!(!err.to_string().contains("tok"));

            let err = engine_settings
                .set_spotify_refresh_token(bad)
                .expect_err("bad spotify refresh token must fail");
            assert!(matches!(
                err,
                EngineSettingsError::InvalidProviderCredential {
                    provider: "Spotify",
                    ..
                }
            ));
            assert!(!err.to_string().contains("tok"));
        }

        // Spotify client ID cannot contain ':' (HTTP Basic auth delimiter).
        let colon_err = engine_settings
            .set_spotify_app_credentials(Some("bad:id-secret"), Some("valid-secret"))
            .expect_err("colon in client_id must fail");
        assert!(matches!(
            colon_err,
            EngineSettingsError::InvalidProviderCredential {
                provider: "Spotify",
                ..
            }
        ));
        assert!(!colon_err.to_string().contains("bad:id-secret"));

        // Partial Spotify app credential updates are rejected.
        assert!(matches!(
            engine_settings.set_spotify_app_credentials(Some("cid"), None),
            Err(EngineSettingsError::InvalidProviderCredential {
                provider: "Spotify",
                ..
            })
        ));
        assert!(matches!(
            engine_settings.set_spotify_app_credentials(None, Some("csec")),
            Err(EngineSettingsError::InvalidProviderCredential {
                provider: "Spotify",
                ..
            })
        ));
    }

    #[test]
    fn yt_dlp_last_checked_at_round_trips_rfc3339_and_rejects_corrupt_values() {
        let (settings_store, _secret_store, engine_settings) = new_engine_settings();

        assert_eq!(
            engine_settings
                .yt_dlp_last_checked_at()
                .expect("read absent timestamp"),
            None
        );

        let ts = DateTime::parse_from_rfc3339("2026-12-07T06:00:00Z")
            .expect("valid rfc3339")
            .with_timezone(&Utc);
        engine_settings
            .set_yt_dlp_last_checked_at(ts)
            .expect("persist timestamp");

        let key = SettingKey::engine("yt_dlp_last_checked_at").expect("valid key");
        assert_eq!(
            settings_store.get_entry(&key).expect("read raw").as_deref(),
            Some("2026-12-07T06:00:00Z")
        );
        assert_eq!(
            engine_settings
                .yt_dlp_last_checked_at()
                .expect("read persisted timestamp"),
            Some(ts)
        );

        settings_store
            .apply_writes(&[SettingWrite::Set {
                key,
                value: "not-a-timestamp".to_string(),
            }])
            .expect("seed corrupt timestamp");
        let err = engine_settings
            .yt_dlp_last_checked_at()
            .expect_err("corrupt timestamp must fail");
        assert!(matches!(
            err,
            EngineSettingsError::CorruptSetting { ref key, .. }
                if key == "engine.yt_dlp_last_checked_at"
        ));
    }
}
