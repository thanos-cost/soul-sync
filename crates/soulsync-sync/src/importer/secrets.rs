//! Secrets and settings stage.
//!
//! [`write_secrets`] writes the `.env` and `.spotify_cache` secrets and a fresh slskd API key in
//! one [`SecretStore::update`], so the secret file is replaced atomically at mode 0600 and keeps
//! every field the import does not set. [`write_engine_settings`] writes `engine.download_dir`
//! and `engine.scheduled_time`. [`turn_on_built_in_engine`] sets `engine.built_in_engine` to
//! true; `run_import` calls it only after the row transaction committed.
//!
//! Every write converges on a rerun: the same inputs give the same secret file, apart from the
//! slskd API key, and the same settings. No log line or report holds a secret value.

use std::path::PathBuf;

use soulsync_core::secrets::{SecretStore, SecretValue};

use super::env::LegacyEnv;
use super::error::ImportError;
use super::report::{EngineSettingsSet, SecretKeysSet};
use super::LOG_TARGET;
use crate::settings::{
    self, validate_download_dir, EngineSettings, EngineSettingsError, ScheduledTime,
};

/// Write the secrets `.env` and `.spotify_cache` hold and a fresh slskd API key, and report which
/// keys were set. A key absent from `.env` is not set and keeps whatever the store holds.
pub(crate) fn write_secrets(
    store: &dyn SecretStore,
    env: &LegacyEnv,
) -> Result<SecretKeysSet, ImportError> {
    let api_key = generate_slskd_api_key()?;
    let set = SecretKeysSet {
        slsk_username: env.slsk_username.is_some(),
        slsk_password: env.slsk_password.is_some(),
        slskd_api_key: true,
        anthropic_api_key: env.anthropic_api_key.is_some(),
        discogs_token: env.discogs_token.is_some(),
        spotify_client_id: env.spotify_client_id.is_some(),
        spotify_client_secret: env.spotify_client_secret.is_some(),
        spotify_refresh_token: env.spotify_refresh_token.is_some(),
    };
    store.update(&mut |secrets| {
        for (field, value) in [
            (&mut secrets.slsk_username, &env.slsk_username),
            (&mut secrets.slsk_password, &env.slsk_password),
            (&mut secrets.anthropic_api_key, &env.anthropic_api_key),
            (&mut secrets.discogs_token, &env.discogs_token),
            (&mut secrets.spotify_client_id, &env.spotify_client_id),
            (
                &mut secrets.spotify_client_secret,
                &env.spotify_client_secret,
            ),
            (
                &mut secrets.spotify_refresh_token,
                &env.spotify_refresh_token,
            ),
        ] {
            if let Some(value) = value {
                *field = Some(value.clone());
            }
        }
        secrets.slskd_api_key = Some(api_key.clone());
    })?;
    tracing::info!(target: LOG_TARGET, keys = ?set, "secrets written");
    Ok(set)
}

/// The engine settings an import writes, checked before the first write of the import.
#[derive(Debug)]
pub(crate) struct EngineSettingsPlan {
    download_dir: PathBuf,
    /// `None` when `songs.db` has no `scheduled_time` row, which keeps the default.
    scheduled_time: Option<ScheduledTime>,
}

/// Check `DOWNLOAD_DIR` and `songs.db`'s `scheduled_time` with the rules the setters apply, so a
/// bad value refuses the import before anything is written.
pub(crate) fn plan_engine_settings(
    env: &LegacyEnv,
    scheduled_time: Option<&str>,
) -> Result<EngineSettingsPlan, ImportError> {
    validate_download_dir(&env.download_dir)?;
    Ok(EngineSettingsPlan {
        download_dir: env.download_dir.clone(),
        scheduled_time: scheduled_time.map(ScheduledTime::parse).transpose()?,
    })
}

/// Write `engine.download_dir` and, when `songs.db` had one, `engine.scheduled_time`. The
/// returned set's `built_in_engine` is always false.
pub(crate) fn write_engine_settings(
    settings: &EngineSettings,
    plan: &EngineSettingsPlan,
) -> Result<EngineSettingsSet, ImportError> {
    settings.set_download_dir(Some(&plan.download_dir))?;
    if let Some(time) = plan.scheduled_time {
        settings.set_scheduled_time(time)?;
    }
    let set = EngineSettingsSet {
        download_dir: true,
        scheduled_time: plan.scheduled_time.is_some(),
        built_in_engine: false,
    };
    tracing::info!(target: LOG_TARGET, settings = ?set, "engine settings written");
    Ok(set)
}

/// Set `engine.built_in_engine` to true. Returns whether it was set.
pub(crate) fn turn_on_built_in_engine(settings: &EngineSettings) -> Result<bool, ImportError> {
    settings.set_built_in_engine(true)?;
    tracing::info!(target: LOG_TARGET, "built-in engine turned on");
    Ok(true)
}

/// A fresh slskd API key from the generator `EngineSettings::slskd_launch_credentials` uses.
fn generate_slskd_api_key() -> Result<SecretValue, ImportError> {
    let key = settings::generate_slskd_api_key()?;
    SecretValue::new(key.expose())
        .ok_or(EngineSettingsError::InvalidSlskdApiKey("slskd API key must not be blank").into())
}
