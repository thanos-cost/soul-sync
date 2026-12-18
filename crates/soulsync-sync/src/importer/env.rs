//! The legacy setup's `.env` and `.spotify_cache`, parsed into [`LegacyEnv`].
//!
//! Uses the provider secret seeder's parsers, so the importer reads both files exactly as the
//! seeder does. No error, `Debug` output or report holds a raw line or a value: secrets are
//! [`SecretValue`]s, and errors name the file, the line number and the key only.

use std::path::{Path, PathBuf};

use soulsync_core::secrets::SecretValue;

use super::error::ImportError;
use crate::provider_seed::{
    read_env_values, read_spotify_cache, ENV_ANTHROPIC_KEY, ENV_DISCOGS_TOKEN,
    ENV_SPOTIFY_CLIENT_ID, ENV_SPOTIFY_CLIENT_SECRET,
};

pub(crate) const ENV_DEST_DIR: &str = "DEST_DIR";
pub(crate) const ENV_SHARE_DIR: &str = "SHARE_DIR";
pub(crate) const ENV_DOWNLOAD_DIR: &str = "DOWNLOAD_DIR";
pub(crate) const ENV_SLSK_USERNAME: &str = "SLSK_USERNAME";
pub(crate) const ENV_SLSK_PASSWORD: &str = "SLSK_PASSWORD";

/// Name of the folder beside `.env` that `/data` maps to.
const DATA_FOLDER_NAME: &str = "data";

/// Everything the importer reads from `.env` and `.spotify_cache`.
#[derive(Debug, Clone)]
pub(crate) struct LegacyEnv {
    /// Host path of the dest root (`DEST_DIR`), the target of `/dest`.
    pub dest_dir: PathBuf,
    /// Host path of the share root (`SHARE_DIR`), the target of `/share`.
    pub share_dir: PathBuf,
    /// Host path of slskd's downloads folder (`DOWNLOAD_DIR`), the target of `/downloads`.
    pub download_dir: PathBuf,
    /// The `data/` folder beside the `.env` file, the target of `/data`.
    pub data_dir: PathBuf,
    pub slsk_username: Option<SecretValue>,
    pub slsk_password: Option<SecretValue>,
    pub anthropic_api_key: Option<SecretValue>,
    pub discogs_token: Option<SecretValue>,
    pub spotify_client_id: Option<SecretValue>,
    pub spotify_client_secret: Option<SecretValue>,
    /// `refresh_token` from `.spotify_cache`.
    pub spotify_refresh_token: Option<SecretValue>,
}

#[cfg(test)]
impl LegacyEnv {
    /// A `LegacyEnv` with the four paths and no secret.
    pub(crate) fn for_paths(
        dest_dir: PathBuf,
        share_dir: PathBuf,
        download_dir: PathBuf,
        data_dir: PathBuf,
    ) -> Self {
        Self {
            dest_dir,
            share_dir,
            download_dir,
            data_dir,
            slsk_username: None,
            slsk_password: None,
            anthropic_api_key: None,
            discogs_token: None,
            spotify_client_id: None,
            spotify_client_secret: None,
            spotify_refresh_token: None,
        }
    }
}

/// Parse `.env` and `.spotify_cache`. `DEST_DIR`, `SHARE_DIR` and `DOWNLOAD_DIR` are required
/// absolute paths; every secret is optional.
pub(crate) fn read_legacy_env(
    env_file: &Path,
    spotify_cache: &Path,
) -> Result<LegacyEnv, ImportError> {
    let [dest, share, download, slsk_username, slsk_password, anthropic, discogs, client_id, client_secret] =
        read_env_values(
            env_file,
            [
                ENV_DEST_DIR,
                ENV_SHARE_DIR,
                ENV_DOWNLOAD_DIR,
                ENV_SLSK_USERNAME,
                ENV_SLSK_PASSWORD,
                ENV_ANTHROPIC_KEY,
                ENV_DISCOGS_TOKEN,
                ENV_SPOTIFY_CLIENT_ID,
                ENV_SPOTIFY_CLIENT_SECRET,
            ],
        )
        .map_err(ImportError::EnvFile)?;
    let dest_dir = required_path(ENV_DEST_DIR, dest)?;
    let share_dir = required_path(ENV_SHARE_DIR, share)?;
    let download_dir = required_path(ENV_DOWNLOAD_DIR, download)?;
    let spotify_refresh_token =
        read_spotify_cache(spotify_cache).map_err(ImportError::SpotifyCache)?;
    let data_dir = env_file
        .parent()
        .unwrap_or_else(|| Path::new(""))
        .join(DATA_FOLDER_NAME);
    Ok(LegacyEnv {
        dest_dir,
        share_dir,
        download_dir,
        data_dir,
        slsk_username,
        slsk_password,
        anthropic_api_key: anthropic,
        discogs_token: discogs,
        spotify_client_id: client_id,
        spotify_client_secret: client_secret,
        spotify_refresh_token,
    })
}

fn required_path(key: &'static str, value: Option<SecretValue>) -> Result<PathBuf, ImportError> {
    let value = value.ok_or(ImportError::MissingEnvPath { key })?;
    let path = PathBuf::from(value.expose());
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(ImportError::RelativeEnvPath { key })
    }
}
