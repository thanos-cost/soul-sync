//! Provider secret seeder for test data folders.
//!
//! Copies the Anthropic key, the Discogs token, the Spotify client ID and client secret from a
//! `.env` file, and the Spotify refresh token from a spotipy `.spotify_cache` file, into
//! `<data_dir>/secrets.json` through [`FileSecretStore::update`], which writes the file at mode
//! 0600 and keeps every other field. The seeder never writes a Soulseek username or password, and
//! with `require_no_soulseek` it refuses to touch a secret file that already holds one.
//!
//! The thin command-line wrapper is the `seed_provider_secrets` Cargo example. The desktop app
//! never calls this module and the example is not part of the app bundle.
//!
//! No value read from either input appears in a log line, an error message, a `Debug` output or
//! the report: errors name the file, the line number and the key, never the line's text.

use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use soulsync_core::app_paths::AppPaths;
use soulsync_core::secrets::{
    FileSecretStore, SecretStore, SecretStoreError, SecretValue, Secrets,
};

/// `.env` key holding the Anthropic API key.
pub const ENV_ANTHROPIC_KEY: &str = "SOULSEEK_SYNC_ANTHROPIC_KEY";
/// `.env` key holding the Discogs personal access token.
pub const ENV_DISCOGS_TOKEN: &str = "DISCOGS_TOKEN";
/// `.env` key holding the Spotify client ID.
pub const ENV_SPOTIFY_CLIENT_ID: &str = "SPOTIFY_CLIENT_ID";
/// `.env` key holding the Spotify client secret.
pub const ENV_SPOTIFY_CLIENT_SECRET: &str = "SPOTIFY_CLIENT_SECRET";

/// Inputs of [`seed_provider_secrets`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedProviderSecretsOptions {
    /// Data folder whose `secrets.json` receives the provider secrets.
    pub data_dir: PathBuf,
    /// Optional `.env` file with the four provider keys.
    pub dot_env: Option<PathBuf>,
    /// Optional spotipy `.spotify_cache` JSON file with `refresh_token`.
    pub spotify_cache: Option<PathBuf>,
    /// Refuse when `secrets.json` holds a Soulseek username or password.
    pub require_no_soulseek: bool,
}

/// Which secret-store keys one [`seed_provider_secrets`] run set. It holds no value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeedProviderSecretsReport {
    pub secrets_path: PathBuf,
    pub anthropic_api_key: bool,
    pub discogs_token: bool,
    pub spotify_client_id: bool,
    pub spotify_client_secret: bool,
    pub spotify_refresh_token: bool,
}

impl SeedProviderSecretsReport {
    /// Return `true` when the run set at least one key.
    pub fn any_set(&self) -> bool {
        self.anthropic_api_key
            || self.discogs_token
            || self.spotify_client_id
            || self.spotify_client_secret
            || self.spotify_refresh_token
    }
}

impl fmt::Display for SeedProviderSecretsReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "secret file: {}", self.secrets_path.display())?;
        for (key, set) in [
            ("anthropic_api_key", self.anthropic_api_key),
            ("discogs_token", self.discogs_token),
            ("spotify_client_id", self.spotify_client_id),
            ("spotify_client_secret", self.spotify_client_secret),
            ("spotify_refresh_token", self.spotify_refresh_token),
        ] {
            writeln!(f, "{key}: {}", if set { "set" } else { "not set" })?;
        }
        Ok(())
    }
}

/// The input file an error refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedInput {
    DotEnv,
    SpotifyCache,
}

impl fmt::Display for SeedInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DotEnv => f.write_str(".env file"),
            Self::SpotifyCache => f.write_str("Spotify cache file"),
        }
    }
}

/// Typed errors returned by [`parse_seed_args`] and [`seed_provider_secrets`].
///
/// Neither `Display` nor `Debug` holds a byte of either input file: errors carry the path, the
/// line number, the key name and the kind of JSON error only.
#[derive(Debug)]
pub enum SeedProviderSecretsError {
    /// The command line was invalid. The text names the flag, never a value.
    Usage(String),
    /// Reading an input file failed.
    ReadInput {
        input: SeedInput,
        path: PathBuf,
        source: io::Error,
    },
    /// An input file is not valid UTF-8.
    NotUtf8 { input: SeedInput, path: PathBuf },
    /// A provider key's value in the `.env` file opens a quote it never closes.
    UnterminatedQuote {
        path: PathBuf,
        line: usize,
        key: &'static str,
    },
    /// A provider key's value holds a control character such as a line break or a tab.
    InvalidValue {
        input: SeedInput,
        path: PathBuf,
        line: Option<usize>,
        key: &'static str,
    },
    /// The Spotify cache file is not the JSON object spotipy writes.
    InvalidSpotifyCache { path: PathBuf, reason: String },
    /// `require_no_soulseek` was set and the secret file holds a Soulseek username or password.
    SoulseekCredentialsPresent { path: PathBuf },
    /// Loading or updating the secret file failed.
    SecretStore(SecretStoreError),
}

impl From<SecretStoreError> for SeedProviderSecretsError {
    fn from(source: SecretStoreError) -> Self {
        Self::SecretStore(source)
    }
}

impl fmt::Display for SeedProviderSecretsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(detail) => write!(f, "usage error: {detail}"),
            Self::ReadInput {
                input,
                path,
                source,
            } => write!(f, "could not read the {input} {}: {source}", path.display()),
            Self::NotUtf8 { input, path } => {
                write!(f, "the {input} {} is not valid UTF-8", path.display())
            }
            Self::UnterminatedQuote { path, line, key } => write!(
                f,
                "{key} on line {line} of {} opens a quote that never closes",
                path.display()
            ),
            Self::InvalidValue {
                input,
                path,
                line: Some(line),
                key,
            } => write!(
                f,
                "{key} on line {line} of the {input} {} holds a control character",
                path.display()
            ),
            Self::InvalidValue {
                input,
                path,
                line: None,
                key,
            } => write!(
                f,
                "{key} in the {input} {} holds a control character",
                path.display()
            ),
            Self::InvalidSpotifyCache { path, reason } => {
                write!(f, "the Spotify cache file {} is invalid: {reason}", path.display())
            }
            Self::SoulseekCredentialsPresent { path } => write!(
                f,
                "{} holds a Soulseek username or password; refusing because --require-no-soulseek is set",
                path.display()
            ),
            Self::SecretStore(source) => write!(f, "{source}"),
        }
    }
}

impl Error for SeedProviderSecretsError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ReadInput { source, .. } => Some(source),
            Self::SecretStore(source) => Some(source),
            Self::Usage(_)
            | Self::NotUtf8 { .. }
            | Self::UnterminatedQuote { .. }
            | Self::InvalidValue { .. }
            | Self::InvalidSpotifyCache { .. }
            | Self::SoulseekCredentialsPresent { .. } => None,
        }
    }
}

/// Usage line printed by the `seed_provider_secrets` example.
pub const SEED_USAGE: &str = "usage: seed_provider_secrets --data-dir <dir> [--require-no-soulseek] [--env-file <path>] [--spotify-cache <path>]";

/// Parse the example's arguments (without the program name).
pub fn parse_seed_args<I>(args: I) -> Result<SeedProviderSecretsOptions, SeedProviderSecretsError>
where
    I: IntoIterator<Item = String>,
{
    let mut data_dir = None;
    let mut dot_env = None;
    let mut spotify_cache = None;
    let mut require_no_soulseek = false;
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--require-no-soulseek" => {
                require_no_soulseek = true;
                continue;
            }
            "--data-dir" => &mut data_dir,
            "--env-file" => &mut dot_env,
            "--spotify-cache" => &mut spotify_cache,
            _ => {
                return Err(SeedProviderSecretsError::Usage(
                    "unknown argument; expected --data-dir, --env-file, --spotify-cache or --require-no-soulseek"
                        .to_string(),
                ))
            }
        };
        let value = args
            .next()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| SeedProviderSecretsError::Usage(format!("{flag} needs a path")))?;
        if slot.replace(PathBuf::from(value)).is_some() {
            return Err(SeedProviderSecretsError::Usage(format!(
                "{flag} was given twice"
            )));
        }
    }
    let data_dir = data_dir
        .ok_or_else(|| SeedProviderSecretsError::Usage("--data-dir is required".to_string()))?;
    Ok(SeedProviderSecretsOptions {
        data_dir,
        dot_env,
        spotify_cache,
        require_no_soulseek,
    })
}

/// Provider values read from the inputs, before they reach the secret store.
#[derive(Default)]
struct ProviderValues {
    anthropic_api_key: Option<SecretValue>,
    discogs_token: Option<SecretValue>,
    spotify_client_id: Option<SecretValue>,
    spotify_client_secret: Option<SecretValue>,
    spotify_refresh_token: Option<SecretValue>,
}

impl ProviderValues {
    fn is_empty(&self) -> bool {
        self.anthropic_api_key.is_none()
            && self.discogs_token.is_none()
            && self.spotify_client_id.is_none()
            && self.spotify_client_secret.is_none()
            && self.spotify_refresh_token.is_none()
    }

    fn apply(&self, secrets: &mut Secrets) {
        let fields = [
            (&self.anthropic_api_key, &mut secrets.anthropic_api_key),
            (&self.discogs_token, &mut secrets.discogs_token),
            (&self.spotify_client_id, &mut secrets.spotify_client_id),
            (
                &self.spotify_client_secret,
                &mut secrets.spotify_client_secret,
            ),
            (
                &self.spotify_refresh_token,
                &mut secrets.spotify_refresh_token,
            ),
        ];
        for (value, field) in fields {
            if let Some(value) = value {
                *field = Some(value.clone());
            }
        }
    }
}

fn holds_soulseek_credentials(secrets: &Secrets) -> bool {
    secrets.slsk_username.is_some() || secrets.slsk_password.is_some()
}

/// Read the inputs and write any provider key they hold into `<data_dir>/secrets.json`.
///
/// Writes through [`FileSecretStore::update`], so the file has mode 0600 and every field the
/// inputs do not set keeps its value. Writes nothing when the inputs hold no provider key. With
/// `require_no_soulseek`, returns [`SeedProviderSecretsError::SoulseekCredentialsPresent`]
/// before any write when the file holds a Soulseek username or password.
pub fn seed_provider_secrets(
    options: &SeedProviderSecretsOptions,
) -> Result<SeedProviderSecretsReport, SeedProviderSecretsError> {
    let mut values = ProviderValues::default();
    if let Some(path) = &options.dot_env {
        read_dot_env(path, &mut values)?;
    }
    if let Some(path) = &options.spotify_cache {
        values.spotify_refresh_token = read_spotify_cache(path)?;
    }

    // The same path the app opens for this data folder.
    let secrets_path = AppPaths {
        data_dir: options.data_dir.clone(),
        cache_dir: options.data_dir.clone(),
        is_overridden: true,
    }
    .secrets_path();
    let store = FileSecretStore::new(secrets_path.clone());
    if options.require_no_soulseek && holds_soulseek_credentials(&store.load()?) {
        return Err(SeedProviderSecretsError::SoulseekCredentialsPresent { path: secrets_path });
    }

    let report = SeedProviderSecretsReport {
        secrets_path,
        anthropic_api_key: values.anthropic_api_key.is_some(),
        discogs_token: values.discogs_token.is_some(),
        spotify_client_id: values.spotify_client_id.is_some(),
        spotify_client_secret: values.spotify_client_secret.is_some(),
        spotify_refresh_token: values.spotify_refresh_token.is_some(),
    };
    if values.is_empty() {
        return Ok(report);
    }

    let mut refused = false;
    store.update(&mut |secrets| {
        // Checked again under the store's write lock: a file that gained Soulseek credentials
        // after the load above is saved back unchanged.
        if options.require_no_soulseek && holds_soulseek_credentials(secrets) {
            refused = true;
            return;
        }
        values.apply(secrets);
    })?;
    if refused {
        return Err(SeedProviderSecretsError::SoulseekCredentialsPresent {
            path: report.secrets_path,
        });
    }
    Ok(report)
}

fn read_utf8(input: SeedInput, path: &Path) -> Result<String, SeedProviderSecretsError> {
    let bytes = fs::read(path).map_err(|source| SeedProviderSecretsError::ReadInput {
        input,
        path: path.to_path_buf(),
        source,
    })?;
    String::from_utf8(bytes).map_err(|_| SeedProviderSecretsError::NotUtf8 {
        input,
        path: path.to_path_buf(),
    })
}

fn checked_value(
    raw: &str,
    input: SeedInput,
    path: &Path,
    line: Option<usize>,
    key: &'static str,
) -> Result<Option<SecretValue>, SeedProviderSecretsError> {
    let trimmed = raw.trim();
    if trimmed.chars().any(char::is_control) {
        return Err(SeedProviderSecretsError::InvalidValue {
            input,
            path: path.to_path_buf(),
            line,
            key,
        });
    }
    Ok(SecretValue::new(trimmed))
}

/// Read the four provider keys from a `.env` file into `values`.
fn read_dot_env(path: &Path, values: &mut ProviderValues) -> Result<(), SeedProviderSecretsError> {
    let [anthropic, discogs, client_id, client_secret] = read_env_values(
        path,
        [
            ENV_ANTHROPIC_KEY,
            ENV_DISCOGS_TOKEN,
            ENV_SPOTIFY_CLIENT_ID,
            ENV_SPOTIFY_CLIENT_SECRET,
        ],
    )?;
    values.anthropic_api_key = anthropic;
    values.discogs_token = discogs;
    values.spotify_client_id = client_id;
    values.spotify_client_secret = client_secret;
    Ok(())
}

/// Read the values of `keys` from a `.env` file, in the order of `keys`. A key with no line, or
/// whose last line holds a blank value, is `None`.
///
/// Parses `KEY=VALUE` lines the way python-dotenv reads `.env`: blank lines and
/// `#` comments are skipped, an `export ` prefix is allowed, a value in single or double quotes
/// keeps everything between the quotes, an unquoted value ends at ` #`, and a later line wins.
/// Lines for other keys, and lines without `=`, are ignored without being inspected further.
pub(crate) fn read_env_values<const N: usize>(
    path: &Path,
    keys: [&'static str; N],
) -> Result<[Option<SecretValue>; N], SeedProviderSecretsError> {
    let text = read_utf8(SeedInput::DotEnv, path)?;
    let mut values: [Option<SecretValue>; N] = std::array::from_fn(|_| None);
    for (index, raw_line) in text.lines().enumerate() {
        let line_number = index + 1;
        let line = raw_line.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((raw_key, raw_value)) = line.split_once('=') else {
            continue;
        };
        let raw_key = raw_key.trim();
        let Some(slot_index) = keys.iter().position(|key| *key == raw_key) else {
            continue;
        };
        let key = keys[slot_index];
        let value = raw_value.trim_start();
        let unquoted = match value.chars().next() {
            Some(quote @ ('"' | '\'')) => {
                let rest = &value[1..];
                let Some(end) = rest.find(quote) else {
                    return Err(SeedProviderSecretsError::UnterminatedQuote {
                        path: path.to_path_buf(),
                        line: line_number,
                        key,
                    });
                };
                &rest[..end]
            }
            _ => value.split_once(" #").map_or(value, |(before, _)| before),
        };
        values[slot_index] =
            checked_value(unquoted, SeedInput::DotEnv, path, Some(line_number), key)?;
    }
    Ok(values)
}

/// The one field of spotipy's cache file the seeder reads. Other fields are ignored.
#[derive(Deserialize)]
struct SpotifyCacheFile {
    refresh_token: Option<String>,
}

fn describe_json_error(err: &serde_json::Error) -> String {
    let kind = match err.classify() {
        serde_json::error::Category::Io => "I/O error while reading JSON",
        serde_json::error::Category::Syntax => "invalid JSON syntax",
        serde_json::error::Category::Data => "invalid JSON structure or field type",
        serde_json::error::Category::Eof => "unexpected end of JSON input",
    };
    format!("{kind} at line {}, column {}", err.line(), err.column())
}

/// Read the refresh token from a spotipy `.spotify_cache` file. A file without one is `None`.
pub(crate) fn read_spotify_cache(
    path: &Path,
) -> Result<Option<SecretValue>, SeedProviderSecretsError> {
    let text = read_utf8(SeedInput::SpotifyCache, path)?;
    let cache: SpotifyCacheFile = serde_json::from_str(&text).map_err(|err| {
        SeedProviderSecretsError::InvalidSpotifyCache {
            path: path.to_path_buf(),
            reason: describe_json_error(&err),
        }
    })?;
    match cache.refresh_token {
        Some(raw) => checked_value(&raw, SeedInput::SpotifyCache, path, None, "refresh_token"),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    const SECRETS_FILE_NAME: &str = "secrets.json";
    const ANTHROPIC: &str = "sk-ant-seed-test-41f0";
    const DISCOGS: &str = "discogs-seed-test-77ab";
    const CLIENT_ID: &str = "seedclientid0123456789abcdef0000";
    const CLIENT_SECRET: &str = "seed-client-secret-c3d4";
    const REFRESH: &str = "seed-refresh-token-e5f6";
    const SLSK_USER: &str = "seed-slsk-user";
    const SLSK_PASS: &str = "seed-slsk-pass-9911";
    const API_KEY: &str = "seed-slskd-api-key-2288";
    const ALL: [&str; 8] = [
        ANTHROPIC,
        DISCOGS,
        CLIENT_ID,
        CLIENT_SECRET,
        REFRESH,
        SLSK_USER,
        SLSK_PASS,
        API_KEY,
    ];

    fn assert_no_secret(text: &str) {
        for secret in ALL {
            assert!(!text.contains(secret), "secret leaked into {text:?}");
        }
    }

    fn assert_error_holds_no_secret(err: &SeedProviderSecretsError) {
        assert_no_secret(&err.to_string());
        assert_no_secret(&format!("{err:?}"));
    }

    fn write(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).expect("write fixture");
        path
    }

    fn env_body() -> String {
        format!(
            "# provider keys\n\
             SOULSEEK_SYNC_ANTHROPIC_KEY={ANTHROPIC}\n\
             export DISCOGS_TOKEN=\"{DISCOGS}\"\n\
             SPOTIFY_CLIENT_ID='{CLIENT_ID}'\n\
             SPOTIFY_CLIENT_SECRET={CLIENT_SECRET} # app secret\n\
             SLSK_USERNAME={SLSK_USER}\n\
             SLSK_PASSWORD={SLSK_PASS}\n\
             NOT A KEY LINE\n\n"
        )
    }

    fn cache_body() -> String {
        format!(
            "{{\"access_token\": \"seed-access\", \"token_type\": \"Bearer\", \"expires_in\": 3600, \"refresh_token\": \"{REFRESH}\", \"scope\": \"playlist-read-private\", \"expires_at\": 1}}"
        )
    }

    fn options(data_dir: &Path) -> SeedProviderSecretsOptions {
        SeedProviderSecretsOptions {
            data_dir: data_dir.to_path_buf(),
            dot_env: None,
            spotify_cache: None,
            require_no_soulseek: true,
        }
    }

    #[test]
    fn seeds_all_provider_keys_at_mode_0600_and_never_writes_soulseek_fields() {
        let dir = tempfile::tempdir().expect("temp dir");
        let data_dir = dir.path().join("data");
        let opts = SeedProviderSecretsOptions {
            dot_env: Some(write(dir.path(), ".env", &env_body())),
            spotify_cache: Some(write(dir.path(), ".spotify_cache", &cache_body())),
            ..options(&data_dir)
        };

        let report = seed_provider_secrets(&opts).expect("seed");

        assert!(report.anthropic_api_key && report.discogs_token);
        assert!(report.spotify_client_id && report.spotify_client_secret);
        assert!(report.spotify_refresh_token);
        let printed = report.to_string();
        assert_no_secret(&printed);
        assert_no_secret(&format!("{report:?}"));
        assert!(printed.contains("spotify_refresh_token: set"), "{printed}");
        assert!(printed.contains(&data_dir.join("secrets.json").display().to_string()));

        let path = data_dir.join(SECRETS_FILE_NAME);
        let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let saved = FileSecretStore::new(path).load().expect("load");
        let expose = |value: &Option<SecretValue>| value.as_ref().map(|v| v.expose().to_string());
        assert_eq!(expose(&saved.anthropic_api_key).as_deref(), Some(ANTHROPIC));
        assert_eq!(expose(&saved.discogs_token).as_deref(), Some(DISCOGS));
        assert_eq!(expose(&saved.spotify_client_id).as_deref(), Some(CLIENT_ID));
        assert_eq!(
            expose(&saved.spotify_client_secret).as_deref(),
            Some(CLIENT_SECRET)
        );
        assert_eq!(
            expose(&saved.spotify_refresh_token).as_deref(),
            Some(REFRESH)
        );
        assert!(
            saved.slsk_username.is_none(),
            "the .env Soulseek lines are never copied"
        );
        assert!(saved.slsk_password.is_none());
        assert!(saved.slskd_api_key.is_none());
    }

    #[test]
    fn keeps_sibling_fields_and_only_overwrites_keys_the_inputs_hold() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = FileSecretStore::new(dir.path().join(SECRETS_FILE_NAME));
        store
            .save(&Secrets {
                slskd_api_key: SecretValue::new(API_KEY),
                discogs_token: SecretValue::new("old-discogs"),
                spotify_refresh_token: SecretValue::new("old-refresh"),
                ..Secrets::default()
            })
            .expect("save existing");
        let opts = SeedProviderSecretsOptions {
            dot_env: Some(write(
                dir.path(),
                ".env",
                &format!("DISCOGS_TOKEN={DISCOGS}\nDISCOGS_TOKEN=\n"),
            )),
            ..options(dir.path())
        };

        let report = seed_provider_secrets(&opts).expect("seed");

        // The later blank line wins, so the Discogs token is not set and nothing is written.
        assert!(!report.any_set());
        let saved = store.load().expect("load");
        assert_eq!(
            saved.discogs_token.as_ref().map(SecretValue::expose),
            Some("old-discogs")
        );

        let opts = SeedProviderSecretsOptions {
            dot_env: Some(write(
                dir.path(),
                ".env2",
                &format!("DISCOGS_TOKEN={DISCOGS}\n"),
            )),
            ..options(dir.path())
        };
        let report = seed_provider_secrets(&opts).expect("seed");
        assert!(report.discogs_token);
        assert!(!report.spotify_refresh_token);
        let saved = store.load().expect("load");
        assert_eq!(
            saved.discogs_token.as_ref().map(SecretValue::expose),
            Some(DISCOGS)
        );
        assert_eq!(
            saved.slskd_api_key.as_ref().map(SecretValue::expose),
            Some(API_KEY)
        );
        assert_eq!(
            saved
                .spotify_refresh_token
                .as_ref()
                .map(SecretValue::expose),
            Some("old-refresh")
        );
    }

    #[test]
    fn require_no_soulseek_refuses_before_any_write_when_the_file_holds_soulseek_credentials() {
        for existing in [
            Secrets {
                slsk_username: SecretValue::new(SLSK_USER),
                ..Secrets::default()
            },
            Secrets {
                slsk_password: SecretValue::new(SLSK_PASS),
                ..Secrets::default()
            },
        ] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join(SECRETS_FILE_NAME);
            FileSecretStore::new(path.clone())
                .save(&existing)
                .expect("save existing");
            let before = fs::read(&path).expect("read before");
            let modified_before = fs::metadata(&path)
                .expect("meta")
                .modified()
                .expect("mtime");
            let opts = SeedProviderSecretsOptions {
                dot_env: Some(write(dir.path(), ".env", &env_body())),
                ..options(dir.path())
            };

            let err = seed_provider_secrets(&opts).expect_err("refused");

            assert!(matches!(
                err,
                SeedProviderSecretsError::SoulseekCredentialsPresent { .. }
            ));
            assert_error_holds_no_secret(&err);
            assert_eq!(fs::read(&path).expect("read after"), before);
            assert_eq!(
                fs::metadata(&path)
                    .expect("meta")
                    .modified()
                    .expect("mtime"),
                modified_before
            );

            // Without the flag the same file is seeded and its Soulseek fields stay as they were.
            let opts = SeedProviderSecretsOptions {
                require_no_soulseek: false,
                ..opts
            };
            seed_provider_secrets(&opts).expect("seed without the flag");
            let saved = FileSecretStore::new(path).load().expect("load");
            assert_eq!(saved.slsk_username, existing.slsk_username);
            assert_eq!(saved.slsk_password, existing.slsk_password);
            assert!(saved.anthropic_api_key.is_some());
        }
    }

    #[test]
    fn errors_name_the_file_line_and_key_but_never_the_input_bytes() {
        let dir = tempfile::tempdir().expect("temp dir");
        let cases: Vec<(PathBuf, Option<PathBuf>)> = vec![
            (
                write(dir.path(), "a.env", &format!("DISCOGS_TOKEN=\"{DISCOGS}\n")),
                None,
            ),
            (
                write(
                    dir.path(),
                    "b.env",
                    &format!("SOULSEEK_SYNC_ANTHROPIC_KEY='{ANTHROPIC}\t{CLIENT_SECRET}'\n"),
                ),
                None,
            ),
            (dir.path().join("missing.env"), None),
            (
                write(dir.path(), "ok.env", ""),
                Some(write(
                    dir.path(),
                    "bad_cache",
                    &format!("{{\"refresh_token\": \"{REFRESH}\", "),
                )),
            ),
            (
                write(dir.path(), "ok2.env", ""),
                Some(write(
                    dir.path(),
                    "wrong_type_cache",
                    &format!("{{\"access_token\": \"{REFRESH}\", \"refresh_token\": 42}}"),
                )),
            ),
        ];
        for (dot_env, spotify_cache) in cases {
            let opts = SeedProviderSecretsOptions {
                dot_env: Some(dot_env),
                spotify_cache,
                ..options(&dir.path().join("data"))
            };
            let err = seed_provider_secrets(&opts).expect_err("invalid input");
            assert_error_holds_no_secret(&err);
            assert!(!dir.path().join("data").join(SECRETS_FILE_NAME).exists());
        }

        let not_utf8 = dir.path().join("bin.env");
        fs::write(&not_utf8, [0xff, 0xfe, b'D', b'I']).expect("write");
        let err = seed_provider_secrets(&SeedProviderSecretsOptions {
            dot_env: Some(not_utf8),
            ..options(dir.path())
        })
        .expect_err("not utf-8");
        assert!(matches!(err, SeedProviderSecretsError::NotUtf8 { .. }));

        let unterminated = write(
            dir.path(),
            "c.env",
            &format!("\n\nDISCOGS_TOKEN='{DISCOGS}\n"),
        );
        let err = seed_provider_secrets(&SeedProviderSecretsOptions {
            dot_env: Some(unterminated),
            ..options(dir.path())
        })
        .expect_err("unterminated quote");
        let text = err.to_string();
        assert!(
            text.contains("DISCOGS_TOKEN") && text.contains("line 3"),
            "{text}"
        );
    }

    #[test]
    fn corrupt_secret_file_is_refused_and_left_untouched() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = write(
            dir.path(),
            SECRETS_FILE_NAME,
            &format!("{{\"slsk_password\": \"{SLSK_PASS}\""),
        );
        let opts = SeedProviderSecretsOptions {
            dot_env: Some(write(dir.path(), ".env", &env_body())),
            ..options(dir.path())
        };
        let err = seed_provider_secrets(&opts).expect_err("corrupt store");
        assert!(matches!(err, SeedProviderSecretsError::SecretStore(_)));
        assert_error_holds_no_secret(&err);
        assert_eq!(
            fs::read_to_string(&path).expect("read"),
            format!("{{\"slsk_password\": \"{SLSK_PASS}\"")
        );
    }

    #[test]
    fn parse_seed_args_accepts_the_documented_flags_and_rejects_the_rest() {
        let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let parsed = parse_seed_args(args(&[
            "--require-no-soulseek",
            "--data-dir",
            "/tmp/p4",
            "--env-file",
            "/tmp/.env",
            "--spotify-cache",
            "/tmp/.spotify_cache",
        ]))
        .expect("parse");
        assert_eq!(
            parsed,
            SeedProviderSecretsOptions {
                data_dir: PathBuf::from("/tmp/p4"),
                dot_env: Some(PathBuf::from("/tmp/.env")),
                spotify_cache: Some(PathBuf::from("/tmp/.spotify_cache")),
                require_no_soulseek: true,
            }
        );
        let minimal = parse_seed_args(args(&["--data-dir", "/tmp/p4"])).expect("parse");
        assert!(!minimal.require_no_soulseek);
        assert_eq!(minimal.dot_env, None);

        for bad in [
            args(&[]),
            args(&["--env-file", "/tmp/.env"]),
            args(&["--data-dir"]),
            args(&["--data-dir", " "]),
            args(&["--data-dir", "/a", "--data-dir", "/b"]),
            args(&["--data-dir", "/a", ANTHROPIC]),
        ] {
            let err = parse_seed_args(bad).expect_err("usage error");
            assert!(matches!(err, SeedProviderSecretsError::Usage(_)));
            assert_error_holds_no_secret(&err);
        }
    }
}
