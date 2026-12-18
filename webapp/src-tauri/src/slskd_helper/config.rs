//! Pure `slskd.yml` renderer and TCP port selection for `slskd 0.26.2`.
//!
//! Renders zero secrets so `SLSKD_SLSK_USERNAME`, `SLSKD_SLSK_PASSWORD`, `SLSKD_API_KEY`, and
//! `SLSKD_PASSWORD` take effect from the spawn environment.

use std::error::Error;
use std::fmt::{self, Write as _};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::net::TcpListener;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};

use soulsync_core::app_paths::AppPaths;
use soulsync_core::file_ops;
use soulsync_core::settings::LibraryRoots;

use super::{normalize_clean_abs_path, SlskdPathError, SlskdPaths};

/// Loopback IPv4 listen address for slskd's HTTP API (`web.ip_address`).
pub const SLSKD_WEB_LISTEN_ADDRESS: &str = "127.0.0.1";

/// Default Soulseek peer listen port in non-overridden mode.
pub const DEFAULT_SOULSEEK_LISTEN_PORT: u16 = 50300;

/// Minimum Soulseek peer listen port accepted by slskd 0.26.2 (`Options.cs:1779-1783`).
pub const MIN_SOULSEEK_LISTEN_PORT: u16 = 1024;

/// Default share filter regular expressions written to `shares.filters` in `slskd.yml`.
///
/// Reproduces the legacy setup's `data/slskd/slskd.yml.example` plus `.soulsync-desktop-tmp` for
/// desktop fill-empty writes.
pub const SLSKD_SHARE_FILTERS: &[&str] = &[
    r"\.DS_Store$",
    r"\.ini$",
    r"Thumbs\.db$",
    r"\.soulsync\.tmp\.",
    r"\.soulsync-dest",
    r"\.soulsync-desktop-tmp",
];

const MAX_PORT_ALLOCATION_ATTEMPTS: usize = 32;
const CONFIG_FILE_MODE: u32 = 0o600;
const TEMP_FILE_ATTEMPTS: usize = 16;

/// Which configured library root failed share validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShareRootRole {
    Dest,
    Share,
}

impl fmt::Display for ShareRootRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dest => f.write_str("dest root"),
            Self::Share => f.write_str("share root"),
        }
    }
}

/// Validated loopback HTTP listen port for slskd (`web.port`, range `1..=65535`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SlskdWebPort(NonZeroU16);

impl SlskdWebPort {
    /// Construct a validated slskd HTTP port (`1..=65535`).
    pub fn new(port: u16) -> Result<Self, SlskdConfigError> {
        NonZeroU16::new(port)
            .map(Self)
            .ok_or(SlskdConfigError::InvalidWebPort(port))
    }

    pub const fn get(self) -> u16 {
        self.0.get()
    }

    pub const fn non_zero(self) -> NonZeroU16 {
        self.0
    }
}

/// Validated Soulseek peer listen port for slskd (`soulseek.listen_port`, range `1024..=65535`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SoulseekListenPort(NonZeroU16);

impl SoulseekListenPort {
    /// Default Soulseek peer listen port (`50300`).
    pub const DEFAULT: Self = match NonZeroU16::new(DEFAULT_SOULSEEK_LISTEN_PORT) {
        Some(port) => Self(port),
        None => unreachable!(),
    };

    /// Construct a validated Soulseek listen port (`1024..=65535`).
    pub fn new(port: u16) -> Result<Self, SlskdConfigError> {
        if port < MIN_SOULSEEK_LISTEN_PORT {
            return Err(SlskdConfigError::InvalidListenPort(port));
        }
        NonZeroU16::new(port)
            .map(Self)
            .ok_or(SlskdConfigError::InvalidListenPort(port))
    }

    pub const fn get(self) -> u16 {
        self.0.get()
    }

    pub const fn non_zero(self) -> NonZeroU16 {
        self.0
    }
}

/// Distinct, validated HTTP and Soulseek TCP ports for one slskd helper launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SlskdPorts {
    web_port: SlskdWebPort,
    listen_port: SoulseekListenPort,
}

impl SlskdPorts {
    /// Pair a validated HTTP port and Soulseek listen port, rejecting port collisions.
    pub fn new(
        web_port: SlskdWebPort,
        listen_port: SoulseekListenPort,
    ) -> Result<Self, SlskdConfigError> {
        if web_port.get() == listen_port.get() {
            return Err(SlskdConfigError::CollidingPorts(web_port.get()));
        }
        Ok(Self {
            web_port,
            listen_port,
        })
    }

    /// Choose free TCP ports by binding loopback port `0`.
    ///
    /// When `is_overridden` is `false` (default data folder), uses `50300` for Soulseek and a free
    /// loopback port other than `50300` for HTTP. When `is_overridden` is `true`
    /// (`SOULSYNC_DATA_DIR`), chooses a free Soulseek listen port in `1024..=65535` other than
    /// `50300` and a distinct free loopback port for HTTP.
    pub fn choose(is_overridden: bool) -> Result<Self, SlskdConfigError> {
        choose_ports_with(is_overridden, || {
            let listener = TcpListener::bind((SLSKD_WEB_LISTEN_ADDRESS, 0))
                .map_err(SlskdConfigError::PortAllocationFailed)?;
            let port = listener
                .local_addr()
                .map_err(SlskdConfigError::PortAllocationFailed)?
                .port();
            Ok((listener, port))
        })
    }

    pub const fn web_port(self) -> SlskdWebPort {
        self.web_port
    }

    pub const fn listen_port(self) -> SoulseekListenPort {
        self.listen_port
    }

    /// Loopback HTTP base URL for local slskd API calls (`http://127.0.0.1:<web_port>`).
    pub fn loopback_base_url(self) -> String {
        format!("http://{SLSKD_WEB_LISTEN_ADDRESS}:{}", self.web_port.get())
    }
}

/// Typed errors returned by slskd configuration rendering, port selection, and file writing.
///
/// Neither `Display` nor `Debug` ever emits a secret value.
#[derive(Debug)]
pub enum SlskdConfigError {
    /// The resolved data folder path failed validation.
    InvalidDataFolder(SlskdPathError),
    /// A configured library root path failed slskd share validation.
    InvalidSharePath {
        role: ShareRootRole,
        reason: SlskdPathError,
    },
    /// Two disjoint library roots share a basename and both paths contain `]`, which cannot be
    /// safely aliased under slskd 0.26.2's greedy `^\[(.*)\](.*)$` share parser.
    UnaliasableShareCollision {
        dest_path: PathBuf,
        share_path: PathBuf,
    },
    /// `web.port` was outside `1..=65535`.
    InvalidWebPort(u16),
    /// `soulseek.listen_port` was outside `1024..=65535`.
    InvalidListenPort(u16),
    /// `web.port` and `soulseek.listen_port` resolved to the same TCP port.
    CollidingPorts(u16),
    /// `soulseek.listen_port` was `50300` while the data folder override (`SOULSYNC_DATA_DIR`) is active.
    ReservedOverrideListenPort,
    /// Binding a loopback TCP socket on port `0` failed to allocate a valid free port.
    PortAllocationFailed(io::Error),
    /// The `engine.download_dir` setting failed slskd path validation.
    InvalidDownloadsFolder(SlskdPathError),
    /// Creating `<data folder>/slskd`, the downloads folder, or `incomplete` failed.
    CreateFolder { path: PathBuf, source: io::Error },
    /// slskd 0.26.2 refuses to start unless it can write to the downloads and incomplete folders.
    FolderNotWritable { path: PathBuf, source: io::Error },
    /// Writing, syncing, or atomically renaming `slskd.yml` failed.
    Io { path: PathBuf, source: io::Error },
}

impl From<SlskdPathError> for SlskdConfigError {
    fn from(source: SlskdPathError) -> Self {
        Self::InvalidDataFolder(source)
    }
}

impl fmt::Display for SlskdConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDataFolder(source) => {
                write!(f, "invalid data folder for slskd helper: {source}")
            }
            Self::InvalidSharePath { role, reason } => {
                write!(f, "invalid {role} for slskd shares: {reason}")
            }
            Self::UnaliasableShareCollision {
                dest_path,
                share_path,
            } => write!(
                f,
                "cannot disambiguate colliding share basenames because both paths contain ']': {} and {}",
                dest_path.display(),
                share_path.display()
            ),
            Self::InvalidWebPort(port) => {
                write!(f, "invalid slskd HTTP port {port}: must be in 1..=65535")
            }
            Self::InvalidListenPort(port) => write!(
                f,
                "invalid Soulseek listen port {port}: must be in {MIN_SOULSEEK_LISTEN_PORT}..=65535"
            ),
            Self::CollidingPorts(port) => write!(
                f,
                "slskd HTTP port and Soulseek listen port must differ (both were {port})"
            ),
            Self::ReservedOverrideListenPort => write!(
                f,
                "Soulseek listen port {DEFAULT_SOULSEEK_LISTEN_PORT} is forbidden when SOULSYNC_DATA_DIR override is active"
            ),
            Self::PortAllocationFailed(source) => {
                write!(f, "failed to allocate a free TCP port for slskd: {source}")
            }
            Self::InvalidDownloadsFolder(source) => {
                write!(f, "invalid downloads folder for slskd: {source}")
            }
            Self::FolderNotWritable { path, source } => write!(
                f,
                "slskd folder {} is not writable: {source}",
                path.display()
            ),
            Self::CreateFolder { path, source } => write!(
                f,
                "failed to create slskd folder {}: {source}",
                path.display()
            ),
            Self::Io { path, source } => {
                write!(f, "failed to write slskd config at {}: {source}", path.display())
            }
        }
    }
}

impl Error for SlskdConfigError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidDataFolder(source) => Some(source),
            Self::InvalidSharePath { reason, .. } => Some(reason),
            Self::InvalidDownloadsFolder(source) => Some(source),
            Self::PortAllocationFailed(source)
            | Self::CreateFolder { source, .. }
            | Self::FolderNotWritable { source, .. }
            | Self::Io { source, .. } => Some(source),
            Self::UnaliasableShareCollision { .. }
            | Self::InvalidWebPort(_)
            | Self::InvalidListenPort(_)
            | Self::CollidingPorts(_)
            | Self::ReservedOverrideListenPort => None,
        }
    }
}

fn allocate_port_with<G, F>(
    min_port: u16,
    excluded: &[u16],
    allocate: &mut F,
) -> Result<(G, u16), SlskdConfigError>
where
    F: FnMut() -> Result<(G, u16), SlskdConfigError>,
{
    let mut held = Vec::new();
    for _ in 0..MAX_PORT_ALLOCATION_ATTEMPTS {
        let (guard, port) = allocate()?;
        if port >= min_port && !excluded.contains(&port) {
            return Ok((guard, port));
        }
        held.push(guard);
    }

    Err(SlskdConfigError::PortAllocationFailed(io::Error::new(
        io::ErrorKind::AddrNotAvailable,
        "exhausted attempts to allocate a non-reserved free TCP port",
    )))
}

fn choose_ports_with<G, F>(
    is_overridden: bool,
    mut allocate: F,
) -> Result<SlskdPorts, SlskdConfigError>
where
    F: FnMut() -> Result<(G, u16), SlskdConfigError>,
{
    if is_overridden {
        let (_listen_guard, raw_listen) = allocate_port_with(
            MIN_SOULSEEK_LISTEN_PORT,
            &[DEFAULT_SOULSEEK_LISTEN_PORT],
            &mut allocate,
        )?;
        let (_web_guard, raw_web) = allocate_port_with(
            1,
            &[DEFAULT_SOULSEEK_LISTEN_PORT, raw_listen],
            &mut allocate,
        )?;
        SlskdPorts::new(
            SlskdWebPort::new(raw_web)?,
            SoulseekListenPort::new(raw_listen)?,
        )
    } else {
        let (_web_guard, raw_web) =
            allocate_port_with(1, &[DEFAULT_SOULSEEK_LISTEN_PORT], &mut allocate)?;
        SlskdPorts::new(SlskdWebPort::new(raw_web)?, SoulseekListenPort::DEFAULT)
    }
}

fn path_contains(ancestor: &str, descendant: &str) -> bool {
    ancestor == descendant
        || descendant
            .strip_prefix(ancestor)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn path_basename(normalized_abs_path: &str) -> &str {
    normalized_abs_path
        .trim_end_matches('\\')
        .rsplit('/')
        .next()
        .unwrap_or(normalized_abs_path)
}

fn sanitize_alias_segment(basename: &str) -> String {
    let cleaned: String = basename
        .chars()
        .map(|ch| match ch {
            '/' | '\\' | '[' | ']' => '-',
            other => other,
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "library".to_string()
    } else {
        trimmed.to_string()
    }
}

fn resolve_share_entries(library_roots: &LibraryRoots) -> Result<Vec<String>, SlskdConfigError> {
    let dest = match library_roots.dest_path() {
        Some(path) => Some(normalize_clean_abs_path(path.as_path()).map_err(|reason| {
            SlskdConfigError::InvalidSharePath {
                role: ShareRootRole::Dest,
                reason,
            }
        })?),
        None => None,
    };
    let share = match library_roots.share_path() {
        Some(path) => Some(normalize_clean_abs_path(path.as_path()).map_err(|reason| {
            SlskdConfigError::InvalidSharePath {
                role: ShareRootRole::Share,
                reason,
            }
        })?),
        None => None,
    };

    match (dest, share) {
        (None, None) => Ok(Vec::new()),
        (Some(dest_path), None) => Ok(vec![dest_path]),
        (None, Some(share_path)) => Ok(vec![share_path]),
        (Some(dest_path), Some(share_path)) => {
            if path_contains(&share_path, &dest_path) {
                return Ok(vec![share_path]);
            }
            if path_contains(&dest_path, &share_path) {
                return Ok(vec![dest_path]);
            }

            let dest_base = path_basename(&dest_path);
            let share_base = path_basename(&share_path);
            if dest_base.to_lowercase() != share_base.to_lowercase() {
                return Ok(vec![dest_path, share_path]);
            }

            let dest_has_close_bracket = dest_path.contains(']');
            let share_has_close_bracket = share_path.contains(']');
            match (dest_has_close_bracket, share_has_close_bracket) {
                (false, false) => Ok(vec![
                    format!("[dest-{}]{dest_path}", sanitize_alias_segment(dest_base)),
                    format!("[share-{}]{share_path}", sanitize_alias_segment(share_base)),
                ]),
                (true, false) => Ok(vec![
                    dest_path,
                    format!("[share-{}]{share_path}", sanitize_alias_segment(share_base)),
                ]),
                (false, true) => Ok(vec![
                    format!("[dest-{}]{dest_path}", sanitize_alias_segment(dest_base)),
                    share_path,
                ]),
                (true, true) => Err(SlskdConfigError::UnaliasableShareCollision {
                    dest_path: PathBuf::from(dest_path),
                    share_path: PathBuf::from(share_path),
                }),
            }
        }
    }
}

fn resolve_paths(
    app_paths: &AppPaths,
    downloads_dir: Option<&Path>,
) -> Result<SlskdPaths, SlskdConfigError> {
    SlskdPaths::from_app_paths(app_paths)?
        .with_downloads_dir(downloads_dir)
        .map_err(SlskdConfigError::InvalidDownloadsFolder)
}

fn is_safe_plain_yaml_path(value: &str) -> bool {
    value.starts_with('/')
        && !value.ends_with(' ')
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'-' | b'_' | b' ')
        })
}

fn format_yaml_path_scalar(value: &str) -> String {
    if is_safe_plain_yaml_path(value) {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', "''"))
    }
}

/// Pure renderer producing `slskd.yml` for `slskd 0.26.2` with zero secrets.
///
/// Enforces that `soulseek.listen_port` is never `50300` when `app_paths.is_overridden` is `true`,
/// deduplicates overlapping library roots, disambiguates colliding disjoint share basenames, and
/// omits all secret keys so spawn environment variables apply. `downloads_dir` is the
/// `engine.download_dir` setting; `None` writes `<data folder>/slskd/downloads`.
pub fn render_slskd_config(
    app_paths: &AppPaths,
    library_roots: &LibraryRoots,
    downloads_dir: Option<&Path>,
    ports: SlskdPorts,
) -> Result<String, SlskdConfigError> {
    if app_paths.is_overridden && ports.listen_port().get() == DEFAULT_SOULSEEK_LISTEN_PORT {
        return Err(SlskdConfigError::ReservedOverrideListenPort);
    }

    let paths = resolve_paths(app_paths, downloads_dir)?;
    let shares = resolve_share_entries(library_roots)?;

    let mut out = String::new();
    let _ = writeln!(out, "remote_configuration: false");
    let _ = writeln!(out, "headless: true");
    let _ = writeln!(out);
    let _ = writeln!(out, "directories:");
    let _ = writeln!(
        out,
        "  downloads: {}",
        format_yaml_path_scalar(paths.downloads_dir_str())
    );
    let _ = writeln!(
        out,
        "  incomplete: {}",
        format_yaml_path_scalar(paths.incomplete_dir_str())
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "shares:");
    if shares.is_empty() {
        let _ = writeln!(out, "  directories: []");
    } else {
        let _ = writeln!(out, "  directories:");
        for share in &shares {
            let _ = writeln!(out, "    - {}", format_yaml_path_scalar(share));
        }
    }
    let _ = writeln!(out, "  filters:");
    for filter in SLSKD_SHARE_FILTERS {
        let _ = writeln!(out, "    - '{}'", filter.replace('\'', "''"));
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "web:");
    let _ = writeln!(out, "  ip_address: \"{SLSKD_WEB_LISTEN_ADDRESS}\"");
    let _ = writeln!(out, "  port: {}", ports.web_port().get());
    let _ = writeln!(out, "  content_path: \".\"");
    let _ = writeln!(out, "  https:");
    let _ = writeln!(out, "    disabled: true");
    let _ = writeln!(out);
    let _ = writeln!(out, "soulseek:");
    let _ = writeln!(out, "  listen_port: {}", ports.listen_port().get());
    let _ = writeln!(out);
    let _ = writeln!(out, "logger:");
    let _ = writeln!(out, "  no_disk: false");

    Ok(out)
}

/// Result of writing `<data folder>/slskd/slskd.yml` and creating its runtime folders on disk.
///
/// Contains zero secrets and is safe to log or inspect via [`fmt::Debug`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenSlskdConfig {
    pub paths: SlskdPaths,
    pub ports: SlskdPorts,
    pub yaml: String,
}

struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(unix)]
fn open_new_mode_0600(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(CONFIG_FILE_MODE)
        .open(path)?;
    if let Err(err) = file.set_permissions(fs::Permissions::from_mode(CONFIG_FILE_MODE)) {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(err);
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_new_mode_0600(path: &Path) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

fn create_temp_slskd_yml(
    parent: &Path,
    target_path: &Path,
) -> Result<(PathBuf, File), SlskdConfigError> {
    for _ in 0..TEMP_FILE_ATTEMPTS {
        let candidate = parent.join(format!(".slskd.yml.tmp.{:016x}", rand::random::<u64>()));
        match open_new_mode_0600(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(SlskdConfigError::Io {
                    path: candidate,
                    source,
                });
            }
        }
    }

    Err(SlskdConfigError::Io {
        path: target_path.to_path_buf(),
        source: io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not allocate a unique temporary file for slskd.yml",
        ),
    })
}

/// Write and remove a probe file, as slskd's `DirectoryExistsAttribute` does before it accepts a
/// custom folder, so an unwritable folder fails here with a typed error instead of at slskd start.
fn check_writable(folder: &Path) -> Result<(), SlskdConfigError> {
    let probe = folder.join(format!(
        ".soulsync-write-check.{:016x}",
        rand::random::<u64>()
    ));
    let not_writable = |source| SlskdConfigError::FolderNotWritable {
        path: folder.to_path_buf(),
        source,
    };
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .map_err(not_writable)?;
    fs::remove_file(&probe).map_err(not_writable)
}

fn ensure_folder(path: &Path) -> Result<(), SlskdConfigError> {
    fs::create_dir_all(path).map_err(|source| SlskdConfigError::CreateFolder {
        path: path.to_path_buf(),
        source,
    })
}

/// Create `<data folder>/slskd`, the downloads folder and `incomplete`, check that slskd can
/// write to both folders, and atomically write
/// `<data folder>/slskd/slskd.yml` at mode `0600` using `full_fsync` and `fsync_dir`.
///
/// Validates all inputs and renders the YAML before touching disk. Safe to call before every
/// launch and restart: existing download folders and files stay intact, and any previous
/// `slskd.yml` (even with looser permissions) is replaced atomically with a mode-`0600` file.
pub fn write_slskd_config(
    app_paths: &AppPaths,
    library_roots: &LibraryRoots,
    downloads_dir: Option<&Path>,
    ports: SlskdPorts,
) -> Result<WrittenSlskdConfig, SlskdConfigError> {
    let yaml = render_slskd_config(app_paths, library_roots, downloads_dir, ports)?;
    let paths = resolve_paths(app_paths, downloads_dir)?;

    ensure_folder(paths.app_dir())?;
    for folder in [paths.downloads_dir(), paths.incomplete_dir()] {
        ensure_folder(folder)?;
        check_writable(folder)?;
    }

    let (tmp_path, mut tmp_file) = create_temp_slskd_yml(paths.app_dir(), paths.config_path())?;
    let mut guard = TempFileGuard::new(tmp_path.clone());

    tmp_file
        .write_all(yaml.as_bytes())
        .and_then(|()| tmp_file.flush())
        .and_then(|()| file_ops::full_fsync(&tmp_file))
        .map_err(|source| SlskdConfigError::Io {
            path: tmp_path.clone(),
            source,
        })?;
    drop(tmp_file);

    fs::rename(&tmp_path, paths.config_path()).map_err(|source| SlskdConfigError::Io {
        path: paths.config_path().to_path_buf(),
        source,
    })?;
    guard.disarm();

    file_ops::fsync_dir(paths.app_dir()).map_err(|source| SlskdConfigError::Io {
        path: paths.app_dir().to_path_buf(),
        source,
    })?;

    Ok(WrittenSlskdConfig { paths, ports, yaml })
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;

    #[test]
    fn choose_ports_releases_every_candidate_before_returning() {
        // slskd binds the chosen ports itself, so no socket may stay open, rejected ones included.
        // Rebinding a real port cannot check this: a child that another thread is spawning holds a
        // copy of the closed socket until it execs.
        for (is_overridden, candidates) in [
            (true, &[50300u16, 51000, 51000, 51001][..]),
            (false, &[50300, 52000][..]),
        ] {
            let socket = Rc::new(());
            let mut remaining = candidates.iter();
            choose_ports_with(is_overridden, || {
                let port = *remaining.next().expect("enough mock ports");
                Ok((Rc::clone(&socket), port))
            })
            .expect("choose ports");
            assert_eq!(
                Rc::strong_count(&socket),
                1,
                "sockets still held with is_overridden={is_overridden}"
            );
        }
    }

    #[test]
    fn choose_ports_retries_past_50300_privileged_and_colliding_ports() {
        // Override mode: skips 50300 and 80 for listen port, then skips colliding 51000 and 50300 for web port.
        let mut override_seq = [50300u16, 80, 51000, 51000, 50300, 51001].into_iter();
        let override_ports = choose_ports_with(true, || {
            let port = override_seq.next().expect("enough mock ports");
            Ok((port, port))
        })
        .expect("override retry succeeds");
        assert_eq!(override_ports.listen_port().get(), 51000);
        assert_eq!(override_ports.web_port().get(), 51001);

        // Default mode: always uses 50300 for listen and skips 50300 for web port.
        let mut default_seq = [50300u16, 52000].into_iter();
        let default_ports = choose_ports_with(false, || {
            let port = default_seq.next().expect("enough mock ports");
            Ok((port, port))
        })
        .expect("default retry succeeds");
        assert_eq!(default_ports.listen_port().get(), 50300);
        assert_eq!(default_ports.web_port().get(), 52000);

        // Exhausting retries on reserved port fails cleanly instead of looping forever.
        let exhausted = choose_ports_with(true, || Ok((50300u16, 50300u16)))
            .expect_err("all-50300 allocator must error");
        assert!(matches!(
            exhausted,
            SlskdConfigError::PortAllocationFailed(_)
        ));
    }
}
