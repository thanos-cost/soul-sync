//! Typed sync engine status, slskd helper states, engine errors, and observer store.
//!
//! All types in this module are free of Tauri dependencies so `crates/soulsync-sync` stays
//! portable. The desktop shell attaches an [`EngineStatusObserver`] that emits `engine:status`
//! events to the webview.

use std::error::Error;
use std::fmt;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::sync::{Arc, Mutex};

use serde::de;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

const ENGINE_ERROR_CODES: &[&str] = &[
    "slskd_unavailable",
    "other_slskd_running",
    "missing_credentials",
    "helper_binary_missing",
    "dest_unavailable",
    "yt_dlp_missing",
    "provider_client_unavailable",
];

/// Typed refusal and failure reasons reported in [`EngineStatus`].
///
/// `detail` fields must hold non-secret diagnostics only (for example exit codes, binary paths,
/// or process IDs), never passwords, API keys, or tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    /// The slskd helper cannot be reached, exited unexpectedly, or failed to log in.
    SlskdUnavailable { detail: String },
    /// Another native slskd process is already running on this Mac.
    OtherSlskdRunning { detail: Option<String> },
    /// Soulseek username or password is not configured in the secret store.
    MissingCredentials,
    /// The bundled or configured slskd helper executable could not be found or executed.
    HelperBinaryMissing { detail: String },
    /// The configured dest root is unmounted or its dest sentinel does not match.
    DestUnavailable { detail: Option<String> },
    /// The yt-dlp helper is not installed or could not be executed.
    YtDlpMissing { detail: Option<String> },
    /// A provider client (Anthropic, Discogs, Spotify, oEmbed or GitHub Releases) could not be
    /// built. `detail` is the client's build error text, which names the provider.
    ProviderClientUnavailable { detail: String },
}

fn trim_trailing_period(text: &str) -> &str {
    text.trim().trim_end_matches('.')
}

impl EngineError {
    /// Stable snake_case discriminator serialized into JSON as `code`.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::SlskdUnavailable { .. } => "slskd_unavailable",
            Self::OtherSlskdRunning { .. } => "other_slskd_running",
            Self::MissingCredentials => "missing_credentials",
            Self::HelperBinaryMissing { .. } => "helper_binary_missing",
            Self::DestUnavailable { .. } => "dest_unavailable",
            Self::YtDlpMissing { .. } => "yt_dlp_missing",
            Self::ProviderClientUnavailable { .. } => "provider_client_unavailable",
        }
    }

    /// Optional raw diagnostic detail attached to this error.
    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::SlskdUnavailable { detail }
            | Self::HelperBinaryMissing { detail }
            | Self::ProviderClientUnavailable { detail } => Some(detail.as_str()),
            Self::OtherSlskdRunning { detail }
            | Self::DestUnavailable { detail }
            | Self::YtDlpMissing { detail } => detail.as_deref(),
            Self::MissingCredentials => None,
        }
    }

    /// Clear user-facing explanation shown in Settings and `OfflineBanner`.
    pub fn message(&self) -> String {
        match self {
            Self::SlskdUnavailable { detail } => {
                let trimmed = trim_trailing_period(detail);
                if trimmed.is_empty() {
                    "The slskd helper is unavailable.".to_string()
                } else {
                    format!("The slskd helper is unavailable: {trimmed}.")
                }
            }
            Self::OtherSlskdRunning { detail } => match detail.as_deref().map(trim_trailing_period) {
                Some(info) if !info.is_empty() => format!(
                    "Another slskd process is already running on this Mac ({info}). Stop it before using the built-in engine."
                ),
                _ => "Another slskd process is already running on this Mac. Stop it before using the built-in engine."
                    .to_string(),
            },
            Self::MissingCredentials => {
                "Soulseek username and password are required before starting the built-in engine."
                    .to_string()
            }
            Self::HelperBinaryMissing { detail } => {
                let trimmed = trim_trailing_period(detail);
                if trimmed.is_empty() {
                    "The slskd helper binary is missing or not executable.".to_string()
                } else {
                    format!("The slskd helper binary is missing or not executable: {trimmed}.")
                }
            }
            Self::DestUnavailable { detail } => match detail.as_deref().map(trim_trailing_period) {
                Some(info) if !info.is_empty() => {
                    format!("The configured dest root is unavailable: {info}.")
                }
                _ => "The configured dest root is unavailable. Connect its volume or check its dest sentinel."
                    .to_string(),
            },
            Self::YtDlpMissing { detail } => match detail.as_deref().map(trim_trailing_period) {
                Some(info) if !info.is_empty() => {
                    format!("The yt-dlp helper is unavailable: {info}.")
                }
                _ => "The yt-dlp helper is not installed.".to_string(),
            },
            Self::ProviderClientUnavailable { detail } => {
                let trimmed = trim_trailing_period(detail);
                if trimmed.is_empty() {
                    "SoulSync could not set up a provider connection. Sources that use it cannot sync until SoulSync restarts."
                        .to_string()
                } else {
                    format!(
                        "SoulSync could not set up a provider connection ({trimmed}). Sources that use it cannot sync until SoulSync restarts."
                    )
                }
            }
        }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl Error for EngineError {}

#[derive(Serialize)]
struct EngineErrorSerialize<'a> {
    code: &'static str,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<&'a str>,
}

#[derive(Deserialize)]
struct EngineErrorDeserialize {
    code: String,
    #[allow(dead_code)]
    message: Option<String>,
    #[serde(default)]
    detail: Option<String>,
}

impl Serialize for EngineError {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        EngineErrorSerialize {
            code: self.code(),
            message: self.message(),
            detail: self.detail(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for EngineError {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = EngineErrorDeserialize::deserialize(deserializer)?;
        match wire.code.as_str() {
            "slskd_unavailable" => Ok(Self::SlskdUnavailable {
                detail: wire
                    .detail
                    .ok_or_else(|| de::Error::missing_field("detail"))?,
            }),
            "other_slskd_running" => Ok(Self::OtherSlskdRunning {
                detail: wire.detail,
            }),
            "missing_credentials" => Ok(Self::MissingCredentials),
            "helper_binary_missing" => Ok(Self::HelperBinaryMissing {
                detail: wire
                    .detail
                    .ok_or_else(|| de::Error::missing_field("detail"))?,
            }),
            "dest_unavailable" => Ok(Self::DestUnavailable {
                detail: wire.detail,
            }),
            "yt_dlp_missing" => Ok(Self::YtDlpMissing {
                detail: wire.detail,
            }),
            "provider_client_unavailable" => Ok(Self::ProviderClientUnavailable {
                detail: wire
                    .detail
                    .ok_or_else(|| de::Error::missing_field("detail"))?,
            }),
            unknown => Err(de::Error::unknown_variant(unknown, ENGINE_ERROR_CODES)),
        }
    }
}

/// Lifecycle state of the supervised slskd helper.
///
/// Illegal states are excluded by type: `Disconnected` always carries a non-zero `since_unix_secs`,
/// `LoggedIn` always carries a non-zero `listen_port`, `Restarting` always carries a non-zero
/// `attempt`, and `Refused` and `Failed` always carry an [`EngineError`] reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SlskdHelperState {
    /// The built-in engine is disabled, so the slskd helper is not managed.
    Disabled,
    /// The built-in engine is enabled, and the slskd helper is currently stopped.
    Stopped,
    /// The supervisor is spawning slskd and waiting for its loopback API to answer.
    Starting,
    /// slskd's loopback API is responding and slskd is connecting or logging in to Soulseek.
    Connecting,
    /// slskd is running and disconnected from Soulseek while its connection watchdog retries,
    /// since `since_unix_secs` (Unix epoch seconds).
    Disconnected { since_unix_secs: NonZeroU64 },
    /// slskd is connected and logged in to Soulseek on `listen_port`.
    LoggedIn { listen_port: NonZeroU16 },
    /// slskd is restarting after an unexpected exit or configuration update.
    Restarting {
        attempt: NonZeroU32,
        reason: Option<EngineError>,
    },
    /// The supervisor refused to start slskd for a concrete reason.
    Refused { reason: EngineError },
    /// The slskd helper failed to start or stay running for a concrete reason.
    Failed { reason: EngineError },
}

/// Summary of an active sync engine pipeline run.
///
/// `Pipeline` sets it when a run starts, updates `stage` and `counts` as the run moves through
/// its stages, and clears it when the run ends. `stage` is the human-readable text the Activity
/// page shows as `pipeline_stage`, as the legacy setup's `pipeline_stage` setting did.
/// Fields added after Phase 2 deserialize with defaults, so older JSON stays readable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct EngineRunStatus {
    pub stage: String,
    /// `pipeline_runs.id` of the run, once its row exists.
    #[serde(default)]
    pub run_id: Option<i64>,
    /// RFC 3339 UTC start time of the run, from `Clock`.
    #[serde(default)]
    pub started_at: Option<String>,
    #[serde(default)]
    pub counts: EngineRunCounts,
}

/// Counts of one pipeline run so far, matching the `pipeline_runs` columns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineRunCounts {
    pub new_songs: u64,
    pub downloads_queued: u64,
    pub delivered: u64,
}

impl EngineRunStatus {
    pub fn new(stage: impl Into<String>) -> Self {
        Self {
            stage: stage.into(),
            run_id: None,
            started_at: None,
            counts: EngineRunCounts::default(),
        }
    }

    /// Attach the run's `pipeline_runs.id` and RFC 3339 UTC start time.
    pub fn with_run(mut self, run_id: i64, started_at: impl Into<String>) -> Self {
        self.run_id = Some(run_id);
        self.started_at = Some(started_at.into());
        self
    }

    /// Replace the run's counts so far.
    pub fn with_counts(mut self, counts: EngineRunCounts) -> Self {
        self.counts = counts;
        self
    }
}

/// Typed errors returned by [`EngineStatus`] builders and [`EngineStatusStore`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineStatusError {
    /// Attempted to attach a current run or engine error while the built-in engine is disabled.
    EngineDisabled,
    /// The internal status store mutex was poisoned by a panic on another thread.
    LockPoisoned,
}

impl fmt::Display for EngineStatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EngineDisabled => {
                write!(f, "cannot record run state or engine errors while the built-in engine is disabled")
            }
            Self::LockPoisoned => write!(f, "engine status store lock poisoned"),
        }
    }
}

impl Error for EngineStatusError {}

/// Typed, serializable snapshot of the sync engine's live status.
///
/// Invariants enforced by construction and deserialization:
/// - `built_in_engine()` is `false` if and only if `slskd()` is [`SlskdHelperState::Disabled`].
/// - While disabled, `current_run()` is always `None`, `errors()` is always empty, and `paused()`
///   is always `false`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineStatus {
    slskd: SlskdHelperState,
    current_run: Option<EngineRunStatus>,
    errors: Vec<EngineError>,
    paused: bool,
}

impl Default for EngineStatus {
    fn default() -> Self {
        Self::disabled()
    }
}

impl EngineStatus {
    /// Status snapshot when the built-in engine is turned off.
    pub fn disabled() -> Self {
        Self {
            slskd: SlskdHelperState::Disabled,
            current_run: None,
            errors: Vec::new(),
            paused: false,
        }
    }

    /// Build a status snapshot from a [`SlskdHelperState`] with no active run or extra errors.
    pub fn from_slskd(slskd: SlskdHelperState) -> Self {
        Self {
            slskd,
            current_run: None,
            errors: Vec::new(),
            paused: false,
        }
    }

    /// Return `true` when the built-in engine is enabled.
    pub fn built_in_engine(&self) -> bool {
        !matches!(self.slskd, SlskdHelperState::Disabled)
    }

    /// Current slskd helper lifecycle state.
    pub fn slskd(&self) -> &SlskdHelperState {
        &self.slskd
    }

    /// Current pipeline run summary (`None` in Phase 2).
    pub fn current_run(&self) -> Option<&EngineRunStatus> {
        self.current_run.as_ref()
    }

    /// Active engine-level errors independent of slskd state (such as `DestUnavailable` or
    /// `YtDlpMissing` in Phases 4 and 5).
    pub fn errors(&self) -> &[EngineError] {
        &self.errors
    }

    /// Error attached to the current `slskd` state (`Refused`, `Failed`, or `Restarting`), if any.
    pub fn slskd_error(&self) -> Option<&EngineError> {
        match &self.slskd {
            SlskdHelperState::Refused { reason } | SlskdHelperState::Failed { reason } => {
                Some(reason)
            }
            SlskdHelperState::Restarting { reason, .. } => reason.as_ref(),
            SlskdHelperState::Disabled
            | SlskdHelperState::Stopped
            | SlskdHelperState::Starting
            | SlskdHelperState::Connecting
            | SlskdHelperState::Disconnected { .. }
            | SlskdHelperState::LoggedIn { .. } => None,
        }
    }

    /// Return `true` when slskd is connected and logged in to Soulseek.
    pub fn is_slskd_logged_in(&self) -> bool {
        matches!(self.slskd, SlskdHelperState::LoggedIn { .. })
    }

    /// Active Soulseek listen port when slskd is logged in.
    pub fn listen_port(&self) -> Option<NonZeroU16> {
        match self.slskd {
            SlskdHelperState::LoggedIn { listen_port } => Some(listen_port),
            _ => None,
        }
    }

    /// `true` while the owner has paused the engine. A paused engine holds scheduled runs, catch-up
    /// runs and transfer polling, as a sleeping Mac does. Always `false` while the built-in engine
    /// is off.
    pub fn paused(&self) -> bool {
        self.paused
    }

    /// Mark the engine paused or resumed. Fails while disabled if `paused` is `true`.
    pub fn with_paused(mut self, paused: bool) -> Result<Self, EngineStatusError> {
        if !self.built_in_engine() && paused {
            return Err(EngineStatusError::EngineDisabled);
        }
        self.paused = paused;
        Ok(self)
    }

    /// Attach or clear the current pipeline run summary. Fails while disabled if `run` is `Some`.
    pub fn with_current_run(
        mut self,
        run: Option<EngineRunStatus>,
    ) -> Result<Self, EngineStatusError> {
        if !self.built_in_engine() && run.is_some() {
            return Err(EngineStatusError::EngineDisabled);
        }
        self.current_run = run;
        Ok(self)
    }

    /// Replace active engine-level errors. Fails while disabled if `errors` is non-empty.
    pub fn with_errors(mut self, errors: Vec<EngineError>) -> Result<Self, EngineStatusError> {
        if !self.built_in_engine() && !errors.is_empty() {
            return Err(EngineStatusError::EngineDisabled);
        }
        self.errors = errors;
        Ok(self)
    }
}

#[derive(Serialize)]
struct EngineStatusSerialize<'a> {
    built_in_engine: bool,
    slskd: &'a SlskdHelperState,
    current_run: &'a Option<EngineRunStatus>,
    errors: &'a [EngineError],
    paused: bool,
}

#[derive(Deserialize)]
struct EngineStatusDeserialize {
    built_in_engine: bool,
    slskd: SlskdHelperState,
    current_run: Option<EngineRunStatus>,
    errors: Vec<EngineError>,
    /// Absent in payloads written before pause existed.
    #[serde(default)]
    paused: bool,
}

impl Serialize for EngineStatus {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        EngineStatusSerialize {
            built_in_engine: self.built_in_engine(),
            slskd: &self.slskd,
            current_run: &self.current_run,
            errors: &self.errors,
            paused: self.paused,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for EngineStatus {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = EngineStatusDeserialize::deserialize(deserializer)?;
        let expected_enabled = !matches!(wire.slskd, SlskdHelperState::Disabled);
        if wire.built_in_engine != expected_enabled {
            return Err(de::Error::custom(
                "built_in_engine must be false if and only if slskd state is disabled",
            ));
        }
        if !wire.built_in_engine && wire.current_run.is_some() {
            return Err(de::Error::custom(
                "current_run must be null while built_in_engine is false",
            ));
        }
        if !wire.built_in_engine && !wire.errors.is_empty() {
            return Err(de::Error::custom(
                "errors must be empty while built_in_engine is false",
            ));
        }
        if !wire.built_in_engine && wire.paused {
            return Err(de::Error::custom(
                "paused must be false while built_in_engine is false",
            ));
        }
        Ok(Self {
            slskd: wire.slskd,
            current_run: wire.current_run,
            errors: wire.errors,
            paused: wire.paused,
        })
    }
}

/// Listener notified whenever [`EngineStatusStore`] commits a new [`EngineStatus`].
///
/// Mirrors [`soulsync_core::events::LibraryObserver`] so `webapp/src-tauri` can emit
/// `engine:status` Tauri events without introducing any Tauri dependency into `soulsync-sync`.
pub trait EngineStatusObserver: Send + Sync {
    fn changed(&self, status: EngineStatus);
}

/// Observer that discards every engine status update.
#[derive(Debug, Default, Clone, Copy)]
pub struct IgnoringEngineStatusObserver;

impl EngineStatusObserver for IgnoringEngineStatusObserver {
    fn changed(&self, _status: EngineStatus) {}
}

/// `current` with the one error matching `is_kind` replaced by `entry` in place (or appended),
/// or removed when `entry` is `None`.
fn with_error_upserted(
    current: &EngineStatus,
    entry: Option<EngineError>,
    is_kind: impl Fn(&EngineError) -> bool,
) -> Result<EngineStatus, EngineStatusError> {
    let mut next_errors: Vec<EngineError> = current
        .errors()
        .iter()
        .filter(|err| !is_kind(err))
        .cloned()
        .collect();
    if let Some(entry) = entry {
        if let Some(pos) = current.errors().iter().position(&is_kind) {
            let insert_at = pos.min(next_errors.len());
            next_errors.insert(insert_at, entry);
        } else {
            next_errors.push(entry);
        }
    }
    current.clone().with_errors(next_errors)
}

struct StatusStoreInner {
    status: EngineStatus,
    observers: Vec<Arc<dyn EngineStatusObserver>>,
    /// How many dest checks [`EngineStatusStore::record_dest_check`] has started. Only the
    /// latest one may record its result.
    dest_checks_started: u64,
}

fn normalize_detail(raw: String) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Thread-safe holder of the live [`EngineStatus`] with snapshot reads and post-lock observer
/// notifications.
pub struct EngineStatusStore {
    inner: Mutex<StatusStoreInner>,
}

impl fmt::Debug for EngineStatusStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner.lock() {
            Ok(guard) => f
                .debug_struct("EngineStatusStore")
                .field("status", &guard.status)
                .field("observer_count", &guard.observers.len())
                .finish(),
            Err(_) => f
                .debug_struct("EngineStatusStore")
                .field("status", &"<poisoned>")
                .finish(),
        }
    }
}

impl EngineStatusStore {
    /// Create a status store initialized to `initial` with `observer` attached.
    pub fn new(initial: EngineStatus, observer: Arc<dyn EngineStatusObserver>) -> Self {
        Self {
            inner: Mutex::new(StatusStoreInner {
                status: initial,
                observers: vec![observer],
                dest_checks_started: 0,
            }),
        }
    }

    /// Create a status store starting in [`EngineStatus::disabled()`].
    pub fn new_disabled(observer: Arc<dyn EngineStatusObserver>) -> Self {
        Self::new(EngineStatus::disabled(), observer)
    }

    /// Attach an additional observer for subsequent status changes.
    pub fn add_observer(
        &self,
        observer: Arc<dyn EngineStatusObserver>,
    ) -> Result<(), EngineStatusError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| EngineStatusError::LockPoisoned)?;
        guard.observers.push(observer);
        Ok(())
    }

    /// Read a consistent clone of the current [`EngineStatus`].
    pub fn snapshot(&self) -> Result<EngineStatus, EngineStatusError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| EngineStatusError::LockPoisoned)?;
        Ok(guard.status.clone())
    }

    /// Transition to [`EngineStatus::disabled()`], clearing any active run and engine errors.
    pub fn set_disabled(&self) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|_| Ok(EngineStatus::disabled()))
    }

    /// Update the slskd helper state.
    ///
    /// Passing [`SlskdHelperState::Disabled`] transitions the whole status to
    /// [`EngineStatus::disabled()`], clearing any active run and engine errors. Passing any
    /// enabled state preserves existing `current_run` and engine-level `errors`.
    pub fn set_slskd_state(
        &self,
        state: SlskdHelperState,
    ) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|current| {
            if matches!(state, SlskdHelperState::Disabled) {
                Ok(EngineStatus::disabled())
            } else {
                Ok(EngineStatus {
                    slskd: state,
                    current_run: current.current_run.clone(),
                    errors: current.errors.clone(),
                    paused: current.paused,
                })
            }
        })
    }

    /// Set or clear the current pipeline run summary. Fails with
    /// [`EngineStatusError::EngineDisabled`] when `run` is `Some` while disabled.
    pub fn set_current_run(
        &self,
        run: Option<EngineRunStatus>,
    ) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|current| current.clone().with_current_run(run))
    }

    /// Record that the owner paused or resumed the engine. Observers hear of it only when the
    /// value changes. Fails with [`EngineStatusError::EngineDisabled`] when `paused` is `true`
    /// while disabled. Switching the engine off ([`Self::set_disabled`]) resumes it.
    pub fn set_paused(&self, paused: bool) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|current| current.clone().with_paused(paused))
    }

    /// Replace active engine-level errors. Fails with [`EngineStatusError::EngineDisabled`] when
    /// `errors` is non-empty while disabled.
    pub fn set_errors(&self, errors: Vec<EngineError>) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|current| current.clone().with_errors(errors))
    }

    /// Idempotently record, update, or clear [`EngineError::YtDlpMissing`] without disturbing
    /// sibling engine-level errors.
    ///
    /// - When `detail` is `Some(text)`, trims `text` (turning blank text into `detail: None`) and
    ///   upserts one [`EngineError::YtDlpMissing`] entry in place.
    /// - When `detail` is `None`, removes any [`EngineError::YtDlpMissing`] entry.
    /// - While the built-in engine is disabled, acts as a safe no-op returning the current
    ///   disabled snapshot with zero observer notifications.
    pub fn set_yt_dlp_missing(
        &self,
        detail: Option<String>,
    ) -> Result<EngineStatus, EngineStatusError> {
        self.upsert_error(
            detail.map(|raw| EngineError::YtDlpMissing {
                detail: normalize_detail(raw),
            }),
            |err| matches!(err, EngineError::YtDlpMissing { .. }),
        )
    }

    /// Run `check` on the dest root and record its result: [`EngineError::DestUnavailable`] with
    /// `detail(err)` (blank text becomes `detail: None`) on an error, no such entry on success.
    /// Sibling engine-level errors stay. Returns what `check` returned.
    ///
    /// Several threads check the dest root: engine start, a library root change, and every
    /// delivery. `check` runs without the status lock, so a check that started earlier can
    /// finish later. Only the latest check that started records its result; an older one is
    /// dropped, so a stale "available" never overwrites a newer "unavailable", or the reverse.
    /// While the built-in engine is disabled nothing is recorded.
    pub fn record_dest_check<T, E>(
        &self,
        check: impl FnOnce() -> Result<T, E>,
        detail: impl FnOnce(&E) -> String,
    ) -> Result<Result<T, E>, EngineStatusError> {
        let ticket = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| EngineStatusError::LockPoisoned)?;
            guard.dest_checks_started = guard.dest_checks_started.wrapping_add(1);
            guard.dest_checks_started
        };
        let checked = check();
        let entry = match &checked {
            Ok(_) => None,
            Err(err) => Some(EngineError::DestUnavailable {
                detail: normalize_detail(detail(err)),
            }),
        };
        self.apply_transition_inner(|inner| {
            if inner.dest_checks_started != ticket || !inner.status.built_in_engine() {
                return Ok(inner.status.clone());
            }
            with_error_upserted(&inner.status, entry, |err| {
                matches!(err, EngineError::DestUnavailable { .. })
            })
        })?;
        Ok(checked)
    }

    /// Replace the one error matching `is_kind` with `entry` in place (or append it), or remove
    /// it when `entry` is `None`. A no-op while the built-in engine is disabled.
    fn upsert_error(
        &self,
        entry: Option<EngineError>,
        is_kind: impl Fn(&EngineError) -> bool,
    ) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|current| {
            if !current.built_in_engine() {
                return Ok(current.clone());
            }
            with_error_upserted(current, entry, is_kind)
        })
    }

    /// Replace every [`EngineError::ProviderClientUnavailable`] entry with one entry per item of
    /// `details`, in order, without disturbing sibling engine-level errors. An empty `details`
    /// clears them. While the built-in engine is disabled this is a no-op that returns the current
    /// disabled snapshot and notifies no observer.
    pub fn set_provider_client_unavailable(
        &self,
        details: Vec<String>,
    ) -> Result<EngineStatus, EngineStatusError> {
        self.apply_transition(|current| {
            if !current.built_in_engine() {
                return Ok(current.clone());
            }
            let mut next_errors: Vec<EngineError> = current
                .errors()
                .iter()
                .filter(|err| !matches!(err, EngineError::ProviderClientUnavailable { .. }))
                .cloned()
                .collect();
            next_errors.extend(
                details
                    .into_iter()
                    .map(|detail| EngineError::ProviderClientUnavailable { detail }),
            );
            current.clone().with_errors(next_errors)
        })
    }

    fn apply_transition<F>(&self, build_next: F) -> Result<EngineStatus, EngineStatusError>
    where
        F: FnOnce(&EngineStatus) -> Result<EngineStatus, EngineStatusError>,
    {
        self.apply_transition_inner(|inner| build_next(&inner.status))
    }

    fn apply_transition_inner<F>(&self, build_next: F) -> Result<EngineStatus, EngineStatusError>
    where
        F: FnOnce(&StatusStoreInner) -> Result<EngineStatus, EngineStatusError>,
    {
        let (snapshot, observers_to_notify) = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| EngineStatusError::LockPoisoned)?;
            let next = build_next(&guard)?;
            if next == guard.status {
                (guard.status.clone(), None)
            } else {
                guard.status = next.clone();
                (next, Some(guard.observers.clone()))
            }
        };

        if let Some(observers) = observers_to_notify {
            for observer in observers {
                observer.changed(snapshot.clone());
            }
        }

        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::{NonZeroU16, NonZeroU32};

    #[test]
    fn engine_status_disabled_default_and_all_slskd_states_round_trip_json() {
        let disabled = EngineStatus::default();
        assert_eq!(disabled, EngineStatus::disabled());
        assert!(!disabled.built_in_engine());
        assert_eq!(disabled.slskd(), &SlskdHelperState::Disabled);
        assert_eq!(disabled.current_run(), None);
        assert!(disabled.errors().is_empty());
        assert_eq!(disabled.slskd_error(), None);
        assert_eq!(disabled.listen_port(), None);
        assert!(!disabled.is_slskd_logged_in());
        assert_eq!(
            serde_json::to_value(&disabled).expect("serialize disabled"),
            serde_json::json!({
                "built_in_engine": false,
                "slskd": { "state": "disabled" },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );

        let port = NonZeroU16::new(50300).expect("non-zero port");
        let attempt = NonZeroU32::new(2).expect("non-zero attempt");
        let disconnected_since = NonZeroU64::new(1_733_530_000).expect("non-zero unix secs");

        let cases = vec![
            EngineStatus::disabled(),
            EngineStatus::from_slskd(SlskdHelperState::Stopped),
            EngineStatus::from_slskd(SlskdHelperState::Starting),
            EngineStatus::from_slskd(SlskdHelperState::Connecting),
            EngineStatus::from_slskd(SlskdHelperState::Disconnected {
                since_unix_secs: disconnected_since,
            }),
            EngineStatus::from_slskd(SlskdHelperState::LoggedIn { listen_port: port }),
            EngineStatus::from_slskd(SlskdHelperState::Restarting {
                attempt,
                reason: Some(EngineError::SlskdUnavailable {
                    detail: "exited with status 1".to_string(),
                }),
            }),
            EngineStatus::from_slskd(SlskdHelperState::Restarting {
                attempt: NonZeroU32::new(1).expect("attempt 1"),
                reason: None,
            }),
            EngineStatus::from_slskd(SlskdHelperState::Refused {
                reason: EngineError::OtherSlskdRunning { detail: None },
            }),
            EngineStatus::from_slskd(SlskdHelperState::Failed {
                reason: EngineError::HelperBinaryMissing {
                    detail: "/missing/slskd".to_string(),
                },
            }),
        ];

        for status in cases {
            let json = serde_json::to_string(&status).expect("serialize status");
            let parsed: EngineStatus = serde_json::from_str(&json).expect("deserialize status");
            assert_eq!(parsed, status);
        }

        let logged_in = EngineStatus::from_slskd(SlskdHelperState::LoggedIn { listen_port: port });
        assert!(logged_in.built_in_engine());
        assert!(logged_in.is_slskd_logged_in());
        assert_eq!(logged_in.listen_port(), Some(port));
        assert_eq!(
            serde_json::to_value(&logged_in).expect("serialize logged_in"),
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "logged_in", "listen_port": 50300 },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );

        let disconnected = EngineStatus::from_slskd(SlskdHelperState::Disconnected {
            since_unix_secs: disconnected_since,
        });
        assert!(disconnected.built_in_engine());
        assert!(!disconnected.is_slskd_logged_in());
        assert_eq!(disconnected.listen_port(), None);
        assert_eq!(disconnected.slskd_error(), None);
        assert_eq!(
            serde_json::to_value(&disconnected).expect("serialize disconnected"),
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "disconnected", "since_unix_secs": 1_733_530_000u64 },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );
    }

    #[test]
    fn engine_error_variants_have_distinct_codes_explanations_and_json_round_trip() {
        let errors = vec![
            EngineError::SlskdUnavailable {
                detail: "connection refused".to_string(),
            },
            EngineError::OtherSlskdRunning {
                detail: Some("pid 4242".to_string()),
            },
            EngineError::OtherSlskdRunning { detail: None },
            EngineError::MissingCredentials,
            EngineError::HelperBinaryMissing {
                detail: "/app/Contents/Helpers/slskd/slskd".to_string(),
            },
            EngineError::DestUnavailable {
                detail: Some("sentinel mismatch".to_string()),
            },
            EngineError::DestUnavailable { detail: None },
            EngineError::YtDlpMissing {
                detail: Some("not installed".to_string()),
            },
            EngineError::YtDlpMissing { detail: None },
            EngineError::ProviderClientUnavailable {
                detail: "failed to build Discogs HTTP client: no TLS backend".to_string(),
            },
        ];

        for err in errors {
            assert!(!err.code().is_empty());
            assert!(!err.message().trim().is_empty());
            assert_eq!(err.to_string(), err.message());

            let value = serde_json::to_value(&err).expect("serialize error");
            assert_eq!(value["code"], err.code());
            assert_eq!(value["message"], err.message());

            let round_tripped: EngineError =
                serde_json::from_value(value).expect("deserialize error");
            assert_eq!(round_tripped, err);
        }
    }

    #[test]
    fn engine_error_codes_are_the_remaining_refusals_and_unknown_codes_are_rejected() {
        let codes: Vec<&str> = [
            EngineError::SlskdUnavailable {
                detail: String::new(),
            },
            EngineError::OtherSlskdRunning { detail: None },
            EngineError::MissingCredentials,
            EngineError::HelperBinaryMissing {
                detail: String::new(),
            },
            EngineError::DestUnavailable { detail: None },
            EngineError::YtDlpMissing { detail: None },
            EngineError::ProviderClientUnavailable {
                detail: String::new(),
            },
        ]
        .iter()
        .map(EngineError::code)
        .collect();
        let expected = [
            "slskd_unavailable",
            "other_slskd_running",
            "missing_credentials",
            "helper_binary_missing",
            "dest_unavailable",
            "yt_dlp_missing",
            "provider_client_unavailable",
        ];
        assert_eq!(codes, expected);
        assert_eq!(ENGINE_ERROR_CODES, expected);

        for unknown in ["sync_stack_running", "container_check_failed", ""] {
            let parsed = serde_json::from_value::<EngineError>(serde_json::json!({
                "code": unknown,
                "message": "anything",
                "detail": "anything",
            }));
            assert!(parsed.is_err(), "code {unknown:?} must be rejected");
        }
    }

    #[test]
    fn engine_status_rejects_impossible_states_in_builders_and_deserialization() {
        let disabled = EngineStatus::disabled();
        assert_eq!(
            disabled
                .clone()
                .with_current_run(Some(EngineRunStatus::new("searching"))),
            Err(EngineStatusError::EngineDisabled)
        );
        assert_eq!(
            disabled
                .clone()
                .with_errors(vec![EngineError::DestUnavailable { detail: None }]),
            Err(EngineStatusError::EngineDisabled)
        );

        // Enabled status accepts current_run and engine-level errors.
        let enabled = EngineStatus::from_slskd(SlskdHelperState::LoggedIn {
            listen_port: NonZeroU16::new(50301).expect("port"),
        })
        .with_current_run(Some(EngineRunStatus::new("searching")))
        .expect("enabled status accepts current_run")
        .with_errors(vec![EngineError::YtDlpMissing { detail: None }])
        .expect("enabled status accepts engine errors");
        assert_eq!(
            enabled.current_run().map(|r| r.stage.as_str()),
            Some("searching")
        );
        assert_eq!(enabled.errors().len(), 1);

        let invalid_payloads = [
            // built_in_engine=false with non-disabled slskd state
            serde_json::json!({
                "built_in_engine": false,
                "slskd": { "state": "stopped" },
                "current_run": null,
                "errors": [],
            }),
            // built_in_engine=true with disabled slskd state
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "disabled" },
                "current_run": null,
                "errors": [],
            }),
            // disabled with an active run
            serde_json::json!({
                "built_in_engine": false,
                "slskd": { "state": "disabled" },
                "current_run": { "stage": "searching" },
                "errors": [],
            }),
            // disabled with active engine errors
            serde_json::json!({
                "built_in_engine": false,
                "slskd": { "state": "disabled" },
                "current_run": null,
                "errors": [{ "code": "dest_unavailable", "message": "unmounted" }],
            }),
            // disconnected with timestamp 0
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "disconnected", "since_unix_secs": 0 },
                "current_run": null,
                "errors": [],
            }),
            // disconnected without since_unix_secs
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "disconnected" },
                "current_run": null,
                "errors": [],
            }),
            // logged_in with port 0
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "logged_in", "listen_port": 0 },
                "current_run": null,
                "errors": [],
            }),
            // restarting with attempt 0
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "restarting", "attempt": 0, "reason": null },
                "current_run": null,
                "errors": [],
            }),
            // refused without a reason
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "refused" },
                "current_run": null,
                "errors": [],
            }),
            // failed without a reason
            serde_json::json!({
                "built_in_engine": true,
                "slskd": { "state": "failed" },
                "current_run": null,
                "errors": [],
            }),
        ];

        for payload in invalid_payloads {
            assert!(
                serde_json::from_value::<EngineStatus>(payload.clone()).is_err(),
                "invalid EngineStatus JSON must fail deserialization: {payload}"
            );
        }
    }

    #[test]
    fn status_store_transitions_deduplicates_noop_updates_and_notifies_observers() {
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct RecordingObserver {
            events: Mutex<Vec<EngineStatus>>,
        }

        impl RecordingObserver {
            fn take(&self) -> Vec<EngineStatus> {
                std::mem::take(&mut *self.events.lock().expect("lock recorder"))
            }
        }

        impl EngineStatusObserver for RecordingObserver {
            fn changed(&self, status: EngineStatus) {
                self.events.lock().expect("lock recorder").push(status);
            }
        }

        let primary = Arc::new(RecordingObserver::default());
        let store = EngineStatusStore::new_disabled(primary.clone());
        assert_eq!(
            store.snapshot().expect("snapshot"),
            EngineStatus::disabled()
        );
        assert!(primary.take().is_empty());

        // No-op disable does not notify.
        store.set_disabled().expect("noop disable");
        assert!(primary.take().is_empty());

        // Disabled store rejects active runs and errors without notifying.
        assert_eq!(
            store.set_current_run(Some(EngineRunStatus::new("searching"))),
            Err(EngineStatusError::EngineDisabled)
        );
        assert_eq!(
            store.set_errors(vec![EngineError::DestUnavailable { detail: None }]),
            Err(EngineStatusError::EngineDisabled)
        );
        assert!(primary.take().is_empty());

        let secondary = Arc::new(RecordingObserver::default());
        store.add_observer(secondary.clone()).expect("add observer");

        let port = NonZeroU16::new(50300).expect("port");
        store
            .set_slskd_state(SlskdHelperState::Stopped)
            .expect("stopped");
        store
            .set_slskd_state(SlskdHelperState::Starting)
            .expect("starting");
        store
            .set_slskd_state(SlskdHelperState::Connecting)
            .expect("connecting");
        store
            .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })
            .expect("logged in");
        // Duplicate poll update is ignored.
        store
            .set_slskd_state(SlskdHelperState::LoggedIn { listen_port: port })
            .expect("duplicate logged in");

        // Adding run and errors preserves slskd state.
        let with_run = store
            .set_current_run(Some(EngineRunStatus::new("syncing_sources")))
            .expect("set run");
        assert_eq!(with_run.listen_port(), Some(port));
        assert_eq!(
            with_run.current_run().map(|r| r.stage.as_str()),
            Some("syncing_sources")
        );

        let with_err = store
            .set_errors(vec![EngineError::DestUnavailable { detail: None }])
            .expect("set errors");
        assert_eq!(with_err.listen_port(), Some(port));
        assert_eq!(with_err.errors().len(), 1);

        // Changing slskd to Restarting preserves current_run and errors until cleared or disabled.
        let restarting = store
            .set_slskd_state(SlskdHelperState::Restarting {
                attempt: NonZeroU32::new(1).expect("attempt"),
                reason: Some(EngineError::SlskdUnavailable {
                    detail: "killed".to_string(),
                }),
            })
            .expect("restarting");
        assert_eq!(
            restarting.current_run().map(|r| r.stage.as_str()),
            Some("syncing_sources")
        );
        assert_eq!(restarting.errors().len(), 1);
        assert!(matches!(
            restarting.slskd_error(),
            Some(EngineError::SlskdUnavailable { .. })
        ));

        // Disabling via set_slskd_state(Disabled) clears run and errors.
        let disabled = store
            .set_slskd_state(SlskdHelperState::Disabled)
            .expect("disable via state");
        assert_eq!(disabled, EngineStatus::disabled());
        assert_eq!(
            store.snapshot().expect("snapshot"),
            EngineStatus::disabled()
        );

        let primary_events = primary.take();
        let secondary_events = secondary.take();
        assert_eq!(primary_events, secondary_events);
        assert_eq!(primary_events.len(), 8);
        assert_eq!(primary_events[0].slskd(), &SlskdHelperState::Stopped);
        assert_eq!(
            primary_events[3].slskd(),
            &SlskdHelperState::LoggedIn { listen_port: port }
        );
        assert_eq!(primary_events[7], EngineStatus::disabled());

        // IgnoringEngineStatusObserver works without error.
        let ignored_store = EngineStatusStore::new(
            EngineStatus::from_slskd(SlskdHelperState::Stopped),
            Arc::new(IgnoringEngineStatusObserver),
        );
        assert_eq!(
            ignored_store
                .set_slskd_state(SlskdHelperState::Refused {
                    reason: EngineError::MissingCredentials,
                })
                .expect("refused")
                .slskd_error(),
            Some(&EngineError::MissingCredentials)
        );
    }

    #[test]
    fn status_store_notifies_observers_after_releasing_lock() {
        use std::sync::{mpsc, Arc, Mutex, OnceLock};
        use std::thread;
        use std::time::Duration;

        struct ReentrantObserver {
            store: OnceLock<Arc<EngineStatusStore>>,
            in_callback_tx: Mutex<Option<mpsc::Sender<EngineStatus>>>,
            resume_rx: Mutex<Option<mpsc::Receiver<()>>>,
            observed_snapshots: Mutex<Vec<EngineStatus>>,
        }

        impl EngineStatusObserver for ReentrantObserver {
            fn changed(&self, status: EngineStatus) {
                if let Some(store) = self.store.get() {
                    // Same-thread re-entrant read would deadlock if the lock were still held.
                    let snap = store
                        .snapshot()
                        .expect("re-entrant snapshot inside observer");
                    self.observed_snapshots
                        .lock()
                        .expect("lock snapshots")
                        .push(snap);
                }

                // Pause first notification while another thread reads snapshot() and updates state.
                let tx = self.in_callback_tx.lock().expect("lock tx").take();
                let rx = self.resume_rx.lock().expect("lock rx").take();
                if let (Some(tx), Some(rx)) = (tx, rx) {
                    tx.send(status).expect("signal callback entered");
                    rx.recv_timeout(Duration::from_secs(5))
                        .expect("observer resumed without deadlock");
                }
            }
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let observer = Arc::new(ReentrantObserver {
            store: OnceLock::new(),
            in_callback_tx: Mutex::new(Some(entered_tx)),
            resume_rx: Mutex::new(Some(resume_rx)),
            observed_snapshots: Mutex::new(Vec::new()),
        });
        let store = Arc::new(EngineStatusStore::new_disabled(observer.clone()));
        observer
            .store
            .set(Arc::clone(&store))
            .expect("attach store ref");

        let writer_store = Arc::clone(&store);
        let writer = thread::spawn(move || {
            writer_store
                .set_slskd_state(SlskdHelperState::Starting)
                .expect("transition to starting");
        });

        // Wait until the observer callback is actively executing.
        let delivered = entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("observer called");
        assert_eq!(delivered.slskd(), &SlskdHelperState::Starting);

        // Another thread can read and write while the observer callback is blocked.
        let concurrent_snap = store
            .snapshot()
            .expect("concurrent snapshot while observer blocked");
        assert_eq!(concurrent_snap.slskd(), &SlskdHelperState::Starting);
        let next = store
            .set_slskd_state(SlskdHelperState::Connecting)
            .expect("concurrent update while observer blocked");
        assert_eq!(next.slskd(), &SlskdHelperState::Connecting);

        resume_tx.send(()).expect("release observer");
        writer.join().expect("writer thread finishes cleanly");

        let snapshots = observer
            .observed_snapshots
            .lock()
            .expect("lock observed")
            .clone();
        assert_eq!(snapshots.len(), 2);
        assert_eq!(snapshots[0].slskd(), &SlskdHelperState::Starting);
        assert_eq!(snapshots[1].slskd(), &SlskdHelperState::Connecting);
    }

    #[test]
    fn set_yt_dlp_missing_is_idempotent_preserves_sibling_errors_and_noops_while_disabled() {
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct CountingObserver {
            events: Mutex<Vec<EngineStatus>>,
        }

        impl CountingObserver {
            fn take(&self) -> Vec<EngineStatus> {
                std::mem::take(&mut *self.events.lock().expect("lock observer"))
            }
        }

        impl EngineStatusObserver for CountingObserver {
            fn changed(&self, status: EngineStatus) {
                self.events.lock().expect("lock observer").push(status);
            }
        }

        let observer = Arc::new(CountingObserver::default());
        let store = EngineStatusStore::new_disabled(observer.clone());

        // Safe no-op while disabled for both setting and clearing.
        let disabled_set = store
            .set_yt_dlp_missing(Some("download failed".to_string()))
            .expect("disabled set_yt_dlp_missing must succeed as no-op");
        assert_eq!(disabled_set, EngineStatus::disabled());
        let disabled_clear = store
            .set_yt_dlp_missing(None)
            .expect("disabled clear must succeed as no-op");
        assert_eq!(disabled_clear, EngineStatus::disabled());
        assert!(observer.take().is_empty());

        // Enable engine and seed a sibling DestUnavailable error.
        store
            .set_slskd_state(SlskdHelperState::Stopped)
            .expect("enable engine");
        let dest_err = EngineError::DestUnavailable {
            detail: Some("sentinel missing".to_string()),
        };
        store
            .set_errors(vec![dest_err.clone()])
            .expect("seed dest error");
        observer.take();

        // Upsert YtDlpMissing without clobbering DestUnavailable.
        let with_missing = store
            .set_yt_dlp_missing(Some("  checksum mismatch  ".to_string()))
            .expect("record yt-dlp missing");
        assert_eq!(
            with_missing.errors(),
            &[
                dest_err.clone(),
                EngineError::YtDlpMissing {
                    detail: Some("checksum mismatch".to_string()),
                },
            ]
        );
        assert_eq!(observer.take().len(), 1);

        // Idempotent repeat does not duplicate or emit a spurious notification.
        let repeated = store
            .set_yt_dlp_missing(Some("checksum mismatch".to_string()))
            .expect("idempotent repeat");
        assert_eq!(repeated, with_missing);
        assert!(observer.take().is_empty());

        // Updating detail replaces the existing YtDlpMissing in place, and blank normalizes to None.
        let updated = store
            .set_yt_dlp_missing(Some("   ".to_string()))
            .expect("update detail to blank");
        assert_eq!(
            updated.errors(),
            &[dest_err.clone(), EngineError::YtDlpMissing { detail: None }]
        );
        assert_eq!(observer.take().len(), 1);

        // Clearing removes only YtDlpMissing and keeps DestUnavailable intact.
        let cleared = store
            .set_yt_dlp_missing(None)
            .expect("clear yt-dlp missing");
        assert_eq!(cleared.errors(), std::slice::from_ref(&dest_err));
        assert_eq!(observer.take().len(), 1);

        // Repeat clear is an idempotent no-op.
        let cleared_again = store
            .set_yt_dlp_missing(None)
            .expect("idempotent repeat clear");
        assert_eq!(cleared_again.errors(), std::slice::from_ref(&dest_err));
        assert!(observer.take().is_empty());
    }

    #[test]
    fn dest_checks_preserve_sibling_errors_and_record_nothing_while_disabled() {
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct CountingObserver {
            events: Mutex<Vec<EngineStatus>>,
        }

        impl CountingObserver {
            fn take(&self) -> Vec<EngineStatus> {
                std::mem::take(&mut *self.events.lock().expect("lock observer"))
            }
        }

        impl EngineStatusObserver for CountingObserver {
            fn changed(&self, status: EngineStatus) {
                self.events.lock().expect("lock observer").push(status);
            }
        }

        let observer = Arc::new(CountingObserver::default());
        let store = EngineStatusStore::new_disabled(observer.clone());
        let unavailable = |detail: &str| {
            let detail = detail.to_string();
            store
                .record_dest_check(|| Err::<(), String>(detail), Clone::clone)
                .expect("record dest check")
                .expect_err("the check failed");
            store.snapshot().expect("snapshot")
        };
        let available = || {
            store
                .record_dest_check(|| Ok::<(), String>(()), Clone::clone)
                .expect("record dest check")
                .expect("the check passed");
            store.snapshot().expect("snapshot")
        };

        // Inert while the built-in engine is off: no error recorded, no notification.
        assert_eq!(unavailable("sentinel missing"), EngineStatus::disabled());
        assert_eq!(available(), EngineStatus::disabled());
        assert!(observer.take().is_empty());

        store
            .set_slskd_state(SlskdHelperState::Stopped)
            .expect("enable engine");
        let yt_err = EngineError::YtDlpMissing { detail: None };
        store
            .set_errors(vec![yt_err.clone()])
            .expect("seed sibling");
        observer.take();

        let set = unavailable("  uuid mismatch ");
        assert_eq!(
            set.errors(),
            &[
                yt_err.clone(),
                EngineError::DestUnavailable {
                    detail: Some("uuid mismatch".to_string()),
                },
            ]
        );
        assert_eq!(observer.take().len(), 1);

        assert_eq!(unavailable("uuid mismatch"), set);
        assert!(observer.take().is_empty());

        let blank = unavailable("  ");
        assert_eq!(
            blank.errors(),
            &[
                yt_err.clone(),
                EngineError::DestUnavailable { detail: None }
            ]
        );
        assert_eq!(observer.take().len(), 1);

        assert_eq!(available().errors(), std::slice::from_ref(&yt_err));
        assert_eq!(observer.take().len(), 1);
        assert_eq!(available().errors(), std::slice::from_ref(&yt_err));
        assert!(observer.take().is_empty());
    }

    /// A check that started before another one and finishes after it never overwrites the
    /// newer result: delivery's "available" that read the sentinel before a root change must not
    /// clear the "unavailable" the root change recorded.
    #[test]
    fn a_dest_check_that_started_earlier_never_overwrites_a_newer_result() {
        let store = EngineStatusStore::new_disabled(Arc::new(IgnoringEngineStatusObserver));
        store
            .set_slskd_state(SlskdHelperState::Stopped)
            .expect("enable engine");
        let is_unavailable = |status: &EngineStatus| {
            status
                .errors()
                .iter()
                .any(|err| matches!(err, EngineError::DestUnavailable { .. }))
        };

        let older = store
            .record_dest_check(
                || {
                    // The sentinel read passed; before this check records it, a newer check
                    // starts, finds the sentinel gone, and records that.
                    let newer = store
                        .record_dest_check(
                            || Err::<(), String>("sentinel missing".into()),
                            Clone::clone,
                        )
                        .expect("newer check");
                    assert!(newer.is_err());
                    Ok::<(), String>(())
                },
                Clone::clone,
            )
            .expect("older check");

        assert!(older.is_ok(), "the caller still gets its own result");
        assert!(is_unavailable(&store.snapshot().expect("snapshot")));

        // The reverse: an older "unavailable" never hides a newer "available".
        store
            .record_dest_check(
                || {
                    let newer = store
                        .record_dest_check(|| Ok::<(), String>(()), Clone::clone)
                        .expect("newer check");
                    assert!(newer.is_ok());
                    Err::<(), String>("uuid mismatch".into())
                },
                Clone::clone,
            )
            .expect("older check")
            .expect_err("older check failed");
        assert!(!is_unavailable(&store.snapshot().expect("snapshot")));
    }

    #[test]
    fn engine_run_status_carries_run_id_start_and_counts_and_reads_phase_2_json() {
        let run = EngineRunStatus::new("Searching tracks...")
            .with_run(7, "2026-12-08T00:00:00Z")
            .with_counts(EngineRunCounts {
                new_songs: 3,
                downloads_queued: 2,
                delivered: 1,
            });
        let json = serde_json::to_value(&run).expect("serialize run");
        assert_eq!(
            json,
            serde_json::json!({
                "stage": "Searching tracks...",
                "run_id": 7,
                "started_at": "2026-12-08T00:00:00Z",
                "counts": { "new_songs": 3, "downloads_queued": 2, "delivered": 1 },
            })
        );
        let back: EngineRunStatus = serde_json::from_value(json).expect("round trip");
        assert_eq!(back, run);

        let phase_2: EngineRunStatus =
            serde_json::from_value(serde_json::json!({ "stage": "Syncing sources..." }))
                .expect("phase 2 shape still parses");
        assert_eq!(phase_2, EngineRunStatus::new("Syncing sources..."));
    }

    #[test]
    fn set_provider_client_unavailable_replaces_only_its_entries_and_noops_while_disabled() {
        let store = EngineStatusStore::new_disabled(Arc::new(IgnoringEngineStatusObserver));
        let disabled = store
            .set_provider_client_unavailable(vec!["failed to build Discogs HTTP client: x".into()])
            .expect("no-op while disabled");
        assert_eq!(disabled, EngineStatus::disabled());

        store
            .set_slskd_state(SlskdHelperState::Starting)
            .expect("enable engine");
        let dest_err = EngineError::DestUnavailable { detail: None };
        store
            .set_errors(vec![dest_err.clone()])
            .expect("seed sibling");

        let two = store
            .set_provider_client_unavailable(vec![
                "failed to build Discogs HTTP client: x".into(),
                "failed to build Spotify HTTP client: y".into(),
            ])
            .expect("record two");
        assert_eq!(
            two.errors(),
            &[
                dest_err.clone(),
                EngineError::ProviderClientUnavailable {
                    detail: "failed to build Discogs HTTP client: x".into()
                },
                EngineError::ProviderClientUnavailable {
                    detail: "failed to build Spotify HTTP client: y".into()
                },
            ]
        );
        assert!(two.errors()[1].message().contains("Discogs"));

        let one = store
            .set_provider_client_unavailable(vec!["failed to build probe HTTP client: z".into()])
            .expect("replace");
        assert_eq!(
            one.errors(),
            &[
                dest_err.clone(),
                EngineError::ProviderClientUnavailable {
                    detail: "failed to build probe HTTP client: z".into()
                },
            ]
        );

        let cleared = store
            .set_provider_client_unavailable(Vec::new())
            .expect("clear");
        assert_eq!(cleared.errors(), std::slice::from_ref(&dest_err));
    }

    /// A recorder of every status the store announces.
    #[derive(Default)]
    struct StatusLog {
        seen: std::sync::Mutex<Vec<EngineStatus>>,
    }

    impl StatusLog {
        fn take(&self) -> Vec<EngineStatus> {
            std::mem::take(&mut *self.seen.lock().expect("lock recorder"))
        }
    }

    impl EngineStatusObserver for StatusLog {
        fn changed(&self, status: EngineStatus) {
            self.seen.lock().expect("lock recorder").push(status);
        }
    }

    #[test]
    fn paused_is_false_by_default_and_while_the_engine_is_off() {
        assert!(!EngineStatus::default().paused());
        assert!(!EngineStatus::from_slskd(SlskdHelperState::Stopped).paused());
        assert_eq!(
            serde_json::to_value(EngineStatus::disabled()).expect("serialize"),
            serde_json::json!({
                "built_in_engine": false,
                "slskd": { "state": "disabled" },
                "current_run": null,
                "errors": [],
                "paused": false,
            })
        );
        assert_eq!(
            EngineStatus::disabled().with_paused(true),
            Err(EngineStatusError::EngineDisabled)
        );
        let on = EngineStatus::from_slskd(SlskdHelperState::Stopped);
        let paused = on
            .clone()
            .with_paused(true)
            .expect("an enabled status pauses");
        assert!(paused.paused());
        assert_eq!(
            serde_json::to_value(&paused).expect("serialize")["paused"],
            true
        );
        let parsed: EngineStatus =
            serde_json::from_value(serde_json::to_value(&paused).expect("serialize"))
                .expect("round trip");
        assert_eq!(parsed, paused);
        assert!(!paused.with_paused(false).expect("resumes").paused());
    }

    #[test]
    fn json_without_paused_reads_as_not_paused_and_paused_while_off_is_refused() {
        let older = serde_json::json!({
            "built_in_engine": true,
            "slskd": { "state": "stopped" },
            "current_run": null,
            "errors": [],
        });
        let parsed: EngineStatus = serde_json::from_value(older).expect("older payload");
        assert!(!parsed.paused());

        let impossible = serde_json::json!({
            "built_in_engine": false,
            "slskd": { "state": "disabled" },
            "current_run": null,
            "errors": [],
            "paused": true,
        });
        assert!(serde_json::from_value::<EngineStatus>(impossible).is_err());
    }

    #[test]
    fn the_store_announces_one_change_per_flip_of_paused() {
        let log = Arc::new(StatusLog::default());
        let store = EngineStatusStore::new(
            EngineStatus::from_slskd(SlskdHelperState::Stopped),
            log.clone(),
        );

        assert!(store.set_paused(true).expect("pause").paused());
        assert_eq!(
            log.take()
                .iter()
                .map(EngineStatus::paused)
                .collect::<Vec<_>>(),
            [true]
        );
        store.set_paused(true).expect("pause again");
        assert!(log.take().is_empty(), "no change, no announcement");

        assert!(!store.set_paused(false).expect("resume").paused());
        assert_eq!(
            log.take()
                .iter()
                .map(EngineStatus::paused)
                .collect::<Vec<_>>(),
            [false]
        );
        store.set_paused(false).expect("resume again");
        assert!(log.take().is_empty());
    }

    #[test]
    fn pausing_survives_helper_state_changes_and_ends_when_the_engine_is_switched_off() {
        let log = Arc::new(StatusLog::default());
        let store = EngineStatusStore::new(
            EngineStatus::from_slskd(SlskdHelperState::Stopped),
            log.clone(),
        );
        store.set_paused(true).expect("pause");
        let after = store
            .set_slskd_state(SlskdHelperState::Starting)
            .expect("helper starts");
        assert!(
            after.paused(),
            "a helper restart does not resume the engine"
        );

        let off = store.set_disabled().expect("switch off");
        assert!(!off.paused());
        assert!(!store.snapshot().expect("snapshot").paused());
        let again = store
            .set_slskd_state(SlskdHelperState::Starting)
            .expect("switch on");
        assert!(!again.paused(), "switching on again starts unpaused");

        let off_store = EngineStatusStore::new_disabled(log.clone());
        log.take();
        assert_eq!(
            off_store.set_paused(true),
            Err(EngineStatusError::EngineDisabled)
        );
        assert!(log.take().is_empty());
        assert!(!off_store
            .set_paused(false)
            .expect("a resume while off is a no-op")
            .paused());
    }
}
