//! Per-data-folder single-instance Unix domain socket guard.
//!
//! Each SoulSync data folder maps to a deterministic Unix domain socket at
//! `/tmp/soulsync-<first 16 lowercase hex digits of SHA-256 of canonical data folder path>.sock`.
//! Using the canonical data folder path (creating the folder first when absent) makes the socket
//! path stable across symlinks such as `/var` and `/private/var` while letting launches on distinct
//! data folders (such as `SOULSYNC_DATA_DIR`) coexist independently.
//!
//! # Wire format
//!
//! Each connection exchanges one request frame followed by one response frame. Frames are compact
//! UTF-8 JSON objects terminated by `\n` (LF), bounded to 64 KiB, with a 5-second I/O timeout:
//!
//! - Request: `{"version":1,"command":{"kind":"launch","args":[...]}}\n`
//! - Response: `{"version":1,"status":{"kind":"accepted"}}\n` or
//!   `{"version":1,"status":{"kind":"rejected","reason":"..."}}\n`
//!
//! - `soulsync run-now` request: `{"version":1,"command":{"kind":"run_now"}}\n`, answered with
//!   `{"version":1,"status":{"kind":"run_now","outcome":"started"}}\n` (or `deferred`,
//!   `already_running`, `engine_off`), or with `rejected` when the app cannot take the request.
//!
//! Later phases extend [`InstanceCommand`] by adding new `#[serde(tag = "kind")]` variants without
//! changing the framing or breaking existing `launch` callers.
//!
//! # Concurrency and crash recovery
//!
//! Setup serializes bind and stale-socket checks with an advisory `flock` on the canonical data
//! folder, released before any socket I/O. If a socket file exists with no listener
//! (`ECONNREFUSED`), `acquire` verifies the path is a Unix socket via `symlink_metadata`, removes
//! the stale socket, and binds again. Non-socket files are never deleted. [`SingleInstanceGuard`]
//! records the bound socket's `(dev, ino)` and removes only its own socket on
//! [`SingleInstanceGuard::release`] or [`Drop`].

use std::error::Error;
use std::fmt;
use std::fs::{self, File, Permissions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Default folder that holds SoulSync single-instance Unix sockets.
pub const DEFAULT_SOCKET_FOLDER: &str = "/tmp";

/// Wire protocol version for single-instance socket frames.
pub const PROTOCOL_VERSION: u32 = 1;

/// Maximum Unix domain socket path length in bytes (excluding the trailing NUL terminator in
/// `sockaddr_un.sun_path`).
#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly"
))]
pub const MAX_UNIX_SOCKET_PATH_BYTES: usize = 103;

/// Maximum Unix domain socket path length in bytes (excluding the trailing NUL terminator in
/// `sockaddr_un.sun_path`).
#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly"
)))]
pub const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;

const SOCKET_FILE_PREFIX: &str = "soulsync-";
const SOCKET_FILE_SUFFIX: &str = ".sock";
const SOCKET_HASH_BYTES: usize = 8; // 16 lowercase hex digits
const MAX_FRAME_BYTES: usize = 64 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ACQUIRE_ATTEMPTS: usize = 5;
const RACE_RETRY_DELAY: Duration = Duration::from_millis(20);

#[derive(Debug, Serialize, Deserialize)]
struct WireRequest {
    version: u32,
    command: InstanceCommand,
}

#[derive(Debug, Serialize, Deserialize)]
struct WireResponse {
    version: u32,
    status: ResponseStatus,
}

/// Command forwarded from a secondary launch or CLI invocation to the primary instance.
///
/// Serialized with an internal `"kind"` tag (`rename_all = "snake_case"`) so new commands such as
/// `run_now` never break existing `launch` frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstanceCommand {
    /// A second app launch forwarding its CLI arguments (excluding `argv[0]`).
    Launch { args: Vec<String> },
    /// `soulsync run-now`: ask the running app for one pipeline run now.
    RunNow,
}

/// Acknowledgement returned by the primary instance for a received [`InstanceCommand`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResponseStatus {
    Accepted,
    Rejected {
        reason: String,
    },
    /// The answer to [`InstanceCommand::RunNow`].
    RunNow {
        outcome: RunNowOutcome,
    },
}

/// What the running app did with a `run-now` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunNowOutcome {
    /// A pipeline run started.
    Started,
    /// The run is accepted and starts once startup, sleep, or the wait for slskd is over.
    Deferred,
    /// The run is accepted and starts after the owner resumes the paused engine.
    Paused,
    /// A pipeline run is already in progress, so no second run started.
    AlreadyRunning,
    /// The "Built-in engine" switch is off, so nothing ran.
    EngineOff,
}

impl RunNowOutcome {
    /// `true` when the running app took the request.
    pub fn is_accepted(self) -> bool {
        matches!(self, Self::Started | Self::Deferred | Self::Paused)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SocketFileIdentity {
    dev: u64,
    ino: u64,
}

struct ActiveGuard {
    canonical_data_folder: PathBuf,
    socket_path: PathBuf,
    socket_identity: Option<SocketFileIdentity>,
    shutdown: Arc<AtomicBool>,
    wake_tx: Option<UnixStream>,
    listener_thread: Option<JoinHandle<()>>,
}

/// Active primary-instance Unix socket guard.
///
/// Releasing or dropping the guard stops the listener thread and removes the socket file from
/// disk. Calling [`SingleInstanceGuard::release`] more than once is idempotent.
pub struct SingleInstanceGuard {
    socket_path: PathBuf,
    active: Mutex<Option<ActiveGuard>>,
}

impl SingleInstanceGuard {
    /// Path of the bound Unix domain socket.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Stop listening and remove the socket file cleanly. Safe to call multiple times.
    pub fn release(&self) {
        let Some(mut active) = (match self.active.lock() {
            Ok(mut slot) => slot.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        }) else {
            return;
        };

        active.shutdown.store(true, Ordering::Release);
        if let Some(mut wake_tx) = active.wake_tx.take() {
            let _ = wake_tx.write_all(&[1u8]);
        }
        if let Some(handle) = active.listener_thread.take() {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }

        // Hold the data folder lock when available so removal cannot race with a concurrent launch.
        let _lock = try_lock_data_folder_best_effort(&active.canonical_data_folder);
        remove_owned_socket(&active.socket_path, active.socket_identity);
    }
}

impl Drop for SingleInstanceGuard {
    fn drop(&mut self) {
        self.release();
    }
}

impl fmt::Debug for SingleInstanceGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SingleInstanceGuard")
            .field("socket_path", &self.socket_path)
            .finish()
    }
}

/// Result of attempting to acquire the single-instance guard for a data folder.
#[derive(Debug)]
pub enum AcquireOutcome {
    /// This process is the sole primary instance for the data folder.
    Primary(SingleInstanceGuard),
    /// Another live instance already owns the data folder and acknowledged the forwarded command.
    AlreadyRunning(ResponseStatus),
}

/// Acquire the single-instance guard for `data_folder` using the default `/tmp` socket folder.
pub fn acquire<F>(
    data_folder: &Path,
    command: InstanceCommand,
    on_command: F,
) -> Result<AcquireOutcome, SingleInstanceError>
where
    F: Fn(InstanceCommand) -> ResponseStatus + Send + Sync + 'static,
{
    acquire_in(
        Path::new(DEFAULT_SOCKET_FOLDER),
        data_folder,
        command,
        on_command,
    )
}

/// Acquire the single-instance guard for `data_folder` with the Unix socket placed in
/// `socket_folder`.
pub fn acquire_in<F>(
    socket_folder: &Path,
    data_folder: &Path,
    command: InstanceCommand,
    on_command: F,
) -> Result<AcquireOutcome, SingleInstanceError>
where
    F: Fn(InstanceCommand) -> ResponseStatus + Send + Sync + 'static,
{
    let canonical = canonicalize_data_folder(data_folder)?;
    let socket_path = derive_validated_socket_path(socket_folder, &canonical)?;
    let on_command: Arc<dyn Fn(InstanceCommand) -> ResponseStatus + Send + Sync> =
        Arc::new(on_command);

    for attempt in 0..MAX_ACQUIRE_ATTEMPTS {
        let lock = lock_data_folder(&canonical)?;
        match UnixListener::bind(&socket_path) {
            Ok(listener) => {
                let guard = start_primary_guard(canonical, socket_path, listener, on_command)?;
                return Ok(AcquireOutcome::Primary(guard));
            }
            Err(err) if err.kind() == io::ErrorKind::AddrInUse => {
                let meta = match fs::symlink_metadata(&socket_path) {
                    Ok(meta) => meta,
                    Err(meta_err) if meta_err.kind() == io::ErrorKind::NotFound => continue,
                    Err(source) => {
                        return Err(SingleInstanceError::Bind {
                            path: socket_path,
                            source,
                        });
                    }
                };
                if !meta.file_type().is_socket() {
                    return Err(SingleInstanceError::NonSocketAtPath { path: socket_path });
                }

                match UnixStream::connect(&socket_path) {
                    Ok(stream) => {
                        // Release the data folder lock before doing socket request/response I/O.
                        drop(lock);
                        match forward_command(stream, &socket_path, command.clone()) {
                            Ok(status) => return Ok(AcquireOutcome::AlreadyRunning(status)),
                            Err(ForwardError::ShutdownRace(_))
                                if attempt + 1 < MAX_ACQUIRE_ATTEMPTS =>
                            {
                                thread::sleep(RACE_RETRY_DELAY);
                                continue;
                            }
                            Err(ForwardError::ShutdownRace(err) | ForwardError::Fatal(err)) => {
                                return Err(err);
                            }
                        }
                    }
                    Err(connect_err) if connect_err.kind() == io::ErrorKind::ConnectionRefused => {
                        if let Err(remove_err) = fs::remove_file(&socket_path) {
                            if remove_err.kind() != io::ErrorKind::NotFound {
                                return Err(SingleInstanceError::RemoveStaleSocket {
                                    path: socket_path,
                                    source: remove_err,
                                });
                            }
                        }
                        continue;
                    }
                    Err(connect_err) if connect_err.kind() == io::ErrorKind::NotFound => {
                        continue;
                    }
                    Err(source) => {
                        return Err(SingleInstanceError::Forward {
                            path: socket_path,
                            source,
                        });
                    }
                }
            }
            Err(source) => {
                return Err(SingleInstanceError::Bind {
                    path: socket_path,
                    source,
                });
            }
        }
    }

    Err(SingleInstanceError::Contended {
        path: socket_path,
        attempts: MAX_ACQUIRE_ATTEMPTS,
    })
}

enum ForwardError {
    ShutdownRace(SingleInstanceError),
    Fatal(SingleInstanceError),
}

fn is_transient_socket_close(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe | io::ErrorKind::UnexpectedEof
    )
}

struct DataFolderLock {
    _file: File,
}

fn lock_data_folder(
    canonical_data_folder: &Path,
) -> Result<Option<DataFolderLock>, SingleInstanceError> {
    let file = File::open(canonical_data_folder).map_err(|source| {
        SingleInstanceError::LockDataFolder {
            path: canonical_data_folder.to_path_buf(),
            source,
        }
    })?;
    loop {
        // SAFETY: `file.as_raw_fd()` is a valid open descriptor owned by `file` for the duration
        // of the syscall.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc == 0 {
            return Ok(Some(DataFolderLock { _file: file }));
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if matches!(err.raw_os_error(), Some(libc::EOPNOTSUPP | libc::ENOTSUP)) {
            tracing::warn!(
                "flock unsupported on {}; continuing without advisory data folder lock",
                canonical_data_folder.display()
            );
            return Ok(None);
        }
        return Err(SingleInstanceError::LockDataFolder {
            path: canonical_data_folder.to_path_buf(),
            source: err,
        });
    }
}

fn try_lock_data_folder_best_effort(canonical_data_folder: &Path) -> Option<DataFolderLock> {
    lock_data_folder(canonical_data_folder).ok().flatten()
}

fn read_socket_identity(socket_path: &Path) -> Option<SocketFileIdentity> {
    let meta = fs::symlink_metadata(socket_path).ok()?;
    if !meta.file_type().is_socket() {
        return None;
    }
    Some(SocketFileIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
    })
}

fn remove_owned_socket(socket_path: &Path, expected_identity: Option<SocketFileIdentity>) {
    let meta = match fs::symlink_metadata(socket_path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return,
        Err(err) => {
            tracing::warn!(
                "failed to inspect single-instance socket {}: {err}",
                socket_path.display()
            );
            return;
        }
    };
    if !meta.file_type().is_socket() {
        return;
    }
    if let Some(expected) = expected_identity {
        if meta.dev() != expected.dev || meta.ino() != expected.ino {
            return;
        }
    }
    if let Err(err) = fs::remove_file(socket_path) {
        if err.kind() != io::ErrorKind::NotFound {
            tracing::warn!(
                "failed to remove single-instance socket {}: {err}",
                socket_path.display()
            );
        }
    }
}

fn start_primary_guard(
    canonical_data_folder: PathBuf,
    socket_path: PathBuf,
    listener: UnixListener,
    on_command: Arc<dyn Fn(InstanceCommand) -> ResponseStatus + Send + Sync>,
) -> Result<SingleInstanceGuard, SingleInstanceError> {
    if let Err(source) = fs::set_permissions(&socket_path, Permissions::from_mode(0o600)) {
        let _ = fs::remove_file(&socket_path);
        return Err(SingleInstanceError::ConfigureSocket {
            path: socket_path,
            source,
        });
    }

    let socket_identity = read_socket_identity(&socket_path);

    if let Err(source) = listener.set_nonblocking(true) {
        remove_owned_socket(&socket_path, socket_identity);
        return Err(SingleInstanceError::ConfigureSocket {
            path: socket_path,
            source,
        });
    }

    let (wake_tx, wake_rx) = match UnixStream::pair() {
        Ok(pair) => pair,
        Err(source) => {
            remove_owned_socket(&socket_path, socket_identity);
            return Err(SingleInstanceError::ConfigureSocket {
                path: socket_path,
                source,
            });
        }
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let thread_shutdown = Arc::clone(&shutdown);
    let thread_socket_path = socket_path.clone();

    let listener_thread = match thread::Builder::new()
        .name("soulsync-single-instance".to_string())
        .spawn(move || {
            run_listener_loop(
                listener,
                wake_rx,
                thread_shutdown,
                &thread_socket_path,
                on_command,
            );
        }) {
        Ok(handle) => handle,
        Err(source) => {
            remove_owned_socket(&socket_path, socket_identity);
            return Err(SingleInstanceError::SpawnListener {
                path: socket_path,
                source,
            });
        }
    };

    Ok(SingleInstanceGuard {
        socket_path: socket_path.clone(),
        active: Mutex::new(Some(ActiveGuard {
            canonical_data_folder,
            socket_path,
            socket_identity,
            shutdown,
            wake_tx: Some(wake_tx),
            listener_thread: Some(listener_thread),
        })),
    })
}

fn run_listener_loop(
    listener: UnixListener,
    wake_rx: UnixStream,
    shutdown: Arc<AtomicBool>,
    socket_path: &Path,
    on_command: Arc<dyn Fn(InstanceCommand) -> ResponseStatus + Send + Sync>,
) {
    let mut poll_fds = [
        libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake_rx.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];

    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        poll_fds[0].revents = 0;
        poll_fds[1].revents = 0;

        // SAFETY: `poll_fds` points to two initialized `pollfd` entries holding live file
        // descriptors owned by `listener` and `wake_rx` for the duration of the call.
        let rc = unsafe { libc::poll(poll_fds.as_mut_ptr(), poll_fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            tracing::warn!(
                "single-instance socket poll failed for {}: {err}",
                socket_path.display()
            );
            break;
        }

        if poll_fds[1].revents != 0 || shutdown.load(Ordering::Acquire) {
            break;
        }

        if (poll_fds[0].revents & libc::POLLIN) != 0 {
            loop {
                if shutdown.load(Ordering::Acquire) {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _addr)) => {
                        handle_connection(stream, socket_path, on_command.as_ref());
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        tracing::warn!(
                            "single-instance socket accept failed for {}: {err}",
                            socket_path.display()
                        );
                        break;
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
enum FrameReadError {
    Empty,
    Oversized,
    Incomplete,
    Io(io::Error),
}

fn read_frame(stream: &UnixStream) -> Result<Vec<u8>, FrameReadError> {
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::new();
    let bytes_read = (&mut reader)
        .take((MAX_FRAME_BYTES + 1) as u64)
        .read_until(b'\n', &mut buf)
        .map_err(FrameReadError::Io)?;
    if bytes_read == 0 {
        return Err(FrameReadError::Empty);
    }
    if buf.len() > MAX_FRAME_BYTES {
        return Err(FrameReadError::Oversized);
    }
    if buf.last() != Some(&b'\n') {
        return Err(FrameReadError::Incomplete);
    }
    buf.pop();
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    Ok(buf)
}

fn write_frame<T: Serialize>(
    stream: &mut UnixStream,
    socket_path: &Path,
    payload: &T,
) -> Result<(), SingleInstanceError> {
    let mut encoded = serde_json::to_vec(payload).map_err(|err| SingleInstanceError::Protocol {
        path: socket_path.to_path_buf(),
        reason: format!("failed to serialize wire frame: {err}"),
    })?;
    if encoded.len() + 1 > MAX_FRAME_BYTES {
        return Err(SingleInstanceError::Protocol {
            path: socket_path.to_path_buf(),
            reason: format!(
                "serialized wire frame is {} bytes, exceeding the {MAX_FRAME_BYTES}-byte limit",
                encoded.len() + 1
            ),
        });
    }
    encoded.push(b'\n');
    stream
        .write_all(&encoded)
        .and_then(|()| stream.flush())
        .map_err(|source| SingleInstanceError::Forward {
            path: socket_path.to_path_buf(),
            source,
        })
}

fn handle_connection(
    mut stream: UnixStream,
    socket_path: &Path,
    on_command: &(dyn Fn(InstanceCommand) -> ResponseStatus + Send + Sync),
) {
    // On macOS/BSD, accepted streams can inherit O_NONBLOCK from a non-blocking listener.
    if let Err(err) = stream.set_nonblocking(false) {
        tracing::warn!(
            "failed to set accepted single-instance stream blocking on {}: {err}",
            socket_path.display()
        );
        return;
    }
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));

    let response_status = match read_frame(&stream) {
        Ok(frame) => match serde_json::from_slice::<WireRequest>(&frame) {
            Ok(request) if request.version == PROTOCOL_VERSION => on_command(request.command),
            Ok(request) => ResponseStatus::Rejected {
                reason: format!("unsupported protocol version {}", request.version),
            },
            Err(err) => ResponseStatus::Rejected {
                reason: format!("invalid request: {err}"),
            },
        },
        Err(FrameReadError::Empty) => return,
        Err(FrameReadError::Oversized) => ResponseStatus::Rejected {
            reason: format!("request exceeds {MAX_FRAME_BYTES}-byte frame limit"),
        },
        Err(FrameReadError::Incomplete) => ResponseStatus::Rejected {
            reason: "incomplete request frame (missing newline terminator)".to_string(),
        },
        Err(FrameReadError::Io(err)) => {
            tracing::warn!(
                "failed to read single-instance request on {}: {err}",
                socket_path.display()
            );
            return;
        }
    };

    let response = WireResponse {
        version: PROTOCOL_VERSION,
        status: response_status,
    };
    if let Err(err) = write_frame(&mut stream, socket_path, &response) {
        tracing::warn!(
            "failed to send single-instance response on {}: {err}",
            socket_path.display()
        );
    }
}

fn forward_command(
    mut stream: UnixStream,
    socket_path: &Path,
    command: InstanceCommand,
) -> Result<ResponseStatus, ForwardError> {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));

    let request = WireRequest {
        version: PROTOCOL_VERSION,
        command,
    };
    write_frame(&mut stream, socket_path, &request).map_err(|err| match &err {
        SingleInstanceError::Forward { source, .. } if is_transient_socket_close(source) => {
            ForwardError::ShutdownRace(err)
        }
        _ => ForwardError::Fatal(err),
    })?;

    let frame = read_frame(&stream).map_err(|err| match err {
        FrameReadError::Io(source) if is_transient_socket_close(&source) => {
            ForwardError::ShutdownRace(SingleInstanceError::Forward {
                path: socket_path.to_path_buf(),
                source,
            })
        }
        FrameReadError::Io(source) => ForwardError::Fatal(SingleInstanceError::Forward {
            path: socket_path.to_path_buf(),
            source,
        }),
        FrameReadError::Empty => ForwardError::ShutdownRace(SingleInstanceError::Protocol {
            path: socket_path.to_path_buf(),
            reason: "primary closed socket without sending a response".to_string(),
        }),
        FrameReadError::Oversized => ForwardError::Fatal(SingleInstanceError::Protocol {
            path: socket_path.to_path_buf(),
            reason: format!("response exceeds {MAX_FRAME_BYTES}-byte frame limit"),
        }),
        FrameReadError::Incomplete => ForwardError::Fatal(SingleInstanceError::Protocol {
            path: socket_path.to_path_buf(),
            reason: "incomplete response frame (missing newline terminator)".to_string(),
        }),
    })?;

    let response: WireResponse = serde_json::from_slice(&frame).map_err(|err| {
        ForwardError::Fatal(SingleInstanceError::Protocol {
            path: socket_path.to_path_buf(),
            reason: format!("invalid response JSON: {err}"),
        })
    })?;
    if response.version != PROTOCOL_VERSION {
        return Err(ForwardError::Fatal(SingleInstanceError::Protocol {
            path: socket_path.to_path_buf(),
            reason: format!("unsupported response protocol version {}", response.version),
        }));
    }
    Ok(response.status)
}

/// Errors returned by single-instance guard operations.
#[derive(Debug)]
pub enum SingleInstanceError {
    /// Failed to create the data folder before canonicalizing its path.
    CreateDataFolder { path: PathBuf, source: io::Error },
    /// Failed to canonicalize the data folder path.
    CanonicalizeDataFolder { path: PathBuf, source: io::Error },
    /// Derived Unix socket path exceeds `sockaddr_un.sun_path`'s byte limit.
    SocketPathTooLong {
        path: PathBuf,
        len: usize,
        max_len: usize,
    },
    /// Failed to acquire the advisory lock on the data folder during socket setup.
    LockDataFolder { path: PathBuf, source: io::Error },
    /// Existing path at the derived socket location is not a Unix socket (for example a regular
    /// file, folder, or symlink) and cannot be removed as a stale socket.
    NonSocketAtPath { path: PathBuf },
    /// Failed to remove a stale Unix socket file before re-binding.
    RemoveStaleSocket { path: PathBuf, source: io::Error },
    /// Failed to bind the Unix domain socket listener.
    Bind { path: PathBuf, source: io::Error },
    /// Failed to configure the bound Unix domain socket or its permissions.
    ConfigureSocket { path: PathBuf, source: io::Error },
    /// Failed to spawn the background socket listener thread.
    SpawnListener { path: PathBuf, source: io::Error },
    /// Failed to connect to or exchange data with an existing primary instance.
    Forward { path: PathBuf, source: io::Error },
    /// Received or attempted to send malformed, oversized, or incompatible wire data.
    Protocol { path: PathBuf, reason: String },
    /// Could not bind or connect after bounded retries across a startup or shutdown race.
    Contended { path: PathBuf, attempts: usize },
    /// No SoulSync instance listens for the data folder (the folder or the socket is missing, or
    /// nothing accepts connections on it).
    NotRunning { data_folder: PathBuf },
}

impl fmt::Display for SingleInstanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateDataFolder { path, source } => {
                write!(
                    f,
                    "failed to create data folder {}: {source}",
                    path.display()
                )
            }
            Self::CanonicalizeDataFolder { path, source } => {
                write!(
                    f,
                    "failed to canonicalize data folder {}: {source}",
                    path.display()
                )
            }
            Self::SocketPathTooLong { path, len, max_len } => {
                write!(
                    f,
                    "Unix socket path {} is {len} bytes, exceeding the {max_len}-byte limit",
                    path.display()
                )
            }
            Self::LockDataFolder { path, source } => {
                write!(f, "failed to lock data folder {}: {source}", path.display())
            }
            Self::NonSocketAtPath { path } => {
                write!(
                    f,
                    "refusing to remove non-socket path at single-instance location {}",
                    path.display()
                )
            }
            Self::RemoveStaleSocket { path, source } => {
                write!(
                    f,
                    "failed to remove stale Unix socket {}: {source}",
                    path.display()
                )
            }
            Self::Bind { path, source } => {
                write!(f, "failed to bind Unix socket {}: {source}", path.display())
            }
            Self::ConfigureSocket { path, source } => {
                write!(
                    f,
                    "failed to configure Unix socket {}: {source}",
                    path.display()
                )
            }
            Self::SpawnListener { path, source } => {
                write!(
                    f,
                    "failed to spawn listener thread for Unix socket {}: {source}",
                    path.display()
                )
            }
            Self::Forward { path, source } => {
                write!(
                    f,
                    "failed to communicate with running instance on {}: {source}",
                    path.display()
                )
            }
            Self::Protocol { path, reason } => {
                write!(
                    f,
                    "single-instance protocol error on {}: {reason}",
                    path.display()
                )
            }
            Self::Contended { path, attempts } => {
                write!(
                    f,
                    "could not acquire or connect to single-instance socket {} after {attempts} attempts",
                    path.display()
                )
            }
            Self::NotRunning { data_folder } => {
                write!(
                    f,
                    "no SoulSync app is running for data folder {}",
                    data_folder.display()
                )
            }
        }
    }
}

impl Error for SingleInstanceError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::CreateDataFolder { source, .. }
            | Self::CanonicalizeDataFolder { source, .. }
            | Self::LockDataFolder { source, .. }
            | Self::RemoveStaleSocket { source, .. }
            | Self::Bind { source, .. }
            | Self::ConfigureSocket { source, .. }
            | Self::SpawnListener { source, .. }
            | Self::Forward { source, .. } => Some(source),
            Self::SocketPathTooLong { .. }
            | Self::NonSocketAtPath { .. }
            | Self::Protocol { .. }
            | Self::Contended { .. }
            | Self::NotRunning { .. } => None,
        }
    }
}

fn canonicalize_data_folder(data_folder: &Path) -> Result<PathBuf, SingleInstanceError> {
    fs::create_dir_all(data_folder).map_err(|source| SingleInstanceError::CreateDataFolder {
        path: data_folder.to_path_buf(),
        source,
    })?;
    fs::canonicalize(data_folder).map_err(|source| SingleInstanceError::CanonicalizeDataFolder {
        path: data_folder.to_path_buf(),
        source,
    })
}

fn socket_file_name_for_canonical(canonical_data_folder: &Path) -> String {
    let digest = Sha256::digest(canonical_data_folder.as_os_str().as_bytes());
    let hash = hex::encode(&digest[..SOCKET_HASH_BYTES]);
    format!("{SOCKET_FILE_PREFIX}{hash}{SOCKET_FILE_SUFFIX}")
}

/// Derive `<socket_folder>/soulsync-<16 hex>.sock` for `data_folder`, creating `data_folder`
/// first if needed and validating that the socket path fits inside `sockaddr_un.sun_path`.
pub fn socket_path_for_data_folder_in(
    socket_folder: &Path,
    data_folder: &Path,
) -> Result<PathBuf, SingleInstanceError> {
    let canonical = canonicalize_data_folder(data_folder)?;
    derive_validated_socket_path(socket_folder, &canonical)
}

fn derive_validated_socket_path(
    socket_folder: &Path,
    canonical_data_folder: &Path,
) -> Result<PathBuf, SingleInstanceError> {
    let socket_path = socket_folder.join(socket_file_name_for_canonical(canonical_data_folder));
    let len = socket_path.as_os_str().as_bytes().len();
    if len > MAX_UNIX_SOCKET_PATH_BYTES {
        return Err(SingleInstanceError::SocketPathTooLong {
            path: socket_path,
            len,
            max_len: MAX_UNIX_SOCKET_PATH_BYTES,
        });
    }
    Ok(socket_path)
}

/// Derive `/tmp/soulsync-<16 hex>.sock` for `data_folder`, creating `data_folder` first if needed
/// so symlinks such as `/var` and `/private/var` canonicalize identically.
pub fn socket_path_for_data_folder(data_folder: &Path) -> Result<PathBuf, SingleInstanceError> {
    socket_path_for_data_folder_in(Path::new(DEFAULT_SOCKET_FOLDER), data_folder)
}

/// Send `command` to the app running for `data_folder` over `/tmp/soulsync-<16 hex>.sock` and
/// return its answer. Used by CLI subcommands such as `soulsync run-now`.
pub fn send_command(
    data_folder: &Path,
    command: InstanceCommand,
) -> Result<ResponseStatus, SingleInstanceError> {
    send_command_in(Path::new(DEFAULT_SOCKET_FOLDER), data_folder, command)
}

/// [`send_command`] with the socket in `socket_folder`.
///
/// Unlike [`acquire`], this never creates the data folder, never binds a socket, and never removes
/// a stale one: a missing data folder, a missing socket, or a socket nobody accepts on is
/// [`SingleInstanceError::NotRunning`].
pub fn send_command_in(
    socket_folder: &Path,
    data_folder: &Path,
    command: InstanceCommand,
) -> Result<ResponseStatus, SingleInstanceError> {
    let not_running = || SingleInstanceError::NotRunning {
        data_folder: data_folder.to_path_buf(),
    };
    let canonical = match fs::canonicalize(data_folder) {
        Ok(canonical) => canonical,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Err(not_running()),
        Err(source) => {
            return Err(SingleInstanceError::CanonicalizeDataFolder {
                path: data_folder.to_path_buf(),
                source,
            })
        }
    };
    let socket_path = derive_validated_socket_path(socket_folder, &canonical)?;
    let stream = match UnixStream::connect(&socket_path) {
        Ok(stream) => stream,
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Err(not_running())
        }
        Err(source) => {
            return Err(SingleInstanceError::Forward {
                path: socket_path,
                source,
            })
        }
    };
    match forward_command(stream, &socket_path, command) {
        Ok(status) => Ok(status),
        // The app closed the socket while quitting.
        Err(ForwardError::ShutdownRace(_)) => Err(not_running()),
        Err(ForwardError::Fatal(err)) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs as unix_fs;

    #[test]
    fn socket_path_uses_16_lowercase_hex_chars_and_is_stable_across_symlinks() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let missing_data_folder = tmp.path().join("nested").join("data-folder");
        assert!(!missing_data_folder.exists());

        let derived = socket_path_for_data_folder(&missing_data_folder)
            .expect("derive socket path for new data folder");
        assert!(
            missing_data_folder.is_dir(),
            "deriving the socket path must create a missing data folder first"
        );

        let canonical = std::fs::canonicalize(&missing_data_folder).expect("canonicalize");
        let expected_digest = Sha256::digest(canonical.as_os_str().as_bytes());
        let expected_hex = hex::encode(&expected_digest[..8]);
        assert_eq!(expected_hex.len(), 16);
        assert!(expected_hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        assert_eq!(
            derived,
            PathBuf::from(format!("/tmp/soulsync-{expected_hex}.sock"))
        );

        // Verify stability across a symlink alias to the same data folder.
        let alias = tmp.path().join("alias-link");
        unix_fs::symlink(&missing_data_folder, &alias).expect("create symlink");
        let from_alias = socket_path_for_data_folder(&alias).expect("derive via symlink");
        assert_eq!(from_alias, derived);

        // On macOS, /var is a symlink to /private/var; verify both views hash identically.
        #[cfg(target_os = "macos")]
        {
            let var_tmp = tempfile::tempdir_in("/var/tmp").expect("tempdir in /var/tmp");
            let var_canonical =
                std::fs::canonicalize(var_tmp.path()).expect("canonicalize /var/tmp");
            let rel_under_private_var = var_canonical
                .strip_prefix("/private/var")
                .expect("/var/tmp canonicalizes under /private/var on macOS");
            let via_var = Path::new("/var").join(rel_under_private_var).join("data");
            let via_private_var = Path::new("/private/var")
                .join(rel_under_private_var)
                .join("data");
            assert_eq!(
                socket_path_for_data_folder(&via_var).expect("derive via /var"),
                socket_path_for_data_folder(&via_private_var).expect("derive via /private/var")
            );
        }

        // Distinct data folders must derive distinct socket paths.
        let other = tmp.path().join("other-data-folder");
        let other_derived =
            socket_path_for_data_folder(&other).expect("derive socket path for other folder");
        assert_ne!(other_derived, derived);
    }

    #[test]
    fn socket_path_too_long_returns_typed_error() {
        // Confirm our constant matches this target's sockaddr_un.sun_path minus the NUL byte.
        let sun_path_size =
            std::mem::size_of_val(&unsafe { std::mem::zeroed::<libc::sockaddr_un>() }.sun_path);
        assert_eq!(MAX_UNIX_SOCKET_PATH_BYTES + 1, sun_path_size);

        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("data");

        // File name is always "soulsync-" (9) + 16 hex + ".sock" (5) = 30 bytes, plus "/" = 31.
        let file_plus_sep = 31usize;
        let max_folder_len = MAX_UNIX_SOCKET_PATH_BYTES - file_plus_sep;
        let exact_folder = PathBuf::from(format!("/{}", "a".repeat(max_folder_len - 1)));
        let exact_path = socket_path_for_data_folder_in(&exact_folder, &data_folder)
            .expect("path at exact OS limit should succeed");
        assert_eq!(
            exact_path.as_os_str().as_bytes().len(),
            MAX_UNIX_SOCKET_PATH_BYTES
        );

        let too_long_folder = PathBuf::from(format!("/{}", "a".repeat(max_folder_len)));
        let err = socket_path_for_data_folder_in(&too_long_folder, &data_folder)
            .expect_err("path exceeding OS limit must fail");
        match err {
            SingleInstanceError::SocketPathTooLong { path, len, max_len } => {
                assert_eq!(len, MAX_UNIX_SOCKET_PATH_BYTES + 1);
                assert_eq!(max_len, MAX_UNIX_SOCKET_PATH_BYTES);
                assert_eq!(path.as_os_str().as_bytes().len(), len);
            }
            other => panic!("expected SocketPathTooLong, got {other:?}"),
        }

        let acquire_err = acquire_in(
            &too_long_folder,
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            |_| ResponseStatus::Accepted,
        )
        .expect_err("acquire_in with oversized socket path must fail");
        assert!(
            matches!(acquire_err, SingleInstanceError::SocketPathTooLong { .. }),
            "expected SocketPathTooLong, got {acquire_err:?}"
        );
    }

    #[test]
    fn primary_acquire_binds_private_socket_and_release_or_drop_removes_it() {
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};

        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("data");
        let expected_socket = socket_path_for_data_folder(&data_folder).expect("socket path");

        let guard = match acquire(
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            |_| ResponseStatus::Accepted,
        )
        .expect("acquire primary")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => {
                panic!("expected Primary, got AlreadyRunning({status:?})")
            }
        };

        assert_eq!(guard.socket_path(), expected_socket.as_path());
        let meta = std::fs::symlink_metadata(&expected_socket).expect("socket must exist on disk");
        assert!(meta.file_type().is_socket(), "path must be a Unix socket");
        assert_eq!(
            meta.permissions().mode() & 0o777,
            0o600,
            "socket permissions must restrict access to owner"
        );

        // Explicit release removes the socket file and is idempotent.
        guard.release();
        assert!(
            !expected_socket.exists(),
            "release() must remove the socket file"
        );
        guard.release();
        drop(guard);

        // Re-acquiring after release succeeds, and Drop cleans up the socket file too.
        {
            let guard2 = match acquire(
                &data_folder,
                InstanceCommand::Launch { args: vec![] },
                |_| ResponseStatus::Accepted,
            )
            .expect("re-acquire after release")
            {
                AcquireOutcome::Primary(guard) => guard,
                AcquireOutcome::AlreadyRunning(status) => {
                    panic!("expected Primary on re-acquire, got AlreadyRunning({status:?})")
                }
            };
            assert!(guard2.socket_path().exists());
        }
        assert!(
            !expected_socket.exists(),
            "Drop must remove the socket file"
        );
    }

    #[test]
    fn second_acquire_forwards_arguments_and_reports_already_running() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("data");
        let received = Arc::new(Mutex::new(Vec::new()));
        let callback_received = Arc::clone(&received);

        let guard = match acquire(
            &data_folder,
            InstanceCommand::Launch {
                args: vec!["initial".to_string()],
            },
            move |cmd| {
                let reject = matches!(
                    &cmd,
                    InstanceCommand::Launch { args } if args.as_slice() == ["reject-me"]
                );
                callback_received.lock().expect("lock").push(cmd);
                if reject {
                    ResponseStatus::Rejected {
                        reason: "busy".to_string(),
                    }
                } else {
                    ResponseStatus::Accepted
                }
            },
        )
        .expect("primary acquire")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => {
                panic!("expected Primary, got AlreadyRunning({status:?})")
            }
        };

        // Primary launch does not fire the callback on itself.
        assert!(received.lock().expect("lock").is_empty());

        let outcome = acquire(
            &data_folder,
            InstanceCommand::Launch {
                args: vec!["--flag".to_string(), "value with spaces".to_string()],
            },
            |_| panic!("secondary callback must never run"),
        )
        .expect("secondary acquire");
        assert!(
            matches!(
                outcome,
                AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
            ),
            "expected AlreadyRunning(Accepted), got {outcome:?}"
        );

        // Forwarding via a symlink to the same data folder reaches the same primary instance.
        let alias = tmp.path().join("data-alias");
        unix_fs::symlink(&data_folder, &alias).expect("create symlink");
        let rejected = acquire(
            &alias,
            InstanceCommand::Launch {
                args: vec!["reject-me".to_string()],
            },
            |_| panic!("secondary callback must never run"),
        )
        .expect("secondary acquire via alias");
        assert!(
            matches!(
                rejected,
                AcquireOutcome::AlreadyRunning(ResponseStatus::Rejected { ref reason })
                if reason == "busy"
            ),
            "expected AlreadyRunning(Rejected(busy)), got {rejected:?}"
        );

        // Empty CLI argument list forwards cleanly too.
        let empty_args = acquire(
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            |_| panic!("secondary callback must never run"),
        )
        .expect("secondary acquire with empty args");
        assert!(matches!(
            empty_args,
            AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
        ));

        let recorded = received.lock().expect("lock").clone();
        assert_eq!(
            recorded,
            vec![
                InstanceCommand::Launch {
                    args: vec!["--flag".to_string(), "value with spaces".to_string()],
                },
                InstanceCommand::Launch {
                    args: vec!["reject-me".to_string()],
                },
                InstanceCommand::Launch { args: vec![] },
            ]
        );

        guard.release();
        assert!(!guard.socket_path().exists());
    }

    #[test]
    fn distinct_data_folders_coexist_independently() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let folder_a = tmp.path().join("instance-a");
        let folder_b = tmp.path().join("instance-b");

        let received_a = Arc::new(Mutex::new(Vec::new()));
        let cb_a = Arc::clone(&received_a);
        let guard_a = match acquire(
            &folder_a,
            InstanceCommand::Launch { args: vec![] },
            move |cmd| {
                cb_a.lock().expect("lock").push(cmd);
                ResponseStatus::Accepted
            },
        )
        .expect("acquire A")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => {
                panic!("expected Primary A, got AlreadyRunning({status:?})")
            }
        };

        let received_b = Arc::new(Mutex::new(Vec::new()));
        let cb_b = Arc::clone(&received_b);
        let guard_b = match acquire(
            &folder_b,
            InstanceCommand::Launch { args: vec![] },
            move |cmd| {
                cb_b.lock().expect("lock").push(cmd);
                ResponseStatus::Accepted
            },
        )
        .expect("acquire B")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => {
                panic!("expected Primary B, got AlreadyRunning({status:?})")
            }
        };

        assert_ne!(guard_a.socket_path(), guard_b.socket_path());

        let outcome_a = acquire(
            &folder_a,
            InstanceCommand::Launch {
                args: vec!["for-a".to_string()],
            },
            |_| ResponseStatus::Accepted,
        )
        .expect("forward to A");
        assert!(matches!(
            outcome_a,
            AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
        ));

        let outcome_b = acquire(
            &folder_b,
            InstanceCommand::Launch {
                args: vec!["for-b".to_string()],
            },
            |_| ResponseStatus::Accepted,
        )
        .expect("forward to B");
        assert!(matches!(
            outcome_b,
            AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
        ));

        assert_eq!(
            *received_a.lock().expect("lock"),
            vec![InstanceCommand::Launch {
                args: vec!["for-a".to_string()],
            }]
        );
        assert_eq!(
            *received_b.lock().expect("lock"),
            vec![InstanceCommand::Launch {
                args: vec!["for-b".to_string()],
            }]
        );

        // Releasing A leaves B running and still accepting forwarded commands.
        guard_a.release();
        assert!(!guard_a.socket_path().exists());
        assert!(guard_b.socket_path().exists());

        let outcome_b2 = acquire(
            &folder_b,
            InstanceCommand::Launch {
                args: vec!["still-alive".to_string()],
            },
            |_| ResponseStatus::Accepted,
        )
        .expect("forward to B after A released");
        assert!(matches!(
            outcome_b2,
            AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
        ));
        assert_eq!(received_b.lock().expect("lock").len(), 2);

        guard_b.release();
        assert!(!guard_b.socket_path().exists());
    }

    struct SocketCleanupOnDrop(PathBuf);

    impl Drop for SocketCleanupOnDrop {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    #[test]
    fn stale_socket_is_removed_and_bound_again() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("stale-data");
        let socket_path = socket_path_for_data_folder(&data_folder).expect("socket path");
        let _cleanup = SocketCleanupOnDrop(socket_path.clone());

        // Bind a raw listener and drop it without unlinking, simulating `kill -9` / crash.
        let stale_listener = UnixListener::bind(&socket_path).expect("bind stale socket");
        drop(stale_listener);
        assert!(socket_path.exists());
        let connect_err = UnixStream::connect(&socket_path).expect_err("stale socket must refuse");
        assert_eq!(connect_err.kind(), io::ErrorKind::ConnectionRefused);

        let received = Arc::new(Mutex::new(Vec::new()));
        let cb_received = Arc::clone(&received);
        let guard = match acquire(
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            move |cmd| {
                cb_received.lock().expect("lock").push(cmd);
                ResponseStatus::Accepted
            },
        )
        .expect("acquire must recover stale socket")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => {
                panic!("expected Primary after stale recovery, got AlreadyRunning({status:?})")
            }
        };

        let second = acquire(
            &data_folder,
            InstanceCommand::Launch {
                args: vec!["after-recovery".to_string()],
            },
            |_| ResponseStatus::Accepted,
        )
        .expect("secondary connects to recovered primary");
        assert!(matches!(
            second,
            AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
        ));
        assert_eq!(
            *received.lock().expect("lock"),
            vec![InstanceCommand::Launch {
                args: vec!["after-recovery".to_string()],
            }]
        );

        guard.release();
        assert!(!socket_path.exists());
    }

    #[test]
    fn non_socket_file_at_socket_path_returns_typed_error_without_deleting_it() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let socket_tmp = tempfile::tempdir_in("/tmp").expect("tempdir in /tmp");
        let data_folder = tmp.path().join("data");
        let socket_path =
            socket_path_for_data_folder_in(socket_tmp.path(), &data_folder).expect("socket path");
        fs::write(&socket_path, b"keep-me").expect("write regular file");

        let err = acquire_in(
            socket_tmp.path(),
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            |_| ResponseStatus::Accepted,
        )
        .expect_err("regular file at socket path must not be removed");
        assert!(
            matches!(err, SingleInstanceError::NonSocketAtPath { .. }),
            "expected NonSocketAtPath, got {err:?}"
        );
        assert_eq!(
            fs::read(&socket_path).expect("regular file must stay intact"),
            b"keep-me"
        );
    }

    #[test]
    fn unknown_future_command_and_bad_frames_reply_rejected_without_breaking_primary() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("proto-data");
        let received = Arc::new(Mutex::new(Vec::new()));
        let cb_received = Arc::clone(&received);

        let guard = match acquire(
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            move |cmd| {
                cb_received.lock().expect("lock").push(cmd);
                ResponseStatus::Accepted
            },
        )
        .expect("primary acquire")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => {
                panic!("expected Primary, got AlreadyRunning({status:?})")
            }
        };

        // Unknown future command variant (for example, a later phase's command sent to this
        // build).
        let reply = send_raw_frame(
            guard.socket_path(),
            b"{\"version\":1,\"command\":{\"kind\":\"future_command\"}}\n",
        );
        assert_eq!(reply.version, PROTOCOL_VERSION);
        assert!(matches!(reply.status, ResponseStatus::Rejected { .. }));

        // Unsupported protocol version.
        let reply = send_raw_frame(
            guard.socket_path(),
            b"{\"version\":99,\"command\":{\"kind\":\"launch\",\"args\":[]}}\n",
        );
        assert_eq!(reply.version, PROTOCOL_VERSION);
        assert!(matches!(
            reply.status,
            ResponseStatus::Rejected { ref reason } if reason.contains("99")
        ));

        // Oversized frame exceeding MAX_FRAME_BYTES.
        let mut oversized = vec![b'x'; MAX_FRAME_BYTES + 128];
        oversized.push(b'\n');
        let reply = send_raw_frame(guard.socket_path(), &oversized);
        assert_eq!(reply.version, PROTOCOL_VERSION);
        assert!(matches!(reply.status, ResponseStatus::Rejected { .. }));

        // Primary remains healthy for normal secondary launches.
        let healthy = acquire(
            &data_folder,
            InstanceCommand::Launch {
                args: vec!["still-healthy".to_string()],
            },
            |_| ResponseStatus::Accepted,
        )
        .expect("normal launch after rejected frames");
        assert!(matches!(
            healthy,
            AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted)
        ));
        assert_eq!(
            *received.lock().expect("lock"),
            vec![InstanceCommand::Launch {
                args: vec!["still-healthy".to_string()],
            }]
        );

        guard.release();
    }

    #[test]
    fn concurrent_acquires_against_stale_socket_converge_to_one_primary() {
        use std::sync::Barrier;

        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("race-data");
        let socket_path = socket_path_for_data_folder(&data_folder).expect("socket path");
        let _cleanup = SocketCleanupOnDrop(socket_path.clone());

        // Seed a stale socket so all threads contend on stale-socket recovery simultaneously.
        let stale = UnixListener::bind(&socket_path).expect("bind stale socket");
        drop(stale);

        let workers = 4usize;
        let barrier = Arc::new(Barrier::new(workers));
        let received = Arc::new(Mutex::new(Vec::new()));
        let mut handles = Vec::with_capacity(workers);

        for worker_idx in 0..workers {
            let folder = data_folder.clone();
            let start = Arc::clone(&barrier);
            let rec = Arc::clone(&received);
            handles.push(thread::spawn(move || {
                start.wait();
                acquire(
                    &folder,
                    InstanceCommand::Launch {
                        args: vec![format!("worker-{worker_idx}")],
                    },
                    move |cmd| {
                        rec.lock().expect("lock").push(cmd);
                        ResponseStatus::Accepted
                    },
                )
            }));
        }

        let mut primaries = Vec::new();
        let mut secondaries = 0usize;
        for handle in handles {
            match handle.join().expect("worker join").expect("acquire ok") {
                AcquireOutcome::Primary(guard) => primaries.push(guard),
                AcquireOutcome::AlreadyRunning(ResponseStatus::Accepted) => secondaries += 1,
                AcquireOutcome::AlreadyRunning(other) => {
                    panic!("unexpected response status: {other:?}")
                }
            }
        }

        assert_eq!(primaries.len(), 1, "exactly one worker must become primary");
        assert_eq!(
            secondaries,
            workers - 1,
            "every other worker must report AlreadyRunning"
        );
        assert_eq!(
            received.lock().expect("lock").len(),
            workers - 1,
            "primary must receive every secondary launch's arguments"
        );

        for guard in primaries {
            guard.release();
        }
        assert!(!socket_path.exists());
    }

    #[test]
    fn run_now_round_trips_over_the_data_folder_socket_with_a_structured_reply() {
        let socket_tmp = tempfile::tempdir().expect("socket tempdir");
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_folder = tmp.path().join("run-now-data");
        let received = Arc::new(Mutex::new(Vec::new()));
        let cb_received = Arc::clone(&received);
        let guard = match acquire_in(
            socket_tmp.path(),
            &data_folder,
            InstanceCommand::Launch { args: vec![] },
            move |cmd| {
                cb_received.lock().expect("lock").push(cmd.clone());
                match cmd {
                    InstanceCommand::RunNow => ResponseStatus::RunNow {
                        outcome: RunNowOutcome::AlreadyRunning,
                    },
                    InstanceCommand::Launch { .. } => ResponseStatus::Accepted,
                }
            },
        )
        .expect("primary acquire")
        {
            AcquireOutcome::Primary(guard) => guard,
            AcquireOutcome::AlreadyRunning(status) => panic!("expected Primary, got {status:?}"),
        };

        // The wire frames are the documented JSON.
        let reply = send_raw_frame(
            guard.socket_path(),
            b"{\"version\":1,\"command\":{\"kind\":\"run_now\"}}\n",
        );
        assert_eq!(
            serde_json::to_value(&reply.status).expect("serialize"),
            serde_json::json!({ "kind": "run_now", "outcome": "already_running" })
        );

        // A symlinked path to the same data folder reaches the same socket.
        let alias = tmp.path().join("alias");
        unix_fs::symlink(&data_folder, &alias).expect("symlink");
        let status = send_command_in(socket_tmp.path(), &alias, InstanceCommand::RunNow)
            .expect("send run-now");
        assert_eq!(
            status,
            ResponseStatus::RunNow {
                outcome: RunNowOutcome::AlreadyRunning
            }
        );
        assert_eq!(
            *received.lock().expect("lock"),
            vec![InstanceCommand::RunNow, InstanceCommand::RunNow]
        );
        assert!(RunNowOutcome::Started.is_accepted());
        assert!(RunNowOutcome::Deferred.is_accepted());
        assert!(RunNowOutcome::Paused.is_accepted());
        assert!(!RunNowOutcome::AlreadyRunning.is_accepted());
        assert!(!RunNowOutcome::EngineOff.is_accepted());
        guard.release();
    }

    #[test]
    fn send_command_reports_not_running_and_never_creates_the_data_folder_or_a_socket() {
        let socket_tmp = tempfile::tempdir().expect("socket tempdir");
        let tmp = tempfile::tempdir().expect("tempdir");

        // Missing data folder: nothing is created.
        let missing = tmp.path().join("missing-data");
        let err = send_command_in(socket_tmp.path(), &missing, InstanceCommand::RunNow)
            .expect_err("no instance");
        assert!(
            matches!(err, SingleInstanceError::NotRunning { ref data_folder } if *data_folder == missing),
            "{err:?}"
        );
        assert!(
            !missing.exists(),
            "send_command must not create the data folder"
        );

        // Existing data folder with no socket.
        let existing = tmp.path().join("existing-data");
        fs::create_dir_all(&existing).expect("data folder");
        let err = send_command_in(socket_tmp.path(), &existing, InstanceCommand::RunNow)
            .expect_err("no socket");
        assert!(
            matches!(err, SingleInstanceError::NotRunning { .. }),
            "{err:?}"
        );
        assert_eq!(fs::read_dir(socket_tmp.path()).expect("list").count(), 0);

        // A stale socket file nobody listens on is reported and left alone.
        let socket_path =
            socket_path_for_data_folder_in(socket_tmp.path(), &existing).expect("socket path");
        drop(UnixListener::bind(&socket_path).expect("bind then drop"));
        assert!(socket_path.exists());
        let err = send_command_in(socket_tmp.path(), &existing, InstanceCommand::RunNow)
            .expect_err("stale socket");
        assert!(
            matches!(err, SingleInstanceError::NotRunning { .. }),
            "{err:?}"
        );
        assert!(
            socket_path.exists(),
            "a client never removes a stale socket"
        );
        assert!(err.to_string().contains("no SoulSync app is running"));
    }

    fn send_raw_frame(socket_path: &Path, raw: &[u8]) -> WireResponse {
        let mut stream = UnixStream::connect(socket_path).expect("connect raw");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("write timeout");
        stream.write_all(raw).expect("write raw frame");
        stream.flush().expect("flush raw frame");
        let frame = read_frame(&stream).expect("read response frame");
        serde_json::from_slice(&frame).expect("parse WireResponse")
    }
}
