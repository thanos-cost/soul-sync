//! App database seam: owns the SQLite file, WAL mode, scoped migrations, a serialized writer
//! connection with `transaction()`, and a separate read-only connection exposed through `read()`.

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{SecondsFormat, Utc};
use rusqlite::{params, Connection, OpenFlags, Transaction, TransactionBehavior};

/// Migration scope owned by `soulsync-core`.
pub const CORE_SCOPE: &str = "core";

const BUSY_TIMEOUT_MS: i64 = 5000;

/// Errors returned by [`AppDb`].
#[derive(Debug)]
pub enum AppDbError {
    CreateDir {
        path: PathBuf,
        source: std::io::Error,
    },
    Open {
        path: PathBuf,
        source: rusqlite::Error,
    },
    OpenInMemory(rusqlite::Error),
    OpenReader {
        path: PathBuf,
        source: rusqlite::Error,
    },
    Pragma {
        pragma: &'static str,
        source: rusqlite::Error,
    },
    WalModeUnavailable {
        actual: String,
    },
    InvalidMigrations {
        scope: String,
        reason: String,
    },
    InvalidSchemaVersion {
        scope: String,
        version: i64,
    },
    NewerSchemaVersion {
        scope: String,
        found: i64,
        supported: i64,
    },
    MigrationFailed {
        scope: String,
        version: i64,
        source: rusqlite::Error,
    },
    LockPoisoned(&'static str),
    Closed,
    CheckpointBusy {
        log_frames: i64,
        checkpointed_frames: i64,
    },
    Close {
        connection: &'static str,
        source: rusqlite::Error,
    },
    Sql(rusqlite::Error),
}

impl From<rusqlite::Error> for AppDbError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sql(source)
    }
}

impl fmt::Display for AppDbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateDir { path, source } => {
                write!(f, "failed to create app database dir {}: {source}", path.display())
            }
            Self::Open { path, source } => {
                write!(f, "failed to open app database at {}: {source}", path.display())
            }
            Self::OpenInMemory(source) => {
                write!(f, "failed to open in-memory app database: {source}")
            }
            Self::OpenReader { path, source } => {
                write!(
                    f,
                    "failed to open read-only app database connection at {}: {source}",
                    path.display()
                )
            }
            Self::Pragma { pragma, source } => {
                write!(f, "failed to configure app database pragma {pragma}: {source}")
            }
            Self::WalModeUnavailable { actual } => {
                write!(f, "app database expected WAL journal mode, got {actual}")
            }
            Self::InvalidMigrations { scope, reason } => {
                write!(f, "invalid migrations for scope \"{scope}\": {reason}")
            }
            Self::InvalidSchemaVersion { scope, version } => {
                write!(f, "invalid recorded schema version {version} for scope \"{scope}\"")
            }
            Self::NewerSchemaVersion {
                scope,
                found,
                supported,
            } => write!(
                f,
                "app database schema version {found} for scope \"{scope}\" is newer than this app supports ({supported})"
            ),
            Self::MigrationFailed {
                scope,
                version,
                source,
            } => write!(
                f,
                "app database migration failed for scope \"{scope}\" version {version}: {source}"
            ),
            Self::LockPoisoned(which) => write!(f, "app database {which} lock poisoned"),
            Self::Closed => write!(f, "app database is closed"),
            Self::CheckpointBusy {
                log_frames,
                checkpointed_frames,
            } => write!(
                f,
                "app database WAL checkpoint was blocked ({checkpointed_frames}/{log_frames} frames checkpointed)"
            ),
            Self::Close { connection, source } => {
                write!(f, "failed to close app database {connection} connection: {source}")
            }
            Self::Sql(source) => write!(f, "app database query failed: {source}"),
        }
    }
}

impl Error for AppDbError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::CreateDir { source, .. } => Some(source),
            Self::Open { source, .. }
            | Self::OpenInMemory(source)
            | Self::OpenReader { source, .. }
            | Self::Pragma { source, .. }
            | Self::MigrationFailed { source, .. }
            | Self::Close { source, .. }
            | Self::Sql(source) => Some(source),
            Self::WalModeUnavailable { .. }
            | Self::InvalidMigrations { .. }
            | Self::InvalidSchemaVersion { .. }
            | Self::NewerSchemaVersion { .. }
            | Self::LockPoisoned(_)
            | Self::Closed
            | Self::CheckpointBusy { .. } => None,
        }
    }
}

/// One ordered schema migration inside a [`MigrationSet`].
#[derive(Clone, Copy)]
pub struct Migration {
    version: i64,
    step: MigrationStep,
}

#[derive(Clone, Copy)]
enum MigrationStep {
    Sql(&'static str),
    Fn(fn(&Transaction<'_>) -> rusqlite::Result<()>),
}

impl fmt::Debug for Migration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Migration")
            .field("version", &self.version)
            .finish()
    }
}

impl Migration {
    /// A migration defined by a SQL batch executed inside the migration transaction.
    pub const fn sql(version: i64, sql: &'static str) -> Self {
        Self {
            version,
            step: MigrationStep::Sql(sql),
        }
    }

    /// A migration defined by Rust code running inside the migration transaction.
    pub const fn with_fn(version: i64, run: fn(&Transaction<'_>) -> rusqlite::Result<()>) -> Self {
        Self {
            version,
            step: MigrationStep::Fn(run),
        }
    }

    pub const fn version(&self) -> i64 {
        self.version
    }

    fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        match self.step {
            MigrationStep::Sql(sql) => tx.execute_batch(sql),
            MigrationStep::Fn(run) => run(tx),
        }
    }
}

/// Ordered migrations owned by one scope, such as `"core"` or `"sync"`.
#[derive(Debug, Clone, Copy)]
pub struct MigrationSet<'a> {
    scope: &'a str,
    migrations: &'a [Migration],
}

impl<'a> MigrationSet<'a> {
    pub const fn new(scope: &'a str, migrations: &'a [Migration]) -> Self {
        Self { scope, migrations }
    }

    pub const fn scope(&self) -> &'a str {
        self.scope
    }

    pub const fn migrations(&self) -> &'a [Migration] {
        self.migrations
    }
}

#[derive(Debug)]
enum Connections {
    File {
        // Rust drops fields in declaration order. Close the read-only reader first so
        // the writer closes last and checkpoints the WAL into the main database file.
        reader: Mutex<Option<Connection>>,
        writer: Mutex<Option<Connection>>,
    },
    InMemory(Mutex<Option<Connection>>),
}

/// Resets `PRAGMA query_only` back to OFF when an in-memory `read()` finishes or unwinds.
struct QueryOnlyGuard<'a> {
    conn: &'a Connection,
}

impl<'a> QueryOnlyGuard<'a> {
    fn enter(conn: &'a Connection) -> Result<Self, AppDbError> {
        conn.pragma_update(None, "query_only", "ON")
            .map_err(|source| AppDbError::Pragma {
                pragma: "query_only",
                source,
            })?;
        Ok(Self { conn })
    }
}

impl Drop for QueryOnlyGuard<'_> {
    fn drop(&mut self) {
        let _ = self.conn.pragma_update(None, "query_only", "OFF");
    }
}

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn validate_migrations(migrations: &[MigrationSet<'_>]) -> Result<(), AppDbError> {
    let mut seen_scopes = HashSet::with_capacity(migrations.len());
    for set in migrations {
        if set.scope.trim().is_empty() {
            return Err(AppDbError::InvalidMigrations {
                scope: set.scope.to_string(),
                reason: "scope name cannot be empty".to_string(),
            });
        }
        if !seen_scopes.insert(set.scope) {
            return Err(AppDbError::InvalidMigrations {
                scope: set.scope.to_string(),
                reason: "duplicate migration scope".to_string(),
            });
        }
        for (idx, migration) in set.migrations.iter().enumerate() {
            let expected = (idx + 1) as i64;
            if migration.version != expected {
                return Err(AppDbError::InvalidMigrations {
                    scope: set.scope.to_string(),
                    reason: format!(
                        "expected sequential version {expected}, found {}",
                        migration.version
                    ),
                });
            }
        }
    }
    Ok(())
}

fn run_migrations(
    conn: &mut Connection,
    migrations: &[MigrationSet<'_>],
) -> Result<(), AppDbError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(AppDbError::from)?;

    let now = now_iso();
    let has_table: bool = tx
        .query_row(
            "SELECT EXISTS (
                SELECT 1 FROM sqlite_master
                WHERE type = 'table' AND name = 'schema_migrations'
            )",
            [],
            |row| row.get(0),
        )
        .map_err(AppDbError::from)?;

    if !has_table {
        let legacy_version: i64 = tx
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(AppDbError::from)?;
        if legacy_version < 0 {
            return Err(AppDbError::InvalidSchemaVersion {
                scope: CORE_SCOPE.to_string(),
                version: legacy_version,
            });
        }
        if let Some(core_set) = migrations.iter().find(|set| set.scope == CORE_SCOPE) {
            let supported = core_set.migrations.len() as i64;
            if legacy_version > supported {
                return Err(AppDbError::NewerSchemaVersion {
                    scope: CORE_SCOPE.to_string(),
                    found: legacy_version,
                    supported,
                });
            }
        }

        tx.execute_batch(
            "CREATE TABLE schema_migrations (
                scope TEXT NOT NULL,
                version INTEGER NOT NULL,
                applied_at TEXT NOT NULL,
                PRIMARY KEY (scope, version)
            );",
        )
        .map_err(AppDbError::from)?;

        for version in 1..=legacy_version {
            tx.execute(
                "INSERT INTO schema_migrations (scope, version, applied_at) VALUES (?1, ?2, ?3)",
                params![CORE_SCOPE, version, now],
            )
            .map_err(AppDbError::from)?;
        }
    }

    let mut applied_core_version: Option<i64> = None;

    for set in migrations {
        let (min_ver, max_ver): (Option<i64>, Option<i64>) = tx
            .query_row(
                "SELECT MIN(version), MAX(version) FROM schema_migrations WHERE scope = ?1",
                [set.scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(AppDbError::from)?;

        if let Some(min_ver) = min_ver {
            if min_ver < 1 {
                return Err(AppDbError::InvalidSchemaVersion {
                    scope: set.scope.to_string(),
                    version: min_ver,
                });
            }
        }

        let current = max_ver.unwrap_or(0);
        let supported = set.migrations.len() as i64;
        if current > supported {
            return Err(AppDbError::NewerSchemaVersion {
                scope: set.scope.to_string(),
                found: current,
                supported,
            });
        }

        let mut highest = current;
        for migration in set.migrations.iter().filter(|m| m.version > current) {
            migration
                .apply(&tx)
                .map_err(|source| AppDbError::MigrationFailed {
                    scope: set.scope.to_string(),
                    version: migration.version,
                    source,
                })?;
            tx.execute(
                "INSERT INTO schema_migrations (scope, version, applied_at) VALUES (?1, ?2, ?3)",
                params![set.scope, migration.version, now],
            )
            .map_err(AppDbError::from)?;
            highest = migration.version;
        }

        if set.scope == CORE_SCOPE && highest > 0 {
            applied_core_version = Some(highest);
        }
    }

    if let Some(version) = applied_core_version {
        tx.pragma_update(None, "user_version", version)
            .map_err(|source| AppDbError::Pragma {
                pragma: "user_version",
                source,
            })?;
    }

    tx.commit().map_err(AppDbError::from)?;
    Ok(())
}

/// The shared app database.
#[derive(Debug)]
pub struct AppDb {
    connections: Connections,
}

impl AppDb {
    pub fn open(path: &Path, migrations: &[MigrationSet<'_>]) -> Result<Self, AppDbError> {
        validate_migrations(migrations)?;

        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|source| AppDbError::CreateDir {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
        }

        let mut writer = Connection::open(path).map_err(|source| AppDbError::Open {
            path: path.to_path_buf(),
            source,
        })?;
        writer
            .pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)
            .map_err(|source| AppDbError::Pragma {
                pragma: "busy_timeout",
                source,
            })?;
        let journal_mode: String = writer
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .map_err(|source| AppDbError::Pragma {
                pragma: "journal_mode",
                source,
            })?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            return Err(AppDbError::WalModeUnavailable {
                actual: journal_mode,
            });
        }
        writer
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(|source| AppDbError::Pragma {
                pragma: "foreign_keys",
                source,
            })?;

        run_migrations(&mut writer, migrations)?;

        let reader = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|source| AppDbError::OpenReader {
            path: path.to_path_buf(),
            source,
        })?;
        reader
            .pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)
            .map_err(|source| AppDbError::Pragma {
                pragma: "busy_timeout",
                source,
            })?;
        reader
            .pragma_update(None, "query_only", "ON")
            .map_err(|source| AppDbError::Pragma {
                pragma: "query_only",
                source,
            })?;

        Ok(Self {
            connections: Connections::File {
                reader: Mutex::new(Some(reader)),
                writer: Mutex::new(Some(writer)),
            },
        })
    }

    pub fn open_in_memory(migrations: &[MigrationSet<'_>]) -> Result<Self, AppDbError> {
        validate_migrations(migrations)?;

        let mut conn = Connection::open_in_memory().map_err(AppDbError::OpenInMemory)?;
        conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)
            .map_err(|source| AppDbError::Pragma {
                pragma: "busy_timeout",
                source,
            })?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(|source| AppDbError::Pragma {
                pragma: "foreign_keys",
                source,
            })?;

        run_migrations(&mut conn, migrations)?;

        Ok(Self {
            connections: Connections::InMemory(Mutex::new(Some(conn))),
        })
    }

    pub fn transaction<T, E>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<AppDbError>,
    {
        let mut guard = match &self.connections {
            Connections::File { writer, .. } | Connections::InMemory(writer) => writer
                .lock()
                .map_err(|_| AppDbError::LockPoisoned("writer"))?,
        };
        let conn = guard.as_mut().ok_or(AppDbError::Closed)?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(AppDbError::from)?;
        let value = f(&tx)?;
        tx.commit().map_err(AppDbError::from)?;
        Ok(value)
    }

    pub fn read<T, E>(&self, f: impl FnOnce(&Connection) -> Result<T, E>) -> Result<T, E>
    where
        E: From<AppDbError>,
    {
        match &self.connections {
            Connections::File { reader, .. } => {
                let guard = reader
                    .lock()
                    .map_err(|_| AppDbError::LockPoisoned("reader"))?;
                let conn = guard.as_ref().ok_or(AppDbError::Closed)?;
                f(conn)
            }
            Connections::InMemory(mutex) => {
                let guard = mutex
                    .lock()
                    .map_err(|_| AppDbError::LockPoisoned("reader"))?;
                let conn = guard.as_ref().ok_or(AppDbError::Closed)?;
                let query_only = QueryOnlyGuard::enter(conn)?;
                f(query_only.conn)
            }
        }
    }

    /// Close the database cleanly through a shared handle so SQLite checkpoints `library.db-wal`
    /// into `library.db` even while background tasks still hold `Arc<AppDb>`.
    ///
    /// For file-backed databases, closes the read-only connection first, runs
    /// `PRAGMA wal_checkpoint(TRUNCATE)` on the writer connection, and closes the writer
    /// connection. Safe to call repeatedly or concurrently; subsequent `read()` and
    /// `transaction()` calls return [`AppDbError::Closed`].
    pub fn close(&self) -> Result<(), AppDbError> {
        let mut first_err: Option<AppDbError> = None;

        match &self.connections {
            Connections::File { reader, writer } => {
                {
                    let (mut reader_guard, poisoned) = match reader.lock() {
                        Ok(guard) => (guard, false),
                        Err(poison) => (poison.into_inner(), true),
                    };
                    if let Some(reader_conn) = reader_guard.take() {
                        if poisoned && first_err.is_none() {
                            first_err = Some(AppDbError::LockPoisoned("reader"));
                        }
                        if let Err((_conn, source)) = reader_conn.close() {
                            if first_err.is_none() {
                                first_err = Some(AppDbError::Close {
                                    connection: "reader",
                                    source,
                                });
                            }
                        }
                    }
                }

                {
                    let (mut writer_guard, poisoned) = match writer.lock() {
                        Ok(guard) => (guard, false),
                        Err(poison) => (poison.into_inner(), true),
                    };
                    if let Some(writer_conn) = writer_guard.take() {
                        if poisoned && first_err.is_none() {
                            first_err = Some(AppDbError::LockPoisoned("writer"));
                        }
                        match writer_conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                            Ok((
                                row.get::<_, i64>(0)?,
                                row.get::<_, i64>(1)?,
                                row.get::<_, i64>(2)?,
                            ))
                        }) {
                            Ok((busy, log_frames, checkpointed_frames)) if busy != 0 => {
                                if first_err.is_none() {
                                    first_err = Some(AppDbError::CheckpointBusy {
                                        log_frames,
                                        checkpointed_frames,
                                    });
                                }
                            }
                            Ok(_) => {}
                            Err(source) => {
                                if first_err.is_none() {
                                    first_err = Some(AppDbError::Pragma {
                                        pragma: "wal_checkpoint(TRUNCATE)",
                                        source,
                                    });
                                }
                            }
                        }
                        if let Err((_conn, source)) = writer_conn.close() {
                            if first_err.is_none() {
                                first_err = Some(AppDbError::Close {
                                    connection: "writer",
                                    source,
                                });
                            }
                        }
                    }
                }
            }
            Connections::InMemory(mutex) => {
                let (mut guard, poisoned) = match mutex.lock() {
                    Ok(guard) => (guard, false),
                    Err(poison) => (poison.into_inner(), true),
                };
                if let Some(conn) = guard.take() {
                    if poisoned && first_err.is_none() {
                        first_err = Some(AppDbError::LockPoisoned("writer"));
                    }
                    if let Err((_conn, source)) = conn.close() {
                        if first_err.is_none() {
                            first_err = Some(AppDbError::Close {
                                connection: "writer",
                                source,
                            });
                        }
                    }
                }
            }
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_memory_db_runs_transactions_reads_committed_rows_rolls_back_errors_and_blocks_read_writes(
    ) {
        let db = AppDb::open_in_memory(&[]).expect("open in-memory app db");

        let (fk, busy): (i64, i64) = db
            .read(|conn| {
                let fk: i64 = conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
                let busy: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
                Ok::<_, AppDbError>((fk, busy))
            })
            .expect("read pragmas");
        assert_eq!(fk, 1);
        assert_eq!(busy, 5000);

        db.transaction(|tx| {
            tx.execute_batch(
                "CREATE TABLE parents (id INTEGER PRIMARY KEY);
                 CREATE TABLE children (
                     id INTEGER PRIMARY KEY,
                     parent_id INTEGER NOT NULL REFERENCES parents(id)
                 );
                 INSERT INTO parents (id) VALUES (1);",
            )?;
            Ok::<_, AppDbError>(())
        })
        .expect("create schema and seed row");

        // Returning a domain error from transaction() rolls back prior writes in the same transaction.
        #[derive(Debug, PartialEq, Eq)]
        enum TxAbort {
            Abort,
            Db,
        }
        impl From<AppDbError> for TxAbort {
            fn from(_: AppDbError) -> Self {
                Self::Db
            }
        }
        let rolled_back: Result<(), TxAbort> = db.transaction(|tx| {
            tx.execute("INSERT INTO parents (id) VALUES (2)", [])
                .map_err(|_| TxAbort::Db)?;
            Err(TxAbort::Abort)
        });
        assert_eq!(rolled_back, Err(TxAbort::Abort));

        // Foreign keys are enforced on writes.
        let fk_err = db
            .transaction(|tx| {
                tx.execute("INSERT INTO children (id, parent_id) VALUES (10, 999)", [])?;
                Ok::<_, AppDbError>(())
            })
            .unwrap_err();
        assert!(matches!(fk_err, AppDbError::Sql(_)), "got {fk_err:?}");

        // Reads observe committed rows and not rolled-back rows.
        let parent_ids: Vec<i64> = db
            .read(|conn| {
                let mut stmt = conn.prepare("SELECT id FROM parents ORDER BY id")?;
                let rows = stmt
                    .query_map([], |r| r.get(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .expect("read parent ids");
        assert_eq!(parent_ids, vec![1]);

        // Writes attempted through read() fail even on an in-memory database, and do not break
        // subsequent transactions.
        let read_write_err = db
            .read(|conn| {
                conn.execute("INSERT INTO parents (id) VALUES (3)", [])?;
                Ok::<_, AppDbError>(())
            })
            .unwrap_err();
        assert!(
            matches!(read_write_err, AppDbError::Sql(_)),
            "got {read_write_err:?}"
        );

        db.transaction(|tx| {
            tx.execute("INSERT INTO parents (id) VALUES (3)", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("transaction succeeds after rejected read write");
    }

    #[test]
    fn file_backed_db_opens_in_wal_mode_with_pragmas_and_rejects_writes_on_read() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("nested").join("library.db");
        let db = AppDb::open(&path, &[]).expect("open file-backed app db");

        let (writer_mode, writer_fk, writer_busy): (String, i64, i64) = db
            .transaction(|tx| {
                let mode: String = tx.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
                let fk: i64 = tx.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
                let busy: i64 = tx.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
                Ok::<_, AppDbError>((mode, fk, busy))
            })
            .expect("read writer pragmas");
        assert_eq!(writer_mode.to_ascii_lowercase(), "wal");
        assert_eq!(writer_fk, 1);
        assert_eq!(writer_busy, 5000);

        let (reader_mode, reader_busy): (String, i64) = db
            .read(|conn| {
                let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
                let busy: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
                Ok::<_, AppDbError>((mode, busy))
            })
            .expect("read reader pragmas");
        assert_eq!(reader_mode.to_ascii_lowercase(), "wal");
        assert_eq!(reader_busy, 5000);

        db.transaction(|tx| {
            tx.execute(
                "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
                [],
            )?;
            tx.execute("INSERT INTO notes (id, body) VALUES (1, 'hello')", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed notes table");

        let err = db
            .read(|conn| {
                conn.execute("INSERT INTO notes (id, body) VALUES (2, 'blocked')", [])?;
                Ok::<_, AppDbError>(())
            })
            .unwrap_err();
        assert!(
            matches!(
                err,
                AppDbError::Sql(rusqlite::Error::SqliteFailure(e, _))
                    if e.code == rusqlite::ErrorCode::ReadOnly
            ),
            "expected SQLITE_READONLY error, got {err:?}"
        );
    }

    #[test]
    fn file_backed_reader_succeeds_while_writer_transaction_is_open_and_sees_commit_afterward() {
        use std::sync::{mpsc, Arc};
        use std::thread;
        use std::time::Duration;

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        let db = Arc::new(AppDb::open(&path, &[]).expect("open file-backed app db"));

        db.transaction(|tx| {
            tx.execute(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
                [],
            )?;
            tx.execute("INSERT INTO items (id, label) VALUES (1, 'before')", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed items");

        let (tx_open_send, tx_open_recv) = mpsc::channel();
        let (allow_commit_send, allow_commit_recv) = mpsc::channel();

        let writer_db = Arc::clone(&db);
        let writer = thread::spawn(move || {
            writer_db
                .transaction(|tx| {
                    tx.execute("INSERT INTO items (id, label) VALUES (2, 'during')", [])?;
                    tx_open_send.send(()).expect("signal open transaction");
                    allow_commit_recv
                        .recv_timeout(Duration::from_secs(5))
                        .expect("wait for concurrent read");
                    Ok::<_, AppDbError>(())
                })
                .expect("commit writer transaction");
        });

        tx_open_recv
            .recv_timeout(Duration::from_secs(5))
            .expect("writer entered transaction");

        // While the writer holds an open transaction with an uncommitted insert, read() succeeds
        // immediately on its separate read-only connection and sees the pre-commit snapshot.
        let (read_done_send, read_done_recv) = mpsc::channel();
        let reader_db = Arc::clone(&db);
        let reader = thread::spawn(move || {
            let labels: Vec<String> = reader_db
                .read(|conn| {
                    let mut stmt = conn.prepare("SELECT label FROM items ORDER BY id")?;
                    let rows = stmt
                        .query_map([], |r| r.get(0))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok::<_, AppDbError>(rows)
                })
                .expect("concurrent read during open write tx");
            read_done_send.send(labels).expect("send read result");
        });

        let during_labels = read_done_recv
            .recv_timeout(Duration::from_secs(5))
            .expect("read must not block behind open writer transaction");
        assert_eq!(during_labels, vec!["before".to_string()]);

        allow_commit_send.send(()).expect("allow writer commit");
        writer.join().expect("join writer");
        reader.join().expect("join reader");

        // A read started after the commit observes the committed row.
        let after_labels: Vec<String> = db
            .read(|conn| {
                let mut stmt = conn.prepare("SELECT label FROM items ORDER BY id")?;
                let rows = stmt
                    .query_map([], |r| r.get(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .expect("read after commit");
        assert_eq!(
            after_labels,
            vec!["before".to_string(), "during".to_string()]
        );
    }

    #[test]
    fn multi_scope_migrations_run_in_order_and_reopen_idempotently() {
        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE entities (id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
            )],
        );
        const EXTRA_V1: MigrationSet<'static> = MigrationSet::new(
            "test_scope",
            &[Migration::sql(
                1,
                "CREATE TABLE extra_records (
                    id INTEGER PRIMARY KEY,
                    entity_id INTEGER NOT NULL REFERENCES entities(id)
                );",
            )],
        );
        fn migrate_extra_v2(tx: &Transaction<'_>) -> rusqlite::Result<()> {
            tx.execute_batch(
                "ALTER TABLE extra_records ADD COLUMN label TEXT NOT NULL DEFAULT '';",
            )?;
            tx.execute(
                "UPDATE extra_records SET label = 'migrated' WHERE label = ''",
                [],
            )?;
            Ok(())
        }
        const EXTRA_V2: MigrationSet<'static> = MigrationSet::new(
            "test_scope",
            &[
                Migration::sql(
                    1,
                    "CREATE TABLE extra_records (
                        id INTEGER PRIMARY KEY,
                        entity_id INTEGER NOT NULL REFERENCES entities(id)
                    );",
                ),
                Migration::with_fn(2, migrate_extra_v2),
            ],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");

        {
            let db = AppDb::open(&path, &[CORE_V1, EXTRA_V1]).expect("open with two scopes");
            db.transaction(|tx| {
                tx.execute("INSERT INTO entities (id, name) VALUES (1, 'first')", [])?;
                tx.execute(
                    "INSERT INTO extra_records (id, entity_id) VALUES (10, 1)",
                    [],
                )?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed rows across both scopes");

            let recorded: Vec<(String, i64, String)> = db
                .read(|conn| {
                    let mut stmt = conn.prepare(
                        "SELECT scope, version, applied_at FROM schema_migrations
                         ORDER BY scope, version",
                    )?;
                    let rows = stmt
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok::<_, AppDbError>(rows)
                })
                .expect("read schema_migrations");
            assert_eq!(recorded.len(), 2);
            assert_eq!(recorded[0].0, "core");
            assert_eq!(recorded[0].1, 1);
            assert!(!recorded[0].2.is_empty());
            assert_eq!(recorded[1].0, "test_scope");
            assert_eq!(recorded[1].1, 1);
            assert!(!recorded[1].2.is_empty());
        }

        // Idempotent reopen with the same migrations keeps data and migration rows untouched.
        {
            let db = AppDb::open(&path, &[CORE_V1, EXTRA_V1]).expect("idempotent reopen");
            let count: i64 = db
                .read(|conn| {
                    let n =
                        conn.query_row("SELECT COUNT(*) FROM extra_records", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(n)
                })
                .expect("read count after reopen");
            assert_eq!(count, 1);
        }

        // Reopen with version 2 added to test_scope applies only version 2.
        {
            let db = AppDb::open(&path, &[CORE_V1, EXTRA_V2]).expect("upgrade second scope");
            let label: String = db
                .read(|conn| {
                    let label =
                        conn.query_row("SELECT label FROM extra_records WHERE id = 10", [], |r| {
                            r.get(0)
                        })?;
                    Ok::<_, AppDbError>(label)
                })
                .expect("read upgraded column");
            assert_eq!(label, "migrated");

            let versions: Vec<(String, i64)> = db
                .read(|conn| {
                    let mut stmt = conn.prepare(
                        "SELECT scope, version FROM schema_migrations ORDER BY scope, version",
                    )?;
                    let rows = stmt
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok::<_, AppDbError>(rows)
                })
                .expect("read schema_migrations after upgrade");
            assert_eq!(
                versions,
                vec![
                    ("core".to_string(), 1),
                    ("test_scope".to_string(), 1),
                    ("test_scope".to_string(), 2),
                ]
            );
        }

        // In-memory databases run the same multi-scope migration registration.
        let mem = AppDb::open_in_memory(&[CORE_V1, EXTRA_V2]).expect("in-memory multi-scope");
        let mem_versions: Vec<(String, i64)> = mem
            .read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT scope, version FROM schema_migrations ORDER BY scope, version",
                )?;
                let rows = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .expect("read in-memory schema_migrations");
        assert_eq!(
            mem_versions,
            vec![
                ("core".to_string(), 1),
                ("test_scope".to_string(), 1),
                ("test_scope".to_string(), 2),
            ]
        );
    }

    #[test]
    fn invalid_migration_sets_are_rejected_and_failed_migration_rolls_back() {
        let tmp = tempfile::tempdir().expect("tempdir");

        // Empty scope name
        let path = tmp.path().join("empty_scope.db");
        let err = AppDb::open(&path, &[MigrationSet::new("", &[])]).unwrap_err();
        assert!(
            matches!(err, AppDbError::InvalidMigrations { .. }),
            "got {err:?}"
        );
        assert!(
            !path.exists(),
            "invalid registration must not create DB file"
        );

        // Duplicate scope name
        let dup = [MigrationSet::new("dup", &[]), MigrationSet::new("dup", &[])];
        let err = AppDb::open_in_memory(&dup).unwrap_err();
        assert!(
            matches!(err, AppDbError::InvalidMigrations { .. }),
            "got {err:?}"
        );

        // Non-sequential version
        let err = AppDb::open_in_memory(&[MigrationSet::new(
            "bad",
            &[Migration::sql(
                2,
                "CREATE TABLE x (id INTEGER PRIMARY KEY);",
            )],
        )])
        .unwrap_err();
        assert!(
            matches!(err, AppDbError::InvalidMigrations { .. }),
            "got {err:?}"
        );

        // Failing migration rolls back earlier steps in the same open.
        let fail_path = tmp.path().join("rollback.db");
        let err = AppDb::open(
            &fail_path,
            &[MigrationSet::new(
                "broken",
                &[
                    Migration::sql(1, "CREATE TABLE kept_or_not (id INTEGER PRIMARY KEY);"),
                    Migration::sql(2, "THIS IS NOT VALID SQL;"),
                ],
            )],
        )
        .unwrap_err();
        assert!(
            matches!(
                err,
                AppDbError::MigrationFailed { ref scope, version: 2, .. } if scope == "broken"
            ),
            "got {err:?}"
        );

        // Neither version 1's table nor schema_migrations rows persisted.
        let db = AppDb::open(&fail_path, &[]).expect("reopen after failed migration");
        let exists: bool = db
            .read(|conn| {
                let found: bool = conn.query_row(
                    "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type='table' AND name='kept_or_not')",
                    [],
                    |r| r.get(0),
                )?;
                Ok::<_, AppDbError>(found)
            })
            .expect("check table existence");
        assert!(
            !exists,
            "failed migration must roll back earlier migration in batch"
        );
    }

    #[test]
    fn bootstraps_core_scope_from_user_version_on_first_open_and_stops_reading_user_version_afterward(
    ) {
        const CORE_1_TO_3: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[
                Migration::sql(1, "CREATE TABLE t1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE t2 (id INTEGER PRIMARY KEY);"),
                Migration::sql(
                    3,
                    "ALTER TABLE t2 ADD COLUMN note TEXT NOT NULL DEFAULT 'v3';",
                ),
            ],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("legacy.db");
        {
            let conn = Connection::open(&path).expect("seed legacy db");
            conn.execute_batch(
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY);
                 CREATE TABLE t2 (id INTEGER PRIMARY KEY);
                 INSERT INTO t2 (id) VALUES (42);
                 PRAGMA user_version = 2;",
            )
            .expect("seed v2 schema");
        }

        {
            let db = AppDb::open(&path, &[CORE_1_TO_3]).expect("bootstrap from user_version = 2");
            let note: String = db
                .read(|conn| {
                    let note =
                        conn.query_row("SELECT note FROM t2 WHERE id = 42", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(note)
                })
                .expect("read v3 column");
            assert_eq!(note, "v3");

            let versions: Vec<(String, i64)> = db
                .read(|conn| {
                    let mut stmt = conn.prepare(
                        "SELECT scope, version FROM schema_migrations ORDER BY scope, version",
                    )?;
                    let rows = stmt
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok::<_, AppDbError>(rows)
                })
                .expect("read schema_migrations");
            assert_eq!(
                versions,
                vec![
                    ("core".to_string(), 1),
                    ("core".to_string(), 2),
                    ("core".to_string(), 3),
                ]
            );
        }

        // Changing PRAGMA user_version after schema_migrations exists must have no effect.
        {
            let conn = Connection::open(&path).expect("open raw connection");
            conn.pragma_update(None, "user_version", 99)
                .expect("bump user_version");
        }
        {
            let db = AppDb::open(&path, &[CORE_1_TO_3])
                .expect("reopen ignores user_version once schema_migrations exists");
            let max_ver: i64 = db
                .read(|conn| {
                    let v = conn.query_row(
                        "SELECT MAX(version) FROM schema_migrations WHERE scope = 'core'",
                        [],
                        |r| r.get(0),
                    )?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read max version");
            assert_eq!(max_ver, 3);
        }
    }

    #[test]
    fn rejects_database_whose_recorded_version_exceeds_registered_migrations() {
        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE c1 (id INTEGER PRIMARY KEY);",
            )],
        );
        const CORE_V2: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[
                Migration::sql(1, "CREATE TABLE c1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE c2 (id INTEGER PRIMARY KEY);"),
            ],
        );
        const SYNC_V1: MigrationSet<'static> = MigrationSet::new(
            "sync",
            &[Migration::sql(
                1,
                "CREATE TABLE s1 (id INTEGER PRIMARY KEY);",
            )],
        );
        const SYNC_V2: MigrationSet<'static> = MigrationSet::new(
            "sync",
            &[
                Migration::sql(1, "CREATE TABLE s1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE s2 (id INTEGER PRIMARY KEY);"),
            ],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("upgraded.db");
        {
            let _db = AppDb::open(&path, &[CORE_V2, SYNC_V2]).expect("open at v2/v2");
        }

        let err = AppDb::open(&path, &[CORE_V1, SYNC_V2]).unwrap_err();
        assert!(
            matches!(
                err,
                AppDbError::NewerSchemaVersion {
                    ref scope,
                    found: 2,
                    supported: 1
                } if scope == CORE_SCOPE
            ),
            "expected NewerSchemaVersion for core, got {err:?}"
        );

        let err = AppDb::open(&path, &[CORE_V2, SYNC_V1]).unwrap_err();
        assert!(
            matches!(
                err,
                AppDbError::NewerSchemaVersion {
                    ref scope,
                    found: 2,
                    supported: 1
                } if scope == "sync"
            ),
            "expected NewerSchemaVersion for sync, got {err:?}"
        );

        // An unbootstrapped database whose user_version exceeds registered core migrations is
        // rejected without creating schema_migrations.
        let future_path = tmp.path().join("future_user_version.db");
        {
            let conn = Connection::open(&future_path).expect("create future db");
            conn.pragma_update(None, "user_version", 4)
                .expect("set user_version = 4");
        }
        let err = AppDb::open(&future_path, &[CORE_V2]).unwrap_err();
        assert!(
            matches!(
                err,
                AppDbError::NewerSchemaVersion {
                    ref scope,
                    found: 4,
                    supported: 2
                } if scope == CORE_SCOPE
            ),
            "expected NewerSchemaVersion for future user_version, got {err:?}"
        );

        let conn = Connection::open(&future_path).expect("inspect untouched db");
        let has_table: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations')",
                [],
                |r| r.get(0),
            )
            .expect("query sqlite_master");
        assert!(
            !has_table,
            "rejected unbootstrapped db must not be modified"
        );
    }

    #[test]
    fn writes_highest_core_version_to_user_version_for_fresh_and_bootstrapped_databases() {
        const CORE_1_TO_3: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[
                Migration::sql(1, "CREATE TABLE t1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE t2 (id INTEGER PRIMARY KEY);"),
                Migration::sql(
                    3,
                    "ALTER TABLE t2 ADD COLUMN colour TEXT NOT NULL DEFAULT '';",
                ),
            ],
        );
        const CORE_FAIL_V2: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[
                Migration::sql(1, "CREATE TABLE t1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "NOT VALID SQL;"),
            ],
        );

        let tmp = tempfile::tempdir().expect("tempdir");

        // Fresh file-backed database ends with user_version equal to the highest core version.
        let fresh_path = tmp.path().join("fresh.db");
        {
            let db = AppDb::open(&fresh_path, &[CORE_1_TO_3]).expect("open fresh db");
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read user_version from fresh db");
            assert_eq!(uv, 3);
        }
        {
            let conn = Connection::open(&fresh_path).expect("reopen fresh db with plain conn");
            let uv: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("read persisted user_version");
            assert_eq!(uv, 3);
        }

        // Fresh in-memory database also sets user_version to the highest core version.
        let mem = AppDb::open_in_memory(&[CORE_1_TO_3]).expect("open in-memory db");
        let mem_uv: i64 = mem
            .read(|conn| {
                let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                Ok::<_, AppDbError>(v)
            })
            .expect("read in-memory user_version");
        assert_eq!(mem_uv, 3);

        // Database bootstrapped at user_version 1 runs migrations 2 and 3 and updates user_version.
        let v1_path = tmp.path().join("legacy_v1.db");
        {
            let conn = Connection::open(&v1_path).expect("seed v1 db");
            conn.execute_batch(
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY);
                 PRAGMA user_version = 1;",
            )
            .expect("seed v1 schema");
        }
        {
            let _db = AppDb::open(&v1_path, &[CORE_1_TO_3]).expect("migrate v1 to v3");
        }
        {
            let conn = Connection::open(&v1_path).expect("inspect migrated v1 db");
            let uv: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("read user_version after v1 bootstrap");
            assert_eq!(uv, 3);
        }

        // Database bootstrapped at user_version 2 runs migration 3 and updates user_version.
        let v2_path = tmp.path().join("legacy_v2.db");
        {
            let conn = Connection::open(&v2_path).expect("seed v2 db");
            conn.execute_batch(
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY);
                 CREATE TABLE t2 (id INTEGER PRIMARY KEY);
                 INSERT INTO t2 (id) VALUES (7);
                 PRAGMA user_version = 2;",
            )
            .expect("seed v2 schema");
        }
        {
            let _db = AppDb::open(&v2_path, &[CORE_1_TO_3]).expect("migrate v2 to v3");
        }
        {
            let conn = Connection::open(&v2_path).expect("inspect migrated v2 db");
            let uv: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("read user_version after v2 bootstrap");
            assert_eq!(uv, 3);
        }

        // A failing core migration rolls back without advancing user_version.
        let fail_path = tmp.path().join("legacy_v1_fail.db");
        {
            let conn = Connection::open(&fail_path).expect("seed fail db");
            conn.execute_batch(
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY);
                 PRAGMA user_version = 1;",
            )
            .expect("seed fail schema");
        }
        let err = AppDb::open(&fail_path, &[CORE_FAIL_V2]).unwrap_err();
        assert!(matches!(
            err,
            AppDbError::MigrationFailed { version: 2, .. }
        ));
        {
            let conn = Connection::open(&fail_path).expect("inspect failed db");
            let uv: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("read user_version after failed migration");
            assert_eq!(uv, 1);
        }
    }

    #[test]
    fn second_scope_migrations_never_change_user_version() {
        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE c1 (id INTEGER PRIMARY KEY);",
            )],
        );
        const CORE_V2: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[
                Migration::sql(1, "CREATE TABLE c1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE c2 (id INTEGER PRIMARY KEY);"),
            ],
        );
        const SYNC_V1: MigrationSet<'static> = MigrationSet::new(
            "sync",
            &[Migration::sql(
                1,
                "CREATE TABLE s1 (id INTEGER PRIMARY KEY);",
            )],
        );
        const SYNC_V2: MigrationSet<'static> = MigrationSet::new(
            "sync",
            &[
                Migration::sql(1, "CREATE TABLE s1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE s2 (id INTEGER PRIMARY KEY);"),
            ],
        );

        let tmp = tempfile::tempdir().expect("tempdir");

        // Running only a non-core scope on a fresh database leaves user_version at 0.
        let sync_only_path = tmp.path().join("sync_only.db");
        {
            let db = AppDb::open(&sync_only_path, &[SYNC_V2]).expect("open sync-only db");
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read user_version");
            assert_eq!(uv, 0);
        }

        // Running a second scope alongside core, and later upgrading it past core's version,
        // keeps user_version at core's version.
        let shared_path = tmp.path().join("shared.db");
        {
            let db =
                AppDb::open(&shared_path, &[CORE_V1, SYNC_V1]).expect("open core v1 + sync v1");
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read user_version after initial open");
            assert_eq!(uv, 1);
        }
        {
            let db = AppDb::open(&shared_path, &[CORE_V1, SYNC_V2]).expect("upgrade sync to v2");
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read user_version after sync upgrade");
            assert_eq!(uv, 1);
        }

        // Opening an already-migrated core v2 database with only a second scope keeps user_version at 2.
        let core_then_sync_path = tmp.path().join("core_then_sync.db");
        {
            let _db = AppDb::open(&core_then_sync_path, &[CORE_V2]).expect("open core v2");
        }
        {
            let db = AppDb::open(&core_then_sync_path, &[SYNC_V1]).expect("add sync scope only");
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read user_version after sync-only open");
            assert_eq!(uv, 2);
        }
    }

    #[test]
    fn dropping_file_backed_db_checkpoints_wal_into_main_database_file() {
        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        {
            let db = AppDb::open(&path, &[CORE_V1]).expect("open file-backed db");
            db.transaction(|tx| {
                tx.execute("INSERT INTO notes (id, body) VALUES (1, 'saved')", [])?;
                Ok::<_, AppDbError>(())
            })
            .expect("commit note row");

            let body: String = db
                .read(|conn| {
                    let text =
                        conn.query_row("SELECT body FROM notes WHERE id = 1", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(text)
                })
                .expect("read committed note before drop");
            assert_eq!(body, "saved");
        }

        let wal_path = PathBuf::from(format!("{}-wal", path.display()));
        let shm_path = PathBuf::from(format!("{}-shm", path.display()));
        let wal_left_behind = wal_path.exists();
        let shm_left_behind = shm_path.exists();
        for sidecar in [&wal_path, &shm_path] {
            match fs::remove_file(sidecar) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => panic!("failed to remove {}: {err}", sidecar.display()),
            }
        }

        let conn = Connection::open(&path).expect("open main database file alone");
        let migrated_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM schema_migrations WHERE scope = 'core' AND version = 1",
                [],
                |r| r.get(0),
            )
            .expect("schema_migrations table must be checkpointed into main db file");
        assert_eq!(migrated_count, 1);

        let body: String = conn
            .query_row("SELECT body FROM notes WHERE id = 1", [], |r| r.get(0))
            .expect("committed row must be checkpointed into main db file");
        assert_eq!(body, "saved");

        assert!(
            !wal_left_behind && !shm_left_behind,
            "clean drop should checkpoint WAL and remove sidecar files (wal={wal_left_behind}, shm={shm_left_behind})"
        );
    }

    #[test]
    fn reopening_heals_stale_user_version_to_highest_recorded_core_version() {
        const CORE_1_TO_3: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[
                Migration::sql(1, "CREATE TABLE t1 (id INTEGER PRIMARY KEY);"),
                Migration::sql(2, "CREATE TABLE t2 (id INTEGER PRIMARY KEY);"),
                Migration::sql(
                    3,
                    "ALTER TABLE t2 ADD COLUMN colour TEXT NOT NULL DEFAULT '';",
                ),
            ],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("heal_user_version.db");
        {
            let db = AppDb::open(&path, &[CORE_1_TO_3]).expect("open initial core v3 db");
            db.transaction(|tx| {
                tx.execute("INSERT INTO t2 (id, colour) VALUES (1, '#60A5FA')", [])?;
                Ok::<_, AppDbError>(())
            })
            .expect("seed t2 row");
        }

        // Simulate a database whose schema_migrations holds every core version (1..=3)
        // while PRAGMA user_version was left one lower (2).
        {
            let conn = Connection::open(&path).expect("open raw connection");
            conn.pragma_update(None, "user_version", 2)
                .expect("set stale user_version = 2");
            let stale: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("confirm stale user_version");
            assert_eq!(stale, 2);
        }

        // Reopening heals PRAGMA user_version to 3 without re-running migration 3.
        {
            let db = AppDb::open(&path, &[CORE_1_TO_3]).expect("reopen should heal user_version");
            let uv: i64 = db
                .read(|conn| {
                    let v = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(v)
                })
                .expect("read healed user_version");
            assert_eq!(uv, 3);

            let colour: String = db
                .read(|conn| {
                    let c =
                        conn.query_row("SELECT colour FROM t2 WHERE id = 1", [], |r| r.get(0))?;
                    Ok::<_, AppDbError>(c)
                })
                .expect("read preserved row");
            assert_eq!(colour, "#60A5FA");
        }

        // Verify the healed user_version persisted cleanly to disk.
        let conn = Connection::open(&path).expect("reopen raw connection after heal");
        let persisted_uv: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .expect("read persisted user_version");
        assert_eq!(persisted_uv, 3);
    }

    #[test]
    fn close_checkpoints_wal_into_main_file_while_other_arc_clones_stay_alive_and_is_idempotent() {
        use std::sync::Arc;

        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        let db = Arc::new(AppDb::open(&path, &[CORE_V1]).expect("open file-backed db"));
        // Keep another Arc clone alive across close() to simulate background services holding AppDb.
        let background_clone = Arc::clone(&db);

        db.transaction(|tx| {
            tx.execute("INSERT INTO notes (id, body) VALUES (1, 'first')", [])?;
            tx.execute("INSERT INTO notes (id, body) VALUES (2, 'second')", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("commit note rows");

        // Exercise the read-only connection before close so it definitely holds a WAL read mark.
        let count_before: i64 = background_clone
            .read(|conn| {
                let n = conn.query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0))?;
                Ok::<_, AppDbError>(n)
            })
            .expect("read count before close");
        assert_eq!(count_before, 2);

        let wal_path = PathBuf::from(format!("{}-wal", path.display()));
        let shm_path = PathBuf::from(format!("{}-shm", path.display()));
        assert!(
            wal_path.exists() && fs::metadata(&wal_path).expect("wal meta").len() > 0,
            "expected non-empty WAL before close"
        );

        // Close through shared &AppDb even though background_clone is still alive.
        db.close().expect("first close succeeds");
        // Repeated close calls are idempotent.
        db.close().expect("second close succeeds idempotently");
        background_clone
            .close()
            .expect("close on another Arc clone is idempotent");

        // Subsequent reads and transactions return typed AppDbError::Closed without panicking.
        let read_err = background_clone
            .read(|conn| {
                let n: i64 = conn.query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0))?;
                Ok::<_, AppDbError>(n)
            })
            .expect_err("read after close must fail");
        assert!(matches!(read_err, AppDbError::Closed), "got {read_err:?}");

        let write_err = db
            .transaction(|tx| {
                tx.execute("INSERT INTO notes (id, body) VALUES (3, 'after')", [])?;
                Ok::<_, AppDbError>(())
            })
            .expect_err("transaction after close must fail");
        assert!(matches!(write_err, AppDbError::Closed), "got {write_err:?}");

        // Because reader closes before writer and writer checkpoints and closes, SQLite removes
        // both sidecar files even while db and background_clone are STILL alive.
        assert!(
            !wal_path.exists() && !shm_path.exists(),
            "close() must close reader before writer and remove WAL/SHM sidecars (wal={}, shm={})",
            wal_path.exists(),
            shm_path.exists()
        );

        // Remove any sidecar files defensively and verify a plain read-only connection to
        // library.db alone sees every committed row.
        for sidecar in [&wal_path, &shm_path] {
            match fs::remove_file(sidecar) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => panic!("failed to remove {}: {err}", sidecar.display()),
            }
        }

        let plain = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open main database file alone read-only");
        let rows: Vec<(i64, String)> = {
            let mut stmt = plain
                .prepare("SELECT id, body FROM notes ORDER BY id")
                .expect("prepare select");
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .expect("query notes")
                .collect::<Result<Vec<_>, _>>()
                .expect("collect notes")
        };
        assert_eq!(
            rows,
            vec![(1, "first".to_string()), (2, "second".to_string())]
        );

        // Keep both Arc handles alive until after verification.
        drop(background_clone);
        drop(db);
    }

    #[test]
    fn close_on_in_memory_db_is_idempotent_and_returns_closed_to_subsequent_calls() {
        let db = AppDb::open_in_memory(&[]).expect("open in-memory app db");
        db.transaction(|tx| {
            tx.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)", [])?;
            tx.execute("INSERT INTO items (id) VALUES (1)", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed in-memory row");

        db.close().expect("first close succeeds");
        db.close().expect("second close succeeds idempotently");

        let read_err = db
            .read(|conn| {
                let n: i64 = conn.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))?;
                Ok::<_, AppDbError>(n)
            })
            .expect_err("read after in-memory close must fail");
        assert!(matches!(read_err, AppDbError::Closed), "got {read_err:?}");

        let tx_err = db
            .transaction(|tx| {
                tx.execute("INSERT INTO items (id) VALUES (2)", [])?;
                Ok::<_, AppDbError>(())
            })
            .expect_err("transaction after in-memory close must fail");
        assert!(matches!(tx_err, AppDbError::Closed), "got {tx_err:?}");
    }

    #[test]
    fn close_waits_for_in_flight_transaction_and_checkpoints_its_commit() {
        use std::sync::{mpsc, Arc};
        use std::thread;
        use std::time::Duration;

        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE entries (id INTEGER PRIMARY KEY, label TEXT NOT NULL);",
            )],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        let db = Arc::new(AppDb::open(&path, &[CORE_V1]).expect("open file-backed db"));

        let (entered_tx, entered_rx) = mpsc::channel();
        let (allow_commit_tx, allow_commit_rx) = mpsc::channel();

        let writer_db = Arc::clone(&db);
        let writer = thread::spawn(move || {
            writer_db
                .transaction(|tx| {
                    tx.execute(
                        "INSERT INTO entries (id, label) VALUES (1, 'in-flight-before-close')",
                        [],
                    )?;
                    entered_tx.send(()).expect("signal transaction started");
                    allow_commit_rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("wait for close callers");
                    Ok::<_, AppDbError>(())
                })
                .expect("in-flight transaction commits before close");
        });

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("writer entered transaction");

        // Two concurrent callers invoke close() while the writer transaction is open.
        // Neither may return until the transaction commits and WAL checkpoint completes.
        let (close1_done_tx, close1_done_rx) = mpsc::channel();
        let close1_db = Arc::clone(&db);
        let closer1 = thread::spawn(move || {
            let res = close1_db.close();
            close1_done_tx.send(res).expect("send close1 result");
        });

        let (close2_done_tx, close2_done_rx) = mpsc::channel();
        let close2_db = Arc::clone(&db);
        let closer2 = thread::spawn(move || {
            let res = close2_db.close();
            close2_done_tx.send(res).expect("send close2 result");
        });

        // Give both closers a brief moment to block on the writer lock, then let commit proceed.
        thread::sleep(Duration::from_millis(30));
        assert!(
            close1_done_rx.try_recv().is_err() && close2_done_rx.try_recv().is_err(),
            "close() must wait for the in-flight writer transaction before returning"
        );

        allow_commit_tx.send(()).expect("release writer commit");
        writer.join().expect("join writer");
        close1_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("close1 finished")
            .expect("close1 ok");
        close2_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("close2 finished")
            .expect("close2 ok");
        closer1.join().expect("join closer1");
        closer2.join().expect("join closer2");

        // Verify the in-flight commit was checkpointed into library.db alone.
        let wal_path = PathBuf::from(format!("{}-wal", path.display()));
        let shm_path = PathBuf::from(format!("{}-shm", path.display()));
        assert!(!wal_path.exists() && !shm_path.exists());

        let plain = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open library.db alone");
        let label: String = plain
            .query_row("SELECT label FROM entries WHERE id = 1", [], |r| r.get(0))
            .expect("in-flight committed row must be checkpointed into library.db");
        assert_eq!(label, "in-flight-before-close");
    }

    #[test]
    fn close_reports_checkpoint_busy_when_external_reader_pins_wal_and_still_closes_handles() {
        const CORE_V1: MigrationSet<'static> = MigrationSet::new(
            CORE_SCOPE,
            &[Migration::sql(
                1,
                "CREATE TABLE pinned (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )],
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        let db = AppDb::open(&path, &[CORE_V1]).expect("open file-backed db");

        // Keep busy_timeout short for this test so a blocked checkpoint fails promptly.
        db.transaction(|tx| {
            tx.pragma_update(None, "busy_timeout", 50)?;
            tx.execute("INSERT INTO pinned (id, body) VALUES (1, 'v1')", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("seed v1 and configure short busy_timeout");

        // Open an external read-only connection and pin an active read snapshot on the WAL.
        let external = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open external reader");
        external
            .execute_batch("BEGIN; SELECT COUNT(*) FROM pinned;")
            .expect("pin external read transaction");

        // Write a second row after the external snapshot started so TRUNCATE checkpoint is blocked.
        db.transaction(|tx| {
            tx.execute("INSERT INTO pinned (id, body) VALUES (2, 'v2')", [])?;
            Ok::<_, AppDbError>(())
        })
        .expect("commit v2");

        let err = db
            .close()
            .expect_err("external pinned reader must block TRUNCATE checkpoint");
        assert!(
            matches!(err, AppDbError::CheckpointBusy { .. }),
            "expected CheckpointBusy, got {err:?}"
        );

        // Even after CheckpointBusy, both connections are closed and repeated close is idempotent.
        db.close().expect("second close succeeds idempotently");
        let read_err = db
            .read(|conn| {
                let n: i64 = conn.query_row("SELECT COUNT(*) FROM pinned", [], |r| r.get(0))?;
                Ok::<_, AppDbError>(n)
            })
            .expect_err("read after failed checkpoint close must return Closed");
        assert!(matches!(read_err, AppDbError::Closed), "got {read_err:?}");

        let tx_err = db
            .transaction(|tx| {
                tx.execute("INSERT INTO pinned (id, body) VALUES (3, 'v3')", [])?;
                Ok::<_, AppDbError>(())
            })
            .expect_err("transaction after failed checkpoint close must return Closed");
        assert!(matches!(tx_err, AppDbError::Closed), "got {tx_err:?}");

        drop(external);
    }
}
