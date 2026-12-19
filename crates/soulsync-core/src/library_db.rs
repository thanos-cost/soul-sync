//! Library repository on top of [`crate::app_db::AppDb`]. It owns file identity, the tag
//! catalog, and analysis results so custom tags and detected values follow a file through moves
//! and folder renames.
//! The cache database in Caches keeps only rebuildable rows, and the app never opens the legacy
//! setup's `songs.db`.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use chrono::{SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;
use unicase::UniCase;
use unicode_normalization::UnicodeNormalization;

use crate::app_db::{AppDb, AppDbError, Migration};

/// The fixed palette of custom tag colours, in the order new tags take them. Each reads on the
/// app's dark background. The frontend keeps the same list in `TAG_PALETTE`.
pub const TAG_PALETTE: [&str; 8] = [
    "#F87171", "#FB923C", "#FACC15", "#4ADE80", "#2DD4BF", "#60A5FA", "#A78BFA", "#F472B6",
];

/// One audio file a library walk saw.
#[derive(Debug, Clone)]
pub struct SeenFile {
    /// NFC absolute POSIX path.
    pub abs_path: String,
    pub inode: u64,
    pub size_bytes: u64,
    pub mtime_ns: i64,
}

/// A library root that was available and walked, with every audio file the walk saw.
#[derive(Debug, Clone)]
pub struct WalkedRoot {
    /// NFC absolute POSIX path of the library root.
    pub path: String,
    /// NFC absolute paths of folders inside the root that the walk skipped, such as the dest
    /// root inside the share root.
    pub excluded_dirs: Vec<String>,
    pub files: Vec<SeenFile>,
}

/// A custom tag with the number of tracks that have it. Vanished files do not count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CustomTag {
    pub id: i64,
    pub name: String,
    /// One of `TAG_PALETTE`.
    pub colour: String,
    pub track_count: usize,
}

/// How the last analysis of a file ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalysisStatus {
    Done,
    Failed,
    Unsupported,
}

impl AnalysisStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Unsupported => "unsupported",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "done" => Some(Self::Done),
            "failed" => Some(Self::Failed),
            "unsupported" => Some(Self::Unsupported),
            _ => None,
        }
    }
}

/// The stored result of a file's last analysis.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalysisRecord {
    pub status: AnalysisStatus,
    /// Detected Camelot key such as "8A".
    pub key_camelot: Option<String>,
    /// Detected BPM, unrounded.
    pub bpm: Option<f32>,
    /// The key analyzer ID, or "" when the analysis did not look for a key.
    pub key_analyzer: String,
    /// The BPM analyzer ID, or "" when the analysis did not look for a BPM.
    pub bpm_analyzer: String,
    /// The BPM the app wrote into the file, rounded. `store_analysis` keeps the stored value.
    pub written_bpm: Option<u16>,
}

/// Whether a detected value still has to be written into the file's empty tag field, and how
/// the fill-empty write ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillEmptyWrite {
    Pending,
    NotNeeded,
    Done,
    /// The app cannot write this file. The detected values stay in the app database.
    Unsupported,
    Failed,
}

impl FillEmptyWrite {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::NotNeeded => "not_needed",
            Self::Done => "done",
            Self::Unsupported => "unsupported",
            Self::Failed => "failed",
        }
    }
}

/// A file whose fill-empty write is pending, with the detected values to write and the
/// analyzers that detected them.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingFillEmptyWrite {
    pub file_id: i64,
    pub key_camelot: Option<String>,
    pub bpm: Option<f32>,
    pub key_analyzer: String,
    pub bpm_analyzer: String,
    /// The BPM an earlier write put in the file, which a write may replace while the file's
    /// BPM field still holds it.
    pub written_bpm: Option<u16>,
}

/// The display name of a custom tag, trimmed and in NFC, and its key, the NFC casefold of the
/// name, which keeps "House" and "house" from both existing. An empty name is rejected.
fn tag_name_and_key(raw: &str) -> Result<(String, String), String> {
    let name = raw.nfc().collect::<String>().trim().to_string();
    if name.is_empty() {
        return Err("Custom tag name cannot be empty".to_string());
    }
    let key = UniCase::new(name.as_str())
        .to_folded_case()
        .nfc()
        .collect::<String>();
    Ok((name, key))
}

/// The palette entry that `raw` names, matched without regard to case.
fn palette_colour(raw: &str) -> Result<&'static str, String> {
    TAG_PALETTE
        .iter()
        .find(|c| c.eq_ignore_ascii_case(raw.trim()))
        .copied()
        .ok_or_else(|| format!("\"{raw}\" is not a custom tag palette colour"))
}

/// The palette colour the fewest custom tags use, the earliest in palette order on a tie.
fn least_used_colour(conn: &Connection) -> Result<&'static str, String> {
    let mut stmt = conn
        .prepare("SELECT colour FROM tags")
        .map_err(sql_err("custom tag colour read failed"))?;
    let used = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_err("custom tag colour read failed"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err("custom tag colour read failed"))?;
    Ok(TAG_PALETTE
        .iter()
        .copied()
        .min_by_key(|c| used.iter().filter(|u| u.as_str() == *c).count())
        .unwrap_or(TAG_PALETTE[0]))
}

/// Fail when a custom tag other than `except` already uses the name key.
fn ensure_tag_name_free(conn: &Connection, key: &str, except: Option<i64>) -> Result<(), String> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT name FROM tags WHERE name_key = ?1 AND tag_id IS NOT ?2",
            params![key, except],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_err("custom tag lookup failed"))?;
    match existing {
        Some(name) => Err(format!("A custom tag named \"{name}\" already exists")),
        None => Ok(()),
    }
}

fn tag_track_count(conn: &Connection, tag_id: i64) -> Result<usize, String> {
    conn.query_row(
        "SELECT COUNT(*) FROM file_tags ft
         JOIN files f ON f.file_id = ft.file_id
         WHERE ft.tag_id = ?1 AND f.vanished_at IS NULL",
        [tag_id],
        |row| row.get::<_, i64>(0),
    )
    .map(|n| n as usize)
    .map_err(sql_err("custom tag count failed"))
}

const CORE_V1_SQL: &str = "CREATE TABLE files (
    file_id INTEGER PRIMARY KEY,
    abs_path TEXT NOT NULL UNIQUE,
    inode INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    last_seen_at TEXT NOT NULL,
    vanished_at TEXT
);
CREATE INDEX files_inode_size ON files (inode, size_bytes);

-- AUTOINCREMENT keeps a deleted tag's ID from passing to a new tag.
CREATE TABLE tags (
    tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    name_key TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL
);

CREATE TABLE file_tags (
    file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
    tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
    added_at TEXT NOT NULL,
    PRIMARY KEY (file_id, tag_id)
);
CREATE INDEX file_tags_tag ON file_tags (tag_id);";

const CORE_V2_SQL: &str = "CREATE TABLE analysis (
    file_id INTEGER PRIMARY KEY REFERENCES files (file_id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    key_camelot TEXT,
    bpm REAL,
    key_analyzer TEXT NOT NULL,
    bpm_analyzer TEXT NOT NULL,
    analyzed_at TEXT NOT NULL,
    error TEXT,
    fill_empty_write TEXT NOT NULL,
    written_key TEXT,
    written_bpm INTEGER
);";

fn migrate_core_v3(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("ALTER TABLE tags ADD COLUMN colour TEXT NOT NULL DEFAULT '';")?;
    // Existing tags take palette colours in creation order, so up to 8 are distinct.
    let tag_ids: Vec<i64> = {
        let mut stmt = tx.prepare("SELECT tag_id FROM tags ORDER BY tag_id")?;
        let rows = stmt.query_map([], |row| row.get(0))?;
        rows.collect::<Result<_, _>>()?
    };
    for (i, tag_id) in tag_ids.iter().enumerate() {
        tx.execute(
            "UPDATE tags SET colour = ?2 WHERE tag_id = ?1",
            params![tag_id, TAG_PALETTE[i % TAG_PALETTE.len()]],
        )?;
    }
    Ok(())
}

pub(crate) const MIGRATION_1: Migration = Migration::sql(1, CORE_V1_SQL);
pub(crate) const MIGRATION_2: Migration = Migration::sql(2, CORE_V2_SQL);
pub(crate) const MIGRATION_3: Migration = Migration::with_fn(3, migrate_core_v3);

/// Ordered `core` migrations for the app database (`files`, `tags`, `file_tags`, `analysis`,
/// `settings`).
pub use crate::CORE_MIGRATIONS;

enum DbOpError {
    AppDb(AppDbError),
    Message(String),
}

impl From<AppDbError> for DbOpError {
    fn from(err: AppDbError) -> Self {
        Self::AppDb(err)
    }
}

impl DbOpError {
    fn into_string(self, context: &str) -> String {
        match self {
            Self::AppDb(err) => format!("{context}: {err}"),
            Self::Message(msg) => msg,
        }
    }
}

/// Errors of the `LibraryDb` calls the sync engine makes: file registration, live file
/// lookups and custom tag copy.
#[derive(Debug)]
pub enum LibraryDbError {
    /// Opening a transaction or connection of the app database failed.
    AppDb(AppDbError),
    /// A statement failed.
    Sql {
        context: &'static str,
        source: rusqlite::Error,
    },
    /// A file to register has a path that is not absolute.
    PathNotAbsolute { abs_path: String },
    /// The file ID that should receive custom tags has no `files` row.
    FileNotFound { file_id: i64 },
}

impl From<AppDbError> for LibraryDbError {
    fn from(source: AppDbError) -> Self {
        Self::AppDb(source)
    }
}

impl fmt::Display for LibraryDbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AppDb(source) => write!(f, "{source}"),
            Self::Sql { context, source } => write!(f, "{context}: {source}"),
            Self::PathNotAbsolute { abs_path } => {
                write!(
                    f,
                    "a registered file needs an absolute path, not {abs_path:?}"
                )
            }
            Self::FileNotFound { file_id } => write!(f, "file ID {file_id} has no files row"),
        }
    }
}

impl Error for LibraryDbError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::AppDb(source) => Some(source),
            Self::Sql { source, .. } => Some(source),
            Self::PathNotAbsolute { .. } | Self::FileNotFound { .. } => None,
        }
    }
}

fn sql_error(context: &'static str) -> impl Fn(rusqlite::Error) -> LibraryDbError {
    move |source| LibraryDbError::Sql { context, source }
}

/// A file that is not vanished: a `files` row whose `vanished_at` is NULL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveFile {
    pub file_id: i64,
    /// NFC absolute POSIX path.
    pub abs_path: String,
    pub inode: u64,
    pub size_bytes: u64,
    pub mtime_ns: i64,
}

/// Library repository on top of the shared [`AppDb`].
pub struct LibraryDb {
    db: Arc<AppDb>,
}

/// A known file: a row of `files`.
struct KnownFile {
    file_id: i64,
    abs_path: String,
    inode: i64,
    size_bytes: i64,
    vanished: bool,
}

fn is_under(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir)
        .is_some_and(|rest| rest.starts_with('/'))
}

impl WalkedRoot {
    /// Whether this root's walk would have seen a file at `path`.
    fn covers(&self, path: &str) -> bool {
        is_under(path, &self.path) && !self.excluded_dirs.iter().any(|dir| is_under(path, dir))
    }
}

/// An analysis row that still holds a pending write: parameters 1 to 5 are the values of
/// `still_pending_params`.
const STILL_PENDING: &str = "file_id = ?1 AND fill_empty_write = 'pending'
    AND key_camelot IS ?2 AND bpm IS ?3 AND key_analyzer = ?4 AND bpm_analyzer = ?5";

fn still_pending_params(
    pending: &PendingFillEmptyWrite,
) -> (i64, Option<&str>, Option<f64>, &str, &str) {
    (
        pending.file_id,
        pending.key_camelot.as_deref(),
        pending.bpm.map(f64::from),
        pending.key_analyzer.as_str(),
        pending.bpm_analyzer.as_str(),
    )
}

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn sql_err(context: &str) -> impl Fn(rusqlite::Error) -> String + '_ {
    move |e| format!("{context}: {e}")
}

impl LibraryDb {
    /// Wrap the shared app database as the library repository.
    pub fn new(db: Arc<AppDb>) -> Self {
        Self { db }
    }

    fn read<T>(
        &self,
        context: &str,
        f: impl FnOnce(&Connection) -> Result<T, String>,
    ) -> Result<T, String> {
        self.db
            .read(|conn| f(conn).map_err(DbOpError::Message))
            .map_err(|err| err.into_string(context))
    }

    fn transaction<T>(
        &self,
        context: &str,
        f: impl FnOnce(&Transaction<'_>) -> Result<T, String>,
    ) -> Result<T, String> {
        self.db
            .transaction(|tx| f(tx).map_err(DbOpError::Message))
            .map_err(|err| err.into_string(context))
    }

    /// Match the files a walk saw against the known files, in one transaction, and return the
    /// file ID of each seen file, in the order of `roots` and their files.
    ///
    /// 1. A seen path that matches a known file keeps its file ID and refreshes its facts.
    /// 2. Known files under a walked root whose path the walk did not see are vanished
    ///    candidates. A known file outside the walked roots is a candidate too when it is
    ///    already vanished or its path no longer exists, such as a file moved in Finder from
    ///    the other library root.
    /// 3. A seen path with no known file relinks to the one vanished candidate with the same
    ///    inode and size. Two or more such candidates mean no relink.
    /// 4. Any other seen path becomes a new known file.
    /// 5. Remaining candidates under a walked root get a vanished time if they lack one. Files
    ///    outside the walked roots keep theirs. No row is ever deleted.
    pub fn reconcile(&self, roots: &[WalkedRoot]) -> Result<Vec<Vec<i64>>, String> {
        let now = now_iso();
        self.transaction("reconcile failed", |tx| {
            let known: Vec<KnownFile> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT file_id, abs_path, inode, size_bytes, vanished_at IS NOT NULL
                         FROM files",
                    )
                    .map_err(sql_err("reconcile failed to read files"))?;
                let rows = stmt
                    .query_map([], |row| {
                        Ok(KnownFile {
                            file_id: row.get(0)?,
                            abs_path: row.get(1)?,
                            inode: row.get(2)?,
                            size_bytes: row.get(3)?,
                            vanished: row.get(4)?,
                        })
                    })
                    .map_err(sql_err("reconcile failed to read files"))?;
                rows.collect::<Result<_, _>>()
                    .map_err(sql_err("reconcile failed to read files"))?
            };
            let by_path: HashMap<&str, i64> = known
                .iter()
                .map(|k| (k.abs_path.as_str(), k.file_id))
                .collect();
            let seen: HashSet<&str> = roots
                .iter()
                .flat_map(|r| r.files.iter().map(|f| f.abs_path.as_str()))
                .collect();
            // The inode and size of each seen path with no known file: the files a relink can take.
            let unmatched: HashSet<(i64, i64)> = roots
                .iter()
                .flat_map(|r| r.files.iter())
                .filter(|f| !by_path.contains_key(f.abs_path.as_str()))
                .map(|f| (f.inode as i64, f.size_bytes as i64))
                .collect();
            let mut candidates: HashMap<(i64, i64), Vec<i64>> = HashMap::new();
            let mut covered: HashSet<i64> = HashSet::new();
            for k in &known {
                if seen.contains(k.abs_path.as_str()) {
                    continue;
                }
                let identity = (k.inode, k.size_bytes);
                let is_covered = roots.iter().any(|r| r.covers(&k.abs_path));
                let gone_elsewhere = !is_covered
                    && unmatched.contains(&identity)
                    && (k.vanished || !Path::new(&k.abs_path).exists());
                if is_covered || gone_elsewhere {
                    candidates.entry(identity).or_default().push(k.file_id);
                }
                if is_covered {
                    covered.insert(k.file_id);
                }
            }

            let mut out = Vec::with_capacity(roots.len());
            let mut refresh = tx
                .prepare(
                    "UPDATE files
                     SET inode = ?2, size_bytes = ?3, mtime_ns = ?4, last_seen_at = ?5,
                         vanished_at = NULL
                     WHERE file_id = ?1",
                )
                .map_err(sql_err("reconcile failed to prepare"))?;
            let mut relink = tx
                .prepare(
                    "UPDATE files
                     SET abs_path = ?2, inode = ?3, size_bytes = ?4, mtime_ns = ?5,
                         last_seen_at = ?6, vanished_at = NULL
                     WHERE file_id = ?1",
                )
                .map_err(sql_err("reconcile failed to prepare"))?;
            let mut insert = tx
                .prepare(
                    "INSERT INTO files (abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                )
                .map_err(sql_err("reconcile failed to prepare"))?;

            for root in roots {
                let mut ids = Vec::with_capacity(root.files.len());
                for file in &root.files {
                    let identity = (file.inode as i64, file.size_bytes as i64);
                    let id = if let Some(&id) = by_path.get(file.abs_path.as_str()) {
                        refresh
                            .execute(params![
                                id,
                                file.inode as i64,
                                file.size_bytes as i64,
                                file.mtime_ns,
                                now
                            ])
                            .map_err(sql_err("reconcile failed to update a file"))?;
                        id
                    } else if let Some(id) = candidates
                        .get_mut(&identity)
                        .filter(|ids| ids.len() == 1)
                        .and_then(Vec::pop)
                    {
                        relink
                            .execute(params![
                                id,
                                file.abs_path,
                                identity.0,
                                identity.1,
                                file.mtime_ns,
                                now
                            ])
                            .map_err(sql_err("reconcile failed to relink a file"))?;
                        id
                    } else {
                        insert
                            .execute(params![
                                file.abs_path,
                                file.inode as i64,
                                file.size_bytes as i64,
                                file.mtime_ns,
                                now
                            ])
                            .map_err(sql_err("reconcile failed to add a file"))?;
                        tx.last_insert_rowid()
                    };
                    ids.push(id);
                }
                out.push(ids);
            }

            let mut vanish = tx
                .prepare(
                    "UPDATE files SET vanished_at = ?2 WHERE file_id = ?1 AND vanished_at IS NULL",
                )
                .map_err(sql_err("reconcile failed to prepare"))?;
            for id in candidates
                .into_values()
                .flatten()
                .filter(|id| covered.contains(id))
            {
                vanish
                    .execute(params![id, now])
                    .map_err(sql_err("reconcile failed to mark a vanished file"))?;
            }

            Ok(out)
        })
    }

    /// Every custom tag with its track count, in name order.
    pub fn list_tags(&self) -> Result<Vec<CustomTag>, String> {
        self.read("custom tag list failed", |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT t.tag_id, t.name, t.colour, COUNT(f.file_id)
                     FROM tags t
                     LEFT JOIN file_tags ft ON ft.tag_id = t.tag_id
                     LEFT JOIN files f ON f.file_id = ft.file_id AND f.vanished_at IS NULL
                     GROUP BY t.tag_id
                     ORDER BY t.name_key, t.tag_id",
                )
                .map_err(sql_err("custom tag list failed"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(CustomTag {
                        id: row.get(0)?,
                        name: row.get(1)?,
                        colour: row.get(2)?,
                        track_count: row.get::<_, i64>(3)? as usize,
                    })
                })
                .map_err(sql_err("custom tag list failed"))?;
            rows.collect::<Result<_, _>>()
                .map_err(sql_err("custom tag list failed"))
        })
    }

    /// Create a custom tag in `colour`, or in the least used palette colour when it is `None`.
    pub fn create_tag(&self, raw_name: &str, colour: Option<&str>) -> Result<CustomTag, String> {
        let (name, key) = tag_name_and_key(raw_name)?;
        let chosen = colour.map(palette_colour).transpose()?;
        self.transaction("custom tag create failed", |tx| {
            ensure_tag_name_free(tx, &key, None)?;
            let colour = match chosen {
                Some(c) => c,
                None => least_used_colour(tx)?,
            };
            tx.execute(
                "INSERT INTO tags (name, name_key, colour, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![name, key, colour, now_iso()],
            )
            .map_err(sql_err("custom tag create failed"))?;
            Ok(CustomTag {
                id: tx.last_insert_rowid(),
                name,
                colour: colour.to_string(),
                track_count: 0,
            })
        })
    }

    pub fn rename_tag(&self, tag_id: i64, raw_name: &str) -> Result<CustomTag, String> {
        let (name, key) = tag_name_and_key(raw_name)?;
        self.transaction("custom tag rename failed", |tx| {
            ensure_tag_name_free(tx, &key, Some(tag_id))?;
            let changed = tx
                .execute(
                    "UPDATE tags SET name = ?2, name_key = ?3 WHERE tag_id = ?1",
                    params![tag_id, name, key],
                )
                .map_err(sql_err("custom tag rename failed"))?;
            if changed == 0 {
                return Err("Custom tag not found".to_string());
            }
            let colour = tx
                .query_row(
                    "SELECT colour FROM tags WHERE tag_id = ?1",
                    [tag_id],
                    |row| row.get(0),
                )
                .map_err(sql_err("custom tag rename failed"))?;
            Ok(CustomTag {
                id: tag_id,
                name,
                colour,
                track_count: tag_track_count(tx, tag_id)?,
            })
        })
    }

    /// Give a custom tag another palette colour.
    pub fn recolour_tag(&self, tag_id: i64, colour: &str) -> Result<CustomTag, String> {
        let colour = palette_colour(colour)?;
        self.transaction("custom tag recolour failed", |tx| {
            let changed = tx
                .execute(
                    "UPDATE tags SET colour = ?2 WHERE tag_id = ?1",
                    params![tag_id, colour],
                )
                .map_err(sql_err("custom tag recolour failed"))?;
            if changed == 0 {
                return Err("Custom tag not found".to_string());
            }
            let name = tx
                .query_row("SELECT name FROM tags WHERE tag_id = ?1", [tag_id], |row| {
                    row.get(0)
                })
                .map_err(sql_err("custom tag recolour failed"))?;
            Ok(CustomTag {
                id: tag_id,
                name,
                colour: colour.to_string(),
                track_count: tag_track_count(tx, tag_id)?,
            })
        })
    }

    /// Delete a custom tag. Its memberships go with it. Returns the file IDs that had it.
    pub fn delete_tag(&self, tag_id: i64) -> Result<Vec<i64>, String> {
        self.transaction("custom tag delete failed", |tx| {
            let file_ids = {
                let mut stmt = tx
                    .prepare("SELECT file_id FROM file_tags WHERE tag_id = ?1 ORDER BY file_id")
                    .map_err(sql_err("custom tag delete failed"))?;
                let rows = stmt
                    .query_map([tag_id], |row| row.get(0))
                    .map_err(sql_err("custom tag delete failed"))?;
                rows.collect::<Result<Vec<i64>, _>>()
                    .map_err(sql_err("custom tag delete failed"))?
            };
            let changed = tx
                .execute("DELETE FROM tags WHERE tag_id = ?1", [tag_id])
                .map_err(sql_err("custom tag delete failed"))?;
            if changed == 0 {
                return Err("Custom tag not found".to_string());
            }
            Ok(file_ids)
        })
    }

    /// The custom tag IDs of every file that has any, each list in tag ID order.
    pub fn file_tag_ids(&self) -> Result<HashMap<i64, Vec<i64>>, String> {
        self.read("custom tag membership read failed", |conn| {
            let mut stmt = conn
                .prepare("SELECT file_id, tag_id FROM file_tags ORDER BY file_id, tag_id")
                .map_err(sql_err("custom tag membership read failed"))?;
            let rows = stmt
                .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
                .map_err(sql_err("custom tag membership read failed"))?;
            let mut out: HashMap<i64, Vec<i64>> = HashMap::new();
            for row in rows {
                let (file_id, tag_id) =
                    row.map_err(sql_err("custom tag membership read failed"))?;
                out.entry(file_id).or_default().push(tag_id);
            }
            Ok(out)
        })
    }

    /// Add the custom tags `add` to every file of `file_ids` and remove the custom tags
    /// `remove`, in one transaction. An unknown custom tag, or one in both lists, changes
    /// nothing.
    pub fn set_file_tags(
        &self,
        file_ids: &[i64],
        add: &[i64],
        remove: &[i64],
    ) -> Result<(), String> {
        if add.iter().any(|id| remove.contains(id)) {
            return Err("A custom tag cannot be added and removed at once".to_string());
        }
        let now = now_iso();
        self.transaction("custom tag change failed", |tx| {
            let mut exists = tx
                .prepare("SELECT 1 FROM tags WHERE tag_id = ?1")
                .map_err(sql_err("custom tag change failed"))?;
            for &tag_id in add.iter().chain(remove) {
                if !exists
                    .exists([tag_id])
                    .map_err(sql_err("custom tag change failed"))?
                {
                    return Err("Custom tag not found".to_string());
                }
            }
            let mut insert = tx
                .prepare(
                    "INSERT OR IGNORE INTO file_tags (file_id, tag_id, added_at) VALUES (?1, ?2, ?3)",
                )
                .map_err(sql_err("custom tag change failed"))?;
            let mut delete = tx
                .prepare("DELETE FROM file_tags WHERE file_id = ?1 AND tag_id = ?2")
                .map_err(sql_err("custom tag change failed"))?;
            for &file_id in file_ids {
                for &tag_id in add {
                    insert
                        .execute(params![file_id, tag_id, now])
                        .map_err(sql_err("custom tag change failed"))?;
                }
                for &tag_id in remove {
                    delete
                        .execute(params![file_id, tag_id])
                        .map_err(sql_err("custom tag change failed"))?;
                }
            }
            Ok(())
        })
    }

    /// Move every known file under the folder `old_dir` to the same place under `new_dir`,
    /// after a folder rename on disk. Both are NFC absolute paths. A stale row that already
    /// holds a path under `new_dir` gets a parked path that no scan can see, so the renamed
    /// files keep their own file IDs and the stale row keeps its custom tags.
    pub fn rewrite_path_prefix(&self, old_dir: &str, new_dir: &str) -> Result<(), String> {
        self.transaction("path rewrite failed", |tx| {
            tx.execute(
                "UPDATE files SET abs_path = abs_path || ' (parked ' || file_id || ')'
                 WHERE substr(abs_path, 1, length(?1) + 1) = ?1 || '/'",
                [new_dir],
            )
            .map_err(sql_err("path rewrite failed to park stale rows"))?;
            tx.execute(
                "UPDATE files SET abs_path = ?2 || substr(abs_path, length(?1) + 1)
                 WHERE substr(abs_path, 1, length(?1) + 1) = ?1 || '/'",
                params![old_dir, new_dir],
            )
            .map_err(sql_err("path rewrite failed"))?;
            Ok(())
        })
    }

    /// Point a file's row at `new_path`, an NFC absolute path, after a move on disk. A stale
    /// row that already holds `new_path` gets a parked path, as in `rewrite_path_prefix`.
    pub fn set_file_path(&self, file_id: i64, new_path: &str) -> Result<(), String> {
        self.transaction("file path update failed", |tx| {
            tx.execute(
                "UPDATE files SET abs_path = abs_path || ' (parked ' || file_id || ')'
                 WHERE abs_path = ?2 AND file_id <> ?1",
                params![file_id, new_path],
            )
            .map_err(sql_err("file path update failed to park a stale row"))?;
            tx.execute(
                "UPDATE files SET abs_path = ?2 WHERE file_id = ?1",
                params![file_id, new_path],
            )
            .map_err(sql_err("file path update failed"))?;
            Ok(())
        })
    }

    /// Mark a file vanished after the user moved it to the Trash. It keeps its custom tags and
    /// analysis result, so a Put Back from the Trash relinks it on the next scan by inode and
    /// byte size. Tag counts skip it while it stays vanished.
    pub fn mark_vanished(&self, file_id: i64) -> Result<(), String> {
        self.transaction("file vanish failed", |tx| {
            tx.execute(
                "UPDATE files SET vanished_at = ?2 WHERE file_id = ?1 AND vanished_at IS NULL",
                params![file_id, now_iso()],
            )
            .map(|_| ())
            .map_err(sql_err("file vanish failed"))
        })
    }

    /// Give a file a custom tag, for tests written before tags could be applied.
    #[cfg(test)]
    pub(crate) fn tag_file_for_test(&self, file_id: i64, tag_id: i64) {
        self.transaction("tag_file_for_test", |tx| {
            tx.execute(
                "INSERT INTO file_tags (file_id, tag_id, added_at) VALUES (?1, ?2, ?3)",
                params![file_id, tag_id, now_iso()],
            )
            .map(|_| ())
            .map_err(sql_err("tag_file_for_test"))
        })
        .unwrap();
    }

    /// The custom tag IDs of a file in ID order, for tests.
    #[cfg(test)]
    pub(crate) fn tag_ids_for_test(&self, file_id: i64) -> Vec<i64> {
        self.read("tag_ids_for_test", |conn| {
            let mut stmt = conn
                .prepare("SELECT tag_id FROM file_tags WHERE file_id = ?1 ORDER BY tag_id")
                .map_err(sql_err("tag_ids_for_test"))?;
            let rows = stmt
                .query_map([file_id], |row| row.get(0))
                .map_err(sql_err("tag_ids_for_test"))?;
            rows.collect::<Result<_, _>>()
                .map_err(sql_err("tag_ids_for_test"))
        })
        .unwrap()
    }

    /// The stored analysis result of every file that has one, by file ID.
    pub fn analysis_records(&self) -> Result<HashMap<i64, AnalysisRecord>, String> {
        self.read("analysis read failed", |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT file_id, status, key_camelot, bpm, key_analyzer, bpm_analyzer,
                            written_bpm
                     FROM analysis",
                )
                .map_err(sql_err("analysis read failed"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<f64>>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, Option<u16>>(6)?,
                    ))
                })
                .map_err(sql_err("analysis read failed"))?;
            let mut out = HashMap::new();
            for row in rows {
                let (file_id, status, key_camelot, bpm, key_analyzer, bpm_analyzer, written_bpm) =
                    row.map_err(sql_err("analysis read failed"))?;
                let Some(status) = AnalysisStatus::parse(&status) else {
                    tracing::warn!("analysis row for file {file_id} has unknown status {status}");
                    continue;
                };
                out.insert(
                    file_id,
                    AnalysisRecord {
                        status,
                        key_camelot,
                        bpm: bpm.map(|v| v as f32),
                        key_analyzer,
                        bpm_analyzer,
                        written_bpm,
                    },
                );
            }
            Ok(out)
        })
    }

    /// Store a file's analysis result, replacing any earlier one. Values the app already wrote
    /// into the file stay recorded.
    pub fn store_analysis(
        &self,
        file_id: i64,
        record: &AnalysisRecord,
        error: Option<&str>,
        fill_empty_write: FillEmptyWrite,
    ) -> Result<(), String> {
        self.transaction("analysis write failed", |tx| {
            tx.execute(
                "INSERT INTO analysis (file_id, status, key_camelot, bpm, key_analyzer, bpm_analyzer,
                                       analyzed_at, error, fill_empty_write)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT (file_id) DO UPDATE SET
                    status = excluded.status,
                    key_camelot = excluded.key_camelot,
                    bpm = excluded.bpm,
                    key_analyzer = excluded.key_analyzer,
                    bpm_analyzer = excluded.bpm_analyzer,
                    analyzed_at = excluded.analyzed_at,
                    error = excluded.error,
                    fill_empty_write = excluded.fill_empty_write",
                params![
                    file_id,
                    record.status.as_str(),
                    record.key_camelot,
                    record.bpm.map(f64::from),
                    record.key_analyzer,
                    record.bpm_analyzer,
                    now_iso(),
                    error,
                    fill_empty_write.as_str(),
                ],
            )
            .map(|_| ())
            .map_err(sql_err("analysis write failed"))
        })
    }

    /// Files whose fill-empty write is pending, in file ID order.
    pub fn pending_fill_empty_writes(&self) -> Result<Vec<PendingFillEmptyWrite>, String> {
        self.read("pending fill-empty write read failed", |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT file_id, key_camelot, bpm, key_analyzer, bpm_analyzer, written_bpm
                     FROM analysis WHERE fill_empty_write = 'pending' ORDER BY file_id",
                )
                .map_err(sql_err("pending fill-empty write read failed"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(PendingFillEmptyWrite {
                        file_id: row.get(0)?,
                        key_camelot: row.get(1)?,
                        bpm: row.get::<_, Option<f64>>(2)?.map(|v| v as f32),
                        key_analyzer: row.get(3)?,
                        bpm_analyzer: row.get(4)?,
                        written_bpm: row.get(5)?,
                    })
                })
                .map_err(sql_err("pending fill-empty write read failed"))?;
            rows.collect::<Result<_, _>>()
                .map_err(sql_err("pending fill-empty write read failed"))
        })
    }

    /// Whether a file's analysis row still holds the pending write `pending` was read from. A
    /// fresh analysis since then replaced it.
    pub fn holds_pending_fill_empty_write(
        &self,
        pending: &PendingFillEmptyWrite,
    ) -> Result<bool, String> {
        self.read("pending fill-empty write read failed", |conn| {
            conn.query_row(
                &format!("SELECT EXISTS (SELECT 1 FROM analysis WHERE {STILL_PENDING})"),
                still_pending_params(pending),
                |row| row.get(0),
            )
            .map_err(sql_err("pending fill-empty write read failed"))
        })
    }

    /// Set how a file's fill-empty write ended, while its row still holds the pending write
    /// `pending` was read from. Returns false, and changes nothing, after a fresh analysis.
    pub fn set_fill_empty_write(
        &self,
        pending: &PendingFillEmptyWrite,
        fill_empty_write: FillEmptyWrite,
    ) -> Result<bool, String> {
        let (file_id, key, bpm, key_analyzer, bpm_analyzer) = still_pending_params(pending);
        self.transaction("fill-empty write state update failed", |tx| {
            tx.execute(
                &format!("UPDATE analysis SET fill_empty_write = ?6 WHERE {STILL_PENDING}"),
                params![
                    file_id,
                    key,
                    bpm,
                    key_analyzer,
                    bpm_analyzer,
                    fill_empty_write.as_str()
                ],
            )
            .map(|changed| changed > 0)
            .map_err(sql_err("fill-empty write state update failed"))
        })
    }

    /// Record a finished fill-empty write and the exact values it put in the file, while the
    /// row still holds the pending write `pending` was read from. A value the write left out
    /// keeps any value an earlier write recorded. Returns false, and changes nothing, after a
    /// fresh analysis.
    pub fn record_fill_empty_written(
        &self,
        pending: &PendingFillEmptyWrite,
        written_key: Option<&str>,
        written_bpm: Option<u16>,
    ) -> Result<bool, String> {
        let (file_id, key, bpm, key_analyzer, bpm_analyzer) = still_pending_params(pending);
        self.transaction("fill-empty write record failed", |tx| {
            tx.execute(
                &format!(
                    "UPDATE analysis SET fill_empty_write = 'done',
                        written_key = COALESCE(?6, written_key),
                        written_bpm = COALESCE(?7, written_bpm)
                     WHERE {STILL_PENDING}"
                ),
                params![
                    file_id,
                    key,
                    bpm,
                    key_analyzer,
                    bpm_analyzer,
                    written_key,
                    written_bpm
                ],
            )
            .map(|changed| changed > 0)
            .map_err(sql_err("fill-empty write record failed"))
        })
    }

    /// Store a file's new inode, size and mtime after the app replaced it with a written clone.
    pub fn set_file_identity(
        &self,
        file_id: i64,
        inode: u64,
        size_bytes: u64,
        mtime_ns: i64,
    ) -> Result<(), String> {
        self.transaction("file identity update failed", |tx| {
            tx.execute(
                "UPDATE files SET inode = ?2, size_bytes = ?3, mtime_ns = ?4 WHERE file_id = ?1",
                params![file_id, inode as i64, size_bytes as i64, mtime_ns],
            )
            .map(|_| ())
            .map_err(sql_err("file identity update failed"))
        })
    }

    /// The fill-empty write state and the written key and BPM of a file, for tests.
    #[cfg(test)]
    pub(crate) fn fill_empty_write_for_test(
        &self,
        file_id: i64,
    ) -> (String, Option<String>, Option<i64>) {
        self.read("fill_empty_write_for_test", |conn| {
            conn.query_row(
                "SELECT fill_empty_write, written_key, written_bpm FROM analysis
                 WHERE file_id = ?1",
                [file_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(sql_err("fill_empty_write_for_test"))
        })
        .unwrap()
    }

    /// The fill-empty write state of a file's analysis row, for tests.
    #[cfg(test)]
    pub(crate) fn analysis_fill_empty_write(&self, file_id: i64) -> Result<Option<String>, String> {
        self.read("analysis read failed", |conn| {
            conn.query_row(
                "SELECT fill_empty_write FROM analysis WHERE file_id = ?1",
                [file_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_err("analysis read failed"))
        })
    }

    /// File IDs of vanished files in file ID order, for tests.
    #[cfg(test)]
    pub(crate) fn vanished_file_ids(&self) -> Result<Vec<i64>, String> {
        self.read("vanished file read failed", |conn| {
            let mut stmt = conn
                .prepare("SELECT file_id FROM files WHERE vanished_at IS NOT NULL ORDER BY file_id")
                .map_err(sql_err("vanished file read failed"))?;
            let rows = stmt
                .query_map([], |row| row.get(0))
                .map_err(sql_err("vanished file read failed"))?;
            rows.collect::<Result<_, _>>()
                .map_err(sql_err("vanished file read failed"))
        })
    }
}

/// File registration, live file lookups and custom tag copy for the sync engine. Each runs
/// inside the caller's transaction, so a delivery can register its placed file, copy custom
/// tags and write its delivery records in one commit after the file copy has finished. The
/// library itself never calls them, so a library with no sync engine attached is unchanged.
impl LibraryDb {
    /// Register the file `file` in one transaction of its own and return its file ID. See
    /// [`LibraryDb::register_file_in_tx`].
    pub fn register_file(&self, file: &SeenFile) -> Result<i64, LibraryDbError> {
        self.db
            .transaction(|tx| Self::register_file_in_tx(tx, file))
    }

    /// Give the file at `file.abs_path` a file ID inside the caller's transaction and return
    /// it. The path is stored in NFC, as a scan stores it.
    ///
    /// - A live file at the path keeps its file ID, with its inode, byte size, modified time
    ///   and last seen time refreshed. Registering the same file twice gives one file ID and
    ///   one row.
    /// - A vanished file at the path gets a parked path first, as `set_file_path` parks a
    ///   stale row, so it keeps its file ID, custom tags and analysis result, and a new live
    ///   row takes the path.
    /// - Otherwise a new live row takes the path.
    pub fn register_file_in_tx(
        tx: &Transaction<'_>,
        file: &SeenFile,
    ) -> Result<i64, LibraryDbError> {
        let abs_path: String = file.abs_path.nfc().collect();
        if !abs_path.starts_with('/') {
            return Err(LibraryDbError::PathNotAbsolute { abs_path });
        }
        let now = now_iso();
        let live: Option<i64> = tx
            .query_row(
                "SELECT file_id FROM files WHERE abs_path = ?1 AND vanished_at IS NULL",
                [&abs_path],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error("file registration failed to read files"))?;
        if let Some(file_id) = live {
            tx.execute(
                "UPDATE files SET inode = ?2, size_bytes = ?3, mtime_ns = ?4, last_seen_at = ?5
                 WHERE file_id = ?1",
                params![
                    file_id,
                    file.inode as i64,
                    file.size_bytes as i64,
                    file.mtime_ns,
                    now
                ],
            )
            .map_err(sql_error("file registration failed to refresh a file"))?;
            return Ok(file_id);
        }
        tx.execute(
            "UPDATE files SET abs_path = abs_path || ' (parked ' || file_id || ')'
             WHERE abs_path = ?1 AND vanished_at IS NOT NULL",
            [&abs_path],
        )
        .map_err(sql_error(
            "file registration failed to park a vanished file",
        ))?;
        tx.execute(
            "INSERT INTO files (abs_path, inode, size_bytes, mtime_ns, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                abs_path,
                file.inode as i64,
                file.size_bytes as i64,
                file.mtime_ns,
                now
            ],
        )
        .map_err(sql_error("file registration failed to add a file"))?;
        Ok(tx.last_insert_rowid())
    }

    /// The path of the file `file_id` while it is live. None when it is vanished or unknown.
    pub fn live_file_path_in_tx(
        conn: &Connection,
        file_id: i64,
    ) -> Result<Option<String>, LibraryDbError> {
        conn.query_row(
            "SELECT abs_path FROM files WHERE file_id = ?1 AND vanished_at IS NULL",
            [file_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error("live file path read failed"))
    }

    /// The live file at `abs_path`, an absolute path compared in NFC. None when no file is
    /// there or the file there is vanished.
    pub fn live_file_by_path_in_tx(
        conn: &Connection,
        abs_path: &str,
    ) -> Result<Option<LiveFile>, LibraryDbError> {
        let abs_path: String = abs_path.nfc().collect();
        conn.query_row(
            "SELECT file_id, abs_path, inode, size_bytes, mtime_ns FROM files
             WHERE abs_path = ?1 AND vanished_at IS NULL",
            [&abs_path],
            |row| {
                Ok(LiveFile {
                    file_id: row.get(0)?,
                    abs_path: row.get(1)?,
                    inode: row.get::<_, i64>(2)? as u64,
                    size_bytes: row.get::<_, i64>(3)? as u64,
                    mtime_ns: row.get(4)?,
                })
            },
        )
        .optional()
        .map_err(sql_error("live file read failed"))
    }

    /// Give the file `to_file_id` every custom tag of the file `from_file_id`, keeping each
    /// tag's added time, inside the caller's transaction, and return how many it added. The
    /// source keeps its custom tags, and custom tags the target already has stay as they are,
    /// so a retry adds nothing. Copying a file's custom tags onto itself adds nothing.
    pub fn copy_file_tags_in_tx(
        tx: &Transaction<'_>,
        from_file_id: i64,
        to_file_id: i64,
    ) -> Result<usize, LibraryDbError> {
        if from_file_id == to_file_id {
            return Ok(0);
        }
        let target_exists = tx
            .prepare("SELECT 1 FROM files WHERE file_id = ?1")
            .and_then(|mut stmt| stmt.exists([to_file_id]))
            .map_err(sql_error("custom tag copy failed to read files"))?;
        if !target_exists {
            return Err(LibraryDbError::FileNotFound {
                file_id: to_file_id,
            });
        }
        tx.execute(
            "INSERT OR IGNORE INTO file_tags (file_id, tag_id, added_at)
             SELECT ?2, tag_id, added_at FROM file_tags WHERE file_id = ?1",
            params![from_file_id, to_file_id],
        )
        .map_err(sql_error("custom tag copy failed"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_db::MigrationSet;

    fn open_library_db(path: &Path) -> LibraryDb {
        let app_db = Arc::new(AppDb::open(path, &[CORE_MIGRATIONS]).unwrap());
        LibraryDb::new(app_db)
    }

    fn seen(abs_path: &str, inode: u64) -> SeenFile {
        SeenFile {
            abs_path: abs_path.to_string(),
            inode,
            size_bytes: 1_000,
            mtime_ns: 1,
        }
    }

    #[test]
    fn a_share_root_walk_leaves_files_under_the_dest_root_alone() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = open_library_db(&tmp.path().join("library.db"));
        let dest = WalkedRoot {
            path: "/Volumes/External/MUSIC/SoulseekSync".to_string(),
            excluded_dirs: Vec::new(),
            files: vec![seen(
                "/Volumes/External/MUSIC/SoulseekSync/Harvey Bali/a.wav",
                1,
            )],
        };
        let share = WalkedRoot {
            path: "/Volumes/External/MUSIC".to_string(),
            excluded_dirs: vec!["/Volumes/External/MUSIC/SoulseekSync".to_string()],
            files: vec![seen("/Volumes/External/MUSIC/Balearic/b.wav", 2)],
        };
        let first = db.reconcile(&[dest, share.clone()]).unwrap();

        // A rescan of the share root alone.
        let again = db.reconcile(&[share]).unwrap();

        assert_eq!(again, vec![first[1].clone()]);
        assert!(db.vanished_file_ids().unwrap().is_empty());
    }

    #[test]
    fn a_file_moved_in_finder_between_library_roots_keeps_its_file_id_in_either_rescan_order() {
        for dest_first in [true, false] {
            let tmp = tempfile::tempdir().expect("tempdir");
            let db = open_library_db(&tmp.path().join("library.db"));
            let text = |p: &Path| p.to_string_lossy().into_owned();
            let music = tmp.path().join("MUSIC");
            let dest_dir = music.join("SoulseekSync");
            let dest = |files: Vec<SeenFile>| WalkedRoot {
                path: text(&dest_dir),
                excluded_dirs: Vec::new(),
                files,
            };
            let share = |files: Vec<SeenFile>| WalkedRoot {
                path: text(&music),
                excluded_dirs: vec![text(&dest_dir)],
                files,
            };
            let old_path = text(&dest_dir.join("Harvey Bali/a.wav"));
            let new_path = text(&music.join("Balearic/a.wav"));
            let file_id = db
                .reconcile(&[dest(vec![seen(&old_path, 7)]), share(Vec::new())])
                .unwrap()[0][0];
            let tag = db.create_tag("Opener", None).unwrap();
            db.tag_file_for_test(file_id, tag.id);
            let record = AnalysisRecord {
                status: AnalysisStatus::Done,
                key_camelot: Some("8A".to_string()),
                bpm: Some(123.5),
                key_analyzer: "libkeyfinder-2.2.8".to_string(),
                bpm_analyzer: "tempo-cnn-fcn-onnx-2".to_string(),
                written_bpm: None,
            };
            db.store_analysis(file_id, &record, None, FillEmptyWrite::NotNeeded)
                .unwrap();

            // Moved in Finder from the dest root to the share root, then each root rescanned
            // on its own.
            let rescans = [dest(Vec::new()), share(vec![seen(&new_path, 7)])];
            let order: Vec<&WalkedRoot> = if dest_first {
                rescans.iter().collect()
            } else {
                rescans.iter().rev().collect()
            };
            for root in order {
                db.reconcile(std::slice::from_ref(root)).unwrap();
            }

            let ids = db.reconcile(&[share(vec![seen(&new_path, 7)])]).unwrap();
            assert_eq!(ids, vec![vec![file_id]], "dest first: {dest_first}");
            assert!(
                db.vanished_file_ids().unwrap().is_empty(),
                "dest first: {dest_first}"
            );
            assert_eq!(db.list_tags().unwrap()[0].track_count, 1);
            assert_eq!(db.tag_ids_for_test(file_id), vec![tag.id]);
            assert_eq!(db.analysis_records().unwrap()[&file_id], record);
        }
    }

    #[test]
    fn a_folder_rename_keeps_file_ids_even_where_a_stale_row_holds_the_new_path() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = open_library_db(&tmp.path().join("library.db"));
        let root = |files: Vec<SeenFile>| WalkedRoot {
            path: "/m".to_string(),
            excluded_dirs: Vec::new(),
            files,
        };
        // "Late/a.wav" existed once and is gone; "Warmup Extra/b.wav" shares a prefix.
        let stale = db
            .reconcile(&[root(vec![seen("/m/Late/a.wav", 9)])])
            .unwrap()[0][0];
        let tag = db.create_tag("Old", None).unwrap();
        db.tag_file_for_test(stale, tag.id);
        let ids = db
            .reconcile(&[root(vec![
                seen("/m/Warmup/a.wav", 1),
                seen("/m/Warmup/Deep/c.wav", 3),
                seen("/m/Warmup Extra/b.wav", 2),
            ])])
            .unwrap()
            .remove(0);
        assert_eq!(db.vanished_file_ids().unwrap(), vec![stale]);

        db.rewrite_path_prefix("/m/Warmup", "/m/Late").unwrap();

        let after = db
            .reconcile(&[root(vec![
                seen("/m/Late/a.wav", 1),
                seen("/m/Late/Deep/c.wav", 3),
                seen("/m/Warmup Extra/b.wav", 2),
            ])])
            .unwrap()
            .remove(0);
        assert_eq!(after, ids);
        assert_eq!(db.vanished_file_ids().unwrap(), vec![stale]);
        assert_eq!(db.tag_ids_for_test(stale), vec![tag.id]);
    }

    #[test]
    fn a_version_1_database_gains_the_analysis_table_and_keeps_its_files() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE files (
                    file_id INTEGER PRIMARY KEY,
                    abs_path TEXT NOT NULL UNIQUE,
                    inode INTEGER NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    vanished_at TEXT
                );
                CREATE INDEX files_inode_size ON files (inode, size_bytes);
                CREATE TABLE tags (
                    tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    name_key TEXT NOT NULL UNIQUE,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE file_tags (
                    file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
                    tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
                    added_at TEXT NOT NULL,
                    PRIMARY KEY (file_id, tag_id)
                );
                INSERT INTO files (abs_path, inode, size_bytes, mtime_ns, last_seen_at)
                VALUES ('/Volumes/External/MUSIC/SoulseekSync/a.wav', 1, 1000, 1, 'then');
                PRAGMA user_version = 1;",
            )
            .unwrap();
        }

        let db = open_library_db(&path);
        let ids = db
            .reconcile(&[WalkedRoot {
                path: "/Volumes/External/MUSIC/SoulseekSync".to_string(),
                excluded_dirs: Vec::new(),
                files: vec![seen("/Volumes/External/MUSIC/SoulseekSync/a.wav", 1)],
            }])
            .unwrap();
        assert_eq!(ids, vec![vec![1]]);

        let record = AnalysisRecord {
            status: AnalysisStatus::Done,
            key_camelot: Some("8A".to_string()),
            bpm: Some(123.5),
            key_analyzer: "libkeyfinder-2.2.8".to_string(),
            bpm_analyzer: "stratum-dsp-2.2.0".to_string(),
            written_bpm: None,
        };
        db.store_analysis(1, &record, None, FillEmptyWrite::Pending)
            .unwrap();
        assert_eq!(db.analysis_records().unwrap(), HashMap::from([(1, record)]));
    }

    #[test]
    fn a_version_2_database_gives_its_existing_tags_distinct_palette_colours() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE files (
                    file_id INTEGER PRIMARY KEY,
                    abs_path TEXT NOT NULL UNIQUE,
                    inode INTEGER NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    vanished_at TEXT
                );
                CREATE TABLE tags (
                    tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    name_key TEXT NOT NULL UNIQUE,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE file_tags (
                    file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
                    tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
                    added_at TEXT NOT NULL,
                    PRIMARY KEY (file_id, tag_id)
                );
                CREATE TABLE analysis (
                    file_id INTEGER PRIMARY KEY REFERENCES files (file_id) ON DELETE CASCADE,
                    status TEXT NOT NULL,
                    key_camelot TEXT,
                    bpm REAL,
                    key_analyzer TEXT NOT NULL,
                    bpm_analyzer TEXT NOT NULL,
                    analyzed_at TEXT NOT NULL,
                    error TEXT,
                    fill_empty_write TEXT NOT NULL,
                    written_key TEXT,
                    written_bpm INTEGER
                );
                INSERT INTO tags (name, name_key, created_at) VALUES
                    ('House', 'house', 'then'),
                    ('Disco', 'disco', 'then'),
                    ('Acid', 'acid', 'then');
                PRAGMA user_version = 2;",
            )
            .unwrap();
        }

        let db = open_library_db(&path);
        let tags = db.list_tags().unwrap();
        let names: Vec<&str> = tags.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, vec!["Acid", "Disco", "House"]);
        let colours: HashSet<&str> = tags.iter().map(|t| t.colour.as_str()).collect();
        assert_eq!(colours.len(), 3, "colours repeat: {tags:?}");
        assert!(tags
            .iter()
            .all(|t| TAG_PALETTE.contains(&t.colour.as_str())));

        drop(db);
        let reopened = open_library_db(&path);
        assert_eq!(reopened.list_tags().unwrap(), tags);
    }

    #[test]
    fn a_new_tag_takes_the_chosen_colour_or_the_least_used_palette_colour() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = open_library_db(&tmp.path().join("library.db"));

        let picked = db.create_tag("House", Some("#60a5fa")).unwrap();
        assert_eq!(picked.colour, "#60A5FA");

        let mut defaults = HashSet::new();
        for name in ["A", "B", "C", "D", "E", "F", "G"] {
            let tag = db.create_tag(name, None).unwrap();
            assert_ne!(tag.colour, "#60A5FA");
            defaults.insert(tag.colour);
        }
        assert_eq!(defaults.len(), 7);

        assert!(db.create_tag("Bad", Some("#123456")).is_err());
        assert!(db.list_tags().unwrap().iter().all(|t| t.name != "Bad"));
    }

    #[test]
    fn recolouring_a_tag_keeps_its_name_and_track_count() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = open_library_db(&tmp.path().join("library.db"));
        let house = db.create_tag("House", Some(TAG_PALETTE[0])).unwrap();

        let recoloured = db.recolour_tag(house.id, TAG_PALETTE[5]).unwrap();
        assert_eq!(
            recoloured,
            CustomTag {
                id: house.id,
                name: "House".to_string(),
                colour: TAG_PALETTE[5].to_string(),
                track_count: 0,
            }
        );
        assert_eq!(db.list_tags().unwrap(), vec![recoloured]);

        assert!(db.recolour_tag(house.id, "red").is_err());
        assert!(db.recolour_tag(9_999, TAG_PALETTE[1]).is_err());
        assert_eq!(db.list_tags().unwrap()[0].colour, TAG_PALETTE[5]);
    }

    #[test]
    fn a_version_3_database_bootstraps_schema_migrations_and_keeps_all_data_intact() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("library.db");
        {
            // Build a database via the exact legacy PRAGMA user_version = 3 schema (WAL mode,
            // foreign keys, files, vanished file, coloured custom tags, file_tags, and analysis
            // rows), without a schema_migrations table.
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode = WAL;
                 PRAGMA foreign_keys = ON;
                 PRAGMA busy_timeout = 5000;
                 CREATE TABLE files (
                     file_id INTEGER PRIMARY KEY,
                     abs_path TEXT NOT NULL UNIQUE,
                     inode INTEGER NOT NULL,
                     size_bytes INTEGER NOT NULL,
                     mtime_ns INTEGER NOT NULL,
                     last_seen_at TEXT NOT NULL,
                     vanished_at TEXT
                 );
                 CREATE INDEX files_inode_size ON files (inode, size_bytes);
                 CREATE TABLE tags (
                     tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                     name TEXT NOT NULL,
                     name_key TEXT NOT NULL UNIQUE,
                     created_at TEXT NOT NULL,
                     colour TEXT NOT NULL DEFAULT ''
                 );
                 CREATE TABLE file_tags (
                     file_id INTEGER NOT NULL REFERENCES files (file_id) ON DELETE CASCADE,
                     tag_id INTEGER NOT NULL REFERENCES tags (tag_id) ON DELETE CASCADE,
                     added_at TEXT NOT NULL,
                     PRIMARY KEY (file_id, tag_id)
                 );
                 CREATE INDEX file_tags_tag ON file_tags (tag_id);
                 CREATE TABLE analysis (
                     file_id INTEGER PRIMARY KEY REFERENCES files (file_id) ON DELETE CASCADE,
                     status TEXT NOT NULL,
                     key_camelot TEXT,
                     bpm REAL,
                     key_analyzer TEXT NOT NULL,
                     bpm_analyzer TEXT NOT NULL,
                     analyzed_at TEXT NOT NULL,
                     error TEXT,
                     fill_empty_write TEXT NOT NULL,
                     written_key TEXT,
                     written_bpm INTEGER
                 );
                 INSERT INTO files (file_id, abs_path, inode, size_bytes, mtime_ns, last_seen_at, vanished_at) VALUES
                     (1, '/Volumes/External/MUSIC/SoulseekSync/Crate/live.wav', 101, 2000, 10, '2026-12-01T00:00:00.000Z', NULL),
                     (2, '/Volumes/External/MUSIC/SoulseekSync/Crate/gone.wav', 102, 3000, 11, '2026-12-01T00:00:00.000Z', '2026-12-02T00:00:00.000Z');
                 INSERT INTO tags (tag_id, name, name_key, created_at, colour) VALUES
                     (1, 'Warmup', 'warmup', '2026-12-01T00:00:00.000Z', '#60A5FA'),
                     (2, 'Peak', 'peak', '2026-12-01T00:00:00.000Z', '#F87171');
                 INSERT INTO file_tags (file_id, tag_id, added_at) VALUES
                     (1, 1, '2026-12-01T00:00:00.000Z'),
                     (2, 1, '2026-12-01T00:00:00.000Z'),
                     (2, 2, '2026-12-01T00:00:00.000Z');
                 INSERT INTO analysis (
                     file_id, status, key_camelot, bpm, key_analyzer, bpm_analyzer,
                     analyzed_at, error, fill_empty_write, written_key, written_bpm
                 ) VALUES
                     (1, 'done', '8A', 124.0, 'libkeyfinder-2.2.8', 'tempo-cnn-fcn-onnx-2',
                      '2026-12-01T00:00:00.000Z', NULL, 'done', '8A', 124),
                     (2, 'done', '9B', 128.5, 'libkeyfinder-2.2.8', 'tempo-cnn-fcn-onnx-2',
                      '2026-12-01T00:00:00.000Z', NULL, 'pending', NULL, NULL);
                 PRAGMA user_version = 3;",
            )
            .unwrap();
        }

        let app_db = Arc::new(AppDb::open(&path, &[CORE_MIGRATIONS]).unwrap());
        let db = LibraryDb::new(Arc::clone(&app_db));

        // schema_migrations recorded ('core', 1), ('core', 2), ('core', 3), and applied ('core', 4).
        let versions: Vec<(String, i64)> = app_db
            .read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT scope, version FROM schema_migrations ORDER BY scope, version",
                )?;
                let rows = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AppDbError>(rows)
            })
            .unwrap();
        assert_eq!(
            versions,
            vec![
                ("core".to_string(), 1),
                ("core".to_string(), 2),
                ("core".to_string(), 3),
                ("core".to_string(), 4),
            ]
        );

        // All files, vanished state, custom tags, memberships, and analysis rows survive intact.
        assert_eq!(db.vanished_file_ids().unwrap(), vec![2]);
        assert_eq!(
            db.list_tags().unwrap(),
            vec![
                CustomTag {
                    id: 2,
                    name: "Peak".to_string(),
                    colour: "#F87171".to_string(),
                    track_count: 0,
                },
                CustomTag {
                    id: 1,
                    name: "Warmup".to_string(),
                    colour: "#60A5FA".to_string(),
                    track_count: 1,
                },
            ]
        );
        assert_eq!(
            db.file_tag_ids().unwrap(),
            HashMap::from([(1, vec![1]), (2, vec![1, 2])])
        );
        assert_eq!(
            db.fill_empty_write_for_test(1),
            ("done".to_string(), Some("8A".to_string()), Some(124))
        );
        let analysis = db.analysis_records().unwrap();
        assert_eq!(analysis[&1].key_camelot.as_deref(), Some("8A"));
        assert_eq!(analysis[&1].written_bpm, Some(124));
        assert_eq!(analysis[&2].key_camelot.as_deref(), Some("9B"));
        assert_eq!(db.pending_fill_empty_writes().unwrap().len(), 1);
        assert_eq!(db.pending_fill_empty_writes().unwrap()[0].file_id, 2);

        // Reopening with a second scope alongside core leaves all v3 data intact.
        drop(db);
        drop(app_db);
        const EXTRA_SCOPE: MigrationSet<'static> = MigrationSet::new(
            "sync_test",
            &[Migration::sql(
                1,
                "CREATE TABLE sync_probe (file_id INTEGER PRIMARY KEY REFERENCES files(file_id));",
            )],
        );
        let reopened_app_db =
            Arc::new(AppDb::open(&path, &[CORE_MIGRATIONS, EXTRA_SCOPE]).unwrap());
        let reopened = LibraryDb::new(reopened_app_db);
        assert_eq!(reopened.list_tags().unwrap().len(), 2);
        assert_eq!(reopened.file_tag_ids().unwrap()[&1], vec![1]);
    }

    #[test]
    fn library_db_works_on_in_memory_app_db() {
        let app_db = Arc::new(AppDb::open_in_memory(&[CORE_MIGRATIONS]).unwrap());
        let db = LibraryDb::new(app_db);

        let ids = db
            .reconcile(&[WalkedRoot {
                path: "/m".to_string(),
                excluded_dirs: Vec::new(),
                files: vec![seen("/m/a.wav", 1)],
            }])
            .unwrap();
        let file_id = ids[0][0];
        let tag = db.create_tag("Opener", Some(TAG_PALETTE[0])).unwrap();
        db.set_file_tags(&[file_id], &[tag.id], &[]).unwrap();

        assert_eq!(db.list_tags().unwrap()[0].track_count, 1);
        assert_eq!(db.file_tag_ids().unwrap()[&file_id], vec![tag.id]);
    }

    #[test]
    fn library_db_read_queries_succeed_while_a_writer_transaction_is_open() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let tmp = tempfile::tempdir().expect("tempdir");
        let app_db =
            Arc::new(AppDb::open(&tmp.path().join("library.db"), &[CORE_MIGRATIONS]).unwrap());
        let db = Arc::new(LibraryDb::new(Arc::clone(&app_db)));

        let file_id = db
            .reconcile(&[WalkedRoot {
                path: "/m".to_string(),
                excluded_dirs: Vec::new(),
                files: vec![seen("/m/a.wav", 42)],
            }])
            .unwrap()[0][0];
        let tag = db.create_tag("Deep", Some(TAG_PALETTE[2])).unwrap();
        db.set_file_tags(&[file_id], &[tag.id], &[]).unwrap();
        let record = AnalysisRecord {
            status: AnalysisStatus::Done,
            key_camelot: Some("8A".to_string()),
            bpm: Some(122.0),
            key_analyzer: "libkeyfinder-2.2.8".to_string(),
            bpm_analyzer: "tempo-cnn-fcn-onnx-2".to_string(),
            written_bpm: None,
        };
        db.store_analysis(file_id, &record, None, FillEmptyWrite::Pending)
            .unwrap();
        let pending = db.pending_fill_empty_writes().unwrap().remove(0);

        let (tx_open_send, tx_open_recv) = mpsc::channel();
        let (allow_commit_send, allow_commit_recv) = mpsc::channel();

        let writer_db = Arc::clone(&app_db);
        let writer = thread::spawn(move || {
            writer_db
                .transaction(|tx| {
                    tx.execute(
                        "INSERT INTO tags (name, name_key, colour, created_at)
                         VALUES ('Uncommitted', 'uncommitted', '#F87171', '2026-12-06T00:00:00.000Z')",
                        [],
                    )?;
                    tx_open_send.send(()).unwrap();
                    allow_commit_recv
                        .recv_timeout(Duration::from_secs(5))
                        .expect("wait for concurrent LibraryDb reads");
                    Ok::<_, AppDbError>(())
                })
                .unwrap();
        });

        tx_open_recv
            .recv_timeout(Duration::from_secs(5))
            .expect("writer opened transaction");

        let (reads_done_send, reads_done_recv) = mpsc::channel();
        let reader_lib = Arc::clone(&db);
        let pending_clone = pending.clone();
        let reader = thread::spawn(move || {
            let tags = reader_lib.list_tags().unwrap();
            let file_tags = reader_lib.file_tag_ids().unwrap();
            let analysis = reader_lib.analysis_records().unwrap();
            let pending_list = reader_lib.pending_fill_empty_writes().unwrap();
            let still_pending = reader_lib
                .holds_pending_fill_empty_write(&pending_clone)
                .unwrap();
            reads_done_send
                .send((tags, file_tags, analysis, pending_list, still_pending))
                .unwrap();
        });

        let (tags, file_tags, analysis, pending_list, still_pending) = reads_done_recv
            .recv_timeout(Duration::from_secs(5))
            .expect("LibraryDb read queries must not block behind open writer transaction");
        assert_eq!(tags.len(), 1);
        assert_eq!(tags[0].name, "Deep");
        assert_eq!(file_tags[&file_id], vec![tag.id]);
        assert_eq!(analysis[&file_id], record);
        assert_eq!(pending_list, vec![pending]);
        assert!(still_pending);

        allow_commit_send.send(()).unwrap();
        writer.join().unwrap();
        reader.join().unwrap();

        // After commit, read() observes the new custom tag.
        let tags_after = db.list_tags().unwrap();
        assert_eq!(tags_after.len(), 2);
        assert!(tags_after.iter().any(|t| t.name == "Uncommitted"));
    }

    /// A delivery record table like the sync engine's, in a scope of its own, so a test can
    /// write the delivery's bookkeeping in the same transaction as the registration.
    const DELIVERY_PROBE_SCOPE: MigrationSet<'static> = MigrationSet::new(
        "delivery_probe",
        &[Migration::sql(
            1,
            "CREATE TABLE delivery_probe (
                song_id INTEGER PRIMARY KEY,
                file_id INTEGER NOT NULL REFERENCES files (file_id)
            );",
        )],
    );

    struct RegistrationDb {
        _tmp: tempfile::TempDir,
        app_db: Arc<AppDb>,
        db: LibraryDb,
    }

    fn registration_db() -> RegistrationDb {
        let tmp = tempfile::tempdir().expect("tempdir");
        let app_db = Arc::new(
            AppDb::open(
                &tmp.path().join("library.db"),
                &[CORE_MIGRATIONS, DELIVERY_PROBE_SCOPE],
            )
            .unwrap(),
        );
        let db = LibraryDb::new(Arc::clone(&app_db));
        RegistrationDb {
            _tmp: tmp,
            app_db,
            db,
        }
    }

    fn placed(abs_path: &str, inode: u64, size_bytes: u64, mtime_ns: i64) -> SeenFile {
        SeenFile {
            abs_path: abs_path.to_string(),
            inode,
            size_bytes,
            mtime_ns,
        }
    }

    /// Every `files` row as (file ID, path, inode, size, mtime, vanished).
    fn file_rows(app_db: &AppDb) -> Vec<(i64, String, i64, i64, i64, bool)> {
        app_db
            .read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT file_id, abs_path, inode, size_bytes, mtime_ns,
                            vanished_at IS NOT NULL
                     FROM files ORDER BY file_id",
                )?;
                let rows = stmt.query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                })?;
                Ok::<_, AppDbError>(rows.collect::<Result<_, _>>()?)
            })
            .unwrap()
    }

    /// Every `file_tags` row as (file ID, tag ID, added time).
    fn file_tag_rows(app_db: &AppDb) -> Vec<(i64, i64, String)> {
        app_db
            .read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT file_id, tag_id, added_at FROM file_tags ORDER BY file_id, tag_id",
                )?;
                let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
                Ok::<_, AppDbError>(rows.collect::<Result<_, _>>()?)
            })
            .unwrap()
    }

    fn delivery_probe_rows(app_db: &AppDb) -> Vec<(i64, i64)> {
        app_db
            .read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT song_id, file_id FROM delivery_probe ORDER BY song_id")?;
                let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok::<_, AppDbError>(rows.collect::<Result<_, _>>()?)
            })
            .unwrap()
    }

    #[test]
    fn registering_a_new_file_adds_one_live_row_with_its_path_in_nfc() {
        let reg = registration_db();
        // "Café" with a combining accent, as macOS may hand a path over.
        let nfd_path = "/m/SoulseekSync/Cafe\u{301}/a.flac";

        let file_id = reg
            .db
            .register_file(&placed(nfd_path, 11, 2_000, 5))
            .unwrap();

        assert_eq!(
            file_rows(&reg.app_db),
            vec![(
                file_id,
                "/m/SoulseekSync/Caf\u{e9}/a.flac".to_string(),
                11,
                2_000,
                5,
                false
            )]
        );
    }

    #[test]
    fn registering_the_same_file_twice_gives_one_file_id_and_one_row() {
        let reg = registration_db();
        let file = placed("/m/SoulseekSync/Warmup/a.flac", 11, 2_000, 5);

        let first = reg.db.register_file(&file).unwrap();
        let second = reg.db.register_file(&file).unwrap();

        assert_eq!(first, second);
        assert_eq!(file_rows(&reg.app_db).len(), 1);
    }

    #[test]
    fn a_file_whose_inode_and_size_exceed_32_bits_keeps_them_and_relinks_after_a_move() {
        let reg = registration_db();
        let walk = |path: &str| WalkedRoot {
            path: "/m/SoulseekSync".to_string(),
            excluded_dirs: Vec::new(),
            files: vec![placed(
                path,
                5_000_000_000,
                6_000_000_000,
                1_766_000_000_123_456_789,
            )],
        };
        let old_path = "/m/SoulseekSync/Warmup/a.flac";
        let new_path = "/m/SoulseekSync/Peak/a.flac";

        let file_id = reg.db.reconcile(&[walk(old_path)]).unwrap()[0][0];
        let relinked = reg.db.reconcile(&[walk(new_path)]).unwrap()[0][0];

        assert_eq!(relinked, file_id);
        assert_eq!(
            file_rows(&reg.app_db),
            vec![(
                file_id,
                new_path.to_string(),
                5_000_000_000,
                6_000_000_000,
                1_766_000_000_123_456_789,
                false
            )]
        );
    }

    #[test]
    fn a_file_a_scan_already_gave_a_file_id_keeps_it_with_its_facts_refreshed() {
        let reg = registration_db();
        let path = "/m/SoulseekSync/Warmup/a.flac";
        let scanned = reg
            .db
            .reconcile(&[WalkedRoot {
                path: "/m/SoulseekSync".to_string(),
                excluded_dirs: Vec::new(),
                files: vec![placed(path, 11, 2_000, 5)],
            }])
            .unwrap()[0][0];
        let tag = reg.db.create_tag("Opener", None).unwrap();
        reg.db.tag_file_for_test(scanned, tag.id);

        let registered = reg.db.register_file(&placed(path, 12, 2_100, 6)).unwrap();

        assert_eq!(registered, scanned);
        assert_eq!(
            file_rows(&reg.app_db),
            vec![(scanned, path.to_string(), 12, 2_100, 6, false)]
        );
        assert_eq!(reg.db.tag_ids_for_test(scanned), vec![tag.id]);

        // The next scan keeps the same file ID too.
        let rescanned = reg
            .db
            .reconcile(&[WalkedRoot {
                path: "/m/SoulseekSync".to_string(),
                excluded_dirs: Vec::new(),
                files: vec![placed(path, 12, 2_100, 6)],
            }])
            .unwrap()[0][0];
        assert_eq!(rescanned, scanned);
    }

    #[test]
    fn a_vanished_file_at_the_path_is_parked_with_its_custom_tags_and_a_new_file_id_takes_the_path()
    {
        let reg = registration_db();
        let path = "/m/SoulseekSync/Warmup/a.mp3";
        let old = reg.db.register_file(&placed(path, 11, 2_000, 5)).unwrap();
        let tag = reg.db.create_tag("Opener", None).unwrap();
        reg.db.tag_file_for_test(old, tag.id);
        reg.db.mark_vanished(old).unwrap();

        let new = reg.db.register_file(&placed(path, 21, 9_000, 7)).unwrap();

        assert_ne!(new, old);
        assert_eq!(
            file_rows(&reg.app_db),
            vec![
                (old, format!("{path} (parked {old})"), 11, 2_000, 5, true),
                (new, path.to_string(), 21, 9_000, 7, false),
            ]
        );
        assert_eq!(reg.db.tag_ids_for_test(old), vec![tag.id]);
        assert!(reg.db.tag_ids_for_test(new).is_empty());
    }

    #[test]
    fn registration_commits_with_the_delivery_bookkeeping_of_the_same_transaction_or_not_at_all() {
        let reg = registration_db();
        let path = "/m/SoulseekSync/Warmup/a.flac";
        let old_path = "/m/SoulseekSync/Warmup/a.mp3";
        let old = reg
            .db
            .register_file(&placed(old_path, 1, 1_000, 1))
            .unwrap();
        let tag = reg.db.create_tag("Opener", None).unwrap();
        reg.db.tag_file_for_test(old, tag.id);
        let vanished = reg.db.register_file(&placed(path, 2, 1_500, 2)).unwrap();
        reg.db.mark_vanished(vanished).unwrap();
        let before = (file_rows(&reg.app_db), file_tag_rows(&reg.app_db));

        // The delivery fails after registering, parking and copying: everything rolls back.
        let aborted: Result<(), LibraryDbError> = reg.app_db.transaction(|tx| {
            let new = LibraryDb::register_file_in_tx(tx, &placed(path, 3, 9_000, 3))?;
            LibraryDb::copy_file_tags_in_tx(tx, old, new)?;
            tx.execute(
                "INSERT INTO delivery_probe (song_id, file_id) VALUES (1, ?1)",
                [new],
            )
            .map_err(sql_error("delivery probe insert failed"))?;
            Err(LibraryDbError::FileNotFound { file_id: -1 })
        });
        assert!(aborted.is_err());
        assert_eq!((file_rows(&reg.app_db), file_tag_rows(&reg.app_db)), before);
        assert!(delivery_probe_rows(&reg.app_db).is_empty());

        // The same delivery committing writes all three together.
        let new = reg
            .app_db
            .transaction(|tx| {
                let new = LibraryDb::register_file_in_tx(tx, &placed(path, 3, 9_000, 3))?;
                LibraryDb::copy_file_tags_in_tx(tx, old, new)?;
                tx.execute(
                    "INSERT INTO delivery_probe (song_id, file_id) VALUES (1, ?1)",
                    [new],
                )
                .map_err(sql_error("delivery probe insert failed"))?;
                Ok::<_, LibraryDbError>(new)
            })
            .unwrap();
        assert_eq!(delivery_probe_rows(&reg.app_db), vec![(1, new)]);
        assert_eq!(reg.db.tag_ids_for_test(new), vec![tag.id]);
        assert_eq!(reg.db.tag_ids_for_test(old), vec![tag.id]);
        assert_eq!(
            file_rows(&reg.app_db)
                .into_iter()
                .map(|r| (r.0, r.1, r.5))
                .collect::<Vec<_>>(),
            vec![
                (old, old_path.to_string(), false),
                (vanished, format!("{path} (parked {vanished})"), true),
                (new, path.to_string(), false),
            ]
        );
    }

    #[test]
    fn registering_a_relative_path_is_refused_and_writes_nothing() {
        let reg = registration_db();

        let err = reg
            .db
            .register_file(&placed("Warmup/a.flac", 1, 1, 1))
            .unwrap_err();

        assert!(
            matches!(err, LibraryDbError::PathNotAbsolute { .. }),
            "{err}"
        );
        assert!(file_rows(&reg.app_db).is_empty());
    }

    #[test]
    fn live_file_lookups_skip_vanished_and_unknown_files() {
        let reg = registration_db();
        let live_path = "/m/SoulseekSync/Caf\u{e9}/live.flac";
        let gone_path = "/m/SoulseekSync/Warmup/gone.flac";
        let live = reg
            .db
            .register_file(&placed(live_path, 1, 1_000, 4))
            .unwrap();
        let gone = reg
            .db
            .register_file(&placed(gone_path, 2, 2_000, 5))
            .unwrap();
        reg.db.mark_vanished(gone).unwrap();

        let (paths, by_path) = reg
            .app_db
            .transaction(|tx| {
                let paths = [live, gone, 999].map(|id| LibraryDb::live_file_path_in_tx(tx, id));
                let by_path = [
                    "/m/SoulseekSync/Cafe\u{301}/live.flac",
                    gone_path,
                    "/m/SoulseekSync/nowhere.flac",
                ]
                .map(|p| LibraryDb::live_file_by_path_in_tx(tx, p));
                Ok::<_, LibraryDbError>((paths, by_path))
            })
            .unwrap();

        let paths: Vec<Option<String>> = paths.into_iter().map(Result::unwrap).collect();
        assert_eq!(paths, vec![Some(live_path.to_string()), None, None]);
        let by_path: Vec<Option<LiveFile>> = by_path.into_iter().map(Result::unwrap).collect();
        assert_eq!(
            by_path,
            vec![
                Some(LiveFile {
                    file_id: live,
                    abs_path: live_path.to_string(),
                    inode: 1,
                    size_bytes: 1_000,
                    mtime_ns: 4,
                }),
                None,
                None,
            ]
        );
    }

    #[test]
    fn custom_tag_copy_adds_each_tag_once_keeps_the_source_and_a_retry_adds_nothing() {
        let reg = registration_db();
        let mp3 = reg
            .db
            .register_file(&placed("/m/d/a.mp3", 1, 1_000, 1))
            .unwrap();
        let flac = reg
            .db
            .register_file(&placed("/m/d/a.flac", 2, 9_000, 2))
            .unwrap();
        let opener = reg.db.create_tag("Opener", None).unwrap();
        let deep = reg.db.create_tag("Deep", None).unwrap();
        let peak = reg.db.create_tag("Peak", None).unwrap();
        reg.db.tag_file_for_test(mp3, opener.id);
        reg.db.tag_file_for_test(mp3, deep.id);
        // The target already has one of the source's custom tags and one of its own.
        reg.db.tag_file_for_test(flac, deep.id);
        reg.db.tag_file_for_test(flac, peak.id);
        let before = file_tag_rows(&reg.app_db);
        let added_at = |file_id: i64, tag_id: i64| {
            before
                .iter()
                .find(|r| r.0 == file_id && r.1 == tag_id)
                .map(|r| r.2.clone())
                .unwrap()
        };

        let copy = || {
            reg.app_db
                .transaction(|tx| LibraryDb::copy_file_tags_in_tx(tx, mp3, flac))
                .unwrap()
        };
        assert_eq!(copy(), 1);
        let after = file_tag_rows(&reg.app_db);
        assert_eq!(copy(), 0);

        assert_eq!(file_tag_rows(&reg.app_db), after);
        assert_eq!(
            after,
            vec![
                (mp3, opener.id, added_at(mp3, opener.id)),
                (mp3, deep.id, added_at(mp3, deep.id)),
                (flac, opener.id, added_at(mp3, opener.id)),
                (flac, deep.id, added_at(flac, deep.id)),
                (flac, peak.id, added_at(flac, peak.id)),
            ]
        );
    }

    #[test]
    fn custom_tag_copy_from_an_untagged_file_or_onto_itself_changes_nothing() {
        let reg = registration_db();
        let tagged = reg
            .db
            .register_file(&placed("/m/d/a.mp3", 1, 1_000, 1))
            .unwrap();
        let untagged = reg
            .db
            .register_file(&placed("/m/d/b.mp3", 2, 1_000, 1))
            .unwrap();
        let tag = reg.db.create_tag("Opener", None).unwrap();
        reg.db.tag_file_for_test(tagged, tag.id);
        let before = file_tag_rows(&reg.app_db);

        let copied = reg
            .app_db
            .transaction(|tx| {
                Ok::<_, LibraryDbError>((
                    LibraryDb::copy_file_tags_in_tx(tx, untagged, tagged)?,
                    LibraryDb::copy_file_tags_in_tx(tx, tagged, tagged)?,
                ))
            })
            .unwrap();

        assert_eq!(copied, (0, 0));
        assert_eq!(file_tag_rows(&reg.app_db), before);
    }

    #[test]
    fn custom_tag_copy_onto_an_unknown_file_id_is_refused() {
        let reg = registration_db();
        let tagged = reg
            .db
            .register_file(&placed("/m/d/a.mp3", 1, 1_000, 1))
            .unwrap();
        let tag = reg.db.create_tag("Opener", None).unwrap();
        reg.db.tag_file_for_test(tagged, tag.id);

        let err = reg
            .app_db
            .transaction(|tx| LibraryDb::copy_file_tags_in_tx(tx, tagged, 999))
            .unwrap_err();

        assert!(
            matches!(err, LibraryDbError::FileNotFound { file_id: 999 }),
            "{err}"
        );
        assert_eq!(file_tag_rows(&reg.app_db).len(), 1);
    }
}
