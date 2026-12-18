//! Metadata cache: probed tag metadata in `library_cache.db`, keyed by library root,
//! relative path, size and mtime, so a scan reads tags only for new or changed files.
//! This module owns the database's schema version in `PRAGMA user_version`.

use std::collections::HashMap;
use std::path::Path;

use rusqlite::{params, Connection, ToSql, TransactionBehavior};

#[derive(Debug, Clone)]
pub(super) struct CachedTrackMeta {
    pub(super) title: String,
    pub(super) artist: String,
    pub(super) album: String,
    pub(super) track_number: Option<u32>,
    pub(super) duration_secs: f64,
    pub(super) format: String,
    pub(super) mime_type: String,
    pub(super) bitrate: Option<u32>,
    pub(super) sample_rate: Option<u32>,
    pub(super) bit_depth: Option<u32>,
    pub(super) has_artwork: bool,
    pub(super) lossless: bool,
    /// Non-empty key tag values in priority order, as raw text.
    pub(super) tag_key_raw: Vec<String>,
    /// The first non-empty BPM tag value, as raw text.
    pub(super) tag_bpm_raw: Option<String>,
}

/// `(rel_path, size_bytes, mtime_ns)` inside one library root.
pub(super) type MetaCacheKey = (String, u64, i64);

fn open_meta_cache_conn(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open(db_path).map_err(|e| format!("cache db open failed: {e}"))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA busy_timeout = 5000;",
    )
    .map_err(|e| format!("cache db pragma failed: {e}"))?;
    Ok(conn)
}

/// Version 1 added `tag_key_raw` and `tag_bpm_raw` to `track_meta_cache`.
const CACHE_SCHEMA_VERSION: i64 = 1;

/// Create the metadata cache table, or rebuild it when the database predates
/// `CACHE_SCHEMA_VERSION`. Rebuilding drops cached metadata only, so the next scan probes
/// every file once. `waveform_cache` is left alone.
pub(super) fn init_meta_cache_db(db_path: &Path) -> Result<(), String> {
    let mut conn = open_meta_cache_conn(db_path)?;
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(|e| format!("cache db version read failed: {e}"))?;
    let tx = conn
        .transaction()
        .map_err(|e| format!("cache db transaction failed: {e}"))?;
    if version < CACHE_SCHEMA_VERSION {
        tx.execute_batch(&format!(
            "DROP TABLE IF EXISTS track_meta_cache;
             PRAGMA user_version = {CACHE_SCHEMA_VERSION};"
        ))
        .map_err(|e| format!("track_meta_cache migration failed: {e}"))?;
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS track_meta_cache (
            root_key TEXT NOT NULL,
            rel_path TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            title TEXT NOT NULL,
            artist TEXT NOT NULL,
            album TEXT NOT NULL,
            track_number INTEGER,
            duration_secs REAL NOT NULL,
            format TEXT NOT NULL,
            mime_type TEXT NOT NULL,
            bitrate INTEGER,
            sample_rate INTEGER,
            bit_depth INTEGER,
            has_artwork INTEGER NOT NULL,
            lossless INTEGER NOT NULL,
            tag_key_raw TEXT NOT NULL,
            tag_bpm_raw TEXT,
            PRIMARY KEY (root_key, rel_path, size_bytes, mtime_ns)
        );",
    )
    .map_err(|e| format!("track_meta_cache init failed: {e}"))?;
    tx.commit()
        .map_err(|e| format!("cache db commit failed: {e}"))
}

pub(super) fn load_root_meta_cache(
    db_path: &Path,
    root_key: &str,
) -> HashMap<MetaCacheKey, CachedTrackMeta> {
    let mut map = HashMap::new();
    let Ok(conn) = open_meta_cache_conn(db_path) else {
        return map;
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT rel_path, size_bytes, mtime_ns, title, artist, album, track_number,
                duration_secs, format, mime_type, bitrate, sample_rate, bit_depth,
                has_artwork, lossless, tag_key_raw, tag_bpm_raw
         FROM track_meta_cache
         WHERE root_key = ?1",
    ) else {
        return map;
    };

    let rows = stmt.query_map(params![root_key], |row| {
        let rel_path: String = row.get(0)?;
        let size_bytes: i64 = row.get(1)?;
        let mtime_ns: i64 = row.get(2)?;
        let meta = CachedTrackMeta {
            title: row.get(3)?,
            artist: row.get(4)?,
            album: row.get(5)?,
            track_number: row.get::<_, Option<u32>>(6)?,
            duration_secs: row.get(7)?,
            format: row.get(8)?,
            mime_type: row.get(9)?,
            bitrate: row.get::<_, Option<u32>>(10)?,
            sample_rate: row.get::<_, Option<u32>>(11)?,
            bit_depth: row.get::<_, Option<u32>>(12)?,
            has_artwork: row.get::<_, i64>(13)? != 0,
            lossless: row.get::<_, i64>(14)? != 0,
            tag_key_raw: serde_json::from_str(&row.get::<_, String>(15)?).unwrap_or_default(),
            tag_bpm_raw: row.get(16)?,
        };
        Ok(((rel_path, size_bytes.max(0) as u64, mtime_ns), meta))
    });

    if let Ok(iter) = rows {
        for item in iter.flatten() {
            map.insert(item.0, item.1);
        }
    }
    map
}

pub(super) fn save_root_meta_cache_batch(
    db_path: &Path,
    root_key: &str,
    entries: &[(MetaCacheKey, CachedTrackMeta)],
) {
    if entries.is_empty() {
        return;
    }
    let Ok(mut conn) = open_meta_cache_conn(db_path) else {
        return;
    };
    let Ok(tx) = conn.transaction() else {
        return;
    };
    {
        let Ok(mut stmt) = tx.prepare(
            "INSERT INTO track_meta_cache (
                root_key, rel_path, size_bytes, mtime_ns,
                title, artist, album, track_number,
                duration_secs, format, mime_type,
                bitrate, sample_rate, bit_depth,
                has_artwork, lossless, tag_key_raw, tag_bpm_raw
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
             ON CONFLICT(root_key, rel_path, size_bytes, mtime_ns) DO NOTHING",
        ) else {
            return;
        };

        for ((rel_path, size_bytes, mtime_ns), meta) in entries {
            let _ = stmt.execute(params![
                root_key,
                rel_path,
                *size_bytes as i64,
                mtime_ns,
                meta.title,
                meta.artist,
                meta.album,
                meta.track_number,
                meta.duration_secs,
                meta.format,
                meta.mime_type,
                meta.bitrate,
                meta.sample_rate,
                meta.bit_depth,
                if meta.has_artwork { 1i64 } else { 0i64 },
                if meta.lossless { 1i64 } else { 0i64 },
                serde_json::to_string(&meta.tag_key_raw).unwrap_or_else(|_| "[]".to_string()),
                meta.tag_bpm_raw,
            ]);
        }
    }
    let _ = tx.commit();
}

/// Copy cached metadata rows to their new keys with `copy`, which selects the key columns
/// followed by the value columns, and take over a row already holding a new key. Then delete
/// the rows at their old keys with `delete`, in one transaction.
fn move_meta_rows(
    db_path: &Path,
    (copy, copy_params): (&str, &[&dyn ToSql]),
    (delete, delete_params): (&str, &[&dyn ToSql]),
) -> Result<(), String> {
    const VALUES: &str = "title, artist, album, track_number, duration_secs, format, mime_type,
        bitrate, sample_rate, bit_depth, has_artwork, lossless, tag_key_raw, tag_bpm_raw";
    let updates = VALUES
        .split(',')
        .map(|column| format!("{0} = excluded.{0}", column.trim()))
        .collect::<Vec<_>>()
        .join(", ");
    let err = |e: rusqlite::Error| format!("metadata cache re-key failed: {e}");
    let mut conn = open_meta_cache_conn(db_path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(err)?;
    let copy = format!(
        "INSERT INTO track_meta_cache (root_key, rel_path, size_bytes, mtime_ns, {VALUES})
         {copy}
         ON CONFLICT (root_key, rel_path, size_bytes, mtime_ns) DO UPDATE SET {updates}"
    );
    tx.execute(&copy, copy_params).map_err(err)?;
    tx.execute(delete, delete_params).map_err(err)?;
    tx.commit().map_err(err)
}

/// Move cached metadata rows of the files under folder `old_dir` to the same place under
/// `new_dir`, after a folder rename. Both are NFC paths relative to the library root.
pub(super) fn rekey_meta_rows(
    db_path: &Path,
    root_key: &str,
    old_dir: &str,
    new_dir: &str,
) -> Result<(), String> {
    if old_dir == new_dir {
        return Ok(());
    }
    move_meta_rows(
        db_path,
        (
            "SELECT root_key, ?3 || substr(rel_path, length(?2) + 1), size_bytes, mtime_ns,
                    title, artist, album, track_number, duration_secs, format, mime_type,
                    bitrate, sample_rate, bit_depth, has_artwork, lossless, tag_key_raw,
                    tag_bpm_raw
             FROM track_meta_cache
             WHERE root_key = ?1 AND substr(rel_path, 1, length(?2) + 1) = ?2 || '/'",
            params![root_key, old_dir, new_dir],
        ),
        (
            "DELETE FROM track_meta_cache
             WHERE root_key = ?1 AND substr(rel_path, 1, length(?2) + 1) = ?2 || '/'",
            params![root_key, old_dir],
        ),
    )
}

/// Move the cached metadata row of one file to its new library root and relative path,
/// after a track move.
pub(super) fn rekey_meta_row(
    db_path: &Path,
    (old_root, old_rel): (&str, &str),
    (new_root, new_rel): (&str, &str),
) -> Result<(), String> {
    if (old_root, old_rel) == (new_root, new_rel) {
        return Ok(());
    }
    move_meta_rows(
        db_path,
        (
            "SELECT ?3, ?4, size_bytes, mtime_ns,
                    title, artist, album, track_number, duration_secs, format, mime_type,
                    bitrate, sample_rate, bit_depth, has_artwork, lossless, tag_key_raw,
                    tag_bpm_raw
             FROM track_meta_cache
             WHERE root_key = ?1 AND rel_path = ?2",
            params![old_root, old_rel, new_root, new_rel],
        ),
        (
            "DELETE FROM track_meta_cache WHERE root_key = ?1 AND rel_path = ?2",
            params![old_root, old_rel],
        ),
    )
}

/// Replace a file's cached metadata rows with one keyed by the size and mtime it has after a
/// fill-empty write, holding `meta`, which carries the key and BPM tag text the write put in.
/// The file's other metadata stays as it was cached, so the file is not probed again.
pub(super) fn replace_meta_row_after_fill_empty_write(
    db_path: &Path,
    root_key: &str,
    key: &MetaCacheKey,
    meta: &CachedTrackMeta,
) -> Result<(), String> {
    let conn = open_meta_cache_conn(db_path)?;
    conn.execute(
        "DELETE FROM track_meta_cache WHERE root_key = ?1 AND rel_path = ?2",
        params![root_key, key.0],
    )
    .map_err(|e| format!("metadata cache update failed: {e}"))?;
    drop(conn);
    save_root_meta_cache_batch(db_path, root_key, &[(key.clone(), meta.clone())]);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(title: &str) -> CachedTrackMeta {
        CachedTrackMeta {
            title: title.to_string(),
            artist: "Artist".to_string(),
            album: String::new(),
            track_number: None,
            duration_secs: 1.0,
            format: "WAV".to_string(),
            mime_type: "audio/wav".to_string(),
            bitrate: None,
            sample_rate: Some(44_100),
            bit_depth: Some(16),
            has_artwork: false,
            lossless: true,
            tag_key_raw: vec!["8A".to_string()],
            tag_bpm_raw: Some("123".to_string()),
        }
    }

    /// The cached title of each row of library root `root_key`, keyed by path.
    fn titles(db: &Path, root_key: &str) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = load_root_meta_cache(db, root_key)
            .into_iter()
            .map(|((rel, _, _), m)| (rel, m.title))
            .collect();
        out.sort();
        out
    }

    #[test]
    fn re_keying_metadata_rows_replaces_a_stale_row_at_the_new_key() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("cache.db");
        init_meta_cache_db(&db).unwrap();
        let rows = [
            (("Warmup/a.wav".to_string(), 10, 1), meta("Moved")),
            (("Early/a.wav".to_string(), 10, 1), meta("Stale")),
            (("Warmupper/b.wav".to_string(), 10, 1), meta("Other")),
            (("Peak/a.wav".to_string(), 10, 1), meta("Stale peak")),
        ];
        save_root_meta_cache_batch(&db, "dest", &rows);

        rekey_meta_rows(&db, "dest", "Warmup", "Early").unwrap();
        assert_eq!(
            titles(&db, "dest"),
            vec![
                ("Early/a.wav".to_string(), "Moved".to_string()),
                ("Peak/a.wav".to_string(), "Stale peak".to_string()),
                ("Warmupper/b.wav".to_string(), "Other".to_string()),
            ]
        );
        let moved = &load_root_meta_cache(&db, "dest")[&("Early/a.wav".to_string(), 10, 1)];
        assert_eq!(moved.tag_key_raw, vec!["8A".to_string()]);
        assert_eq!(moved.tag_bpm_raw.as_deref(), Some("123"));

        rekey_meta_row(&db, ("dest", "Early/a.wav"), ("dest", "Peak/a.wav")).unwrap();
        assert_eq!(
            titles(&db, "dest"),
            vec![
                ("Peak/a.wav".to_string(), "Moved".to_string()),
                ("Warmupper/b.wav".to_string(), "Other".to_string()),
            ]
        );
        rekey_meta_row(&db, ("dest", "Peak/a.wav"), ("share", "a.wav")).unwrap();
        assert_eq!(
            titles(&db, "share"),
            vec![("a.wav".to_string(), "Moved".to_string())]
        );
        assert_eq!(titles(&db, "dest").len(), 1);
    }
}
