use soulsync_core::app_db::{AppDb, AppDbError};
use soulsync_core::core_migrations;
use soulsync_sync::sync_migrations;

#[test]
fn probe_owner_copy_migrates() {
    let Ok(path) = std::env::var("PROBE_DB") else { return };
    let db = AppDb::open(std::path::Path::new(&path), &[core_migrations(), sync_migrations()]).expect("open+migrate");
    let out: Vec<String> = db.read(|conn| {
        let mut st = conn.prepare("SELECT scope||':'||MAX(version) FROM schema_migrations GROUP BY scope")?;
        let mut v: Vec<String> = st.query_map([], |r| r.get(0))?.collect::<Result<_,_>>()?;
        let mut st = conn.prepare("SELECT id||'|'||status||'|'||retry_count||'|'||IFNULL(date_failed,'NULL') FROM album_files")?;
        v.extend(st.query_map([], |r| r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?);
        let fk: i64 = conn.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| r.get(0))?;
        v.push(format!("fk_violations={fk}"));
        let ic: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        v.push(format!("integrity={ic}"));
        Ok::<_, AppDbError>(v)
    }).expect("read");
    for l in out { println!("{l}"); }
}

#[test]
fn probe_v3_build_refuses_v4() {
    use soulsync_core::app_db::{Migration, MigrationSet};
    let Ok(path) = std::env::var("PROBE_DB") else { return };
    const V3: &[Migration] = &[Migration::sql(1, ""), Migration::sql(2, ""), Migration::sql(3, "")];
    let res = AppDb::open(std::path::Path::new(&path), &[core_migrations(), MigrationSet::new(soulsync_sync::SYNC_SCOPE, V3)]);
    println!("PROBE v3 open: {:?}", res.err().map(|e| e.to_string()));
}

#[test]
fn probe_source_pages_on_owner_copy() {
    use std::sync::Arc;
    use soulsync_sync::songs::{SongStore, SourcePk, SourceSongsQuery};
    let Ok(path) = std::env::var("PROBE_DB") else { return };
    let db = Arc::new(AppDb::open(std::path::Path::new(&path), &[core_migrations(), sync_migrations()]).expect("open"));
    let ids: Vec<i64> = db.read(|c| { let mut s = c.prepare("SELECT id FROM sources")?; let v = s.query_map([], |r| r.get(0))?.collect::<Result<Vec<i64>,_>>()?; Ok::<_, AppDbError>(v) }).unwrap();
    let store = SongStore::new(Arc::clone(&db));
    for id in ids {
        let mut q = SourceSongsQuery::default();
        q.per_page = 10_000;
        match store.get_source_songs(SourcePk::new(id).unwrap(), &q) {
            Ok(p) => {
                let notes: Vec<_> = p.songs.iter().filter_map(|s| s.status_note.clone().map(|n| (s.song_id.to_string(), n))).collect();
                println!("PROBE source {id}: {} songs, {} notes", p.songs.len(), notes.len());
                for n in notes.iter().take(5) { println!("PROBE   {n:?}"); }
            }
            Err(e) => println!("PROBE source {id}: ERROR {e}"),
        }
    }
}
