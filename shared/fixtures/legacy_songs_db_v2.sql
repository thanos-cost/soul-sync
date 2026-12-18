-- The legacy setup's songs.db schema at user_version 2, as shared/soulsync_core/db.py's
-- migrate_schema builds it. The importer's legacy fixture builder creates fixture songs.db files
-- from this file.
-- Column order follows migrate_schema: columns added by ALTER TABLE come last.

CREATE TABLE songs (
    source_id           TEXT PRIMARY KEY,
    source_type         TEXT NOT NULL DEFAULT 'youtube',
    search_mode         TEXT NOT NULL DEFAULT 'track',
    raw_title           TEXT NOT NULL,
    artist              TEXT NOT NULL,
    title               TEXT NOT NULL,
    version             TEXT,
    status              TEXT NOT NULL DEFAULT 'new',
    date_added          TEXT NOT NULL,
    date_downloaded     TEXT,
    slsk_username       TEXT,
    selected_filename   TEXT,
    selected_format     TEXT,
    selected_bitrate    INTEGER,
    date_queued         TEXT,
    local_path          TEXT,
    date_delivered      TEXT,
    stall_check_bytes   INTEGER,
    stall_check_time    TEXT,
    alt_source_count    INTEGER DEFAULT 0,
    last_search_date    TEXT,
    search_attempts     INTEGER DEFAULT 0,
    source_table_id     INTEGER,
    tracklist_json      TEXT,
    failed_peers_json   TEXT,
    delivered_path      TEXT,
    last_upgrade_check  TEXT
);

CREATE TABLE sources (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    type         TEXT NOT NULL,
    name         TEXT NOT NULL,
    config_json  TEXT NOT NULL DEFAULT '{}',
    enabled      INTEGER NOT NULL DEFAULT 1,
    date_added   TEXT NOT NULL,
    date_updated TEXT,
    deleted_at   TEXT,
    folder_name  TEXT,
    folder_key   TEXT
);

CREATE TABLE album_files (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id       TEXT NOT NULL,
    slsk_username   TEXT NOT NULL,
    filename        TEXT NOT NULL,
    size            INTEGER NOT NULL,
    extension       TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'queued',
    date_queued     TEXT NOT NULL,
    date_downloaded TEXT,
    local_path      TEXT
);

CREATE TABLE pipeline_runs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_number       INTEGER NOT NULL,
    started_at       TEXT NOT NULL,
    finished_at      TEXT,
    duration_secs    REAL,
    new_songs        INTEGER DEFAULT 0,
    downloads_queued INTEGER DEFAULT 0,
    delivered        INTEGER DEFAULT 0,
    status           TEXT NOT NULL DEFAULT 'running',
    headline         TEXT,
    headline_level   TEXT DEFAULT 'info'
);

CREATE TABLE settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE source_songs (
    song_id        TEXT NOT NULL REFERENCES songs(source_id) ON DELETE CASCADE,
    source_pk      INTEGER NOT NULL,
    status         TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'delivered', 'failed', 'missing')),
    date_added     TEXT NOT NULL,
    delivered_path TEXT,
    PRIMARY KEY (song_id, source_pk)
);

CREATE INDEX idx_songs_status ON songs(status);
CREATE INDEX idx_album_files_source_id ON album_files(source_id);
CREATE INDEX idx_album_files_status ON album_files(status);
CREATE UNIQUE INDEX idx_sources_folder_key ON sources(folder_key);
CREATE INDEX idx_songs_source_type_table ON songs(source_type, source_table_id);
CREATE INDEX idx_songs_mode_status ON songs(search_mode, status);
CREATE INDEX idx_songs_selected_filename ON songs(selected_filename);
CREATE INDEX idx_source_songs_source_pk ON source_songs(source_pk);
CREATE INDEX idx_source_songs_status ON source_songs(status);

PRAGMA user_version = 2;
