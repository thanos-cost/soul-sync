//! Index build: turns walked files and folders into the library index that read commands use.
//! Scans call it after a walk. Later disk mutations call it again on patched walk results
//! instead of walking the disk.

use std::collections::{BTreeMap, HashMap};
use std::path::{Component, PathBuf};

use super::meta_cache::CachedTrackMeta;
use super::scan::RootWalk;
use super::{
    AnalysisState, FolderNode, LibraryRoot, PlaylistSummary, Track, TrackBpm, TrackKey, ValueSource,
};
use crate::harmonic::{parse_bpm_tag, parse_key_fields};
use crate::library_db::{AnalysisRecord, AnalysisStatus};
use crate::track_id::{compute_folder_id, compute_track_id};

#[derive(Debug, Clone)]
pub(super) struct IndexedTrack {
    pub(super) track: Track,
    pub(super) abs_path: PathBuf,
    /// The file ID from the app database. Only Rust sees it.
    pub(super) file_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub(super) struct IndexedPlaylist {
    pub(super) summary: PlaylistSummary,
    pub(super) track_ids: Vec<String>,
    pub(super) abs_dir: PathBuf,
}

/// A folder of a library root, including the root itself (`rel_path` "") and empty folders.
#[derive(Debug, Clone)]
pub(super) struct IndexedFolder {
    pub(super) root_key: String,
    pub(super) rel_path: String,
    /// Path on disk, with the file system's own Unicode form.
    pub(super) abs_dir: PathBuf,
}

/// The library index: every track and playlist of both library roots.
#[derive(Debug, Default)]
pub(super) struct LibraryIndex {
    pub(super) roots: Vec<LibraryRoot>,
    /// Top-level crates and the loose tracks playlist of each root.
    pub(super) playlists_by_id: HashMap<String, IndexedPlaylist>,
    /// Folders at depth 2 or more that hold tracks, for `get_playlist` and reveal.
    pub(super) nested_playlists_by_id: HashMap<String, IndexedPlaylist>,
    pub(super) playlist_order: Vec<String>,
    pub(super) tracks_by_id: HashMap<String, IndexedTrack>,
    /// Every folder of both library roots keyed by folder ID, including empty folders,
    /// which appear only here and never as playlists.
    pub(super) folders_by_id: HashMap<String, IndexedFolder>,
    /// The stored analysis result of each file ID that has one.
    pub(super) analysis: AnalysisByFile,
}

/// The custom tag IDs of each file ID that has any, from the app database.
pub(super) type TagIdsByFile = HashMap<i64, Vec<i64>>;

/// Stored analysis results by file ID, from the app database.
pub(super) type AnalysisByFile = HashMap<i64, AnalysisRecord>;

/// What an index build reads from the app database besides the walks: the custom tags and
/// the stored analysis result of each file. Every build needs both, or tracks lose their
/// custom tags or their detected values.
#[derive(Default)]
pub(super) struct FileFacts {
    pub(super) tag_ids: TagIdsByFile,
    pub(super) analysis: AnalysisByFile,
}

impl LibraryIndex {
    /// Store a new analysis result for a file and return the fresh record of its track, or
    /// `None` when no indexed track has the file ID.
    pub(super) fn record_analysis(
        &mut self,
        file_id: i64,
        record: AnalysisRecord,
    ) -> Option<Track> {
        let track = self
            .tracks_by_id
            .values_mut()
            .find(|it| it.file_id == Some(file_id))
            .map(|it| {
                apply_analysis(&mut it.track, &record);
                it.track.clone()
            });
        self.analysis.insert(file_id, record);
        track
    }

    /// The folder tree: each library root's node, then its folders sorted by path ignoring
    /// case, in root order. Track counts come from the indexed tracks.
    pub(super) fn folder_tree(&self) -> Vec<FolderNode> {
        let mut direct: HashMap<String, usize> = HashMap::new();
        let mut total: HashMap<String, usize> = HashMap::new();
        for it in self.tracks_by_id.values() {
            let root_key = &it.track.root_key;
            let mut dir = parent_rel_dir(&it.track.rel_path);
            *direct.entry(compute_folder_id(root_key, dir)).or_insert(0) += 1;
            loop {
                *total.entry(compute_folder_id(root_key, dir)).or_insert(0) += 1;
                if dir.is_empty() {
                    break;
                }
                dir = parent_rel_dir(dir);
            }
        }

        let root_order = |key: &str| self.roots.iter().position(|r| r.key == key);
        let mut folders: Vec<(&String, &IndexedFolder)> = self.folders_by_id.iter().collect();
        folders.sort_by(|(_, a), (_, b)| {
            root_order(&a.root_key)
                .cmp(&root_order(&b.root_key))
                .then_with(|| a.rel_path.to_lowercase().cmp(&b.rel_path.to_lowercase()))
                .then_with(|| a.rel_path.cmp(&b.rel_path))
        });

        folders
            .into_iter()
            .map(|(id, folder)| {
                let is_root = folder.rel_path.is_empty();
                let name = if is_root {
                    self.roots
                        .iter()
                        .find(|r| r.key == folder.root_key)
                        .map(|r| r.label.clone())
                        .unwrap_or_else(|| folder.root_key.clone())
                } else {
                    folder
                        .rel_path
                        .rsplit('/')
                        .next()
                        .unwrap_or(&folder.rel_path)
                        .to_string()
                };
                FolderNode {
                    id: id.clone(),
                    root_key: folder.root_key.clone(),
                    parent_id: (!is_root).then(|| {
                        compute_folder_id(&folder.root_key, parent_rel_dir(&folder.rel_path))
                    }),
                    name,
                    rel_path: folder.rel_path.clone(),
                    track_count: direct.get(id).copied().unwrap_or(0),
                    total_track_count: total.get(id).copied().unwrap_or(0),
                    is_root,
                }
            })
            .collect()
    }

    /// The summary of an indexed folder as a playlist with no tracks.
    pub(super) fn empty_folder_playlist(&self, folder_id: &str) -> Option<PlaylistSummary> {
        let folder = self.folders_by_id.get(folder_id)?;
        Some(build_playlist_summary(
            folder_id.to_string(),
            folder.root_key.clone(),
            playlist_display_name(&folder.rel_path),
            folder.rel_path.clone(),
            &[],
        ))
    }
}

/// The folder part of a POSIX path relative to a library root: "" for a top-level entry.
fn parent_rel_dir(rel_path: &str) -> &str {
    rel_path
        .rsplit_once('/')
        .map(|(parent, _)| parent)
        .unwrap_or("")
}

struct RootIndex {
    playlists: Vec<IndexedPlaylist>,
    nested_playlists: Vec<IndexedPlaylist>,
    tracks: Vec<IndexedTrack>,
}

/// Build the library index from the walk of each library root, in root order, with the
/// custom tags and stored analysis result of each file.
pub(super) fn build_index(walks: &[RootWalk], facts: FileFacts) -> LibraryIndex {
    let FileFacts { tag_ids, analysis } = facts;
    let mut index = LibraryIndex {
        analysis,
        ..LibraryIndex::default()
    };

    for walk in walks {
        let root = index_root(walk, &tag_ids, &index.analysis);
        index.roots.push(LibraryRoot {
            key: walk.spec.key.clone(),
            label: walk.spec.label.clone(),
            path: walk.spec.path.to_string_lossy().into_owned(),
            available: walk.available,
            playlist_count: root.playlists.len(),
            track_count: root.tracks.len(),
        });
        for pl in root.playlists {
            index.playlists_by_id.insert(pl.summary.id.clone(), pl);
        }
        for pl in root.nested_playlists {
            index
                .nested_playlists_by_id
                .insert(pl.summary.id.clone(), pl);
        }
        for tr in root.tracks {
            index.tracks_by_id.insert(tr.track.id.clone(), tr);
        }
        for folder in &walk.folders {
            index.folders_by_id.insert(
                compute_folder_id(&walk.spec.key, &folder.rel_path),
                IndexedFolder {
                    root_key: walk.spec.key.clone(),
                    rel_path: folder.rel_path.clone(),
                    abs_dir: folder.abs_path.clone(),
                },
            );
        }
    }

    // Order top-level crates: named folders before Loose Tracks, newest updated_at first, then name
    let mut playlist_order: Vec<String> = index.playlists_by_id.keys().cloned().collect();
    playlist_order.sort_by(|a, b| {
        let pa = &index.playlists_by_id[a].summary;
        let pb = &index.playlists_by_id[b].summary;
        pa.rel_path
            .is_empty()
            .cmp(&pb.rel_path.is_empty())
            .then_with(|| pb.updated_at.cmp(&pa.updated_at))
            .then_with(|| pa.name.to_lowercase().cmp(&pb.name.to_lowercase()))
    });
    index.playlist_order = playlist_order;

    index
}

fn index_root(walk: &RootWalk, tag_ids: &TagIdsByFile, analysis: &AnalysisByFile) -> RootIndex {
    let spec = &walk.spec;

    // Group top-level playlist crates by top-level folder (`""` for loose root files),
    // matching `dashboard/library.py` exactly.
    let mut top_folders: HashMap<String, (PathBuf, Vec<IndexedTrack>)> = HashMap::new();
    // Also index every nested folder prefix (`depth >= 2`, e.g. `Crate/Artist - Album`
    // and `Crate/Artist - Album/CD1`) so `get_playlist` and `resolve_reveal_path` resolve
    // nested album folders in O(1).
    let mut nested_folders: HashMap<String, (PathBuf, Vec<Track>)> = HashMap::new();

    for file in &walk.files {
        let Ok(rel) = file.abs_path.strip_prefix(&spec.path) else {
            continue;
        };
        let rel_posix = &file.rel_path;
        let top_folder = match rel_posix.split_once('/') {
            Some((first, _)) => first.to_string(),
            None => String::new(),
        };
        let filename = rel_posix
            .rsplit('/')
            .next()
            .unwrap_or(rel_posix)
            .to_string();

        let meta = file.meta.clone();
        let mut track = Track {
            id: compute_track_id(&spec.key, rel_posix),
            root_key: spec.key.clone(),
            playlist_id: compute_folder_id(&spec.key, &top_folder),
            playlist_name: playlist_display_name(&top_folder),
            rel_path: rel_posix.clone(),
            filename,
            title: meta.title,
            artist: meta.artist,
            album: meta.album,
            track_number: meta.track_number,
            duration_secs: meta.duration_secs,
            size_bytes: file.size_bytes,
            format: meta.format,
            mime_type: meta.mime_type,
            bitrate: meta.bitrate,
            sample_rate: meta.sample_rate,
            bit_depth: meta.bit_depth,
            has_artwork: meta.has_artwork,
            lossless: meta.lossless,
            mtime_ns: file.mtime_ns,
            added_at: file.added_at.clone(),
            key: None,
            bpm: None,
            analysis: AnalysisState::Queued,
            tag_ids: Vec::new(),
        };
        let file_tag_ids = file
            .file_id
            .and_then(|id| tag_ids.get(&id))
            .map_or(&[][..], Vec::as_slice);
        let file_analysis = file.file_id.and_then(|id| analysis.get(&id));
        apply_facts(&mut track, &file.meta, file_tag_ids, file_analysis);

        // Collect real on-disk directory components from `rel.parent()` so NFD/NFC paths stay exact.
        let parent_os_parts: Vec<&std::ffi::OsStr> = rel
            .parent()
            .map(|p| {
                p.components()
                    .filter_map(|c| match c {
                        Component::Normal(os) => Some(os),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();

        let top_abs_dir = if let Some(first_os) = parent_os_parts.first() {
            spec.path.join(first_os)
        } else {
            spec.path.clone()
        };

        // Register nested album/disc folder prefixes (depth >= 2)
        if parent_os_parts.len() >= 2 {
            let nfc_parts: Vec<&str> = rel_posix.split('/').collect();
            let dir_part_count = nfc_parts.len().saturating_sub(1);
            let mut cur_abs = spec.path.join(parent_os_parts[0]);
            for depth in 2..=dir_part_count.min(parent_os_parts.len()) {
                cur_abs.push(parent_os_parts[depth - 1]);
                let nested_rel = nfc_parts[..depth].join("/");
                nested_folders
                    .entry(nested_rel)
                    .or_insert_with(|| (cur_abs.clone(), Vec::new()))
                    .1
                    .push(track.clone());
            }
        }

        top_folders
            .entry(top_folder)
            .or_insert_with(|| (top_abs_dir, Vec::new()))
            .1
            .push(IndexedTrack {
                track,
                abs_path: file.abs_path.clone(),
                file_id: file.file_id,
            });
    }

    let mut playlists = Vec::with_capacity(top_folders.len());
    let mut tracks = Vec::new();

    for (top_rel, (abs_dir, mut indexed_tracks)) in top_folders {
        indexed_tracks.sort_by_key(|a| track_sort_key(&a.track));

        let plain_tracks: Vec<Track> = indexed_tracks.iter().map(|it| it.track.clone()).collect();
        let playlist_id = compute_folder_id(&spec.key, &top_rel);
        let name = playlist_display_name(&top_rel);
        let summary =
            build_playlist_summary(playlist_id, spec.key.clone(), name, top_rel, &plain_tracks);
        let track_ids = indexed_tracks
            .iter()
            .map(|it| it.track.id.clone())
            .collect();

        playlists.push(IndexedPlaylist {
            summary,
            track_ids,
            abs_dir,
        });
        tracks.extend(indexed_tracks);
    }

    let mut nested_playlists = Vec::with_capacity(nested_folders.len());
    for (nested_rel, (abs_dir, mut nested_tracks)) in nested_folders {
        sort_tracks(&mut nested_tracks);
        let playlist_id = compute_folder_id(&spec.key, &nested_rel);
        let name = playlist_display_name(&nested_rel);
        let summary = build_playlist_summary(
            playlist_id,
            spec.key.clone(),
            name,
            nested_rel,
            &nested_tracks,
        );
        let track_ids = nested_tracks.iter().map(|t| t.id.clone()).collect();
        nested_playlists.push(IndexedPlaylist {
            summary,
            track_ids,
            abs_dir,
        });
    }

    RootIndex {
        playlists,
        nested_playlists,
        tracks,
    }
}

/// Derive the key, BPM, analysis state and custom tags a track shows. The key is the first
/// key tag that parses and the BPM is the BPM tag when it parses, both with value source
/// `tag`. A track needs analysis unless both parse. Values tags lack come from the stored
/// analysis result. `tag_ids` come from the app database.
pub(super) fn apply_facts(
    track: &mut Track,
    meta: &CachedTrackMeta,
    tag_ids: &[i64],
    analysis: Option<&AnalysisRecord>,
) {
    track.key = parse_key_fields(&meta.tag_key_raw).map(|key| TrackKey {
        camelot: key.code(),
        source: ValueSource::Tag,
    });
    track.bpm = meta
        .tag_bpm_raw
        .as_deref()
        .and_then(parse_bpm_tag)
        .map(|value| TrackBpm {
            value,
            source: ValueSource::Tag,
        });
    track.analysis = if track.key.is_some() && track.bpm.is_some() {
        AnalysisState::NotNeeded
    } else {
        AnalysisState::Queued
    };
    track.tag_ids = tag_ids.to_vec();
    if let Some(record) = analysis {
        apply_analysis(track, record);
    }
}

/// Fill the key and BPM a track lacks from tags with an analysis result, with value source
/// `analysis`, and take the result's status as the analysis state. Tag values always win.
fn apply_analysis(track: &mut Track, record: &AnalysisRecord) {
    if track.analysis == AnalysisState::NotNeeded {
        return;
    }
    if track
        .key
        .as_ref()
        .is_none_or(|k| k.source == ValueSource::Analysis)
    {
        track.key = record.key_camelot.clone().map(|camelot| TrackKey {
            camelot,
            source: ValueSource::Analysis,
        });
    }
    if track
        .bpm
        .as_ref()
        .is_none_or(|b| b.source == ValueSource::Analysis)
    {
        track.bpm = record.bpm.map(|value| TrackBpm {
            value,
            source: ValueSource::Analysis,
        });
    }
    track.analysis = match record.status {
        AnalysisStatus::Done => AnalysisState::Done,
        AnalysisStatus::Failed => AnalysisState::Failed,
        AnalysisStatus::Unsupported => AnalysisState::Unsupported,
    };
}

fn playlist_display_name(rel_dir: &str) -> String {
    if rel_dir.is_empty() {
        "Loose Tracks".to_string()
    } else {
        rel_dir.rsplit('/').next().unwrap_or(rel_dir).to_string()
    }
}

fn track_parent_dir_lower(rel_path: &str) -> String {
    match rel_path.rsplit_once('/') {
        Some((parent, _)) => parent.to_lowercase(),
        None => String::new(),
    }
}

fn track_sort_key(t: &Track) -> (String, u32, String) {
    (
        track_parent_dir_lower(&t.rel_path),
        t.track_number.unwrap_or(u32::MAX),
        t.filename.to_lowercase(),
    )
}

fn sort_tracks(tracks: &mut [Track]) {
    tracks.sort_by_key(track_sort_key);
}

fn build_playlist_summary(
    id: String,
    root_key: String,
    name: String,
    rel_path: String,
    tracks: &[Track],
) -> PlaylistSummary {
    let track_count = tracks.len();
    let mut total_duration_secs = 0.0f64;
    let mut total_size_bytes = 0u64;
    let mut lossless_count = 0usize;
    let mut updated_at: Option<String> = None;
    let mut artwork_track_ids: Vec<String> = Vec::new();
    let mut formats: BTreeMap<String, usize> = BTreeMap::new();

    for t in tracks {
        total_duration_secs += t.duration_secs;
        total_size_bytes = total_size_bytes.saturating_add(t.size_bytes);
        if t.lossless {
            lossless_count += 1;
        }
        *formats.entry(t.format.clone()).or_insert(0) += 1;
        if t.has_artwork && artwork_track_ids.len() < 4 {
            artwork_track_ids.push(t.id.clone());
        }
        if let Some(ref added) = t.added_at {
            if updated_at.as_ref().map(|u| added > u).unwrap_or(true) {
                updated_at = Some(added.clone());
            }
        }
    }

    let lossless_pct = if track_count > 0 {
        ((lossless_count as f64 / track_count as f64) * 100.0).round() as u32
    } else {
        0
    };

    PlaylistSummary {
        id,
        root_key,
        name,
        rel_path,
        track_count,
        total_duration_secs,
        total_size_bytes,
        lossless_count,
        lossless_pct,
        updated_at,
        artwork_track_ids,
        formats,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::meta_cache::CachedTrackMeta;
    use crate::library::scan::{RootWalk, WalkedFile, WalkedFolder};
    use crate::library::RootSpec;
    use crate::track_id::{compute_folder_id, compute_track_id};
    use std::path::{Path, PathBuf};

    fn root_spec(key: &str, label: &str, path: &Path) -> RootSpec {
        RootSpec {
            key: key.to_string(),
            label: label.to_string(),
            path: path.to_path_buf(),
            exclude_dir_name_ci: None,
            exclude_abs_path: None,
        }
    }

    fn walked_file(
        root: &Path,
        rel_path: &str,
        track_number: Option<u32>,
        added_at: &str,
    ) -> WalkedFile {
        WalkedFile {
            abs_path: root.join(rel_path),
            rel_path: rel_path.to_string(),
            size_bytes: 1_000,
            mtime_ns: 1,
            added_at: Some(added_at.to_string()),
            inode: 1,
            meta: CachedTrackMeta {
                title: "Title".to_string(),
                artist: "Artist".to_string(),
                album: String::new(),
                track_number,
                duration_secs: 60.0,
                format: "WAV".to_string(),
                mime_type: "audio/wav".to_string(),
                bitrate: None,
                sample_rate: Some(44_100),
                bit_depth: Some(16),
                has_artwork: false,
                lossless: true,
                tag_key_raw: Vec::new(),
                tag_bpm_raw: None,
            },
            file_id: None,
        }
    }

    fn walked_folder(root: &Path, rel_path: &str) -> WalkedFolder {
        WalkedFolder {
            abs_path: root.join(rel_path),
            rel_path: rel_path.to_string(),
        }
    }

    fn track_rel_paths(index: &LibraryIndex, playlist: &IndexedPlaylist) -> Vec<String> {
        playlist
            .track_ids
            .iter()
            .map(|id| index.tracks_by_id[id].track.rel_path.clone())
            .collect()
    }

    #[test]
    fn build_index_groups_walked_files_into_crates_nested_albums_and_ordered_tracks() {
        let dest = PathBuf::from("/music/SoulseekSync");
        let share = PathBuf::from("/music");
        let album = "Discogs/Artist - Double LP";
        let walks = vec![
            RootWalk {
                spec: root_spec("dest", "SoulseekSync", &dest),
                available: true,
                files: vec![
                    walked_file(
                        &dest,
                        "Loose Artist - Root Cut.wav",
                        None,
                        "2026-04-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        &format!("{album}/CD2/02 - Disc2 Track2.wav"),
                        Some(2),
                        "2026-01-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        &format!("{album}/CD1/02 - Disc1 Track2.wav"),
                        Some(2),
                        "2026-02-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        &format!("{album}/CD2/01 - Disc2 Track1.wav"),
                        Some(1),
                        "2026-01-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        &format!("{album}/CD1/01 - Disc1 Track1.wav"),
                        Some(1),
                        "2026-01-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        "Balearic/B - Second.wav",
                        None,
                        "2026-03-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        "Balearic/a - First.wav",
                        None,
                        "2026-01-01T00:00:00Z",
                    ),
                    walked_file(
                        &dest,
                        "Balearic/Folamour - Ono Waterfall.wav",
                        Some(1),
                        "2026-01-01T00:00:00Z",
                    ),
                ],
                folders: vec![
                    walked_folder(&dest, ""),
                    walked_folder(&dest, "Balearic"),
                    walked_folder(&dest, "Discogs"),
                    walked_folder(&dest, album),
                    walked_folder(&dest, &format!("{album}/CD1")),
                    walked_folder(&dest, &format!("{album}/CD2")),
                ],
            },
            RootWalk {
                spec: root_spec("share", "music", &share),
                available: false,
                files: Vec::new(),
                folders: Vec::new(),
            },
        ];

        let index = build_index(&walks, FileFacts::default());

        // Named crates come before Loose Tracks, newest first.
        let order: Vec<(String, String, usize, Option<String>)> = index
            .playlist_order
            .iter()
            .map(|id| {
                let s = &index.playlists_by_id[id].summary;
                (
                    s.name.clone(),
                    s.rel_path.clone(),
                    s.track_count,
                    s.updated_at.clone(),
                )
            })
            .collect();
        assert_eq!(
            order,
            vec![
                (
                    "Balearic".into(),
                    "Balearic".into(),
                    3,
                    Some("2026-03-01T00:00:00Z".into())
                ),
                (
                    "Discogs".into(),
                    "Discogs".into(),
                    4,
                    Some("2026-02-01T00:00:00Z".into())
                ),
                (
                    "Loose Tracks".into(),
                    String::new(),
                    1,
                    Some("2026-04-01T00:00:00Z".into())
                ),
            ]
        );
        assert_eq!(
            index.playlist_order,
            vec![
                compute_folder_id("dest", "Balearic"),
                compute_folder_id("dest", "Discogs"),
                compute_folder_id("dest", ""),
            ]
        );

        // Track order: parent folder, then track number, then filename ignoring case.
        let discogs = &index.playlists_by_id[&compute_folder_id("dest", "Discogs")];
        assert_eq!(
            track_rel_paths(&index, discogs),
            vec![
                format!("{album}/CD1/01 - Disc1 Track1.wav"),
                format!("{album}/CD1/02 - Disc1 Track2.wav"),
                format!("{album}/CD2/01 - Disc2 Track1.wav"),
                format!("{album}/CD2/02 - Disc2 Track2.wav"),
            ]
        );
        assert_eq!(discogs.abs_dir, dest.join("Discogs"));
        let balearic = &index.playlists_by_id[&compute_folder_id("dest", "Balearic")];
        assert_eq!(
            track_rel_paths(&index, balearic),
            vec![
                "Balearic/Folamour - Ono Waterfall.wav",
                "Balearic/a - First.wav",
                "Balearic/B - Second.wav",
            ]
        );
        let loose = &index.playlists_by_id[&compute_folder_id("dest", "")];
        assert_eq!(loose.abs_dir, dest);

        // Every folder at depth 2 or more that holds tracks is a nested playlist.
        let mut nested: Vec<(String, String, Vec<String>)> = index
            .nested_playlists_by_id
            .values()
            .map(|p| {
                (
                    p.summary.rel_path.clone(),
                    p.summary.name.clone(),
                    track_rel_paths(&index, p),
                )
            })
            .collect();
        nested.sort();
        assert_eq!(
            nested,
            vec![
                (
                    album.to_string(),
                    "Artist - Double LP".to_string(),
                    vec![
                        format!("{album}/CD1/01 - Disc1 Track1.wav"),
                        format!("{album}/CD1/02 - Disc1 Track2.wav"),
                        format!("{album}/CD2/01 - Disc2 Track1.wav"),
                        format!("{album}/CD2/02 - Disc2 Track2.wav"),
                    ],
                ),
                (
                    format!("{album}/CD1"),
                    "CD1".to_string(),
                    vec![
                        format!("{album}/CD1/01 - Disc1 Track1.wav"),
                        format!("{album}/CD1/02 - Disc1 Track2.wav"),
                    ],
                ),
                (
                    format!("{album}/CD2"),
                    "CD2".to_string(),
                    vec![
                        format!("{album}/CD2/01 - Disc2 Track1.wav"),
                        format!("{album}/CD2/02 - Disc2 Track2.wav"),
                    ],
                ),
            ]
        );
        let album_playlist = &index.nested_playlists_by_id[&compute_folder_id("dest", album)];
        assert_eq!(album_playlist.abs_dir, dest.join(album));

        // Tracks belong to their top-level crate, keyed by track ID.
        assert_eq!(index.tracks_by_id.len(), 8);
        let nested_track_rel = format!("{album}/CD1/01 - Disc1 Track1.wav");
        let nested_track = &index.tracks_by_id[&compute_track_id("dest", &nested_track_rel)];
        assert_eq!(
            nested_track.track.playlist_id,
            compute_folder_id("dest", "Discogs")
        );
        assert_eq!(nested_track.track.playlist_name, "Discogs");
        assert_eq!(nested_track.track.filename, "01 - Disc1 Track1.wav");
        assert_eq!(nested_track.abs_path, dest.join(&nested_track_rel));
        let loose_track =
            &index.tracks_by_id[&compute_track_id("dest", "Loose Artist - Root Cut.wav")];
        assert_eq!(loose_track.track.playlist_name, "Loose Tracks");

        // Roots keep spec order with per-root counts.
        let roots: Vec<(String, bool, usize, usize)> = index
            .roots
            .iter()
            .map(|r| (r.key.clone(), r.available, r.playlist_count, r.track_count))
            .collect();
        assert_eq!(
            roots,
            vec![("dest".into(), true, 3, 8), ("share".into(), false, 0, 0)]
        );
        assert_eq!(index.roots[0].label, "SoulseekSync");
        assert_eq!(index.roots[0].path, "/music/SoulseekSync");
    }
}
