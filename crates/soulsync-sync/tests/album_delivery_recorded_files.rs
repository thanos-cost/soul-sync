//! Album delivery copies and deletes only the files the album's own `album_files` rows name.
//!
//! slskd puts every finished file at `<downloads>/<last remote folder>/<file>`, so two albums
//! whose remote folders share their last name share one staging folder. The seam:
//! `DeliveryService` over a temp dest root, a temp staging folder and a temp `AppDb`
//! (`delivery_support::Env`). Each test asserts the exact file list of every library album folder
//! and of the staging folder afterwards.

mod delivery_support;

use std::fs;
use std::path::{Path, PathBuf};

use delivery_support::{audio, Env};
use soulsync_sync::songs::{AlbumFileRecord, SearchMode, SongId, SongStatus};

/// Every file under `dir` as a sorted relative path. A missing folder lists nothing.
fn tree(dir: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.push(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|name| (*name).to_string()).collect()
}

/// One album whose remote folder is `@@<peer>\Music\<artist>\Greatest Hits`: slskd stages every
/// file of it in `<staging>/Greatest Hits`.
struct GreatestHits {
    song: SongId,
    artist: &'static str,
    /// `(staged file name, bytes)`. The staged name differs from the track name only when slskd
    /// added a collision suffix.
    files: Vec<(String, Vec<u8>)>,
    records: Vec<AlbumFileRecord>,
}

impl GreatestHits {
    fn start_song(env: &Env, song: SongId, artist: &'static str, tracks: &[(&str, u8)]) -> Self {
        let files: Vec<(String, Vec<u8>)> = tracks
            .iter()
            .map(|(name, tag)| ((*name).to_string(), audio(*tag, 3000 + usize::from(*tag))))
            .collect();
        let rows: Vec<(String, u64)> = files
            .iter()
            .map(|(name, bytes)| (name.clone(), bytes.len() as u64))
            .collect();
        let records = env.start_album_download(
            &song,
            &format!("peer {artist}"),
            &format!("{artist}\\Greatest Hits"),
            &rows,
        );
        Self {
            song,
            artist,
            files,
            records,
        }
    }

    fn folder(env: &Env) -> PathBuf {
        env.staging.join("Greatest Hits")
    }

    /// slskd moves track `index` into the shared folder under `staged_name`.
    fn finish_as(&mut self, env: &Env, index: usize, staged_name: &str) -> PathBuf {
        let bytes = self.files[index].1.clone();
        let path = env.stage(&format!("Greatest Hits/{staged_name}"), &bytes);
        env.finish_album_file(&self.records[index], &path);
        path
    }

    fn finish(&mut self, env: &Env, index: usize) -> PathBuf {
        let name = self.files[index].0.clone();
        self.finish_as(env, index, &name)
    }

    /// Every file finished: the poller marks the album downloaded at the shared folder.
    fn downloaded(&self, env: &Env) {
        env.lifecycle
            .mark_downloaded(&self.song, Some(Self::folder(env).to_str().unwrap()))
            .expect("album downloaded");
    }

    fn library(&self, env: &Env) -> PathBuf {
        env.dest
            .join("Albums")
            .join(format!("{} - Greatest Hits", self.artist))
    }

    /// The library album folder holds exactly this album's tracks, byte for byte.
    fn assert_delivered_whole(&self, env: &Env, label: &str) {
        let folder = self.library(env);
        let expected: Vec<String> = {
            let mut list: Vec<String> = self.files.iter().map(|(name, _)| name.clone()).collect();
            list.sort();
            list
        };
        assert_eq!(tree(&folder), expected, "{label}: {}", self.artist);
        for (name, bytes) in &self.files {
            assert_eq!(
                &fs::read(folder.join(name)).unwrap(),
                bytes,
                "{label}: {name}"
            );
        }
        assert_eq!(
            env.song_record(&self.song).status,
            SongStatus::Delivered,
            "{label}"
        );
    }
}

const AUTECHRE: &[(&str, u8)] = &[("01 - Foil.flac", 1), ("02 - Montreal.flac", 2)];
const SEEFEEL: &[(&str, u8)] = &[("01 - Climactic Phase.flac", 3), ("02 - Plainsong.flac", 4)];

/// The first album is delivered while the second still downloads into the same staging folder,
/// then the second is delivered. Run in both orders.
#[tokio::test]
async fn two_albums_of_one_title_each_deliver_only_their_own_tracks_in_both_orders() {
    for first_is_autechre in [true, false] {
        let label = if first_is_autechre {
            "Autechre first"
        } else {
            "Seefeel first"
        };
        let env = Env::new();
        let albums = env.source_with_mode("Albums", SearchMode::Album).await;
        let (first_spec, second_spec) = if first_is_autechre {
            (("au", "Autechre", AUTECHRE), ("se", "Seefeel", SEEFEEL))
        } else {
            (("se", "Seefeel", SEEFEEL), ("au", "Autechre", AUTECHRE))
        };
        let first_song = env.song_with_mode(
            first_spec.0,
            first_spec.1,
            "Greatest Hits",
            SearchMode::Album,
            &[albums],
        );
        let second_song = env.song_with_mode(
            second_spec.0,
            second_spec.1,
            "Greatest Hits",
            SearchMode::Album,
            &[albums],
        );
        let mut first = GreatestHits::start_song(&env, first_song, first_spec.1, first_spec.2);
        let mut second = GreatestHits::start_song(&env, second_song, second_spec.1, second_spec.2);
        first.finish(&env, 0);
        second.finish(&env, 0);
        first.finish(&env, 1);
        first.downloaded(&env);

        env.deliver().await;

        first.assert_delivered_whole(&env, label);
        assert_eq!(tree(&second.library(&env)), Vec::<String>::new(), "{label}");
        assert_eq!(
            tree(&GreatestHits::folder(&env)),
            names(&[second.files[0].0.as_str()]),
            "{label}: the second album's finished track stays in staging"
        );
        assert_eq!(
            env.song_record(&second.song).status,
            SongStatus::Downloading,
            "{label}"
        );

        second.finish(&env, 1);
        second.downloaded(&env);
        env.deliver().await;

        first.assert_delivered_whole(&env, label);
        second.assert_delivered_whole(&env, label);
        assert!(
            !GreatestHits::folder(&env).exists(),
            "{label}: staging folder removed once empty"
        );
        assert_eq!(tree(&env.staging), Vec::<String>::new(), "{label}");
    }
}

/// Both albums are downloaded when one batch runs.
#[tokio::test]
async fn two_albums_of_one_title_downloaded_together_each_deliver_only_their_own_tracks() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let au = env.song_with_mode(
        "au",
        "Autechre",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let se = env.song_with_mode(
        "se",
        "Seefeel",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let mut autechre = GreatestHits::start_song(&env, au, "Autechre", AUTECHRE);
    let mut seefeel = GreatestHits::start_song(&env, se, "Seefeel", SEEFEEL);
    for index in 0..2 {
        autechre.finish(&env, index);
        seefeel.finish(&env, index);
    }
    autechre.downloaded(&env);
    seefeel.downloaded(&env);

    env.deliver().await;

    autechre.assert_delivered_whole(&env, "one batch");
    seefeel.assert_delivered_whole(&env, "one batch");
    assert_eq!(tree(&env.staging), Vec::<String>::new());
}

/// Both albums hold "01 - Intro.flac". slskd never replaces a file, so the second one finished
/// lands as `01 - Intro_<ticks>.flac` (`FileService.cs:558-569` at 0.26.2). Each album gets its
/// own intro under the track's own name.
#[tokio::test]
async fn two_albums_of_one_title_with_a_shared_track_name_each_deliver_their_own_file() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let au = env.song_with_mode(
        "au",
        "Autechre",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let se = env.song_with_mode(
        "se",
        "Seefeel",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let mut autechre = GreatestHits::start_song(
        &env,
        au,
        "Autechre",
        &[("01 - Intro.flac", 1), ("02 - Montreal.flac", 2)],
    );
    let mut seefeel = GreatestHits::start_song(
        &env,
        se,
        "Seefeel",
        &[("01 - Intro.flac", 3), ("02 - Plainsong.flac", 4)],
    );
    autechre.finish(&env, 0);
    autechre.finish(&env, 1);
    seefeel.finish_as(&env, 0, "01 - Intro_638687133210000000.flac");
    seefeel.finish(&env, 1);
    autechre.downloaded(&env);
    seefeel.downloaded(&env);

    env.deliver().await;

    autechre.assert_delivered_whole(&env, "shared name");
    seefeel.assert_delivered_whole(&env, "shared name");
    assert_eq!(tree(&env.staging), Vec::<String>::new());
}

/// The first album's only source is deleted while the second still downloads into the same
/// staging folder. The first album keeps its staged files and its status, and delivering the
/// second takes none of them.
#[tokio::test]
async fn an_album_of_a_deleted_source_keeps_its_files_in_a_shared_staging_folder_while_the_other_is_delivered(
) {
    let env = Env::new();
    let gone = env.source_with_mode("Gone Albums", SearchMode::Album).await;
    let kept = env.source_with_mode("Albums", SearchMode::Album).await;
    let au = env.song_with_mode(
        "au",
        "Autechre",
        "Greatest Hits",
        SearchMode::Album,
        &[gone],
    );
    let se = env.song_with_mode("se", "Seefeel", "Greatest Hits", SearchMode::Album, &[kept]);
    let mut autechre = GreatestHits::start_song(&env, au, "Autechre", AUTECHRE);
    let mut seefeel = GreatestHits::start_song(&env, se, "Seefeel", SEEFEEL);
    autechre.finish(&env, 0);
    seefeel.finish(&env, 0);
    autechre.finish(&env, 1);
    autechre.downloaded(&env);
    env.sources.delete_source(gone).expect("delete source");

    env.deliver().await;

    assert_eq!(
        env.song_record(&autechre.song).status,
        SongStatus::Downloaded
    );
    assert_eq!(tree(&env.dest.join("Gone Albums")), Vec::<String>::new());
    assert_eq!(
        tree(&GreatestHits::folder(&env)),
        names(&[
            "01 - Climactic Phase.flac",
            "01 - Foil.flac",
            "02 - Montreal.flac"
        ]),
        "every staged file stays"
    );

    seefeel.finish(&env, 1);
    seefeel.downloaded(&env);
    env.deliver().await;

    seefeel.assert_delivered_whole(&env, "beside a kept album");
    assert_eq!(
        env.song_record(&autechre.song).status,
        SongStatus::Downloaded
    );
    assert_eq!(
        tree(&GreatestHits::folder(&env)),
        names(&["01 - Foil.flac", "02 - Montreal.flac"]),
        "the kept album's files stay in staging"
    );
}

/// A file no `album_files` row of the album names is neither copied nor deleted, whether it is
/// audio or not, and the staging folder stays while it holds that file.
#[tokio::test]
async fn files_no_record_of_the_album_names_are_never_copied_or_deleted() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let au = env.song_with_mode(
        "au",
        "Autechre",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let mut autechre = GreatestHits::start_song(&env, au, "Autechre", AUTECHRE);
    autechre.finish(&env, 0);
    autechre.finish(&env, 1);
    let stranger = env.stage("Greatest Hits/99 - Not In This Album.flac", &audio(9, 900));
    let cover = env.stage("Greatest Hits/cover.jpg", &audio(8, 100));
    autechre.downloaded(&env);

    env.deliver().await;

    autechre.assert_delivered_whole(&env, "strangers");
    assert_eq!(
        tree(&GreatestHits::folder(&env)),
        names(&["99 - Not In This Album.flac", "cover.jpg"])
    );
    assert_eq!(fs::read(&stranger).unwrap(), audio(9, 900));
    assert_eq!(fs::read(&cover).unwrap(), audio(8, 100));
}

/// A recorded album file that is gone sends the album back to `new` even when another album's
/// file sits in the folder, and nothing is copied or deleted.
#[tokio::test]
async fn a_recorded_album_file_that_is_gone_is_missing_even_beside_another_albums_files() {
    let env = Env::new();
    let albums = env.source_with_mode("Albums", SearchMode::Album).await;
    let au = env.song_with_mode(
        "au",
        "Autechre",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let se = env.song_with_mode(
        "se",
        "Seefeel",
        "Greatest Hits",
        SearchMode::Album,
        &[albums],
    );
    let mut autechre = GreatestHits::start_song(&env, au, "Autechre", AUTECHRE);
    let mut seefeel = GreatestHits::start_song(&env, se, "Seefeel", SEEFEEL);
    let gone = autechre.finish(&env, 0);
    autechre.finish(&env, 1);
    seefeel.finish(&env, 0);
    autechre.downloaded(&env);
    fs::remove_file(&gone).unwrap();

    env.deliver().await;

    assert_eq!(env.song_record(&autechre.song).status, SongStatus::New);
    assert_eq!(tree(&autechre.library(&env)), Vec::<String>::new());
    assert_eq!(
        tree(&GreatestHits::folder(&env)),
        names(&["01 - Climactic Phase.flac", "02 - Montreal.flac"])
    );
}
