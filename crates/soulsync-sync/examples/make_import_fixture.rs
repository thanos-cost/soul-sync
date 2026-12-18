//! Writes the importer's standard legacy fixture set into an empty folder.
//!
//! ```text
//! cargo run -p soulsync-sync --features test-support --example make_import_fixture -- \
//!     <empty folder> [--library-dir <path>]
//! ```
//!
//! The folder then holds `repo/.env`, `repo/data/songs.db`, `repo/data/.spotify_cache`,
//! `repo/data/textfiles/`, a dest root and a share root under `library/` (or under
//! `--library-dir`), a downloads folder `downloads/` and a prepared data folder `data-folder/`
//! whose app database records the dest root, its dest sentinel identifier and the share root.
//! Every secret value is fake. It refuses a folder that is not empty and prints the fixture's own
//! counts. Not part of the app bundle.

use std::path::PathBuf;
use std::process::ExitCode;

use soulsync_sync::importer::fixture::LegacyFixture;

const USAGE: &str = "usage: make_import_fixture <empty folder> [--library-dir <path>]";

fn parse_args(args: Vec<String>) -> Result<(PathBuf, Option<PathBuf>), String> {
    let mut folder = None;
    let mut library_dir = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--library-dir" {
            let value = args
                .next()
                .filter(|value| !value.trim().is_empty())
                .ok_or("--library-dir needs a path")?;
            if library_dir.replace(PathBuf::from(value)).is_some() {
                return Err("--library-dir was given twice".to_string());
            }
        } else if arg.starts_with('-') {
            return Err(format!("unknown argument {arg:?}"));
        } else if folder.replace(PathBuf::from(arg)).is_some() {
            return Err("give one folder".to_string());
        }
    }
    let folder = folder.ok_or("the folder is required")?;
    Ok((folder, library_dir))
}

fn main() -> ExitCode {
    let (folder, library_dir) = match parse_args(std::env::args().skip(1).collect()) {
        Ok(parsed) => parsed,
        Err(message) => {
            eprintln!("make_import_fixture: {message}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match LegacyFixture::standard(&folder, library_dir.as_deref()) {
        Ok((fixture, counts)) => {
            let layout = fixture.layout();
            println!(
                "standard import fixture written to {}",
                layout.folder.display()
            );
            println!("songs.db: {}", layout.songs_db.display());
            println!(".env: {}", layout.env_file.display());
            println!(".spotify_cache: {}", layout.spotify_cache.display());
            println!("dest root: {}", layout.dest_root.display());
            println!("share root: {}", layout.share_root.display());
            println!("data folder: {}", layout.data_folder.display());
            println!("{counts}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("make_import_fixture: {err}");
            ExitCode::FAILURE
        }
    }
}
