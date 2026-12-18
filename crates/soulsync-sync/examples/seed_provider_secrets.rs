//! Copies provider secrets into a test data folder's `secrets.json`.
//!
//! ```text
//! cargo run -p soulsync-sync --example seed_provider_secrets -- \
//!     --require-no-soulseek --data-dir <dir> [--env-file <path>] [--spotify-cache <path>]
//! ```
//!
//! A thin wrapper over [`soulsync_sync::provider_seed`]: the desktop app never calls it and it is
//! not part of the app bundle. It prints the secret file's path and which keys it set, never a
//! value.

use std::process::ExitCode;

use soulsync_sync::provider_seed::{parse_seed_args, seed_provider_secrets, SEED_USAGE};

fn main() -> ExitCode {
    let options = match parse_seed_args(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(err) => {
            eprintln!("{err}\n{SEED_USAGE}");
            return ExitCode::from(2);
        }
    };
    match seed_provider_secrets(&options) {
        Ok(report) => {
            print!("{report}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}
