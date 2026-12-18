//! build.rs stops the build when a tarball in vendor/ does not match its recorded sha256.
//! These tests run the same check on the committed tarballs and on a changed copy.

// build.rs reads the fields these tests do not.
#[allow(dead_code)]
#[path = "../native/vendored.rs"]
mod vendored;

use std::path::Path;

fn read(tarball: &vendored::Tarball) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("vendor")
        .join(tarball.file);
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn committed_tarballs_match_their_recorded_sha256() {
    for tarball in &vendored::TARBALLS {
        assert_eq!(
            vendored::verify(tarball, &read(tarball)),
            Ok(()),
            "{}",
            tarball.file
        );
    }
}

#[test]
fn a_tarball_with_one_changed_byte_is_refused() {
    for tarball in &vendored::TARBALLS {
        let mut bytes = read(tarball);
        let middle = bytes.len() / 2;
        bytes[middle] ^= 1;
        let message = vendored::verify(tarball, &bytes).unwrap_err();
        assert!(message.contains(tarball.file), "{message}");
    }
}
