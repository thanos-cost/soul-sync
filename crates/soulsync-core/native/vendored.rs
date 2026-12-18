//! The source tarballs in vendor/ and their sha256 values.
//! build.rs checks each tarball before it unpacks it,
//! and tests/vendored_tarballs.rs runs the same check.

use sha2::{Digest, Sha256};

pub struct Tarball {
    /// The file name in vendor/.
    pub file: &'static str,
    /// The folder the tarball unpacks into.
    pub dir: &'static str,
    pub sha256: &'static str,
}

pub const KEYFINDER: Tarball = Tarball {
    file: "libkeyfinder-2.2.8.tar.gz",
    dir: "libkeyfinder-2.2.8",
    sha256: "a54fc6c5ff435bb4b447f175bc97f9081fb5abf0edd5d125e6f5215c8fff4d11",
};

pub const FFTW: Tarball = Tarball {
    file: "fftw-3.3.10.tar.gz",
    dir: "fftw-3.3.10",
    sha256: "56c932549852cddcfafdab3820b0200c7742675be92179e59e6215b340e26467",
};

pub const TARBALLS: [Tarball; 2] = [KEYFINDER, FFTW];

/// `Err` names the tarball and both hashes when `bytes` do not hash to the recorded value.
pub fn verify(tarball: &Tarball, bytes: &[u8]) -> Result<(), String> {
    let actual = format!("{:x}", Sha256::digest(bytes));
    if actual == tarball.sha256 {
        Ok(())
    } else {
        Err(format!(
            "vendor/{} has sha256 {actual}, but native/vendored.rs expects {}",
            tarball.file, tarball.sha256
        ))
    }
}
