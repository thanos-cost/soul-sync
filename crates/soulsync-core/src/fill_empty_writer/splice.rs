//! Byte-range edits on the clone: each replaces one range of the file with new bytes and moves
//! everything after it.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::unix::fs::FileExt;

use super::Refusal;

/// Replace the bytes from `start` to `end` with `bytes`.
#[derive(Debug)]
pub(super) struct Splice {
    pub start: u64,
    pub end: u64,
    pub bytes: Vec<u8>,
}

/// Apply non-overlapping splices, the last one in the file first, so each earlier range still
/// sits where it was read.
pub(super) fn apply(file: &File, mut splices: Vec<Splice>) -> io::Result<()> {
    splices.sort_by_key(|s| std::cmp::Reverse(s.start));
    for splice in &splices {
        apply_one(file, splice)?;
    }
    Ok(())
}

fn apply_one(file: &File, splice: &Splice) -> io::Result<()> {
    let len = file.metadata()?.len();
    let new_end = splice.start + splice.bytes.len() as u64;
    if new_end != splice.end {
        move_tail(file, splice.end, new_end, len - splice.end)?;
        if new_end < splice.end {
            file.set_len(len - (splice.end - new_end))?;
        }
    }
    file.write_all_at(&splice.bytes, splice.start)
}

/// Move `count` bytes from offset `from` to offset `to`, in 1 MiB pieces, starting from the
/// end that the move does not overwrite.
fn move_tail(file: &File, from: u64, to: u64, count: u64) -> io::Result<()> {
    const PIECE: u64 = 1 << 20;
    let mut buf = vec![0u8; PIECE.min(count) as usize];
    let mut done = 0;
    while done < count {
        let n = PIECE.min(count - done);
        let offset = if to > from { count - done - n } else { done };
        let piece = &mut buf[..n as usize];
        file.read_exact_at(piece, from + offset)?;
        file.write_all_at(piece, to + offset)?;
        done += n;
    }
    Ok(())
}

/// Read `len` bytes at `offset`. A file that ends first holds damaged metadata.
pub(super) fn read_at(file: &File, offset: u64, len: u64) -> Result<Vec<u8>, Refusal> {
    let len =
        usize::try_from(len).map_err(|_| Refusal::Unsupported("metadata too large".into()))?;
    let mut buf = vec![0u8; len];
    file.read_exact_at(&mut buf, offset)
        .map_err(|e| match e.kind() {
            ErrorKind::UnexpectedEof => {
                Refusal::Unsupported("the file ends inside its metadata".into())
            }
            _ => Refusal::Failed(format!("read failed: {e}")),
        })?;
    Ok(buf)
}

pub(super) fn file_len(file: &File) -> Result<u64, Refusal> {
    file.metadata()
        .map(|m| m.len())
        .map_err(|e| Refusal::Failed(format!("cannot read the file size: {e}")))
}
