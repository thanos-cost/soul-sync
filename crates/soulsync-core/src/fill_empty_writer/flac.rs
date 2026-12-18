//! FLAC: `INITIALKEY` and `BPM` in the Vorbis comment block, edited at the byte level. Every
//! other entry keeps its bytes and its place, the vendor string stays, and every other
//! metadata block keeps its bytes and its place. A PADDING block shrinks or grows by the size
//! change, so the audio frames usually stay where they are.

use std::fs::File;

use super::splice::{file_len, read_at, Splice};
use super::{as_strs, bpm_field_takes, key_values_empty, Edit, Empty, Refusal, Values};

const STREAMINFO: u8 = 0;
const PADDING: u8 = 1;
const VORBIS_COMMENT: u8 = 4;
const INVALID: u8 = 127;
const MAX_BLOCK_LEN: usize = 0xFF_FFFF;
/// Metadata larger than this is refused rather than read into memory.
const MAX_METADATA_LEN: u64 = 64 << 20;

fn unsupported(reason: &str) -> Refusal {
    Refusal::Unsupported(reason.to_string())
}

/// Plan the write of `wanted` into the FLAC `file`: the values that go in and the one splice
/// that replaces the metadata blocks.
pub(super) fn plan(
    file: &File,
    wanted: &Values,
    replace_bpm: Option<u16>,
) -> Result<Edit, Refusal> {
    let start = stream_marker_offset(file)? + 4;
    let end = metadata_end(file, start)?;
    let region = read_at(file, start, end - start)?;
    let mut blocks = split_blocks(&region)?;

    let comment_blocks: Vec<usize> = (0..blocks.len())
        .filter(|&i| blocks[i].0 == VORBIS_COMMENT)
        .collect();
    if comment_blocks.len() > 1 {
        return Err(unsupported(
            "the file has more than one Vorbis comment block",
        ));
    }
    let comments = match comment_blocks.first() {
        Some(&i) => Some(Comments::parse(&blocks[i].1)?),
        None => None,
    };
    let entries = comments.as_ref().map_or(&[][..], |c| &c.entries);
    // Mixed In Key's `KEY` counts as a key field and is never written.
    let key_values: Vec<String> = values_of(entries, "INITIALKEY")
        .chain(values_of(entries, "KEY"))
        .collect();
    let bpm_values: Vec<String> = values_of(entries, "BPM").collect();
    let empty = Empty {
        key: key_values_empty(key_values.iter().map(String::as_str)),
        bpm: bpm_field_takes(&as_strs(&bpm_values), wanted.bpm, replace_bpm),
    };
    let values = wanted.for_fields(empty);
    if values.is_empty() {
        return Ok(Edit::nothing());
    }

    let mut comments = comments.unwrap_or_default();
    if let Some(key) = &values.key {
        set_field(&mut comments.entries, "INITIALKEY", key);
    }
    if let Some(bpm) = values.bpm {
        set_field(&mut comments.entries, "BPM", &bpm.to_string());
    }
    let body = comments.encode();
    if body.len() > MAX_BLOCK_LEN {
        return Err(unsupported(
            "the Vorbis comment block would exceed its size limit",
        ));
    }

    // Put the new block in place. A file without one gets it before its first PADDING block.
    let growth = match comment_blocks.first() {
        Some(&i) => {
            let growth = body.len() as i64 - blocks[i].1.len() as i64;
            blocks[i].1 = body;
            growth
        }
        None => {
            let at = blocks
                .iter()
                .position(|b| b.0 == PADDING)
                .unwrap_or(blocks.len());
            let growth = 4 + body.len() as i64;
            blocks.insert(at, (VORBIS_COMMENT, body));
            growth
        }
    };
    absorb_in_padding(&mut blocks, growth);

    Ok(Edit {
        values,
        splices: vec![Splice {
            start,
            end,
            bytes: encode_blocks(&blocks),
        }],
    })
}

/// The offset of the `fLaC` marker: 0, or the end of an ID3v2 tag in front of the stream.
fn stream_marker_offset(file: &File) -> Result<u64, Refusal> {
    let head = read_at(file, 0, 10.min(file_len(file)?))?;
    let offset = if head.starts_with(b"ID3") && head.len() == 10 {
        let size = head[6..10]
            .iter()
            .fold(0u64, |n, &b| (n << 7) | u64::from(b & 0x7f));
        let footer = if head[5] & 0x10 != 0 { 10 } else { 0 };
        10 + size + footer
    } else {
        0
    };
    if read_at(file, offset, 4)? != b"fLaC" {
        return Err(unsupported("no fLaC marker"));
    }
    Ok(offset)
}

/// The offset where the last metadata block ends and the audio frames start.
fn metadata_end(file: &File, start: u64) -> Result<u64, Refusal> {
    let mut pos = start;
    loop {
        let header = read_at(file, pos, 4)?;
        pos += 4 + u64::from(u32::from_be_bytes([0, header[1], header[2], header[3]]));
        if pos - start > MAX_METADATA_LEN {
            return Err(unsupported("the metadata blocks are too large"));
        }
        if header[0] & 0x80 != 0 {
            return Ok(pos);
        }
    }
}

/// The metadata blocks as (block type, body), in file order.
fn split_blocks(region: &[u8]) -> Result<Vec<(u8, Vec<u8>)>, Refusal> {
    let mut blocks = Vec::new();
    let mut i = 0;
    while i < region.len() {
        let kind = region[i] & 0x7f;
        let len = u32::from_be_bytes([0, region[i + 1], region[i + 2], region[i + 3]]) as usize;
        if kind == INVALID {
            return Err(unsupported("invalid metadata block type"));
        }
        blocks.push((kind, region[i + 4..i + 4 + len].to_vec()));
        i += 4 + len;
    }
    if blocks.first().map(|(kind, body)| (*kind, body.len())) != Some((STREAMINFO, 34)) {
        return Err(unsupported("the first metadata block is not STREAMINFO"));
    }
    Ok(blocks)
}

/// Blocks with headers; only the final block carries the last-block flag.
fn encode_blocks(blocks: &[(u8, Vec<u8>)]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(blocks.iter().map(|b| 4 + b.1.len()).sum());
    for (i, (kind, body)) in blocks.iter().enumerate() {
        let last = if i + 1 == blocks.len() { 0x80 } else { 0 };
        bytes.push(last | kind);
        bytes.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
        bytes.extend_from_slice(body);
    }
    bytes
}

/// Take `growth` bytes out of the first PADDING block large enough, or give a shrink back to
/// the first PADDING block. Without one, the metadata changes size and the audio moves.
fn absorb_in_padding(blocks: &mut [(u8, Vec<u8>)], growth: i64) {
    let padding = blocks.iter_mut().find(|(kind, body)| {
        *kind == PADDING
            && if growth >= 0 {
                body.len() as i64 >= growth
            } else {
                body.len() as i64 - growth <= MAX_BLOCK_LEN as i64
            }
    });
    if let Some((_, body)) = padding {
        body.resize((body.len() as i64 - growth) as usize, 0);
    }
}

/// A Vorbis comment block: the vendor string, the entries as raw bytes in block order, and any
/// bytes after the last entry.
#[derive(Default)]
struct Comments {
    vendor: Vec<u8>,
    entries: Vec<Vec<u8>>,
    tail: Vec<u8>,
}

impl Comments {
    fn parse(block: &[u8]) -> Result<Self, Refusal> {
        let damaged = || unsupported("damaged Vorbis comment block");
        let mut i = 0usize;
        let mut take = |len: usize| -> Result<&[u8], Refusal> {
            let piece = block
                .get(i..i.checked_add(len).ok_or_else(damaged)?)
                .ok_or_else(damaged)?;
            i += len;
            Ok(piece)
        };
        let le = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        let vendor_len = le(take(4)?);
        let vendor = take(vendor_len)?.to_vec();
        let count = le(take(4)?);
        let mut entries = Vec::new();
        for _ in 0..count {
            let len = le(take(4)?);
            entries.push(take(len)?.to_vec());
        }
        Ok(Self {
            vendor,
            entries,
            tail: block[i..].to_vec(),
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut body = (self.vendor.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&self.vendor);
        body.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for entry in &self.entries {
            body.extend_from_slice(&(entry.len() as u32).to_le_bytes());
            body.extend_from_slice(entry);
        }
        body.extend_from_slice(&self.tail);
        body
    }
}

/// The field name of an entry: the bytes before its first `=`. None for an entry without one.
fn name_of(entry: &[u8]) -> Option<&[u8]> {
    entry.iter().position(|&b| b == b'=').map(|at| &entry[..at])
}

/// The values of every entry named `name`, in any case. Bytes that are not UTF-8 read as
/// U+FFFD, which is neither blank nor a number, so such a field holds something.
fn values_of<'a>(entries: &'a [Vec<u8>], name: &'a str) -> impl Iterator<Item = String> + 'a {
    entries.iter().filter_map(move |entry| {
        let field = name_of(entry)?;
        field
            .eq_ignore_ascii_case(name.as_bytes())
            .then(|| String::from_utf8_lossy(&entry[field.len() + 1..]).into_owned())
    })
}

/// Give the field `name` the single value `value`. The first entry of that field takes it in
/// place, keeping its field name's bytes; later entries of that field, all empty, go. Without
/// an entry, `NAME=value` goes after the last entry.
fn set_field(entries: &mut Vec<Vec<u8>>, name: &str, value: &str) {
    let is_field =
        |entry: &Vec<u8>| name_of(entry).is_some_and(|f| f.eq_ignore_ascii_case(name.as_bytes()));
    match entries.iter().position(is_field) {
        Some(first) => {
            let field_len = name_of(&entries[first]).map_or(0, <[u8]>::len);
            entries[first].truncate(field_len + 1);
            entries[first].extend_from_slice(value.as_bytes());
            let mut index = 0;
            entries.retain(|entry| {
                let keep = index <= first || !is_field(entry);
                index += 1;
                keep
            });
        }
        None => entries.push(format!("{name}={value}").into_bytes()),
    }
}
