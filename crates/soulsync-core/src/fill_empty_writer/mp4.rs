//! MP4: `----:com.apple.iTunes:initialkey` as UTF-8 text and `tmpo` as a 16-bit big-endian
//! integer in `moov.udta.meta.ilst`, edited at the byte level. Every other atom keeps its bytes
//! and its place. A `free` atom beside the edited atom shrinks or grows by the size change.
//! When no free atom can take it, the containers grow, and when the audio sits after `moov`
//! the chunk offsets in `stco` and `co64` move with it. Fragmented files are refused.

use std::fs::File;

use super::splice::{file_len, read_at, Splice};
use super::{
    as_strs, bpm_field_takes, bpm_values_empty, key_values_empty, Edit, Empty, Refusal, Values,
};

const ITUNES_MEAN: &[u8] = b"com.apple.iTunes";
/// A `moov` atom larger than this is refused rather than read into memory.
const MAX_MOOV_LEN: u64 = 256 << 20;
/// The handler a new `meta` atom gets, as iTunes writes it: `mdir` by `appl`.
const ITUNES_HDLR: &[u8] = b"\0\0\0\x21hdlr\0\0\0\0\0\0\0\0mdirappl\0\0\0\0\0\0\0\0\0";

fn unsupported(reason: &str) -> Refusal {
    Refusal::Unsupported(reason.to_string())
}

fn damaged() -> Refusal {
    unsupported("damaged MP4 atom structure")
}

/// An atom inside a buffer: where it starts and ends, its header length (8, or 16 with a
/// 64-bit size) and its type.
#[derive(Clone, Copy)]
struct AtomRef {
    start: usize,
    header: usize,
    end: usize,
    kind: [u8; 4],
}

impl AtomRef {
    fn body<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        &buf[self.start + self.header..self.end]
    }

    fn is_free(&self) -> bool {
        &self.kind == b"free" || &self.kind == b"skip"
    }
}

/// The child atoms of a container body. Fewer than 8 zero bytes at the end, the terminator
/// some QuickTime writers put in `udta`, end the list. An atom whose size runs to the end of
/// its container is refused, because an edit would change what it covers.
fn children(buf: &[u8]) -> Result<Vec<AtomRef>, Refusal> {
    let mut atoms = Vec::new();
    let mut i = 0;
    while i < buf.len() {
        let rest = &buf[i..];
        if rest.len() < 8 {
            return if rest.iter().all(|&b| b == 0) {
                Ok(atoms)
            } else {
                Err(damaged())
            };
        }
        let size32 = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
        let (header, size) = match size32 {
            0 => return Err(unsupported("an MP4 atom runs to the end of its container")),
            1 => {
                let big = rest.get(8..16).ok_or_else(damaged)?;
                let size = u64::from_be_bytes(big.try_into().map_err(|_| damaged())?);
                (16, usize::try_from(size).map_err(|_| damaged())?)
            }
            n => (8, n as usize),
        };
        if size < header || size > rest.len() {
            return Err(damaged());
        }
        atoms.push(AtomRef {
            start: i,
            header,
            end: i + size,
            kind: [rest[4], rest[5], rest[6], rest[7]],
        });
        i += size;
    }
    Ok(atoms)
}

/// The one child of type `kind`, None when there is none. More than one is refused.
fn only_child(atoms: &[AtomRef], kind: &[u8; 4]) -> Result<Option<usize>, Refusal> {
    let mut found = (0..atoms.len()).filter(|&i| &atoms[i].kind == kind);
    let first = found.next();
    if found.next().is_some() {
        return Err(Refusal::Unsupported(format!(
            "more than one {} atom",
            String::from_utf8_lossy(kind)
        )));
    }
    Ok(first)
}

/// An atom with a header of `header` bytes, 8 or 16, around `body`.
fn atom(kind: &[u8; 4], header: usize, body: &[u8]) -> Result<Vec<u8>, Refusal> {
    let size = header + body.len();
    let mut out = Vec::with_capacity(size);
    if header == 16 {
        out.extend_from_slice(&1u32.to_be_bytes());
        out.extend_from_slice(kind);
        out.extend_from_slice(&(size as u64).to_be_bytes());
    } else {
        let size =
            u32::try_from(size).map_err(|_| unsupported("an MP4 atom would exceed 4 GiB"))?;
        out.extend_from_slice(&size.to_be_bytes());
        out.extend_from_slice(kind);
    }
    out.extend_from_slice(body);
    Ok(out)
}

/// An atom with an 8-byte header around a body of a few bytes.
fn small_atom(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
    [&((8 + body.len()) as u32).to_be_bytes()[..], kind, body].concat()
}

fn full_box(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
    small_atom(kind, &[&[0, 0, 0, 0][..], payload].concat())
}

/// A `data` atom: version 0, a 24-bit type, a locale of 0, then the value.
fn data_atom(type_code: u32, value: &[u8]) -> Vec<u8> {
    small_atom(
        b"data",
        &[&type_code.to_be_bytes()[..], &[0, 0, 0, 0], value].concat(),
    )
}

/// `body` with the child `replace` (None: a new child after the last one) set to `new_child`.
/// A free atom among the other children shrinks or grows by the size change when it can, so
/// the container keeps its size.
fn with_child(
    body: &[u8],
    atoms: &[AtomRef],
    replace: Option<usize>,
    new_child: &[u8],
) -> Result<Vec<u8>, Refusal> {
    let (start, end) = match replace {
        Some(i) => (atoms[i].start, atoms[i].end),
        None => {
            let at = atoms.last().map_or(0, |a| a.end);
            (at, at)
        }
    };
    let growth = new_child.len() as i64 - (end - start) as i64;
    let free = (growth != 0)
        .then(|| {
            atoms.iter().enumerate().find(|&(i, a)| {
                let body_len = (a.end - a.start - a.header) as i64;
                Some(i) != replace && a.is_free() && body_len - growth >= 0
            })
        })
        .flatten()
        .map(|(_, a)| a);

    let mut pieces: Vec<(usize, usize, Vec<u8>)> = vec![(start, end, new_child.to_vec())];
    if let Some(free) = free {
        let mut free_body = free.body(body).to_vec();
        free_body.resize((free_body.len() as i64 - growth) as usize, 0);
        pieces.push((
            free.start,
            free.end,
            atom(&free.kind, free.header, &free_body)?,
        ));
    }
    pieces.sort_by_key(|p| p.0);
    let mut out = Vec::with_capacity(body.len() + new_child.len());
    let mut at = 0;
    for (s, e, bytes) in pieces {
        out.extend_from_slice(&body[at..s]);
        out.extend_from_slice(&bytes);
        at = e;
    }
    out.extend_from_slice(&body[at..]);
    Ok(out)
}

/// Plan the write of `wanted` into the MP4 `file`: the values that go in and the splice that
/// replaces `moov`, together with a free atom right after it when that atom takes the growth.
pub(super) fn plan(
    file: &File,
    wanted: &Values,
    replace_bpm: Option<u16>,
) -> Result<Edit, Refusal> {
    let top = top_level(file)?;
    if top.iter().any(|a| &a.kind == b"moof" || &a.kind == b"mfra") {
        return Err(unsupported("fragmented MP4"));
    }
    let moov_index = only_child(&top, b"moov")?.ok_or_else(|| unsupported("no moov atom"))?;
    let moov = top[moov_index];
    if (moov.end - moov.start) as u64 > MAX_MOOV_LEN {
        return Err(unsupported("the moov atom is too large"));
    }
    let moov_bytes = read_at(file, moov.start as u64, (moov.end - moov.start) as u64)?;
    let moov_body = &moov_bytes[moov.header..];
    let moov_kids = children(moov_body)?;
    if moov_kids.iter().any(|a| &a.kind == b"mvex") {
        return Err(unsupported("fragmented MP4"));
    }

    let udta_index = only_child(&moov_kids, b"udta")?;
    let udta_body = udta_index.map_or(&[][..], |i| moov_kids[i].body(moov_body));
    let udta_kids = children(udta_body)?;
    let meta_index = only_child(&udta_kids, b"meta")?;
    let meta_body = meta_index.map_or(&[][..], |i| udta_kids[i].body(udta_body));
    // A meta atom too short for even its version and flags cannot be rebuilt faithfully.
    if meta_index.is_some() && meta_body.len() < 4 {
        return Err(damaged());
    }
    // iTunes writes `meta` as a full box, with 4 bytes of version and flags before its
    // children. QuickTime writes it without them, so its first child, `hdlr`, starts at 0.
    let meta_prefix = if meta_body.get(4..8) == Some(b"hdlr") {
        0
    } else {
        4.min(meta_body.len())
    };
    let meta_children = &meta_body[meta_prefix..];
    let meta_kids = children(meta_children)?;
    let ilst_index = only_child(&meta_kids, b"ilst")?;
    let ilst_body = ilst_index.map_or(&[][..], |i| meta_kids[i].body(meta_children));
    let ilst_kids = children(ilst_body)?;

    let values = wanted.for_fields(empty_fields(ilst_body, &ilst_kids, wanted, replace_bpm)?);
    if values.is_empty() {
        return Ok(Edit::nothing());
    }

    // Rebuild from ilst up to moov. Each level keeps its header length.
    let header_of = |atoms: &[AtomRef], index: Option<usize>| index.map_or(8, |i| atoms[i].header);
    let new_ilst = atom(
        b"ilst",
        header_of(&meta_kids, ilst_index),
        &new_ilst_body(ilst_body, &ilst_kids, &values)?,
    )?;
    let new_meta_body = match meta_index {
        Some(_) => [
            &meta_body[..meta_prefix],
            &with_child(meta_children, &meta_kids, ilst_index, &new_ilst)?[..],
        ]
        .concat(),
        None => [&[0, 0, 0, 0][..], ITUNES_HDLR, &new_ilst].concat(),
    };
    let new_meta = atom(b"meta", header_of(&udta_kids, meta_index), &new_meta_body)?;
    let new_udta_body = with_child(udta_body, &udta_kids, meta_index, &new_meta)?;
    let new_udta = atom(b"udta", header_of(&moov_kids, udta_index), &new_udta_body)?;
    let new_moov_body = with_child(moov_body, &moov_kids, udta_index, &new_udta)?;
    let mut new_moov = atom(b"moov", moov.header, &new_moov_body)?;

    let growth = new_moov.len() as i64 - (moov.end - moov.start) as i64;
    let (mut end, mut bytes) = (moov.end, Vec::new());
    if growth != 0 {
        // A free atom right after moov takes the growth when it can.
        let next_free = top
            .get(moov_index + 1)
            .filter(|a| a.is_free() && (a.end - a.start - a.header) as i64 - growth >= 0);
        match next_free {
            Some(free) => {
                let body_len = (free.end - free.start - free.header) as i64 - growth;
                let free_bytes = atom(&free.kind, free.header, &vec![0; body_len as usize])?;
                end = free.end;
                bytes = free_bytes;
            }
            None => shift_chunk_offsets(&mut new_moov, moov.end as u64, growth)?,
        }
    }
    new_moov.extend_from_slice(&bytes);
    Ok(Edit {
        values,
        splices: vec![Splice {
            start: moov.start as u64,
            end: end as u64,
            bytes: new_moov,
        }],
    })
}

/// The top-level atoms, read header by header. Fewer than 8 bytes after the last atom end
/// the list.
fn top_level(file: &File) -> Result<Vec<AtomRef>, Refusal> {
    let len = file_len(file)?;
    let mut atoms = Vec::new();
    let mut pos = 0u64;
    while pos + 8 <= len {
        let head = read_at(file, pos, 16.min(len - pos))?;
        let size32 = u32::from_be_bytes([head[0], head[1], head[2], head[3]]);
        let (header, size) = match size32 {
            0 => (8, len - pos),
            1 if head.len() == 16 => (16, u64::from_be_bytes(head[8..16].try_into().unwrap())),
            1 => return Err(damaged()),
            n => (8, u64::from(n)),
        };
        if size < header || size > len - pos {
            return Err(damaged());
        }
        let to_usize = |n: u64| usize::try_from(n).map_err(|_| damaged());
        atoms.push(AtomRef {
            start: to_usize(pos)?,
            header: header as usize,
            end: to_usize(pos + size)?,
            kind: [head[4], head[5], head[6], head[7]],
        });
        pos += size;
    }
    Ok(atoms)
}

/// Add `growth` to every chunk offset at or past `from` in each track's `stco` and `co64`.
fn shift_chunk_offsets(moov: &mut [u8], from: u64, growth: i64) -> Result<(), Refusal> {
    let header = if u32::from_be_bytes([moov[0], moov[1], moov[2], moov[3]]) == 1 {
        16
    } else {
        8
    };
    let mut tables = Vec::new();
    let moov_body = &moov[header..];
    for trak in children(moov_body)?.iter().filter(|a| &a.kind == b"trak") {
        let mut container = (header + trak.start + trak.header, header + trak.end);
        for kind in [b"mdia", b"minf", b"stbl"] {
            let body = &moov[container.0..container.1];
            let Some(child) = children(body)?.into_iter().find(|a| &a.kind == kind) else {
                return Err(unsupported("a track without a sample table"));
            };
            container = (
                container.0 + child.start + child.header,
                container.0 + child.end,
            );
        }
        let stbl = &moov[container.0..container.1];
        for table in children(stbl)? {
            match &table.kind {
                b"stco" | b"co64" => tables.push((
                    container.0 + table.start + table.header,
                    container.0 + table.end,
                    table.kind == *b"co64",
                )),
                b"saio" => return Err(unsupported("sample auxiliary offsets")),
                _ => {}
            }
        }
    }
    for (start, end, wide) in tables {
        let table = &mut moov[start..end];
        let count = table.get(4..8).ok_or_else(damaged)?;
        let count = u32::from_be_bytes([count[0], count[1], count[2], count[3]]) as usize;
        let width = if wide { 8 } else { 4 };
        if 8 + count * width > table.len() {
            return Err(damaged());
        }
        for entry in table[8..8 + count * width].chunks_exact_mut(width) {
            let offset = if wide {
                u64::from_be_bytes(entry.try_into().unwrap())
            } else {
                u64::from(u32::from_be_bytes(entry.try_into().unwrap()))
            };
            if offset < from {
                continue;
            }
            let moved = offset
                .checked_add_signed(growth)
                .ok_or_else(|| unsupported("a chunk offset would overflow"))?;
            if wide {
                entry.copy_from_slice(&moved.to_be_bytes());
            } else {
                let moved = u32::try_from(moved)
                    .map_err(|_| unsupported("a chunk offset would overflow"))?;
                entry.copy_from_slice(&moved.to_be_bytes());
            }
        }
    }
    Ok(())
}

/// The values of an ilst atom's `data` children as text, or None when one of them is neither
/// text nor an integer, so the atom holds something.
fn data_texts(atom_body: &[u8]) -> Result<Option<Vec<String>>, Refusal> {
    let mut texts = Vec::new();
    for child in children(atom_body)?.iter().filter(|a| &a.kind == b"data") {
        let body = child.body(atom_body);
        let Some((head, value)) = body.split_at_checked(8) else {
            return Ok(None);
        };
        let type_code = u32::from_be_bytes([0, head[1], head[2], head[3]]);
        let text = match (type_code, value.len()) {
            (1, _) => String::from_utf8(value.to_vec()).ok(),
            (2, _) => match value.as_chunks::<2>() {
                (units, []) => String::from_utf16(
                    &units
                        .iter()
                        .map(|&u| u16::from_be_bytes(u))
                        .collect::<Vec<_>>(),
                )
                .ok(),
                _ => None,
            },
            (21, 1 | 2 | 3 | 4 | 8) => Some(signed_be(value).to_string()),
            (22, 1 | 2 | 3 | 4 | 8) => Some(unsigned_be(value).to_string()),
            _ => None,
        };
        match text {
            Some(text) => texts.push(text),
            None => return Ok(None),
        }
    }
    Ok(Some(texts))
}

fn unsigned_be(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |n, &b| (n << 8) | u64::from(b))
}

fn signed_be(bytes: &[u8]) -> i64 {
    let shift = 64 - 8 * bytes.len() as u32;
    ((unsigned_be(bytes) << shift) as i64) >> shift
}

/// Whether an ilst atom is `----:com.apple.iTunes:<field>`, matching the field in any case.
fn is_itunes_field(atom_body: &[u8], kind: &[u8; 4], field: &str) -> Result<bool, Refusal> {
    if kind != b"----" {
        return Ok(false);
    }
    let kids = children(atom_body)?;
    let text = |kind: &[u8; 4]| {
        kids.iter()
            .find(|a| &a.kind == kind)
            .and_then(|a| a.body(atom_body).get(4..))
    };
    Ok(text(b"mean") == Some(ITUNES_MEAN)
        && text(b"name").is_some_and(|name| name.eq_ignore_ascii_case(field.as_bytes())))
}

/// Which fields take values. The key field is every `initialkey` atom. The BPM field is
/// `tmpo`; a BPM in `----:com.apple.iTunes:BPM` came from another tool and keeps `tmpo` from
/// being written.
fn empty_fields(
    ilst: &[u8],
    atoms: &[AtomRef],
    wanted: &Values,
    replace_bpm: Option<u16>,
) -> Result<Empty, Refusal> {
    let (mut key_texts, mut itunes_bpm_texts, mut tmpo_texts) =
        (Some(vec![]), Some(vec![]), Some(vec![]));
    for a in atoms {
        let body = a.body(ilst);
        let target = if is_itunes_field(body, &a.kind, "initialkey")? {
            &mut key_texts
        } else if is_itunes_field(body, &a.kind, "BPM")? {
            &mut itunes_bpm_texts
        } else if &a.kind == b"tmpo" {
            &mut tmpo_texts
        } else {
            continue;
        };
        *target = match (target.take(), data_texts(body)?) {
            (Some(mut all), Some(texts)) => {
                all.extend(texts);
                Some(all)
            }
            _ => None,
        };
    }
    Ok(Empty {
        key: key_texts.is_some_and(|t| key_values_empty(t.iter().map(String::as_str))),
        bpm: itunes_bpm_texts.is_some_and(|t| bpm_values_empty(t.iter().map(String::as_str)))
            && tmpo_texts.is_some_and(|t| bpm_field_takes(&as_strs(&t), wanted.bpm, replace_bpm)),
    })
}

/// The ilst body with the values in. Each written field's first atom takes the new value in
/// place; later atoms of that field, empty like the first, go. A field without an atom gets
/// one after the last atom.
fn new_ilst_body(ilst: &[u8], atoms: &[AtomRef], values: &Values) -> Result<Vec<u8>, Refusal> {
    let mut out = Vec::with_capacity(ilst.len() + 96);
    let (mut key_placed, mut bpm_placed) = (false, false);
    let tmpo = |bpm: u16| small_atom(b"tmpo", &data_atom(21, &bpm.to_be_bytes()));
    for a in atoms {
        let raw = &ilst[a.start..a.end];
        let body = a.body(ilst);
        if let Some(key) = &values.key {
            if is_itunes_field(body, &a.kind, "initialkey")? {
                if !key_placed {
                    out.extend(with_data(body, a, &data_atom(1, key.as_bytes()))?);
                    key_placed = true;
                }
                continue;
            }
        }
        if let Some(bpm) = values.bpm {
            if &a.kind == b"tmpo" {
                if !bpm_placed {
                    out.extend(tmpo(bpm));
                    bpm_placed = true;
                }
                continue;
            }
        }
        out.extend_from_slice(raw);
    }
    if let (Some(key), false) = (&values.key, key_placed) {
        let body = [
            full_box(b"mean", ITUNES_MEAN),
            full_box(b"name", b"initialkey"),
            data_atom(1, key.as_bytes()),
        ]
        .concat();
        out.extend(small_atom(b"----", &body));
    }
    if let (Some(bpm), false) = (values.bpm, bpm_placed) {
        out.extend(tmpo(bpm));
    }
    // Bytes after the last atom, such as a zero terminator, stay last.
    out.extend_from_slice(&ilst[atoms.last().map_or(0, |a| a.end)..]);
    Ok(out)
}

/// A `----` atom with its `data` children replaced by `data` where the first one stood. Its
/// `mean`, `name` and any other children keep their bytes.
fn with_data(body: &[u8], a: &AtomRef, data: &[u8]) -> Result<Vec<u8>, Refusal> {
    let mut new_body = Vec::with_capacity(body.len() + data.len());
    let mut placed = false;
    for child in children(body)? {
        if &child.kind == b"data" {
            if !placed {
                new_body.extend_from_slice(data);
                placed = true;
            }
        } else {
            new_body.extend_from_slice(&body[child.start..child.end]);
        }
    }
    if !placed {
        new_body.extend_from_slice(data);
    }
    new_body.extend_from_slice(&body[children(body)?.last().map_or(0, |c| c.end)..]);
    atom(&a.kind, a.header, &new_body)
}
