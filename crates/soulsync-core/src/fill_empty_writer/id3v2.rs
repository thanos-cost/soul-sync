//! MP3, AIFF and WAV: `TKEY` and `TBPM` in the ID3v2 tag, edited at the byte level. Every
//! other frame keeps its bytes and its place, the tag keeps its version and flags, and the
//! padding shrinks or grows by the size change. A tag that uses unsynchronisation, an extended
//! header, a footer or tag-wide compression is refused, because a frame added to it cannot be
//! written to match.

use std::fs::File;

use super::splice::{file_len, read_at, Splice};
use super::{as_strs, bpm_field_takes, key_values_empty, Edit, Empty, Refusal, Values};

fn unsupported(reason: impl Into<String>) -> Refusal {
    Refusal::Unsupported(reason.into())
}

/// MP3: the ID3v2 tag at the start of the file. A file without one gets a new version 2.4
/// tag there. `lofty_found_tag` says whether lofty read an ID3v2 tag anywhere in the file.
pub(super) fn plan_mpeg(
    file: &File,
    lofty_found_tag: bool,
    wanted: &Values,
    replace_bpm: Option<u16>,
) -> Result<Edit, Refusal> {
    let head = read_at(file, 0, 10.min(file_len(file)?))?;
    let tag = if head.starts_with(b"ID3") && head.len() == 10 {
        Some(read_at(file, 0, 10 + tag_size(&head)? as u64)?)
    } else if lofty_found_tag {
        return Err(unsupported("the ID3v2 tag is not at the start of the file"));
    } else {
        None
    };
    // lofty merges a second tag stacked right after the first; editing only the first could
    // leave two conflicting key or BPM frames.
    if let Some(first) = &tag {
        let end = first.len() as u64;
        if file_len(file)? >= end + 3 && read_at(file, end, 3)? == b"ID3" {
            return Err(unsupported("the file has more than one ID3v2 tag"));
        }
    }
    let Some((values, new_tag)) = edit_tag(tag.as_deref(), wanted, replace_bpm, false)? else {
        return Ok(Edit::nothing());
    };
    let end = tag.map_or(0, |t| t.len() as u64);
    Ok(Edit {
        values,
        splices: vec![Splice {
            start: 0,
            end,
            bytes: new_tag,
        }],
    })
}

/// AIFF and WAV: the ID3v2 tag in the `ID3 ` chunk, named in either case. A file without one
/// gets a new chunk named `ID3 ` at the end of its FORM or RIFF chunk.
pub(super) fn plan_chunked(
    file: &File,
    lofty_found_tag: bool,
    wanted: &Values,
    replace_bpm: Option<u16>,
) -> Result<Edit, Refusal> {
    let len = file_len(file)?;
    let head = read_at(file, 0, 12)?;
    let little = match (&head[..4], &head[8..12]) {
        (b"RIFF", b"WAVE") => true,
        (b"FORM", b"AIFF" | b"AIFC") => false,
        _ => return Err(unsupported("not a RIFF WAVE or AIFF file")),
    };
    let read_u32 = |b: &[u8]| {
        let n = [b[0], b[1], b[2], b[3]];
        if little {
            u32::from_le_bytes(n)
        } else {
            u32::from_be_bytes(n)
        }
    };
    let write_u32 = |n: u32| {
        if little {
            n.to_le_bytes()
        } else {
            n.to_be_bytes()
        }
    };
    let form_size = read_u32(&head[4..8]);
    let form_end = 8 + u64::from(form_size);
    if form_end > len {
        return Err(unsupported(
            "the RIFF or FORM size runs past the end of the file",
        ));
    }

    // Walk the chunks: (header offset, ID, body size).
    let mut chunks = Vec::new();
    let mut pos = 12;
    while pos + 8 <= form_end {
        let header = read_at(file, pos, 8)?;
        let size = u64::from(read_u32(&header[4..8]));
        if pos + 8 + size > form_end {
            return Err(unsupported(
                "a chunk runs past the end of the RIFF or FORM chunk",
            ));
        }
        chunks.push((pos, [header[0], header[1], header[2], header[3]], size));
        pos += 8 + size + size % 2;
    }
    let id3: Vec<_> = chunks
        .iter()
        .filter(|c| c.1.eq_ignore_ascii_case(b"ID3 "))
        .collect();
    let grown = |old: u32, by: i64| {
        u32::try_from(i64::from(old) + by).map_err(|_| unsupported("the file would exceed 4 GiB"))
    };

    match id3.as_slice() {
        [] => {
            if lofty_found_tag {
                return Err(unsupported("lofty found an ID3v2 tag outside an ID3 chunk"));
            }
            if pos != form_end {
                return Err(unsupported(
                    "the last chunk does not end at the end of the file's chunks",
                ));
            }
            let Some((values, tag)) = edit_tag(None, wanted, replace_bpm, true)? else {
                return Ok(Edit::nothing());
            };
            let mut chunk = b"ID3 ".to_vec();
            chunk.extend_from_slice(&write_u32(tag.len() as u32));
            chunk.extend_from_slice(&tag);
            let form_size = grown(form_size, chunk.len() as i64)?;
            Ok(Edit {
                values,
                splices: vec![
                    Splice {
                        start: 4,
                        end: 8,
                        bytes: write_u32(form_size).to_vec(),
                    },
                    Splice {
                        start: form_end,
                        end: form_end,
                        bytes: chunk,
                    },
                ],
            })
        }
        [&(chunk_pos, _, chunk_size)] => {
            let body_start = chunk_pos + 8;
            let head = read_at(file, body_start, 10.min(chunk_size))?;
            if !head.starts_with(b"ID3") || head.len() < 10 {
                return Err(unsupported("the ID3 chunk holds no ID3v2 tag"));
            }
            let tag_len = 10 + tag_size(&head)? as u64;
            if tag_len > chunk_size {
                return Err(unsupported("the ID3v2 tag runs past the end of its chunk"));
            }
            let tag = read_at(file, body_start, tag_len)?;
            // The tag grows by an even count, so the chunk keeps its pad byte as it is.
            let Some((values, new_tag)) = edit_tag(Some(&tag), wanted, replace_bpm, true)? else {
                return Ok(Edit::nothing());
            };
            let growth = new_tag.len() as i64 - tag_len as i64;
            let mut splices = vec![Splice {
                start: body_start,
                end: body_start + tag_len,
                bytes: new_tag,
            }];
            if growth != 0 {
                let chunk_size = grown(chunk_size as u32, growth)?;
                splices.push(Splice {
                    start: chunk_pos + 4,
                    end: chunk_pos + 8,
                    bytes: write_u32(chunk_size).to_vec(),
                });
                splices.push(Splice {
                    start: 4,
                    end: 8,
                    bytes: write_u32(grown(form_size, growth)?).to_vec(),
                });
            }
            Ok(Edit { values, splices })
        }
        _ => Err(unsupported("the file has more than one ID3 chunk")),
    }
}

/// The size in an ID3v2 header: syncsafe, so no byte may have its top bit set.
fn tag_size(header: &[u8]) -> Result<usize, Refusal> {
    let size = &header[6..10];
    if size.iter().any(|&b| b & 0x80 != 0) {
        return Err(unsupported("the ID3v2 tag size is not syncsafe"));
    }
    Ok(size.iter().fold(0, |n, &b| (n << 7) | usize::from(b)))
}

/// A frame in a tag body: where its bytes start and end, its ID, flags and the data after its
/// header.
struct FrameRef {
    start: usize,
    end: usize,
    id: Vec<u8>,
    flags: [u8; 2],
    data_start: usize,
}

/// The new tag for a fill-empty write into `tag` (None: the file has no tag yet), or None when
/// every target field already holds a value. With `even_growth`, the tag grows by an even
/// count, adding one byte of padding where needed.
fn edit_tag(
    tag: Option<&[u8]>,
    wanted: &Values,
    replace_bpm: Option<u16>,
    even_growth: bool,
) -> Result<Option<(Values, Vec<u8>)>, Refusal> {
    let Some(tag) = tag else {
        let values = wanted.for_fields(Empty {
            key: true,
            bpm: true,
        });
        if values.is_empty() {
            return Ok(None);
        }
        let mut frames = Vec::new();
        if let Some(key) = &values.key {
            frames.extend(text_frame(4, "TKEY", key));
        }
        if let Some(bpm) = values.bpm {
            frames.extend(text_frame(4, "TBPM", &bpm.to_string()));
        }
        let padding = if even_growth { frames.len() % 2 } else { 0 };
        return Ok(Some((
            values,
            encode_tag(&[b'I', b'D', b'3', 4, 0, 0], &frames, padding),
        )));
    };

    let major = tag[3];
    let flags = tag[5];
    // Only the experimental flag may be set. Version 2.2 frames have 3-character IDs.
    if !matches!(major, 3 | 4) {
        return Err(unsupported(format!("ID3v2.{major} tag")));
    }
    if flags & !0x20 != 0 {
        return Err(unsupported(format!(
            "the ID3v2 tag uses unsynchronisation, an extended header, a footer or unknown flags ({flags:#04x})"
        )));
    }
    let size = tag_size(tag)?;
    let body = &tag[10..10 + size];
    let (frames, frames_end) = walk_frames(body, major, true)
        .or_else(|| {
            (major == 4)
                .then(|| walk_frames(body, major, false))
                .flatten()
        })
        .ok_or_else(|| unsupported("the ID3v2 frames cannot be walked"))?;

    let field_values = |id: &[u8]| -> Option<Vec<String>> {
        let mut values = Vec::new();
        for frame in frames.iter().filter(|f| f.id == id) {
            values.extend(text_values(frame, body, major)?);
        }
        Some(values)
    };
    let empty = Empty {
        key: field_values(b"TKEY").is_some_and(|v| key_values_empty(v.iter().map(String::as_str))),
        bpm: field_values(b"TBPM")
            .is_some_and(|v| bpm_field_takes(&as_strs(&v), wanted.bpm, replace_bpm)),
    };
    let values = wanted.for_fields(empty);
    if values.is_empty() {
        return Ok(None);
    }

    // Each written field's first frame takes the new frame in place. Later frames of that
    // field, empty like the first, go. A field without a frame gets one after the last frame.
    let key_frame = values
        .key
        .as_ref()
        .map(|key| text_frame(major, "TKEY", key));
    let bpm_frame = values
        .bpm
        .map(|bpm| text_frame(major, "TBPM", &bpm.to_string()));
    let mut out = Vec::with_capacity(frames_end + 32);
    let (mut key_placed, mut bpm_placed) = (false, false);
    for frame in &frames {
        let replacement = match (frame.id.as_slice(), &key_frame, &bpm_frame) {
            (b"TKEY", Some(new), _) => Some((new, &mut key_placed)),
            (b"TBPM", _, Some(new)) => Some((new, &mut bpm_placed)),
            _ => None,
        };
        match replacement {
            Some((new, placed)) => {
                if !*placed {
                    out.extend_from_slice(new);
                    *placed = true;
                }
            }
            None => out.extend_from_slice(&body[frame.start..frame.end]),
        }
    }
    for (new, placed) in [(&key_frame, key_placed), (&bpm_frame, bpm_placed)] {
        if let (Some(new), false) = (new, placed) {
            out.extend_from_slice(new);
        }
    }

    let padding = if out.len() <= size {
        size - out.len()
    } else if even_growth {
        (out.len() - size) % 2
    } else {
        0
    };
    if out.len() + padding >= 1 << 28 {
        return Err(unsupported("the ID3v2 tag would exceed its size limit"));
    }
    Ok(Some((values, encode_tag(&tag[..6], &out, padding))))
}

/// A tag from the first 6 bytes of its header, its frames and `padding` zero bytes.
fn encode_tag(header: &[u8], frames: &[u8], padding: usize) -> Vec<u8> {
    let size = frames.len() + padding;
    let mut tag = header.to_vec();
    tag.extend_from_slice(&syncsafe(size));
    tag.extend_from_slice(frames);
    tag.resize(tag.len() + padding, 0);
    tag
}

fn syncsafe(n: usize) -> [u8; 4] {
    [
        (n >> 21) as u8 & 0x7f,
        (n >> 14) as u8 & 0x7f,
        (n >> 7) as u8 & 0x7f,
        n as u8 & 0x7f,
    ]
}

/// A text frame holding `text` in Latin-1, with no flags and no terminator.
fn text_frame(major: u8, id: &str, text: &str) -> Vec<u8> {
    let len = 1 + text.len();
    let mut frame = id.as_bytes().to_vec();
    if major == 4 {
        frame.extend_from_slice(&syncsafe(len));
    } else {
        frame.extend_from_slice(&(len as u32).to_be_bytes());
    }
    frame.extend_from_slice(&[0, 0, 0]);
    frame.extend_from_slice(text.as_bytes());
    frame
}

/// The frames of a tag body and the offset where its padding starts. Frame sizes are
/// syncsafe in version 2.4; some writers put plain sizes there, which `syncsafe_sizes` false
/// reads. None when the body does not split into frames followed by zero padding.
fn walk_frames(body: &[u8], major: u8, syncsafe_sizes: bool) -> Option<(Vec<FrameRef>, usize)> {
    let mut frames = Vec::new();
    let mut i = 0;
    while i < body.len() && body[i] != 0 {
        let header = body.get(i..i + 10)?;
        let id = &header[..4];
        if !id
            .iter()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        {
            return None;
        }
        let size = &header[4..8];
        let len = if major == 4 && syncsafe_sizes {
            if size.iter().any(|&b| b & 0x80 != 0) {
                return None;
            }
            size.iter().fold(0usize, |n, &b| (n << 7) | usize::from(b))
        } else {
            u32::from_be_bytes([size[0], size[1], size[2], size[3]]) as usize
        };
        let end = i.checked_add(10 + len).filter(|&end| end <= body.len())?;
        frames.push(FrameRef {
            start: i,
            end,
            id: id.to_vec(),
            flags: [header[8], header[9]],
            data_start: i + 10,
        });
        i = end;
    }
    body[i..].iter().all(|&b| b == 0).then_some((frames, i))
}

/// The values of a text frame. None for a frame the app cannot read, which holds something:
/// one marked read-only, compressed, encrypted, grouped or unsynchronised, or with text in an
/// unknown encoding.
fn text_values(frame: &FrameRef, body: &[u8], major: u8) -> Option<Vec<String>> {
    let (read_only, format_flags) = match major {
        3 => (0x20, 0xe0),
        _ => (0x10, 0x4f),
    };
    if frame.flags[0] & read_only != 0 || frame.flags[1] & format_flags != 0 {
        return None;
    }
    let data = &body[frame.data_start..frame.end];
    let Some((&encoding, text)) = data.split_first() else {
        return Some(Vec::new());
    };
    match encoding {
        0 => Some(
            text.split(|&b| b == 0)
                .map(|v| v.iter().map(|&b| char::from(b)).collect())
                .collect(),
        ),
        3 => text
            .split(|&b| b == 0)
            .map(|v| String::from_utf8(v.to_vec()).ok())
            .collect(),
        1 | 2 => utf16_values(text, encoding == 2),
        _ => None,
    }
}

/// UTF-16 values split on a two-byte NUL. Each value may start with its own byte order mark;
/// without one it keeps the last order seen, starting big-endian for encoding 2.
fn utf16_values(text: &[u8], big_endian: bool) -> Option<Vec<String>> {
    let (units, []) = text.as_chunks::<2>() else {
        return None;
    };
    let mut big = big_endian;
    units
        .split(|u| *u == [0, 0])
        .map(|value| {
            let value = match value.first() {
                Some([0xfe, 0xff]) => {
                    big = true;
                    &value[1..]
                }
                Some([0xff, 0xfe]) => {
                    big = false;
                    &value[1..]
                }
                _ => value,
            };
            let units: Vec<u16> = value
                .iter()
                .map(|&u| {
                    if big {
                        u16::from_be_bytes(u)
                    } else {
                        u16::from_le_bytes(u)
                    }
                })
                .collect();
            String::from_utf16(&units).ok()
        })
        .collect()
}
