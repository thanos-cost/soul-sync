//! Harmonic notation: the Camelot key type and the parsers that turn key tags and BPM tags,
//! in any notation found in the library, into Camelot keys and BPM values. Rust derives keys
//! and BPM only here; the webview never parses key notation.

use base64::Engine;

/// Camelot A is minor, Camelot B is major.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyMode {
    Minor,
    Major,
}

/// A Camelot key from 1A to 12B.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CamelotKey {
    /// Position on the Camelot wheel, 1 to 12.
    pub number: u8,
    pub mode: KeyMode,
}

impl CamelotKey {
    /// The Camelot code without zero padding, such as "8A" or "12B".
    pub fn code(&self) -> String {
        let letter = match self.mode {
            KeyMode::Minor => 'A',
            KeyMode::Major => 'B',
        };
        format!("{}{letter}", self.number)
    }
}

/// Parse one key tag in Camelot, zero-padded Camelot, Open Key, musical key notation or
/// Mixed In Key's base64 JSON. Returns `None` for blank or unrecognized text.
pub fn parse_key_tag(raw: &str) -> Option<CamelotKey> {
    let text = raw.trim();
    parse_wheel_code(text)
        .or_else(|| parse_musical(text))
        .or_else(|| parse_mixed_in_key(text))
}

/// Mixed In Key's FLAC `KEY` field: base64 of JSON such as
/// `{"key": "Cm", "source": "mixedinkey", "algorithm": 94}`.
fn parse_mixed_in_key(text: &str) -> Option<CamelotKey> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text)
        .ok()?;
    let json: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let key = json.get("key")?.as_str()?.trim();
    parse_wheel_code(key).or_else(|| parse_musical(key))
}

/// The key of the first key field, in priority order, that parses.
pub fn parse_key_fields(raw_fields: &[String]) -> Option<CamelotKey> {
    raw_fields.iter().find_map(|raw| parse_key_tag(raw))
}

/// Parse BPM tag text such as "124" or "124.5". Blank text, junk and 0 do not parse:
/// a BPM tag that holds 0 is an empty field.
pub fn parse_bpm_tag(raw: &str) -> Option<f32> {
    let bpm: f32 = raw.trim().parse().ok()?;
    (bpm.is_finite() && bpm > 0.0).then_some(bpm)
}

/// Camelot such as "8A" or "08A", or Open Key such as "1m" or "12d". The number may carry
/// one leading zero.
fn parse_wheel_code(text: &str) -> Option<CamelotKey> {
    let digits_end = text.find(|c: char| !c.is_ascii_digit())?;
    let (digits, rest) = text.split_at(digits_end);
    if digits.is_empty() || digits.len() > 2 {
        return None;
    }
    let number: u8 = digits.parse().ok()?;
    if !(1..=12).contains(&number) {
        return None;
    }
    match rest.trim_start() {
        "A" | "a" => Some(CamelotKey {
            number,
            mode: KeyMode::Minor,
        }),
        "B" | "b" => Some(CamelotKey {
            number,
            mode: KeyMode::Major,
        }),
        // Open Key 1 is Camelot 8.
        "M" | "m" => Some(CamelotKey {
            number: (number + 6) % 12 + 1,
            mode: KeyMode::Minor,
        }),
        "D" | "d" => Some(CamelotKey {
            number: (number + 6) % 12 + 1,
            mode: KeyMode::Major,
        }),
        _ => None,
    }
}

/// Musical key notation such as "Abm", "G# minor", "B m" or "Cmaj". No mode word means major.
fn parse_musical(text: &str) -> Option<CamelotKey> {
    let mut chars = text.chars();
    let natural: i32 = match chars.next()?.to_ascii_uppercase() {
        'C' => 0,
        'D' => 2,
        'E' => 4,
        'F' => 5,
        'G' => 7,
        'A' => 9,
        'B' => 11,
        _ => return None,
    };
    let rest = chars.as_str();
    let (pitch_class, rest) = match rest.chars().next() {
        Some(c @ ('#' | '♯')) => (natural + 1, &rest[c.len_utf8()..]),
        Some(c @ ('b' | '♭')) => (natural - 1, &rest[c.len_utf8()..]),
        _ => (natural, rest),
    };
    let mode = match rest.trim().to_ascii_lowercase().as_str() {
        "" | "maj" | "major" => KeyMode::Major,
        "m" | "min" | "minor" => KeyMode::Minor,
        _ => return None,
    };
    Some(camelot_of_pitch(pitch_class, mode))
}

/// libKeyFinder's `key_t` code from its `constants.h`: 0 is A major, 1 is A minor, and each
/// following pair of major and minor keys is one semitone higher, up to 23 for A♭ minor.
/// Code 24 means silence and maps to `None`, as does any code outside 0 to 23.
pub fn camelot_from_keyfinder(key_t: i32) -> Option<CamelotKey> {
    if !(0..24).contains(&key_t) {
        return None;
    }
    let mode = if key_t % 2 == 0 {
        KeyMode::Major
    } else {
        KeyMode::Minor
    };
    // A is pitch class 9 when C is 0.
    Some(camelot_of_pitch(9 + key_t / 2, mode))
}

/// The Camelot key of a tonic, given as a pitch class where C is 0, and a mode.
fn camelot_of_pitch(pitch_class: i32, mode: KeyMode) -> CamelotKey {
    // A minor key sits on the wheel at the same number as its relative major, three semitones up.
    let major_pitch_class = match mode {
        KeyMode::Major => pitch_class,
        KeyMode::Minor => pitch_class + 3,
    }
    .rem_euclid(12);
    // Each step around the wheel is a fifth (7 semitones); C major is 8B.
    let number = ((major_pitch_class * 7 + 7) % 12 + 1) as u8;
    CamelotKey { number, mode }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Camelot wheel: code, musical spellings
    /// (the main one first, then enharmonic ones) and the Open Key code.
    const WHEEL: [(&str, &[&str], &str); 24] = [
        ("1A", &["Abm", "G#m", "A♭ minor", "G♯ minor"], "6m"),
        ("2A", &["Ebm", "D#m", "E♭ minor", "D♯ minor"], "7m"),
        ("3A", &["Bbm", "A#m", "B♭ minor", "A♯ minor"], "8m"),
        ("4A", &["Fm", "E#m", "F minor"], "9m"),
        ("5A", &["Cm", "B#m", "C minor"], "10m"),
        ("6A", &["Gm", "G minor"], "11m"),
        ("7A", &["Dm", "D minor"], "12m"),
        ("8A", &["Am", "A minor"], "1m"),
        ("9A", &["Em", "Fbm", "E minor"], "2m"),
        ("10A", &["Bm", "Cbm", "B minor"], "3m"),
        ("11A", &["F#m", "Gbm", "F♯ minor", "G♭ minor"], "4m"),
        ("12A", &["Dbm", "C#m", "D♭ minor", "C♯ minor"], "5m"),
        ("1B", &["B", "Cb", "B major", "C♭ major"], "6d"),
        ("2B", &["F#", "Gb", "F♯ major", "G♭ major"], "7d"),
        ("3B", &["Db", "C#", "D♭ major", "C♯ major"], "8d"),
        ("4B", &["Ab", "G#", "A♭ major", "G♯ major"], "9d"),
        ("5B", &["Eb", "D#", "E♭ major", "D♯ major"], "10d"),
        ("6B", &["Bb", "A#", "B♭ major", "A♯ major"], "11d"),
        ("7B", &["F", "E#", "F major"], "12d"),
        ("8B", &["C", "B#", "C major"], "1d"),
        ("9B", &["G", "G major"], "2d"),
        ("10B", &["D", "D major"], "3d"),
        ("11B", &["A", "A major"], "4d"),
        ("12B", &["E", "Fb", "E major"], "5d"),
    ];

    fn code_of(raw: &str) -> Option<String> {
        parse_key_tag(raw).map(|k| k.code())
    }

    #[test]
    fn camelot_codes_parse_plain_and_zero_padded() {
        for (code, _, _) in WHEEL {
            assert_eq!(code_of(code).as_deref(), Some(code), "{code}");
            let padded = format!("{code:0>3}");
            assert_eq!(code_of(&padded).as_deref(), Some(code), "{padded}");
            assert_eq!(
                code_of(&code.to_lowercase()).as_deref(),
                Some(code),
                "lowercase {code}"
            );
            assert_eq!(
                code_of(&format!("  {code} ")).as_deref(),
                Some(code),
                "padded with spaces"
            );
        }
        assert_eq!(code_of("08A").as_deref(), Some("8A"));
    }

    #[test]
    fn open_keys_parse_to_their_camelot_keys() {
        for (code, _, open_key) in WHEEL {
            assert_eq!(code_of(open_key).as_deref(), Some(code), "{open_key}");
            assert_eq!(
                code_of(&open_key.to_uppercase()).as_deref(),
                Some(code),
                "{open_key} uppercase"
            );
        }
    }

    #[test]
    fn musical_key_notation_parses_with_sharps_flats_and_mode_words() {
        for (code, spellings, _) in WHEEL {
            for spelling in spellings {
                assert_eq!(code_of(spelling).as_deref(), Some(code), "{spelling}");
            }
        }
        let more = [
            ("B m", "10A"),
            ("Bmin", "10A"),
            ("Bbmin", "3A"),
            ("A#min", "3A"),
            ("Ebminor", "2A"),
            ("F# Minor", "11A"),
            ("A♭m", "1A"),
            ("c#m", "12A"),
            ("Gmaj", "9B"),
            ("D Major", "10B"),
            ("C♯", "3B"),
        ];
        for (spelling, code) in more {
            assert_eq!(code_of(spelling).as_deref(), Some(code), "{spelling}");
        }
    }

    #[test]
    fn mixed_in_key_base64_json_parses_its_key_field() {
        // base64 of {"key": "Cm", "source": "mixedinkey", "algorithm": 94}
        assert_eq!(
            code_of("eyJrZXkiOiAiQ20iLCAic291cmNlIjogIm1peGVkaW5rZXkiLCAiYWxnb3JpdGhtIjogOTR9")
                .as_deref(),
            Some("5A")
        );
        // base64 of {"algorithm": 94, "key": "F#m", "source": "mixedinkey"}
        assert_eq!(
            code_of("eyJhbGdvcml0aG0iOiA5NCwgImtleSI6ICJGI20iLCAic291cmNlIjogIm1peGVkaW5rZXkifQ==")
                .as_deref(),
            Some("11A")
        );
        // base64 of {"source": "mixedinkey"} and of "not json"
        assert_eq!(code_of("eyJzb3VyY2UiOiAibWl4ZWRpbmtleSJ9"), None);
        assert_eq!(code_of("bm90IGpzb24="), None);
    }

    #[test]
    fn junk_key_text_does_not_parse() {
        let junk = [
            "",
            "   ",
            "0A",
            "13A",
            "00A",
            "123A",
            "8C",
            "8",
            "A8",
            "m",
            "H",
            "Hm",
            "Abx",
            "Am7",
            "A minor key",
            "unknown",
            "-",
            "?",
            "Energy 7",
            "{\"key\": \"Cm\"}",
            "@@@@",
        ];
        for raw in junk {
            assert_eq!(code_of(raw), None, "{raw:?}");
        }
    }

    #[test]
    fn key_fields_give_the_first_field_that_parses() {
        let fields = |values: &[&str]| values.iter().map(|v| v.to_string()).collect::<Vec<_>>();
        assert_eq!(
            parse_key_fields(&fields(&["", "Energy 7", "7m", "8A"]))
                .map(|k| k.code())
                .as_deref(),
            Some("2A")
        );
        assert_eq!(
            parse_key_fields(&fields(&["9A"]))
                .map(|k| k.code())
                .as_deref(),
            Some("9A")
        );
        assert_eq!(parse_key_fields(&fields(&["junk", " "])), None);
        assert_eq!(parse_key_fields(&[]), None);
    }

    #[test]
    fn keyfinder_codes_map_to_camelot_keys_and_silence_maps_to_none() {
        // libKeyFinder's key_t order in constants.h, as Camelot:
        // A, Am, Bb, Bbm, B, Bm, C, Cm, and so on.
        let expected = [
            "11B", "8A", "6B", "3A", "1B", "10A", "8B", "5A", "3B", "12A", "10B", "7A", "5B", "2A",
            "12B", "9A", "7B", "4A", "2B", "11A", "9B", "6A", "4B", "1A",
        ];
        for (key_t, camelot) in (0..).zip(expected) {
            assert_eq!(
                camelot_from_keyfinder(key_t).map(|k| k.code()).as_deref(),
                Some(camelot),
                "key_t {key_t}"
            );
        }
        assert_eq!(camelot_from_keyfinder(24), None, "silence");
        assert_eq!(camelot_from_keyfinder(-1), None, "shim error");
        assert_eq!(camelot_from_keyfinder(25), None);
    }

    #[test]
    fn bpm_text_parses_integers_and_decimals_and_rejects_blank_junk_and_zero() {
        let valid = [
            ("124", 124.0),
            (" 98 ", 98.0),
            ("124.5", 124.5),
            ("87.25", 87.25),
            ("220", 220.0),
        ];
        for (raw, bpm) in valid {
            assert_eq!(parse_bpm_tag(raw), Some(bpm), "{raw:?}");
        }
        let invalid = [
            "", "  ", "0", "0.0", "-120", "abc", "124 BPM", "NaN", "inf", "1e40",
        ];
        for raw in invalid {
            assert_eq!(parse_bpm_tag(raw), None, "{raw:?}");
        }
    }
}
