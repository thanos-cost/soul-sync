//! Pure deterministic heuristic title parser.
//!
//! Normalizes Unicode dash separators and apostrophe variants, strips textfile leading track
//! numbers, removes common YouTube noise markers and standalone year tags, extracts parenthesized
//! or bracketed version qualifiers into [`ParsedTitle::version`], normalizes featured-artist
//! credits to `feat.` inside [`ParsedTitle::title`], and splits `"Artist - Title"` before
//! case-insensitive `"Title by Artist"`. Unsplit inputs fall back to `artist = ""` and
//! `title = raw_title.trim()`.

use std::sync::OnceLock;

use regex::Regex;

use super::types::{ParsedTitle, TitleParseInput, TitleParseKind};

struct HeuristicPatterns {
    unicode_dash_sep: Option<Regex>,
    spaced_ascii_dash: Option<Regex>,
    leading_track_word: Option<Regex>,
    leading_num_delim: Option<Regex>,
    leading_num_dash: Option<Regex>,
    trailing_sep_noise: Option<Regex>,
    trailing_bare_noise: Option<Regex>,
    version_keyword: Option<Regex>,
    featured_bracket_inner: Option<Regex>,
    featured_bracket_group: Option<Regex>,
    featured_inline: Option<Regex>,
    artist_trailing_featured: Option<Regex>,
}

fn patterns() -> &'static HeuristicPatterns {
    static PATTERNS: OnceLock<HeuristicPatterns> = OnceLock::new();
    PATTERNS.get_or_init(|| HeuristicPatterns {
        unicode_dash_sep: Regex::new(r"\s+[\u{2013}\u{2014}\u{2015}]\s+").ok(),
        spaced_ascii_dash: Regex::new(r"\s+-\s+").ok(),
        leading_track_word: Regex::new(r"(?i)^track\s+\d+\s*(?:[-.:)]\s*|\s+)").ok(),
        leading_num_delim: Regex::new(r"^\d{1,3}\s*[.)]\s+").ok(),
        leading_num_dash: Regex::new(r"^\d{1,3}\s+-\s+").ok(),
        trailing_sep_noise: Regex::new(
            r"(?i)\s*(?:\||//|-)\s*(?:official\s+music\s+video|official\s+lyric\s+video|official\s+visualizer|official\s+video|official\s+audio|music\s+video|lyric\s+video|lyrics\s+video|lyrics|visualizer|hd|hq|4k)\s*$",
        )
        .ok(),
        trailing_bare_noise: Regex::new(
            r"(?i)\s+(?:official\s+music\s+video|official\s+lyric\s+video|official\s+visualizer|official\s+video|official\s+audio|music\s+video|lyric\s+video|lyrics\s+video|lyrics|visualizer)\s*$",
        )
        .ok(),
        version_keyword: Regex::new(
            r"(?i)\b(?:radio\s+edit|remix(?:ed)?|edit|extended|dub|vip|live|acoustic|remaster(?:ed)?|instrumental|rework|bootleg|flip|mix)\b",
        )
        .ok(),
        featured_bracket_inner: Regex::new(r"(?i)^(?:feat\.?|ft\.?|featuring)\s+\S").ok(),
        featured_bracket_group: Regex::new(
            r"(?i)[\(\[]\s*(?:feat\.?|ft\.?|featuring)\s+([^)\]]+?)\s*[\)\]]",
        )
        .ok(),
        featured_inline: Regex::new(r"(?i)\b(?:ft\.|feat\.?|featuring)\s+").ok(),
        artist_trailing_featured: Regex::new(
            r"(?i)^(?P<main>.+?)\s+(?:[\(\[]\s*(?:feat\.?|ft\.?|featuring)\s+(?P<pguest>.+?)\s*[\)\]]|(?:feat\.?|ft\.|featuring)\s+(?P<guest>.+?))\s*$",
        )
        .ok(),
    })
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn normalize_punctuation(raw: &str) -> String {
    let mut normalized = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\u{2018}' | '\u{2019}' | '\u{02BC}' | '\u{2032}' | '`' => normalized.push('\''),
            '\u{00A0}' => normalized.push(' '),
            other => normalized.push(other),
        }
    }

    let pats = patterns();
    let with_dashes = match &pats.unicode_dash_sep {
        Some(re) => re.replace_all(&normalized, " - ").into_owned(),
        None => normalized,
    };
    let with_clean_sep = match &pats.spaced_ascii_dash {
        Some(re) => re.replace_all(&with_dashes, " - ").into_owned(),
        None => with_dashes,
    };
    collapse_whitespace(&with_clean_sep)
}

fn strip_leading_track_number(text: &str) -> String {
    let pats = patterns();
    if let Some(re) = &pats.leading_track_word {
        if let Some(m) = re.find(text) {
            return text[m.end()..].trim_start().to_string();
        }
    }
    if let Some(re) = &pats.leading_num_delim {
        if let Some(m) = re.find(text) {
            return text[m.end()..].trim_start().to_string();
        }
    }
    if let Some(re) = &pats.leading_num_dash {
        if let Some(m) = re.find(text) {
            let remainder = text[m.end()..].trim_start();
            if split_artist_and_title(remainder).is_some() {
                return remainder.to_string();
            }
        }
    }
    text.to_string()
}

fn is_standalone_year(lower: &str) -> bool {
    lower.len() == 4
        && (lower.starts_with("19") || lower.starts_with("20"))
        && lower.bytes().all(|b| b.is_ascii_digit())
}

fn is_single_noise_token(lower: &str) -> bool {
    let cleaned = collapse_whitespace(lower);
    if cleaned.is_empty() || is_standalone_year(&cleaned) {
        return true;
    }
    matches!(
        cleaned.as_str(),
        "official music video"
            | "official video"
            | "official audio"
            | "official lyric video"
            | "official visualizer"
            | "official hd video"
            | "official 4k video"
            | "official 4k music video"
            | "official hd music video"
            | "official music video hd"
            | "official video hd"
            | "official video 4k"
            | "official audio hd"
            | "music video"
            | "lyric video"
            | "lyrics video"
            | "lyrics"
            | "visualizer"
            | "hd"
            | "hq"
            | "4k"
            | "hd audio"
            | "hq audio"
            | "4k video"
            | "4k uhd"
            | "1080p"
            | "audio"
    )
}

fn is_noise_bracket_content(inner: &str) -> bool {
    let lower = inner.trim().to_ascii_lowercase();
    if is_single_noise_token(&lower) {
        return true;
    }
    if lower.contains('|') || lower.contains('/') || lower.contains(" - ") {
        let parts: Vec<&str> = lower
            .split(['|', '/'])
            .flat_map(|part| part.split(" - "))
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .collect();
        return !parts.is_empty() && parts.iter().all(|part| is_single_noise_token(part));
    }
    false
}

/// Find the byte index of the matching closing delimiter (`)` or `]`) for the opening delimiter at
/// `open_idx`, supporting nested pairs of the same delimiter.
fn find_matching_close(
    text: &str,
    open_idx: usize,
    open_ch: char,
    close_ch: char,
) -> Option<usize> {
    let mut depth = 0usize;
    for (offset, ch) in text[open_idx..].char_indices() {
        if ch == open_ch {
            depth += 1;
        } else if ch == close_ch {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(open_idx + offset);
            }
        }
    }
    None
}

fn strip_bracketed_noise(text: &str) -> (String, bool) {
    let mut out = String::with_capacity(text.len());
    let mut idx = 0usize;
    let mut stripped_any = false;

    while idx < text.len() {
        let rest = &text[idx..];
        let Some(ch) = rest.chars().next() else {
            break;
        };

        if ch == '(' || ch == '[' {
            let close_ch = if ch == '(' { ')' } else { ']' };
            if let Some(close_idx) = find_matching_close(text, idx, ch, close_ch) {
                let inner = &text[idx + ch.len_utf8()..close_idx];
                if is_noise_bracket_content(inner) {
                    out.push(' ');
                    stripped_any = true;
                } else {
                    out.push_str(&text[idx..=close_idx]);
                }
                idx = close_idx + close_ch.len_utf8();
                continue;
            }
        }

        out.push(ch);
        idx += ch.len_utf8();
    }

    (collapse_whitespace(&out), stripped_any)
}

fn trim_dangling_trailing_separator(text: &str) -> String {
    let mut current = text.trim();
    while let Some(prefix) = current
        .strip_suffix(" -")
        .or_else(|| current.strip_suffix(" |"))
        .or_else(|| current.strip_suffix(" //"))
    {
        current = prefix.trim_end();
    }
    current.to_string()
}

fn strip_trailing_unbracketed_noise(text: &str) -> String {
    let pats = patterns();
    let mut current = text.trim().to_string();

    loop {
        let mut changed = false;

        if let Some(re) = &pats.trailing_sep_noise {
            if let Some(m) = re.find(&current) {
                let prefix = current[..m.start()].trim();
                if !prefix.is_empty() {
                    current = prefix.to_string();
                    changed = true;
                }
            }
        }

        if !changed {
            if let Some(re) = &pats.trailing_bare_noise {
                if let Some(m) = re.find(&current) {
                    let prefix = current[..m.start()].trim();
                    if !prefix.is_empty() {
                        current = prefix.to_string();
                        changed = true;
                    }
                }
            }
        }

        if !changed {
            break;
        }
    }

    collapse_whitespace(&current)
}

fn find_first_top_level_dash_sep(text: &str) -> Option<usize> {
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;

    for (idx, ch) in text.char_indices() {
        match ch {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            ' ' if paren_depth == 0 && bracket_depth == 0 && text[idx..].starts_with(" - ") => {
                return Some(idx);
            }
            _ => {}
        }
    }

    None
}

fn find_last_top_level_by_sep(text: &str) -> Option<(usize, usize)> {
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut last_match: Option<(usize, usize)> = None;

    for (idx, ch) in text.char_indices() {
        match ch {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            ' ' if paren_depth == 0 && bracket_depth == 0 => {
                let tail = &text[idx..];
                if tail.len() >= 4 {
                    let bytes = tail.as_bytes();
                    if bytes[0] == b' '
                        && bytes[1].eq_ignore_ascii_case(&b'b')
                        && bytes[2].eq_ignore_ascii_case(&b'y')
                        && bytes[3] == b' '
                    {
                        last_match = Some((idx, 4));
                    }
                }
            }
            _ => {}
        }
    }

    last_match
}

fn split_artist_and_title(text: &str) -> Option<(String, String)> {
    if let Some(idx) = find_first_top_level_dash_sep(text) {
        let artist = text[..idx].trim();
        let title = text[idx + 3..].trim();
        if !artist.is_empty() && !title.is_empty() {
            return Some((artist.to_string(), title.to_string()));
        }
        return None;
    }

    if let Some((idx, sep_len)) = find_last_top_level_by_sep(text) {
        let title = text[..idx].trim();
        let artist = text[idx + sep_len..].trim();
        if !artist.is_empty() && !title.is_empty() {
            return Some((artist.to_string(), title.to_string()));
        }
    }

    None
}

fn is_featured_bracket_content(inner: &str) -> bool {
    let trimmed = inner.trim();
    patterns()
        .featured_bracket_inner
        .as_ref()
        .is_some_and(|re| re.is_match(trimmed))
}

fn is_version_qualifier(inner: &str) -> bool {
    let trimmed = inner.trim();
    if trimmed.is_empty() || is_featured_bracket_content(trimmed) {
        return false;
    }
    patterns()
        .version_keyword
        .as_ref()
        .is_some_and(|re| re.is_match(trimmed))
}

fn extract_version_qualifiers(text: &str, versions: &mut Vec<String>) -> String {
    let mut out = String::with_capacity(text.len());
    let mut idx = 0usize;

    while idx < text.len() {
        let rest = &text[idx..];
        let Some(ch) = rest.chars().next() else {
            break;
        };

        if ch == '(' || ch == '[' {
            let close_ch = if ch == '(' { ')' } else { ']' };
            if let Some(close_idx) = find_matching_close(text, idx, ch, close_ch) {
                let inner = &text[idx + ch.len_utf8()..close_idx];
                if is_version_qualifier(inner) {
                    let clean = collapse_whitespace(inner);
                    if !clean.is_empty() {
                        versions.push(clean);
                    }
                    out.push(' ');
                } else {
                    out.push_str(&text[idx..=close_idx]);
                }
                idx = close_idx + close_ch.len_utf8();
                continue;
            }
        }

        out.push(ch);
        idx += ch.len_utf8();
    }

    collapse_whitespace(&out)
}

fn normalize_featured_artists(artist: &str, title: &str) -> (String, String) {
    let pats = patterns();
    let mut clean_artist = artist.trim().to_string();
    let mut clean_title = title.trim().to_string();

    if let Some(re) = &pats.artist_trailing_featured {
        if let Some(caps) = re.captures(&clean_artist) {
            let main = caps.name("main").map(|m| m.as_str().trim()).unwrap_or("");
            let guest = caps
                .name("pguest")
                .or_else(|| caps.name("guest"))
                .map(|m| m.as_str().trim())
                .unwrap_or("");
            if !main.is_empty() && !guest.is_empty() {
                let next_artist = main.to_string();
                let next_title = format!("{clean_title} feat. {guest}");
                clean_artist = next_artist;
                clean_title = next_title;
            }
        }
    }

    if let Some(re) = &pats.featured_bracket_group {
        clean_title = re.replace_all(&clean_title, "feat. $1").into_owned();
    }
    if let Some(re) = &pats.featured_inline {
        clean_title = re.replace_all(&clean_title, "feat. ").into_owned();
    }

    (
        collapse_whitespace(&clean_artist),
        collapse_whitespace(&clean_title),
    )
}

/// Parse `input` deterministically without calling any external API.
///
/// When a title cannot be split cleanly into a non-empty artist and title, returns `artist = ""`,
/// `title = raw_title.trim()`, and `version = None`.
pub fn parse_heuristic(input: &TitleParseInput) -> ParsedTitle {
    let raw_trimmed = input.raw_title().trim();
    if raw_trimmed.is_empty() {
        return ParsedTitle::default();
    }

    let unsplit_fallback = || ParsedTitle {
        artist: String::new(),
        title: raw_trimmed.to_string(),
        version: None,
    };

    let mut working = normalize_punctuation(raw_trimmed);
    if input.kind() == TitleParseKind::TextfileLine {
        working = strip_leading_track_number(&working);
    }

    let (after_brackets, stripped_first) = strip_bracketed_noise(&working);
    working = if stripped_first {
        trim_dangling_trailing_separator(&after_brackets)
    } else {
        after_brackets
    };
    working = strip_trailing_unbracketed_noise(&working);
    let (after_second, stripped_second) = strip_bracketed_noise(&working);
    working = if stripped_second {
        trim_dangling_trailing_separator(&after_second)
    } else {
        after_second
    };

    let Some((artist_raw, title_raw)) = split_artist_and_title(&working) else {
        return unsplit_fallback();
    };

    let mut versions = Vec::new();
    let title_no_ver = extract_version_qualifiers(&title_raw, &mut versions);
    let artist_no_ver = extract_version_qualifiers(&artist_raw, &mut versions);

    let (artist, title) = normalize_featured_artists(&artist_no_ver, &title_no_ver);
    if artist.is_empty() || title.is_empty() {
        return unsplit_fallback();
    }

    let version = if versions.is_empty() {
        None
    } else {
        Some(versions.join(", "))
    };

    ParsedTitle::normalized(artist, title, version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_static_heuristic_regexes_compile() {
        let pats = patterns();
        assert!(pats.unicode_dash_sep.is_some());
        assert!(pats.spaced_ascii_dash.is_some());
        assert!(pats.leading_track_word.is_some());
        assert!(pats.leading_num_delim.is_some());
        assert!(pats.leading_num_dash.is_some());
        assert!(pats.trailing_sep_noise.is_some());
        assert!(pats.trailing_bare_noise.is_some());
        assert!(pats.version_keyword.is_some());
        assert!(pats.featured_bracket_inner.is_some());
        assert!(pats.featured_bracket_group.is_some());
        assert!(pats.featured_inline.is_some());
        assert!(pats.artist_trailing_featured.is_some());
    }

    #[test]
    fn parse_heuristic_accepts_youtube_title_with_context_input() {
        let splittable = TitleParseInput::youtube_title_with_context(
            "Flume - Say It (Illenium Remix) [Official Audio]",
            "Flume",
            "Description text",
        );
        assert_eq!(
            parse_heuristic(&splittable),
            ParsedTitle {
                artist: "Flume".to_string(),
                title: "Say It".to_string(),
                version: Some("Illenium Remix".to_string()),
            }
        );

        let unsplittable =
            TitleParseInput::youtube_title_with_context("Back Around", "half·alive - Topic", "");
        assert_eq!(
            parse_heuristic(&unsplittable),
            ParsedTitle {
                artist: String::new(),
                title: "Back Around".to_string(),
                version: None,
            }
        );
    }

    #[test]
    fn parse_heuristic_trims_dangling_separator_left_after_stripping_bracketed_noise() {
        let parsed = parse_heuristic(&TitleParseInput::youtube_title(
            "Four Tet - Baby - (Official Video)",
        ));
        assert_eq!(
            parsed,
            ParsedTitle {
                artist: "Four Tet".to_string(),
                title: "Baby".to_string(),
                version: None,
            }
        );

        let pipe = parse_heuristic(&TitleParseInput::youtube_title(
            "Burial - Archangel | [Official Audio]",
        ));
        assert_eq!(
            pipe,
            ParsedTitle {
                artist: "Burial".to_string(),
                title: "Archangel".to_string(),
                version: None,
            }
        );
    }
}
