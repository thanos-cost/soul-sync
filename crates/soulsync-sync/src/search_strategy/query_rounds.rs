//! Progressive Soulseek search query round builder (`automator/main.py::build_query_rounds`).

use serde::{Deserialize, Serialize};

/// One search round: candidate Soulseek queries and the title string used when verifying matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryRound {
    pub queries: Vec<String>,
    pub match_title: String,
}

fn strip_paren_symbols(text: &str) -> String {
    text.chars()
        .filter(|&ch| !matches!(ch, '(' | ')' | '[' | ']'))
        .collect()
}

/// Remove parenthesized or bracketed groups (with any preceding whitespace) matching Python's
/// `re.sub(r"\s*[\(\[][^)\]]*[\)\]]", "", text).strip()`.
fn strip_paren_content(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut idx = 0usize;

    while idx < text.len() {
        let rest = &text[idx..];
        let mut ws_bytes = 0usize;
        for ch in rest.chars() {
            if ch.is_whitespace() {
                ws_bytes += ch.len_utf8();
            } else {
                break;
            }
        }

        let after_ws = &rest[ws_bytes..];
        let Some(first_non_ws) = after_ws.chars().next() else {
            out.push_str(rest);
            break;
        };

        if matches!(first_non_ws, '(' | '[') {
            let group_body = &after_ws[first_non_ws.len_utf8()..];
            if let Some(close_rel) = group_body.find([')', ']']) {
                idx += ws_bytes + first_non_ws.len_utf8() + close_rel + 1;
                continue;
            }
            // No closing delimiter remains anywhere in `text`, so no further match can start.
            out.push_str(rest);
            break;
        }

        let advance = ws_bytes + first_non_ws.len_utf8();
        out.push_str(&rest[..advance]);
        idx += advance;
    }

    out.trim().to_string()
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Build ordered search rounds for an artist and track title.
///
/// Round 1 keeps version descriptors (with parentheses/brackets stripped from the query); when
/// the title carries parenthetical or bracketed suffixes and retains a non-empty core title,
/// Round 2 falls back to the base title.
pub fn build_query_rounds(artist: &str, title: &str) -> Vec<QueryRound> {
    let artist_clean = artist.trim();
    let title_clean = title.trim();
    let full_title = collapse_whitespace(&strip_paren_symbols(title_clean));
    let core_title = collapse_whitespace(&strip_paren_content(title_clean));

    if artist_clean.is_empty() && full_title.is_empty() {
        return Vec::new();
    }

    let mut rounds = Vec::with_capacity(2);

    if !artist_clean.is_empty() && !full_title.is_empty() {
        rounds.push(QueryRound {
            queries: vec![
                format!("{artist_clean} {full_title}"),
                format!("{artist_clean} - {full_title}"),
            ],
            match_title: title_clean.to_string(),
        });
    } else if !full_title.is_empty() {
        rounds.push(QueryRound {
            queries: vec![full_title.clone()],
            match_title: title_clean.to_string(),
        });
    } else {
        rounds.push(QueryRound {
            queries: vec![artist_clean.to_string()],
            match_title: title_clean.to_string(),
        });
    }

    if !core_title.is_empty() && core_title != full_title {
        if !artist_clean.is_empty() {
            rounds.push(QueryRound {
                queries: vec![
                    format!("{artist_clean} {core_title}"),
                    format!("{artist_clean} - {core_title}"),
                ],
                match_title: core_title,
            });
        } else {
            rounds.push(QueryRound {
                queries: vec![core_title.clone()],
                match_title: core_title,
            });
        }
    }

    rounds
}
