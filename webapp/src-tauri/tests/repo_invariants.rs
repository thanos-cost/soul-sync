//! Workspace-wide repository invariant tests enforcing `CODING_STANDARDS.md`.

use std::fs;
use std::path::{Component, Path, PathBuf};

/// Normalize `path` as a workspace-relative POSIX path using `/`.
fn workspace_relative_posix_path(repo_root: &Path, path: &Path) -> Result<String, String> {
    let rel = path.strip_prefix(repo_root).map_err(|err| {
        format!(
            "failed to make {} relative to {}: {err}",
            path.display(),
            repo_root.display()
        )
    })?;
    let mut parts = Vec::new();
    for component in rel.components() {
        match component {
            Component::Normal(seg) => parts.push(seg.to_string_lossy().into_owned()),
            Component::CurDir => {}
            other => {
                return Err(format!(
                    "unexpected path component {other:?} in {}",
                    rel.display()
                ));
            }
        }
    }
    Ok(parts.join("/"))
}

/// Every `.rs` file under `dir`, recursively.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries =
        fs::read_dir(dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
    for entry in entries {
        let path = entry
            .map_err(|err| format!("failed to read entry under {}: {err}", dir.display()))?
            .path();
        if path.is_dir() {
            rust_files(&path, out)?;
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
    Ok(())
}

/// Workspace member paths declared under `[workspace] members` in `<repo_root>/Cargo.toml`.
fn workspace_members(repo_root: &Path) -> Result<Vec<String>, String> {
    let manifest_path = repo_root.join("Cargo.toml");
    let manifest = fs::read_to_string(&manifest_path)
        .map_err(|err| format!("failed to read {}: {err}", manifest_path.display()))?;
    let mut in_workspace = false;
    let mut in_members = false;
    let mut raw = String::new();
    for line in manifest.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.starts_with('[') {
            in_workspace = line == "[workspace]";
            in_members = false;
            continue;
        }
        if !in_workspace {
            continue;
        }
        if !in_members {
            if let Some(rest) = line.strip_prefix("members") {
                let rest = rest.trim_start();
                if let Some(rest) = rest.strip_prefix('=') {
                    in_members = true;
                    raw.push_str(rest);
                    if rest.contains(']') {
                        break;
                    }
                }
            }
        } else {
            raw.push_str(line);
            if line.contains(']') {
                break;
            }
        }
    }
    let start = raw
        .find('[')
        .ok_or_else(|| format!("missing [workspace] members in {}", manifest_path.display()))?;
    let end = raw[start + 1..]
        .find(']')
        .map(|i| start + 1 + i)
        .ok_or_else(|| {
            format!(
                "unterminated [workspace] members in {}",
                manifest_path.display()
            )
        })?;
    let members: Vec<String> = raw[start + 1..end]
        .split(',')
        .map(|s| s.trim().trim_matches('"').to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if members.is_empty() {
        return Err(format!(
            "[workspace] members is empty in {}",
            manifest_path.display()
        ));
    }
    Ok(members)
}

fn scan_or_replace_across_workspace(repo_root: &Path) -> Result<Vec<String>, String> {
    let forbidden = ["OR", "REPLACE"].join(" ");
    let members = workspace_members(repo_root)?;
    let mut files = Vec::new();
    for member in &members {
        let src_dir = repo_root.join(member).join("src");
        let before = files.len();
        rust_files(&src_dir, &mut files)?;
        if files.len() == before {
            return Err(format!(
                "scanned zero Rust source files under {}",
                src_dir.display()
            ));
        }
    }
    if files.is_empty() {
        return Err("scanned zero Rust source files across workspace".to_string());
    }
    let mut violations = Vec::new();
    for path in files {
        let text = fs::read_to_string(&path)
            .map_err(|err| format!("failed to read {}: {err}", path.display()))?;
        for (n, line) in text.lines().enumerate() {
            if !line.trim_start().starts_with("//") && line.to_uppercase().contains(&forbidden) {
                violations.push(format!("{}:{}: {}", path.display(), n + 1, line.trim()));
            }
        }
    }
    Ok(violations)
}

/// `CODING_STANDARDS.md` rule 1 forbids SQL naming `songs`, `source_songs`, `album_files`,
/// or delivery tables (`delivered_*`) anywhere outside `SongStore`
/// (`crates/soulsync-sync/src/songs/store.rs`), the sync crate migrations and the Phase 6
/// importer (`crates/soulsync-sync/src/importer/`). Even
/// `SongLifecycle` (`songs/lifecycle.rs`) and the song types hold no such SQL.
#[test]
fn no_song_table_sql_outside_song_store() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let members = workspace_members(&repo_root).unwrap();
    for expected in [
        "crates/soulsync-core",
        "crates/soulsync-sync",
        "webapp/src-tauri",
    ] {
        assert!(
            members.iter().any(|member| member == expected),
            "workspace members {members:?} missing {expected}"
        );
    }
    if let Err(failures) = song_table_sql_invariant::check_song_table_sql_invariant(&repo_root) {
        panic!(
            "CODING_STANDARDS.md rule 1 invariant failed ({} issue(s)):\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

/// `CODING_STANDARDS.md` rule 1: inside `songs`, every `SongStore` function that writes a
/// status (`songs`, `source_songs`, `album_files`, `pipeline_runs`) or a delivery record stays
/// `pub(super)` or private, and `mod store` stays private, so only `SongLifecycle` can call it.
#[test]
fn song_status_writes_stay_private_to_song_lifecycle() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if let Err(failures) =
        song_table_sql_invariant::status_privacy::check_song_status_privacy(&repo_root)
    {
        panic!(
            "CODING_STANDARDS.md rule 1 status privacy invariant failed ({} issue(s)):\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

/// `CODING_STANDARDS.md` rule 2 forbids SQL `OR REPLACE` in production code.
/// In SQLite, `OR REPLACE` deletes the existing row first, which fires `ON DELETE CASCADE`.
#[test]
fn no_sql_statement_uses_or_replace() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let members = workspace_members(&repo_root).unwrap();
    for expected in [
        "crates/soulsync-core",
        "crates/soulsync-sync",
        "webapp/src-tauri",
    ] {
        assert!(
            members.iter().any(|member| member == expected),
            "workspace members {members:?} missing {expected}"
        );
    }
    let violations = scan_or_replace_across_workspace(&repo_root).unwrap();
    assert!(violations.is_empty(), "{violations:#?}");
}

/// `CODING_STANDARDS.md` rule 4 requires typed error enums on every new public crate API.
/// Phase 0 legacy functions live in `typed_error_baseline.txt`; never add new entries.
#[test]
fn no_new_public_crate_api_returns_string_error() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let members = workspace_members(&repo_root).unwrap();
    for expected in ["crates/soulsync-core", "crates/soulsync-sync"] {
        assert!(
            members.iter().any(|member| member == expected),
            "workspace members {members:?} missing {expected}"
        );
    }
    let baseline_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/typed_error_baseline.txt");
    let baseline_text = fs::read_to_string(&baseline_path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", baseline_path.display()));
    if let Err(failures) =
        typed_error_invariant::check_typed_error_invariant(&repo_root, &baseline_text)
    {
        panic!(
            "CODING_STANDARDS.md rule 4 invariant failed ({} issue(s)):\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

/// `CODING_STANDARDS.md` requires tests to capture tracing events only through
/// `soulsync_test_support::capture_tracing` or `soulsync_test_support::capture_tracing_async`.
#[test]
fn no_raw_tracing_subscribers_in_tests() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let members = workspace_members(&repo_root).unwrap();
    for expected in [
        "crates/soulsync-core",
        "crates/soulsync-sync",
        "crates/soulsync-test-support",
        "webapp/src-tauri",
    ] {
        assert!(
            members.iter().any(|member| member == expected),
            "workspace members {members:?} missing {expected}"
        );
    }
    if let Err(failures) =
        tracing_test_support_invariant::check_tracing_test_support_invariant(&repo_root)
    {
        panic!(
            "CODING_STANDARDS.md test tracing capture invariant failed ({} issue(s)):\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

#[test]
fn or_replace_scan_checks_every_workspace_crate_and_rejects_empty_source_sets() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\n  \"crates/soulsync-core\",\n  \"crates/soulsync-sync\",\n  \"webapp/src-tauri\",\n]\n",
    )
    .unwrap();
    fs::create_dir_all(root.join("crates/soulsync-core/src")).unwrap();
    fs::create_dir_all(root.join("crates/soulsync-sync/src")).unwrap();
    fs::create_dir_all(root.join("webapp/src-tauri/src")).unwrap();
    fs::write(
        root.join("crates/soulsync-core/src/lib.rs"),
        "pub fn ok() {}\n",
    )
    .unwrap();
    fs::write(root.join("webapp/src-tauri/src/lib.rs"), "pub fn ok() {}\n").unwrap();

    // Empty src/ in crates/soulsync-sync must fail rather than pass silently.
    assert!(
        scan_or_replace_across_workspace(root).is_err(),
        "empty crate src/ must fail"
    );

    fs::write(
        root.join("crates/soulsync-sync/src/lib.rs"),
        "pub fn ok() {}\n",
    )
    .unwrap();
    assert!(scan_or_replace_across_workspace(root).unwrap().is_empty());

    let forbidden_sql = [
        "let _q = \"INSERT ",
        "OR",
        " ",
        "REPLACE",
        " INTO files VALUES (1)\";\n",
    ]
    .concat();
    fs::write(
        root.join("crates/soulsync-core/src/store.rs"),
        forbidden_sql,
    )
    .unwrap();
    let violations = scan_or_replace_across_workspace(root).unwrap();
    assert_eq!(violations.len(), 1, "{violations:#?}");
    assert!(violations[0].contains("store.rs:1:"), "{violations:#?}");

    // Empty workspace member list must fail.
    let empty_ws = tempfile::tempdir().unwrap();
    fs::write(
        empty_ws.path().join("Cargo.toml"),
        "[workspace]\nmembers = []\n",
    )
    .unwrap();
    assert!(
        scan_or_replace_across_workspace(empty_ws.path()).is_err(),
        "empty workspace members must fail"
    );
}

/// The staging delete rule (`crates/soulsync-sync/src/staging/mod.rs`, ADR-0005): every file
/// delete under a staging folder goes through `StagingIndex::delete`. So no file under
/// `crates/soulsync-sync/src` outside the staging module calls `remove_file`, `remove_dir` or
/// `remove_dir_all`, except the files below, which delete outside the staging folders. Each
/// keeps the exact number of calls it has, so a new delete call fails here and needs review.
const DELETES_OUTSIDE_STAGING: &[(&str, usize, &str)] = &[
    (
        "logging.rs",
        1,
        "rotated engine.log files in the data folder",
    ),
    (
        "yt_dlp/release.rs",
        1,
        "a yt-dlp download temp file in its own folder",
    ),
    ("yt_dlp/runner.rs", 1, "the yt-dlp runner's own temp folder"),
    (
        "yt_dlp/updater.rs",
        9,
        "yt-dlp versions and links in its own install folder",
    ),
    (
        "delivery/safety.rs",
        5,
        "dest root: delivery temp files, placed entries undone, a replaced MP3",
    ),
    (
        "delivery/place.rs",
        2,
        "dest root temp sweep; temp files inside a staging folder go through the rule",
    ),
];

/// Production delete calls per file under `src_dir`, keyed by the path relative to it. Lines
/// after a `#[cfg(test)]` module and comment lines do not count.
fn staging_delete_calls(src_dir: &Path) -> Result<Vec<(String, usize, Vec<String>)>, String> {
    let mut files = Vec::new();
    rust_files(src_dir, &mut files)?;
    if files.is_empty() {
        return Err(format!(
            "scanned zero Rust files under {}",
            src_dir.display()
        ));
    }
    let mut found = Vec::new();
    for path in files {
        let text = fs::read_to_string(&path)
            .map_err(|err| format!("failed to read {}: {err}", path.display()))?;
        let lines: Vec<&str> = text.lines().collect();
        let mut hits = Vec::new();
        for (n, line) in lines.iter().enumerate() {
            let trimmed = line.trim_start();
            if trimmed == "#[cfg(test)]"
                && lines[n + 1..]
                    .iter()
                    .find(|next| !next.trim().is_empty())
                    .is_some_and(|next| next.trim_start().starts_with("mod "))
            {
                break;
            }
            if trimmed.starts_with("//") {
                continue;
            }
            if ["remove_file(", "remove_dir(", "remove_dir_all("]
                .iter()
                .any(|call| line.contains(call))
            {
                hits.push(format!("{}:{}: {}", path.display(), n + 1, trimmed));
            }
        }
        if !hits.is_empty() {
            let rel = path
                .strip_prefix(src_dir)
                .map_err(|err| err.to_string())?
                .to_string_lossy()
                .replace('\\', "/");
            found.push((rel, hits.len(), hits));
        }
    }
    Ok(found)
}

fn check_staging_delete_invariant(src_dir: &Path) -> Result<(), Vec<String>> {
    let found = staging_delete_calls(src_dir).map_err(|err| vec![err])?;
    let mut failures = Vec::new();
    for (rel, count, hits) in &found {
        if rel.starts_with("staging/") {
            continue;
        }
        match DELETES_OUTSIDE_STAGING.iter().find(|(file, ..)| file == rel) {
            Some((_, allowed, _)) if count == allowed => {}
            Some((_, allowed, reason)) => failures.push(format!(
                "{rel} has {count} delete calls, {allowed} allowed ({reason}):\n{}",
                hits.join("\n")
            )),
            None => failures.push(format!(
                "{rel} deletes files outside the staging module; staged files go through StagingIndex::delete:\n{}",
                hits.join("\n")
            )),
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

#[test]
fn no_file_delete_in_the_sync_crate_bypasses_the_staging_delete_rule() {
    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/soulsync-sync/src");
    if let Err(failures) = check_staging_delete_invariant(&src_dir) {
        panic!(
            "staging delete rule invariant failed ({} issue(s)):\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

#[test]
fn staging_delete_scan_flags_a_new_delete_call_and_ignores_test_modules() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path();
    fs::create_dir_all(src.join("staging")).unwrap();
    fs::create_dir_all(src.join("transfers")).unwrap();
    fs::write(
        src.join("staging/mod.rs"),
        "fn d(p: &Path) { let _ = fs::remove_file(p); }\n",
    )
    .unwrap();
    fs::write(
        src.join("transfers/poll.rs"),
        "fn ok() {}\n// fs::remove_file(p) in a comment\n#[cfg(test)]\nmod tests {\n    fn t() { fs::remove_file(p).unwrap(); }\n}\n",
    )
    .unwrap();
    assert!(check_staging_delete_invariant(src).is_ok());

    fs::write(
        src.join("transfers/poll.rs"),
        "fn bad(p: &Path) { let _ = std::fs::remove_file(p); }\n",
    )
    .unwrap();
    let failures = check_staging_delete_invariant(src).unwrap_err();
    assert_eq!(failures.len(), 1, "{failures:#?}");
    assert!(failures[0].contains("transfers/poll.rs"), "{failures:#?}");

    fs::write(src.join("transfers/poll.rs"), "fn ok() {}\n").unwrap();
    fs::write(
        src.join("logging.rs"),
        "fn a() { fs::remove_file(p); fs::remove_dir(q); }\nfn b() {}\n",
    )
    .unwrap();
    // One line with two calls counts once: two lines are needed to exceed the allowance of 1.
    assert!(check_staging_delete_invariant(src).is_ok());
    fs::write(
        src.join("logging.rs"),
        "fn a() { fs::remove_file(p); }\nfn b() { fs::remove_dir(q); }\n",
    )
    .unwrap();
    assert!(check_staging_delete_invariant(src).is_err());

    let empty = tempfile::tempdir().unwrap();
    assert!(
        check_staging_delete_invariant(empty.path()).is_err(),
        "an empty source tree must fail"
    );
}

mod typed_error_invariant {
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::fs;
    use std::path::{Component, Path};

    const MAX_ALIAS_EXPANSION_DEPTH: usize = 8;

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub(super) struct TypedErrorFinding {
        pub(super) symbol: String,
        pub(super) forbidden_error: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Token {
        Ident(String),
        Lifetime(String),
        Literal,
        Arrow,      // ->
        FatArrow,   // =>
        ColonColon, // ::
        Punct(char),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Visibility {
        Private,
        Restricted,
        Public,
    }

    #[derive(Debug, Clone)]
    struct AliasParam {
        name: String,
        default: Option<Vec<Token>>,
    }

    #[derive(Debug, Clone)]
    struct LocalTypeAlias {
        params: Vec<AliasParam>,
        target: Vec<Token>,
    }

    #[derive(Debug, Default)]
    struct ScopeInfo {
        /// Map from locally declared struct/enum/union name to whether any non-test
        /// declaration in this scope has unrestricted `pub` visibility.
        type_is_public: HashMap<String, bool>,
        /// Locally declared `type` aliases in this scope (non-test).
        type_aliases: HashMap<String, LocalTypeAlias>,
    }

    pub(super) fn scan_typed_error_findings(source: &str) -> Vec<TypedErrorFinding> {
        let tokens = tokenize(source);
        let mut findings = Vec::new();
        scan_module_scope(&tokens, "", &mut findings);
        findings
    }

    fn is_ident_start(ch: char) -> bool {
        ch == '_' || ch.is_alphabetic()
    }

    fn is_ident_continue(ch: char) -> bool {
        ch == '_' || ch.is_alphanumeric()
    }

    fn try_lex_raw_string(bytes: &[u8], start: usize) -> Option<usize> {
        let prefix_len = if bytes.get(start..start + 2) == Some(b"br")
            || bytes.get(start..start + 2) == Some(b"cr")
        {
            2
        } else if bytes.get(start) == Some(&b'r') {
            1
        } else {
            return None;
        };

        let mut i = start + prefix_len;
        let mut hashes = 0usize;
        while bytes.get(i) == Some(&b'#') {
            hashes += 1;
            i += 1;
        }
        if bytes.get(i) != Some(&b'"') {
            return None;
        }
        i += 1; // skip opening quote

        while i < bytes.len() {
            if bytes[i] == b'"' {
                let mut matched = 0usize;
                while matched < hashes && bytes.get(i + 1 + matched) == Some(&b'#') {
                    matched += 1;
                }
                if matched == hashes {
                    return Some(i + 1 + hashes);
                }
            }
            i += 1;
        }
        Some(bytes.len())
    }

    fn skip_quoted_string(bytes: &[u8], quote_idx: usize) -> usize {
        let mut i = quote_idx + 1;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                i = (i + 2).min(bytes.len());
            } else if bytes[i] == b'"' {
                return i + 1;
            } else {
                i += 1;
            }
        }
        bytes.len()
    }

    fn skip_escaped_char_literal(bytes: &[u8], quote_idx: usize) -> usize {
        // Starts at opening `'` where `bytes[quote_idx + 1] == b'\\'`.
        let mut i = (quote_idx + 3).min(bytes.len());
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                return i + 1;
            }
            i += 1;
        }
        bytes.len()
    }

    fn tokenize(source: &str) -> Vec<Token> {
        let bytes = source.as_bytes();
        let mut tokens = Vec::new();
        let mut i = 0usize;

        while i < bytes.len() {
            let b = bytes[i];

            // Whitespace
            if b.is_ascii_whitespace() {
                i += 1;
                continue;
            }

            // Line comment (including doc comments `///` and `//!`)
            if b == b'/' && bytes.get(i + 1) == Some(&b'/') {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }

            // Nested block comment
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                let mut depth = 1usize;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                continue;
            }

            // Raw string literals (`r"..."`, `r#"..."#`, `br#"..."#`, `cr#"..."#`)
            if let Some(end) = try_lex_raw_string(bytes, i) {
                tokens.push(Token::Literal);
                i = end;
                continue;
            }

            // Raw identifier (`r#ident`)
            if b == b'r' && bytes.get(i + 1) == Some(&b'#') {
                if let Some(ch) = source[i + 2..].chars().next() {
                    if is_ident_start(ch) {
                        let start = i;
                        i += 2 + ch.len_utf8();
                        while let Some(next) = source[i..].chars().next() {
                            if is_ident_continue(next) {
                                i += next.len_utf8();
                            } else {
                                break;
                            }
                        }
                        tokens.push(Token::Ident(source[start..i].to_string()));
                        continue;
                    }
                }
            }

            // Byte or C string literal (`b"..."`, `c"..."`)
            if (b == b'b' || b == b'c') && bytes.get(i + 1) == Some(&b'"') {
                i = skip_quoted_string(bytes, i + 1);
                tokens.push(Token::Literal);
                continue;
            }

            // Byte char literal (`b'...'`)
            if b == b'b' && bytes.get(i + 1) == Some(&b'\'') {
                let q = i + 1;
                if bytes.get(q + 1) == Some(&b'\\') {
                    i = skip_escaped_char_literal(bytes, q);
                } else if let Some(ch) = source[q + 1..].chars().next() {
                    let after = q + 1 + ch.len_utf8();
                    i = if bytes.get(after) == Some(&b'\'') {
                        after + 1
                    } else {
                        after
                    };
                } else {
                    i = bytes.len();
                }
                tokens.push(Token::Literal);
                continue;
            }

            // Normal string literal (`"..."`)
            if b == b'"' {
                i = skip_quoted_string(bytes, i);
                tokens.push(Token::Literal);
                continue;
            }

            // Char literal or lifetime
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\\') {
                    i = skip_escaped_char_literal(bytes, i);
                    tokens.push(Token::Literal);
                    continue;
                }
                if let Some(ch) = source[i + 1..].chars().next() {
                    let after = i + 1 + ch.len_utf8();
                    if ch != '\'' && ch != '\n' && ch != '\r' && bytes.get(after) == Some(&b'\'') {
                        i = after + 1;
                        tokens.push(Token::Literal);
                        continue;
                    }
                }
                let start = i;
                i += 1;
                while let Some(next) = source[i..].chars().next() {
                    if is_ident_continue(next) {
                        i += next.len_utf8();
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Lifetime(source[start..i].to_string()));
                continue;
            }

            // Multi-char punctuation (`->`, `=>`, `::`)
            if b == b'-' && bytes.get(i + 1) == Some(&b'>') {
                tokens.push(Token::Arrow);
                i += 2;
                continue;
            }
            if b == b'=' && bytes.get(i + 1) == Some(&b'>') {
                tokens.push(Token::FatArrow);
                i += 2;
                continue;
            }
            if b == b':' && bytes.get(i + 1) == Some(&b':') {
                tokens.push(Token::ColonColon);
                i += 2;
                continue;
            }

            // Number literal
            if b.is_ascii_digit() {
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(Token::Literal);
                continue;
            }

            // Identifier or keyword
            let Some(ch) = source[i..].chars().next() else {
                break;
            };
            if is_ident_start(ch) {
                let start = i;
                i += ch.len_utf8();
                while let Some(next) = source[i..].chars().next() {
                    if is_ident_continue(next) {
                        i += next.len_utf8();
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Ident(source[start..i].to_string()));
                continue;
            }

            // Single-char punctuation (including `<`, `>`, `{`, `}`, `(`, `)`, `[`, `]`)
            tokens.push(Token::Punct(ch));
            i += ch.len_utf8();
        }

        tokens
    }

    fn is_ident(tok: Option<&Token>, expected: &str) -> bool {
        matches!(tok, Some(Token::Ident(s)) if s == expected)
    }

    fn is_punct(tok: Option<&Token>, expected: char) -> bool {
        matches!(tok, Some(Token::Punct(c)) if *c == expected)
    }

    fn find_matching_delim(
        tokens: &[Token],
        open_idx: usize,
        open: char,
        close: char,
    ) -> Option<usize> {
        if !is_punct(tokens.get(open_idx), open) {
            return None;
        }
        let mut depth = 1usize;
        let mut i = open_idx + 1;
        while i < tokens.len() {
            if is_punct(Some(&tokens[i]), open) {
                depth += 1;
            } else if is_punct(Some(&tokens[i]), close) {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            i += 1;
        }
        None
    }

    #[derive(Debug, Default, Clone, Copy)]
    struct BracketDepth {
        paren: usize,
        bracket: usize,
        brace: usize,
        angle: usize,
    }

    impl BracketDepth {
        fn is_zero(self) -> bool {
            self.paren == 0 && self.bracket == 0 && self.brace == 0 && self.angle == 0
        }

        fn is_zero_ignoring_brace(self) -> bool {
            self.paren == 0 && self.bracket == 0 && self.angle == 0
        }

        fn step(&mut self, tok: &Token) {
            match tok {
                Token::Punct('(') => self.paren += 1,
                Token::Punct(')') => self.paren = self.paren.saturating_sub(1),
                Token::Punct('[') => self.bracket += 1,
                Token::Punct(']') => self.bracket = self.bracket.saturating_sub(1),
                Token::Punct('{') => self.brace += 1,
                Token::Punct('}') => self.brace = self.brace.saturating_sub(1),
                Token::Punct('<') if self.paren == 0 && self.bracket == 0 && self.brace == 0 => {
                    self.angle += 1;
                }
                Token::Punct('>') if self.paren == 0 && self.bracket == 0 && self.brace == 0 => {
                    self.angle = self.angle.saturating_sub(1);
                }
                _ => {}
            }
        }
    }

    enum AttrOutcome {
        None,
        Normal,
        OuterCfgTest,
        InnerCfgTest,
        Unterminated,
    }

    fn consume_attr(tokens: &[Token], i: &mut usize) -> AttrOutcome {
        if !is_punct(tokens.get(*i), '#') {
            return AttrOutcome::None;
        }
        if is_punct(tokens.get(*i + 1), '!') && is_punct(tokens.get(*i + 2), '[') {
            if let Some(close) = find_matching_delim(tokens, *i + 2, '[', ']') {
                let test_only = is_cfg_test_only_attr(&tokens[*i + 3..close]);
                *i = close + 1;
                return if test_only {
                    AttrOutcome::InnerCfgTest
                } else {
                    AttrOutcome::Normal
                };
            }
            return AttrOutcome::Unterminated;
        }
        if is_punct(tokens.get(*i + 1), '[') {
            if let Some(close) = find_matching_delim(tokens, *i + 1, '[', ']') {
                let test_only = is_cfg_test_only_attr(&tokens[*i + 2..close]);
                *i = close + 1;
                return if test_only {
                    AttrOutcome::OuterCfgTest
                } else {
                    AttrOutcome::Normal
                };
            }
            return AttrOutcome::Unterminated;
        }
        AttrOutcome::None
    }

    struct ParsedTypePath<'a> {
        leading_colons: bool,
        segments: Vec<&'a str>,
        args: Option<&'a [Token]>,
    }

    impl<'a> ParsedTypePath<'a> {
        fn local_name(&self) -> Option<&'a str> {
            if !self.leading_colons && self.segments.len() == 1 {
                Some(self.segments[0])
            } else if !self.leading_colons && self.segments.len() == 2 && self.segments[0] == "self"
            {
                Some(self.segments[1])
            } else {
                None
            }
        }
    }

    fn find_matching_angle(tokens: &[Token], open_idx: usize) -> Option<usize> {
        if !is_punct(tokens.get(open_idx), '<') {
            return None;
        }
        let mut depth = BracketDepth {
            angle: 1,
            ..BracketDepth::default()
        };
        let mut i = open_idx + 1;
        while i < tokens.len() {
            depth.step(&tokens[i]);
            if depth.is_zero() {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn split_top_level(tokens: &[Token], sep: char) -> Vec<&[Token]> {
        let mut parts = Vec::new();
        let mut start = 0usize;
        let mut depth = BracketDepth::default();
        for (i, tok) in tokens.iter().enumerate() {
            if matches!(tok, Token::Punct(c) if *c == sep) && depth.is_zero() {
                parts.push(&tokens[start..i]);
                start = i + 1;
            } else {
                depth.step(tok);
            }
        }
        if start <= tokens.len() {
            let tail = &tokens[start..];
            if !tail.is_empty() {
                parts.push(tail);
            }
        }
        parts
    }

    fn is_cfg_expr_test_only(expr: &[Token]) -> bool {
        if expr.len() == 1 && is_ident(expr.first(), "test") {
            return true;
        }
        if expr.len() >= 3
            && is_punct(expr.get(1), '(')
            && find_matching_delim(expr, 1, '(', ')') == Some(expr.len() - 1)
        {
            let inner = &expr[2..expr.len() - 1];
            let parts = split_top_level(inner, ',');
            if is_ident(expr.first(), "all") {
                return parts.iter().any(|part| is_cfg_expr_test_only(part));
            }
            if is_ident(expr.first(), "any") {
                return !parts.is_empty() && parts.iter().all(|part| is_cfg_expr_test_only(part));
            }
        }
        false
    }

    fn is_cfg_test_only_attr(attr_inner: &[Token]) -> bool {
        if attr_inner.len() >= 3
            && is_ident(attr_inner.first(), "cfg")
            && is_punct(attr_inner.get(1), '(')
            && find_matching_delim(attr_inner, 1, '(', ')') == Some(attr_inner.len() - 1)
        {
            return is_cfg_expr_test_only(&attr_inner[2..attr_inner.len() - 1]);
        }
        false
    }

    fn parse_visibility(tokens: &[Token], i: &mut usize) -> Visibility {
        if !is_ident(tokens.get(*i), "pub") {
            return Visibility::Private;
        }
        *i += 1;
        if is_punct(tokens.get(*i), '(') {
            if let Some(close) = find_matching_delim(tokens, *i, '(', ')') {
                *i = close + 1;
            } else {
                *i = tokens.len();
            }
            Visibility::Restricted
        } else {
            Visibility::Public
        }
    }

    /// Skip tokens up to and including the next `;` at depth 0, or up to and including a
    /// balanced `{ ... }` block at depth 0 (whichever comes first).
    fn skip_item_tail(tokens: &[Token], mut i: usize) -> usize {
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut angle = 0usize;
        while i < tokens.len() {
            match tokens[i] {
                Token::Punct('(') => paren += 1,
                Token::Punct(')') => paren = paren.saturating_sub(1),
                Token::Punct('[') => bracket += 1,
                Token::Punct(']') => bracket = bracket.saturating_sub(1),
                Token::Punct('<') if paren == 0 && bracket == 0 => angle += 1,
                Token::Punct('>') if paren == 0 && bracket == 0 => {
                    angle = angle.saturating_sub(1);
                }
                Token::Punct('{') if paren == 0 && bracket == 0 && angle == 0 => {
                    return find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                }
                Token::Punct('{') => {
                    i = find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                    continue;
                }
                Token::Punct(';') if paren == 0 && bracket == 0 && angle == 0 => {
                    return i + 1;
                }
                _ => {}
            }
            i += 1;
        }
        tokens.len()
    }

    /// Skip tokens up to and including the terminating `;` at depth 0, jumping over nested
    /// `{ ... }`, `( ... )`, and `[ ... ]` groups (used for `const`, `static`, `use`, `type`).
    fn skip_to_semicolon(tokens: &[Token], mut i: usize) -> usize {
        while i < tokens.len() {
            match tokens[i] {
                Token::Punct('{') => {
                    i = find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                }
                Token::Punct('(') => {
                    i = find_matching_delim(tokens, i, '(', ')')
                        .map_or(tokens.len(), |end| end + 1);
                }
                Token::Punct('[') => {
                    i = find_matching_delim(tokens, i, '[', ']')
                        .map_or(tokens.len(), |end| end + 1);
                }
                Token::Punct(';') => return i + 1,
                _ => i += 1,
            }
        }
        tokens.len()
    }

    /// Advance past function/item modifiers (`default`, `const` when followed by a fn
    /// modifier or `fn`, `async`, `unsafe`, `extern [abi]`).
    fn skip_fn_modifiers(tokens: &[Token], i: &mut usize) {
        loop {
            let is_const_fn_modifier = is_ident(tokens.get(*i), "const")
                && (is_ident(tokens.get(*i + 1), "fn")
                    || is_ident(tokens.get(*i + 1), "unsafe")
                    || is_ident(tokens.get(*i + 1), "extern"));
            if is_ident(tokens.get(*i), "default")
                || is_ident(tokens.get(*i), "async")
                || is_ident(tokens.get(*i), "unsafe")
                || is_const_fn_modifier
            {
                *i += 1;
            } else if is_ident(tokens.get(*i), "extern") {
                if is_ident(tokens.get(*i + 1), "crate") {
                    break;
                }
                let after_abi = if matches!(tokens.get(*i + 1), Some(Token::Literal)) {
                    *i + 2
                } else {
                    *i + 1
                };
                if is_ident(tokens.get(after_abi), "fn") {
                    *i = after_abi;
                } else {
                    break;
                }
            } else {
                break;
            }
        }
    }

    fn parse_type_alias_item(
        tokens: &[Token],
        type_kw_idx: usize,
    ) -> (Option<(String, LocalTypeAlias)>, usize) {
        let mut i = type_kw_idx + 1;
        let name = match tokens.get(i) {
            Some(Token::Ident(name)) => {
                i += 1;
                name.clone()
            }
            _ => return (None, skip_to_semicolon(tokens, i)),
        };

        let mut params = Vec::new();
        if is_punct(tokens.get(i), '<') {
            if let Some(close) = find_matching_angle(tokens, i) {
                for part in split_top_level(&tokens[i + 1..close], ',') {
                    if part.is_empty()
                        || matches!(part.first(), Some(Token::Lifetime(_)))
                        || is_ident(part.first(), "const")
                    {
                        continue;
                    }
                    if let Some(Token::Ident(param_name)) = part.first() {
                        let default = find_top_level_punct(part, '=')
                            .map(|eq_idx| part[eq_idx + 1..].to_vec());
                        params.push(AliasParam {
                            name: param_name.clone(),
                            default,
                        });
                    }
                }
                i = close + 1;
            } else {
                return (None, tokens.len());
            }
        }

        // Skip optional `where ...` before `=`.
        let mut depth = BracketDepth::default();
        while i < tokens.len() {
            if depth.is_zero() && is_punct(Some(&tokens[i]), '=') {
                i += 1;
                break;
            }
            if depth.is_zero() && is_punct(Some(&tokens[i]), ';') {
                return (None, i + 1);
            }
            depth.step(&tokens[i]);
            i += 1;
        }

        // Collect target type up to `;` or `where` at depth 0.
        let target_start = i;
        depth = BracketDepth::default();
        while i < tokens.len() {
            if depth.is_zero() && is_ident(Some(&tokens[i]), "where") {
                let target = tokens[target_start..i].to_vec();
                let next = skip_to_semicolon(tokens, i + 1);
                return (Some((name, LocalTypeAlias { params, target })), next);
            }
            if depth.is_zero() && is_punct(Some(&tokens[i]), ';') {
                let target = tokens[target_start..i].to_vec();
                return (Some((name, LocalTypeAlias { params, target })), i + 1);
            }
            depth.step(&tokens[i]);
            i += 1;
        }

        (
            Some((
                name,
                LocalTypeAlias {
                    params,
                    target: tokens[target_start..].to_vec(),
                },
            )),
            tokens.len(),
        )
    }

    fn find_top_level_punct(tokens: &[Token], target: char) -> Option<usize> {
        let mut depth = BracketDepth::default();
        for (i, tok) in tokens.iter().enumerate() {
            if depth.is_zero() && is_punct(Some(tok), target) {
                return Some(i);
            }
            depth.step(tok);
        }
        None
    }

    fn collect_scope_info(tokens: &[Token]) -> ScopeInfo {
        let mut info = ScopeInfo::default();
        let mut i = 0usize;
        let mut pending_cfg_test = false;

        while i < tokens.len() {
            match consume_attr(tokens, &mut i) {
                AttrOutcome::InnerCfgTest => return ScopeInfo::default(),
                AttrOutcome::OuterCfgTest => {
                    pending_cfg_test = true;
                    continue;
                }
                AttrOutcome::Normal => continue,
                AttrOutcome::Unterminated => break,
                AttrOutcome::None => {}
            }

            if is_punct(tokens.get(i), ';') {
                pending_cfg_test = false;
                i += 1;
                continue;
            }

            let cfg_test = pending_cfg_test;
            pending_cfg_test = false;

            let vis = parse_visibility(tokens, &mut i);
            skip_fn_modifiers(tokens, &mut i);

            if is_ident(tokens.get(i), "struct")
                || is_ident(tokens.get(i), "enum")
                || is_ident(tokens.get(i), "union")
            {
                if !cfg_test {
                    if let Some(Token::Ident(name)) = tokens.get(i + 1) {
                        let entry = info.type_is_public.entry(name.clone()).or_insert(false);
                        if vis == Visibility::Public {
                            *entry = true;
                        }
                    }
                }
                i = skip_item_tail(tokens, i + 1);
            } else if is_ident(tokens.get(i), "type") {
                let (parsed, next) = parse_type_alias_item(tokens, i);
                if !cfg_test {
                    if let Some((name, alias)) = parsed {
                        info.type_aliases.insert(name, alias);
                    }
                }
                i = next;
            } else if is_ident(tokens.get(i), "const")
                || is_ident(tokens.get(i), "static")
                || is_ident(tokens.get(i), "use")
            {
                i = skip_to_semicolon(tokens, i + 1);
            } else if is_ident(tokens.get(i), "extern") {
                if is_ident(tokens.get(i + 1), "crate") {
                    i = skip_to_semicolon(tokens, i + 2);
                } else {
                    i = skip_item_tail(tokens, i + 1);
                }
            } else {
                i = skip_item_tail(tokens, i);
            }
        }

        info
    }

    fn scan_module_scope(
        tokens: &[Token],
        mod_prefix: &str,
        findings: &mut Vec<TypedErrorFinding>,
    ) {
        let scope_info = collect_scope_info(tokens);
        let mut i = 0usize;
        let mut pending_cfg_test = false;

        while i < tokens.len() {
            match consume_attr(tokens, &mut i) {
                AttrOutcome::InnerCfgTest => return,
                AttrOutcome::OuterCfgTest => {
                    pending_cfg_test = true;
                    continue;
                }
                AttrOutcome::Normal => continue,
                AttrOutcome::Unterminated => break,
                AttrOutcome::None => {}
            }

            if is_punct(tokens.get(i), ';') {
                pending_cfg_test = false;
                i += 1;
                continue;
            }

            let cfg_test = pending_cfg_test;
            pending_cfg_test = false;

            let vis = parse_visibility(tokens, &mut i);
            skip_fn_modifiers(tokens, &mut i);

            if is_ident(tokens.get(i), "fn") {
                let (parsed, next) = parse_fn_signature(tokens, i);
                if !cfg_test && vis == Visibility::Public {
                    if let Some((fn_name, ret_ty)) = parsed {
                        if let Some(err) =
                            find_forbidden_error(&ret_ty, &scope_info.type_aliases, 0)
                        {
                            findings.push(TypedErrorFinding {
                                symbol: format!("{mod_prefix}{fn_name}"),
                                forbidden_error: err,
                            });
                        }
                    }
                }
                i = next;
            } else if is_ident(tokens.get(i), "trait") {
                let trait_name = match tokens.get(i + 1) {
                    Some(Token::Ident(name)) => Some(name.clone()),
                    _ => None,
                };
                if let Some((body_open, body_close)) = find_item_block(tokens, i + 1) {
                    if !cfg_test && vis == Visibility::Public {
                        if let Some(name) = trait_name {
                            let prefix = format!("{mod_prefix}{name}::");
                            scan_trait_body(
                                &tokens[body_open + 1..body_close],
                                &prefix,
                                &scope_info,
                                findings,
                            );
                        }
                    }
                    i = body_close + 1;
                } else {
                    i = skip_item_tail(tokens, i + 1);
                }
            } else if is_ident(tokens.get(i), "impl") {
                let (header, body_bounds) = parse_impl_header(tokens, i);
                if let Some((body_open, body_close)) = body_bounds {
                    if !cfg_test {
                        if let ImplHeader::Inherent {
                            target_name,
                            is_local,
                        } = header
                        {
                            let is_private_local = is_local
                                && scope_info.type_is_public.get(&target_name) == Some(&false);
                            if !is_private_local {
                                let prefix = format!("{mod_prefix}{target_name}::");
                                scan_inherent_impl_body(
                                    &tokens[body_open + 1..body_close],
                                    &prefix,
                                    &scope_info,
                                    findings,
                                );
                            }
                        }
                    }
                    i = body_close + 1;
                } else {
                    i = skip_item_tail(tokens, i + 1);
                }
            } else if is_ident(tokens.get(i), "type") {
                let (parsed, next) = parse_type_alias_item(tokens, i);
                if !cfg_test && vis == Visibility::Public {
                    if let Some((alias_name, alias)) = parsed {
                        let target = apply_alias_defaults(&alias);
                        if let Some(err) =
                            find_forbidden_error(&target, &scope_info.type_aliases, 0)
                        {
                            findings.push(TypedErrorFinding {
                                symbol: format!("{mod_prefix}{alias_name}"),
                                forbidden_error: err,
                            });
                        }
                    }
                }
                i = next;
            } else if is_ident(tokens.get(i), "mod") {
                let mod_name = match tokens.get(i + 1) {
                    Some(Token::Ident(name)) => Some(name.clone()),
                    _ => None,
                };
                if is_punct(tokens.get(i + 2), '{') {
                    if let Some(body_close) = find_matching_delim(tokens, i + 2, '{', '}') {
                        if !cfg_test {
                            if let Some(name) = mod_name {
                                let child_prefix = format!("{mod_prefix}{name}::");
                                scan_module_scope(
                                    &tokens[i + 3..body_close],
                                    &child_prefix,
                                    findings,
                                );
                            }
                        }
                        i = body_close + 1;
                    } else {
                        break;
                    }
                } else {
                    i = skip_to_semicolon(tokens, i + 1);
                }
            } else if is_ident(tokens.get(i), "const")
                || is_ident(tokens.get(i), "static")
                || is_ident(tokens.get(i), "use")
            {
                i = skip_to_semicolon(tokens, i + 1);
            } else if is_ident(tokens.get(i), "extern") {
                if is_ident(tokens.get(i + 1), "crate") {
                    i = skip_to_semicolon(tokens, i + 2);
                } else {
                    i = skip_item_tail(tokens, i + 1);
                }
            } else if is_ident(tokens.get(i), "struct")
                || is_ident(tokens.get(i), "enum")
                || is_ident(tokens.get(i), "union")
            {
                i = skip_item_tail(tokens, i + 1);
            } else {
                // Macro invocation or other unrecognized item
                i = skip_macro_or_item(tokens, i);
            }
        }
    }

    fn skip_macro_or_item(tokens: &[Token], mut i: usize) -> usize {
        // Handle `macro_rules! name { ... }` or `path::macro!(...);` / `macro! { ... }`.
        let start = i;
        while i < tokens.len() {
            match tokens[i] {
                Token::Punct('!') => {
                    i += 1;
                    if matches!(tokens.get(i), Some(Token::Ident(_))) {
                        i += 1;
                    }
                    if is_punct(tokens.get(i), '{') {
                        return find_matching_delim(tokens, i, '{', '}')
                            .map_or(tokens.len(), |end| end + 1);
                    }
                    if is_punct(tokens.get(i), '(') {
                        let next = find_matching_delim(tokens, i, '(', ')')
                            .map_or(tokens.len(), |end| end + 1);
                        return if is_punct(tokens.get(next), ';') {
                            next + 1
                        } else {
                            next
                        };
                    }
                    if is_punct(tokens.get(i), '[') {
                        let next = find_matching_delim(tokens, i, '[', ']')
                            .map_or(tokens.len(), |end| end + 1);
                        return if is_punct(tokens.get(next), ';') {
                            next + 1
                        } else {
                            next
                        };
                    }
                    return i;
                }
                Token::Punct('{') => {
                    return find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                }
                Token::Punct(';') => return i + 1,
                _ => i += 1,
            }
        }
        if i == start {
            start + 1
        } else {
            i
        }
    }

    fn find_item_block(tokens: &[Token], mut i: usize) -> Option<(usize, usize)> {
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut angle = 0usize;
        while i < tokens.len() {
            match tokens[i] {
                Token::Punct('(') => paren += 1,
                Token::Punct(')') => paren = paren.saturating_sub(1),
                Token::Punct('[') => bracket += 1,
                Token::Punct(']') => bracket = bracket.saturating_sub(1),
                Token::Punct('<') if paren == 0 && bracket == 0 => angle += 1,
                Token::Punct('>') if paren == 0 && bracket == 0 => {
                    angle = angle.saturating_sub(1);
                }
                Token::Punct('{') if paren == 0 && bracket == 0 && angle == 0 => {
                    let close = find_matching_delim(tokens, i, '{', '}')?;
                    return Some((i, close));
                }
                Token::Punct('{') => {
                    i = find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                    continue;
                }
                Token::Punct(';') if paren == 0 && bracket == 0 && angle == 0 => return None,
                _ => {}
            }
            i += 1;
        }
        None
    }

    enum ImplHeader {
        TraitImpl,
        Inherent { target_name: String, is_local: bool },
    }

    fn parse_impl_header(
        tokens: &[Token],
        impl_kw_idx: usize,
    ) -> (ImplHeader, Option<(usize, usize)>) {
        let mut i = impl_kw_idx + 1;
        if is_ident(tokens.get(i), "const") {
            i += 1;
        }
        if is_punct(tokens.get(i), '<') {
            if let Some(close) = find_matching_angle(tokens, i) {
                i = close + 1;
            } else {
                return (ImplHeader::TraitImpl, None);
            }
        }

        let head_start = i;
        let mut head_end = None;
        let mut is_trait_impl = false;
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut angle = 0usize;
        let mut body_open = None;

        while i < tokens.len() {
            match &tokens[i] {
                Token::Punct('(') => paren += 1,
                Token::Punct(')') => paren = paren.saturating_sub(1),
                Token::Punct('[') => bracket += 1,
                Token::Punct(']') => bracket = bracket.saturating_sub(1),
                Token::Punct('<') if paren == 0 && bracket == 0 => angle += 1,
                Token::Punct('>') if paren == 0 && bracket == 0 => {
                    angle = angle.saturating_sub(1);
                }
                Token::Ident(s)
                    if s == "for"
                        && head_end.is_none()
                        && paren == 0
                        && bracket == 0
                        && angle == 0
                        && !is_punct(tokens.get(i + 1), '<') =>
                {
                    is_trait_impl = true;
                }
                Token::Ident(s) if s == "where" && paren == 0 && bracket == 0 && angle == 0 => {
                    head_end.get_or_insert(i);
                }
                Token::Punct('{') if paren == 0 && bracket == 0 && angle == 0 => {
                    head_end.get_or_insert(i);
                    body_open = Some(i);
                    break;
                }
                Token::Punct('{') => {
                    i = find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                    continue;
                }
                Token::Punct(';') if paren == 0 && bracket == 0 && angle == 0 => {
                    return (ImplHeader::TraitImpl, None);
                }
                _ => {}
            }
            i += 1;
        }

        let body_bounds = body_open.and_then(|open| {
            find_matching_delim(tokens, open, '{', '}').map(|close| (open, close))
        });

        if is_trait_impl {
            return (ImplHeader::TraitImpl, body_bounds);
        }

        let target_tokens = &tokens[head_start..head_end.unwrap_or(head_start)];
        let (target_name, is_local) = extract_inherent_impl_target(target_tokens);
        (
            ImplHeader::Inherent {
                target_name,
                is_local,
            },
            body_bounds,
        )
    }

    fn extract_inherent_impl_target(target_tokens: &[Token]) -> (String, bool) {
        if let Some(path) = parse_type_path(target_tokens) {
            if let Some(local) = path.local_name() {
                return (local.to_string(), true);
            }
            if let Some(last) = path.segments.last() {
                return ((*last).to_string(), false);
            }
        }
        (render_tokens(target_tokens), false)
    }

    fn scan_inherent_impl_body(
        body: &[Token],
        type_prefix: &str,
        scope_info: &ScopeInfo,
        findings: &mut Vec<TypedErrorFinding>,
    ) {
        let mut i = 0usize;
        let mut pending_cfg_test = false;

        while i < body.len() {
            match consume_attr(body, &mut i) {
                AttrOutcome::InnerCfgTest => return,
                AttrOutcome::OuterCfgTest => {
                    pending_cfg_test = true;
                    continue;
                }
                AttrOutcome::Normal => continue,
                AttrOutcome::Unterminated => break,
                AttrOutcome::None => {}
            }

            if is_punct(body.get(i), ';') {
                pending_cfg_test = false;
                i += 1;
                continue;
            }

            let cfg_test = pending_cfg_test;
            pending_cfg_test = false;

            let vis = parse_visibility(body, &mut i);
            skip_fn_modifiers(body, &mut i);

            if is_ident(body.get(i), "fn") {
                let (parsed, next) = parse_fn_signature(body, i);
                if !cfg_test && vis == Visibility::Public {
                    if let Some((fn_name, ret_ty)) = parsed {
                        if let Some(err) =
                            find_forbidden_error(&ret_ty, &scope_info.type_aliases, 0)
                        {
                            findings.push(TypedErrorFinding {
                                symbol: format!("{type_prefix}{fn_name}"),
                                forbidden_error: err,
                            });
                        }
                    }
                }
                i = next;
            } else if is_ident(body.get(i), "const") || is_ident(body.get(i), "type") {
                i = skip_to_semicolon(body, i + 1);
            } else {
                i = skip_macro_or_item(body, i);
            }
        }
    }

    fn scan_trait_body(
        body: &[Token],
        trait_prefix: &str,
        scope_info: &ScopeInfo,
        findings: &mut Vec<TypedErrorFinding>,
    ) {
        let mut i = 0usize;
        let mut pending_cfg_test = false;

        while i < body.len() {
            match consume_attr(body, &mut i) {
                AttrOutcome::InnerCfgTest => return,
                AttrOutcome::OuterCfgTest => {
                    pending_cfg_test = true;
                    continue;
                }
                AttrOutcome::Normal => continue,
                AttrOutcome::Unterminated => break,
                AttrOutcome::None => {}
            }

            if is_punct(body.get(i), ';') {
                pending_cfg_test = false;
                i += 1;
                continue;
            }

            let cfg_test = pending_cfg_test;
            pending_cfg_test = false;

            skip_fn_modifiers(body, &mut i);

            if is_ident(body.get(i), "fn") {
                let (parsed, next) = parse_fn_signature(body, i);
                if !cfg_test {
                    if let Some((fn_name, ret_ty)) = parsed {
                        if let Some(err) =
                            find_forbidden_error(&ret_ty, &scope_info.type_aliases, 0)
                        {
                            findings.push(TypedErrorFinding {
                                symbol: format!("{trait_prefix}{fn_name}"),
                                forbidden_error: err,
                            });
                        }
                    }
                }
                i = next;
            } else if is_ident(body.get(i), "const") || is_ident(body.get(i), "type") {
                i = skip_to_semicolon(body, i + 1);
            } else {
                i = skip_macro_or_item(body, i);
            }
        }
    }

    fn parse_fn_signature(
        tokens: &[Token],
        fn_kw_idx: usize,
    ) -> (Option<(String, Vec<Token>)>, usize) {
        let mut i = fn_kw_idx + 1;
        let fn_name = match tokens.get(i) {
            Some(Token::Ident(name)) => {
                i += 1;
                name.clone()
            }
            _ => return (None, skip_item_tail(tokens, i)),
        };

        // Optional generic parameter list `<...>`
        if is_punct(tokens.get(i), '<') {
            if let Some(close) = find_matching_angle(tokens, i) {
                i = close + 1;
            } else {
                return (None, tokens.len());
            }
        }

        // Parameter list `(...)`
        if is_punct(tokens.get(i), '(') {
            if let Some(close) = find_matching_delim(tokens, i, '(', ')') {
                i = close + 1;
            } else {
                return (None, tokens.len());
            }
        } else {
            return (None, skip_item_tail(tokens, i));
        }

        // Optional return type `-> <Type>` at depth 0 right after parameter list
        let mut return_type = Vec::new();
        if matches!(tokens.get(i), Some(Token::Arrow)) {
            i += 1;
            let ret_start = i;
            let mut depth = BracketDepth::default();
            while i < tokens.len() {
                if depth.is_zero_ignoring_brace() && is_punct(Some(&tokens[i]), '{') {
                    return_type = tokens[ret_start..i].to_vec();
                    let next = find_matching_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                    return (Some((fn_name, return_type)), next);
                }
                if depth.is_zero() && is_punct(Some(&tokens[i]), ';') {
                    return_type = tokens[ret_start..i].to_vec();
                    return (Some((fn_name, return_type)), i + 1);
                }
                if depth.is_zero() && is_ident(Some(&tokens[i]), "where") {
                    return_type = tokens[ret_start..i].to_vec();
                    break;
                }
                depth.step(&tokens[i]);
                i += 1;
            }
        }

        let next = skip_item_tail(tokens, i);
        (Some((fn_name, return_type)), next)
    }

    fn unwrap_single_parens(mut ty: &[Token]) -> &[Token] {
        while ty.len() >= 2
            && is_punct(ty.first(), '(')
            && find_matching_delim(ty, 0, '(', ')') == Some(ty.len() - 1)
        {
            let inner = &ty[1..ty.len() - 1];
            if inner.is_empty() || find_top_level_punct(inner, ',').is_some() {
                break;
            }
            ty = inner;
        }
        ty
    }

    /// Parse a type path of the form `[::] seg (:: seg)* [<args>]` spanning all of `ty`.
    fn parse_type_path(ty: &[Token]) -> Option<ParsedTypePath<'_>> {
        let mut i = 0usize;
        let leading_colons = if matches!(ty.first(), Some(Token::ColonColon)) {
            i += 1;
            true
        } else {
            false
        };

        let mut segments = Vec::new();
        loop {
            match ty.get(i) {
                Some(Token::Ident(seg)) => {
                    segments.push(seg.as_str());
                    i += 1;
                }
                _ => return None,
            }
            if matches!(ty.get(i), Some(Token::ColonColon)) {
                i += 1;
                if is_punct(ty.get(i), '<') {
                    break;
                }
            } else {
                break;
            }
        }

        if i == ty.len() {
            return Some(ParsedTypePath {
                leading_colons,
                segments,
                args: None,
            });
        }
        if is_punct(ty.get(i), '<') && find_matching_angle(ty, i) == Some(ty.len() - 1) {
            return Some(ParsedTypePath {
                leading_colons,
                segments,
                args: Some(&ty[i + 1..ty.len() - 1]),
            });
        }
        None
    }

    fn apply_alias_defaults(alias: &LocalTypeAlias) -> Vec<Token> {
        let mut bindings: HashMap<&str, &[Token]> = HashMap::new();
        for param in &alias.params {
            if let Some(default) = &param.default {
                bindings.insert(param.name.as_str(), default.as_slice());
            }
        }
        if bindings.is_empty() {
            return alias.target.clone();
        }
        substitute_type_params(&alias.target, &bindings)
    }

    fn instantiate_alias(alias: &LocalTypeAlias, raw_args: Option<&[Token]>) -> Vec<Token> {
        let type_args: Vec<&[Token]> = raw_args
            .map(|args| {
                split_top_level(args, ',')
                    .into_iter()
                    .filter(|arg| {
                        !(arg.len() == 1 && matches!(arg.first(), Some(Token::Lifetime(_))))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let mut bindings: HashMap<&str, &[Token]> = HashMap::new();
        for (idx, param) in alias.params.iter().enumerate() {
            if let Some(arg) = type_args.get(idx) {
                bindings.insert(param.name.as_str(), *arg);
            } else if let Some(default) = &param.default {
                bindings.insert(param.name.as_str(), default.as_slice());
            }
        }
        if bindings.is_empty() {
            return alias.target.clone();
        }
        substitute_type_params(&alias.target, &bindings)
    }

    fn substitute_type_params(target: &[Token], bindings: &HashMap<&str, &[Token]>) -> Vec<Token> {
        let mut out = Vec::with_capacity(target.len());
        for (idx, tok) in target.iter().enumerate() {
            if let Token::Ident(name) = tok {
                let preceded_by_path =
                    idx > 0 && matches!(target[idx - 1], Token::ColonColon | Token::Punct('.'));
                if !preceded_by_path {
                    if let Some(replacement) = bindings.get(name.as_str()) {
                        out.extend_from_slice(replacement);
                        continue;
                    }
                }
            }
            out.push(tok.clone());
        }
        out
    }

    fn find_forbidden_error(
        ty: &[Token],
        aliases: &HashMap<String, LocalTypeAlias>,
        depth: usize,
    ) -> Option<String> {
        if depth > MAX_ALIAS_EXPANSION_DEPTH {
            return None;
        }
        let ty = unwrap_single_parens(ty);
        if ty.is_empty() {
            return None;
        }

        // Handle `impl Future<Output = Result<_, Forbidden>> + ...`
        if is_ident(ty.first(), "impl") {
            for bound in split_top_level(&ty[1..], '+') {
                let bound = skip_for_binder(unwrap_single_parens(bound));
                if let Some(path) = parse_type_path(bound) {
                    if path.segments.last() == Some(&"Future") {
                        if let Some(args) = path.args {
                            for arg in split_top_level(args, ',') {
                                if is_ident(arg.first(), "Output") && is_punct(arg.get(1), '=') {
                                    if let Some(err) =
                                        find_forbidden_error(&arg[2..], aliases, depth + 1)
                                    {
                                        return Some(err);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            return None;
        }

        if let Some(path) = parse_type_path(ty) {
            // Direct 2-argument `Result<T, E>` (unqualified or path-qualified)
            if path.segments.last() == Some(&"Result") {
                if let Some(args_tokens) = path.args {
                    let split_args = split_top_level(args_tokens, ',');
                    if split_args.len() == 2 {
                        return check_forbidden_error_type(split_args[1], aliases, depth + 1);
                    }
                }
            }

            // Local type alias in the same scope (e.g., `type MyResult<T> = Result<T, String>`)
            if let Some(name) = path.local_name() {
                if let Some(alias) = aliases.get(name) {
                    let expanded = instantiate_alias(alias, path.args);
                    return find_forbidden_error(&expanded, aliases, depth + 1);
                }
            }
        }

        None
    }

    fn skip_for_binder(mut bound: &[Token]) -> &[Token] {
        if is_ident(bound.first(), "for") && is_punct(bound.get(1), '<') {
            if let Some(close) = find_matching_angle(bound, 1) {
                bound = &bound[close + 1..];
            }
        }
        bound
    }

    fn check_forbidden_error_type(
        err_ty: &[Token],
        aliases: &HashMap<String, LocalTypeAlias>,
        depth: usize,
    ) -> Option<String> {
        if depth > MAX_ALIAS_EXPANSION_DEPTH {
            return None;
        }
        let err_ty = unwrap_single_parens(err_ty);
        if err_ty.is_empty() {
            return None;
        }

        // `&str`, `&'static str`, `&'a str`, `&'_ str`
        if is_punct(err_ty.first(), '&') {
            let mut idx = 1usize;
            if matches!(err_ty.get(idx), Some(Token::Lifetime(_))) {
                idx += 1;
            }
            let rest = unwrap_single_parens(&err_ty[idx..]);
            if let Some(path) = parse_type_path(rest) {
                if path.args.is_none()
                    && (path.segments == ["str"]
                        || path.segments == ["primitive", "str"]
                        || path.segments == ["std", "primitive", "str"]
                        || path.segments == ["core", "primitive", "str"])
                {
                    return Some(render_tokens(err_ty));
                }
            }
        }

        if let Some(path) = parse_type_path(err_ty) {
            // `String`, `std::string::String`, `alloc::string::String`
            if path.args.is_none()
                && (path.segments == ["String"]
                    || path.segments == ["string", "String"]
                    || path.segments == ["std", "string", "String"]
                    || path.segments == ["alloc", "string", "String"])
            {
                return Some(render_tokens(err_ty));
            }

            // `Box<dyn Error>`, `Box<dyn std::error::Error + Send + Sync + 'static>`, etc.
            if path.segments == ["Box"]
                || path.segments == ["boxed", "Box"]
                || path.segments == ["std", "boxed", "Box"]
                || path.segments == ["alloc", "boxed", "Box"]
            {
                if let Some(args_tokens) = path.args {
                    let split_args = split_top_level(args_tokens, ',');
                    if let Some(first_arg) = split_args.first() {
                        let inner = unwrap_single_parens(first_arg);
                        if is_ident(inner.first(), "dyn") && dyn_bounds_include_error(&inner[1..]) {
                            return Some(render_tokens(err_ty));
                        }
                    }
                }
            }

            // Local error type alias (e.g., `type ErrMsg = String`)
            if let Some(name) = path.local_name() {
                if let Some(alias) = aliases.get(name) {
                    let expanded = instantiate_alias(alias, path.args);
                    return check_forbidden_error_type(&expanded, aliases, depth + 1);
                }
            }
        }

        None
    }

    fn dyn_bounds_include_error(bounds: &[Token]) -> bool {
        for bound in split_top_level(bounds, '+') {
            let bound = unwrap_single_parens(bound);
            let bound = skip_for_binder(bound);
            if bound.is_empty()
                || matches!(bound.first(), Some(Token::Lifetime(_)))
                || is_punct(bound.first(), '?')
            {
                continue;
            }
            if let Some(path) = parse_type_path(bound) {
                if path.segments == ["Error"]
                    || path.segments == ["error", "Error"]
                    || path.segments == ["std", "error", "Error"]
                    || path.segments == ["core", "error", "Error"]
                {
                    return true;
                }
            }
        }
        false
    }

    fn render_tokens(tokens: &[Token]) -> String {
        let mut out = String::new();
        for (idx, tok) in tokens.iter().enumerate() {
            let piece = match tok {
                Token::Ident(s) | Token::Lifetime(s) => s.as_str(),
                Token::Literal => "_",
                Token::Arrow => "->",
                Token::FatArrow => "=>",
                Token::ColonColon => "::",
                Token::Punct(c) => {
                    if *c == '+' && !out.is_empty() {
                        out.push(' ');
                    }
                    out.push(*c);
                    if *c == '+' || *c == ',' {
                        out.push(' ');
                    }
                    continue;
                }
            };
            if idx > 0 {
                let prev = &tokens[idx - 1];
                let needs_space = matches!(
                    (prev, tok),
                    (Token::Ident(_), Token::Ident(_))
                        | (Token::Lifetime(_), Token::Ident(_))
                        | (Token::Ident(_), Token::Lifetime(_))
                        | (Token::Arrow, _)
                        | (_, Token::Arrow)
                        | (Token::FatArrow, _)
                        | (_, Token::FatArrow)
                );
                if needs_space {
                    out.push(' ');
                }
            }
            out.push_str(piece);
        }
        out
    }

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub(super) struct BaselineEntry {
        pub(super) path: String,
        pub(super) symbol: String,
    }

    fn is_crates_workspace_member(member: &str) -> bool {
        let mut components = Path::new(member).components();
        matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(first)), Some(Component::Normal(_))) if first == "crates"
        )
    }

    pub(super) fn parse_typed_error_baseline(
        text: &str,
    ) -> Result<BTreeSet<BaselineEntry>, Vec<String>> {
        let mut entries = BTreeSet::new();
        let mut errors = Vec::new();

        for (idx, raw_line) in text.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() != 2 {
                errors.push(format!(
                    "malformed baseline line {}: expected `<workspace-relative-path> <symbol>`, found `{line}`",
                    idx + 1
                ));
                continue;
            }
            let entry = BaselineEntry {
                path: fields[0].to_string(),
                symbol: fields[1].to_string(),
            };
            if entry.path.starts_with("crates/soulsync-sync/") {
                errors.push(format!(
                    "invalid baseline entry `{} {}`: crates/soulsync-sync has no Phase 0 legacy exceptions under CODING_STANDARDS.md rule 4; return a typed error enum and never add to the baseline.",
                    entry.path, entry.symbol
                ));
                continue;
            }
            if !entries.insert(entry.clone()) {
                errors.push(format!(
                    "duplicate baseline entry `{} {}` on line {}",
                    entry.path,
                    entry.symbol,
                    idx + 1
                ));
            }
        }

        if errors.is_empty() {
            Ok(entries)
        } else {
            Err(errors)
        }
    }

    pub(super) fn scan_crates_typed_errors(
        repo_root: &Path,
    ) -> Result<BTreeMap<BaselineEntry, String>, Vec<String>> {
        let members = super::workspace_members(repo_root).map_err(|err| vec![err])?;
        let crate_members: Vec<String> = members
            .into_iter()
            .filter(|member| is_crates_workspace_member(member))
            .collect();
        if crate_members.is_empty() {
            return Err(vec![format!(
                "no workspace members under crates/ in {}",
                repo_root.join("Cargo.toml").display()
            )]);
        }

        let mut files = Vec::new();
        for member in &crate_members {
            let src_dir = repo_root.join(member).join("src");
            let before = files.len();
            super::rust_files(&src_dir, &mut files).map_err(|err| vec![err])?;
            if files.len() == before {
                return Err(vec![format!(
                    "scanned zero Rust source files under {}",
                    src_dir.display()
                )]);
            }
        }
        files.sort();

        let mut findings = BTreeMap::new();
        for path in files {
            let rel_path =
                super::workspace_relative_posix_path(repo_root, &path).map_err(|err| vec![err])?;
            let text = fs::read_to_string(&path)
                .map_err(|err| vec![format!("failed to read {}: {err}", path.display())])?;
            for finding in scan_typed_error_findings(&text) {
                findings
                    .entry(BaselineEntry {
                        path: rel_path.clone(),
                        symbol: finding.symbol,
                    })
                    .or_insert(finding.forbidden_error);
            }
        }
        Ok(findings)
    }

    pub(super) fn check_typed_error_invariant(
        repo_root: &Path,
        baseline_text: &str,
    ) -> Result<(), Vec<String>> {
        let baseline = parse_typed_error_baseline(baseline_text)?;
        let findings = scan_crates_typed_errors(repo_root)?;

        let mut failures = Vec::new();

        for (entry, forbidden_error) in &findings {
            if !baseline.contains(entry) {
                failures.push(format!(
                    "{}: `{}` returns forbidden error type `{}`. Return a typed error enum per CODING_STANDARDS.md rule 4, and never add new entries to the baseline.",
                    entry.path, entry.symbol, forbidden_error
                ));
            }
        }

        for entry in &baseline {
            if !findings.contains_key(entry) {
                failures.push(format!(
                    "stale baseline entry `{} {}`: item no longer exists or no longer returns a forbidden string or boxed `dyn Error` error; remove it from webapp/src-tauri/src/typed_error_baseline.txt so the baseline only shrinks (CODING_STANDARDS.md rule 4).",
                    entry.path, entry.symbol
                ));
            }
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures)
        }
    }

    #[cfg(test)]
    mod scanner_tests {
        use super::*;

        fn finding_symbols(source: &str) -> Vec<String> {
            scan_typed_error_findings(source)
                .into_iter()
                .map(|f| f.symbol)
                .collect()
        }

        #[test]
        fn catches_forbidden_error_types_and_modifiers_on_pub_fns() {
            let src = r#"
pub fn err_string() -> Result<(), String> { Ok(()) }
pub fn err_std_string() -> Result<u32, std::string::String> { Ok(0) }
pub fn err_qualified_result() -> std::result::Result<(), String> { Ok(()) }
pub fn err_core_result() -> core::result::Result<(), &'static str> { Ok(()) }
pub fn err_str_slice<'a>(x: &'a str) -> Result<&'a str, &'a str> { Ok(x) }
pub fn err_plain_str() -> Result<(), &str> { Ok(()) }
pub fn err_static_str() -> Result<(), &'static str> { Ok(()) }
pub fn err_box_dyn_error() -> Result<(), Box<dyn Error>> { Ok(()) }
pub fn err_box_dyn_std_error() -> Result<(), Box<dyn std::error::Error>> { Ok(()) }
pub fn err_box_dyn_bounds() -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> { Ok(()) }
pub fn err_box_dyn_parens() -> Result<(), std::boxed::Box<(dyn core::error::Error + Send)>> { Ok(()) }
pub fn err_box_dyn_reordered_bounds() -> Result<(), Box<dyn 'static + Send + Error>> { Ok(()) }
pub async fn err_async() -> Result<(), String> { Ok(()) }
pub unsafe fn err_unsafe() -> Result<(), String> { Ok(()) }
pub const fn err_const() -> Result<(), &'static str> { Ok(()) }
pub async unsafe fn err_async_unsafe() -> Result<(), String> { Ok(()) }
#[cfg(debug_assertions)]
pub fn err_debug_only() -> Result<(), String> { Ok(()) }
#[cfg(any(test, feature = "test-support"))]
pub fn err_test_support() -> Result<(), String> { Ok(()) }
#[cfg(not(test))]
pub fn err_not_test() -> Result<(), String> { Ok(()) }
"#;
            assert_eq!(
                finding_symbols(src),
                vec![
                    "err_string",
                    "err_std_string",
                    "err_qualified_result",
                    "err_core_result",
                    "err_str_slice",
                    "err_plain_str",
                    "err_static_str",
                    "err_box_dyn_error",
                    "err_box_dyn_std_error",
                    "err_box_dyn_bounds",
                    "err_box_dyn_parens",
                    "err_box_dyn_reordered_bounds",
                    "err_async",
                    "err_unsafe",
                    "err_const",
                    "err_async_unsafe",
                    "err_debug_only",
                    "err_test_support",
                    "err_not_test",
                ]
            );
        }

        #[test]
        fn allows_typed_errors_infallible_fns_and_restricted_visibility() {
            let src = r#"
pub enum MyError { Failed }
pub fn typed_ok() -> Result<String, MyError> { Ok(String::new()) }
pub fn boxed_typed_ok() -> Result<(), Box<MyError>> { Ok(()) }
pub fn boxed_display_ok() -> Result<(), Box<dyn std::fmt::Display>> { Ok(()) }
pub fn io_result_ok() -> std::io::Result<String> { Ok(String::new()) }
pub fn infallible_string() -> String { String::new() }
pub(crate) fn crate_vis() -> Result<(), String> { Ok(()) }
pub(super) fn super_vis() -> Result<(), String> { Ok(()) }
pub(in crate::inner) fn scoped_vis() -> Result<(), String> { Ok(()) }
fn private_fn() -> Result<(), String> { Ok(()) }
"#;
            assert!(scan_typed_error_findings(src).is_empty());
        }

        #[test]
        fn handles_multiline_where_nested_generics_closures_and_impl_trait() {
            let src = r#"
use std::collections::BTreeMap;
use std::future::Future;

pub enum SettingsError { Bad }

pub fn multiline_bad(
    first: &str,
    second: BTreeMap<String, String>,
) -> Result<
    BTreeMap<String, Vec<Option<String>>>,
    String,
>
where
    String: Clone,
{
    Ok(BTreeMap::new())
}

pub fn nested_generic_ok() -> Result<BTreeMap<String, Vec<Option<(String, &'static str)>>>, SettingsError> {
    Ok(BTreeMap::new())
}

pub fn closure_param_ok(
    sink: &mut dyn FnMut(&[f32]) -> Result<(), String>,
    cb: impl FnOnce() -> Result<(), &'static str>,
) -> Result<usize, SettingsError> {
    let _ = (sink, cb);
    Ok(0)
}

pub fn where_closure_ok<F>(f: F) -> Result<(), SettingsError>
where
    F: FnMut(&str) -> Result<(), String>,
{
    let _ = f;
    Ok(())
}

pub fn infallible_where_closure<F>(f: F)
where
    F: Fn() -> Result<(), String>,
{
    let _ = f;
}

pub fn where_with_bad_return<T>(value: T) -> Result<T, String>
where
    T: Clone + Send,
{
    Ok(value)
}

pub fn impl_trait_ok() -> Result<impl Iterator<Item = String> + Send + 'static, SettingsError> {
    Ok(std::iter::empty())
}

pub fn impl_trait_bad() -> Result<impl Iterator<Item = String> + Send, String> {
    Ok(std::iter::empty())
}

pub fn impl_iter_infallible() -> impl Iterator<Item = String> {
    std::iter::empty()
}

pub fn impl_future_ok() -> impl Future<Output = Result<String, SettingsError>> + Send {
    async { Ok(String::new()) }
}

pub fn impl_future_bad() -> impl std::future::Future<Output = Result<(), String>> + Send {
    async { Ok(()) }
}

pub fn impl_fn_return() -> impl Fn(&str) -> Result<(), String> {
    |_| Ok(())
}

pub fn result_of_impl_fn_ok() -> Result<impl Fn(&str) -> Result<(), String>, SettingsError> {
    Ok(|_| Ok(()))
}

pub fn result_of_impl_fn_bad() -> Result<impl Fn(&str) -> Result<(), SettingsError>, String> {
    Ok(|_| Ok(()))
}
"#;
            assert_eq!(
                finding_symbols(src),
                vec![
                    "multiline_bad",
                    "where_with_bad_return",
                    "impl_trait_bad",
                    "impl_future_bad",
                    "result_of_impl_fn_bad",
                ]
            );
        }

        #[test]
        fn checks_pub_trait_methods_and_ignores_non_public_traits_and_trait_impls() {
            let src = r#"
pub enum StoreError { Io }

pub trait SecretStore: Send + Sync {
    fn load(&self) -> Result<String, StoreError>;
    fn legacy_save(&self, v: &str) -> Result<(), String>;
    async fn default_bad(&self) -> Result<(), &'static str> {
        Ok(())
    }
    #[cfg(test)]
    fn test_only_method(&self) -> Result<(), String> {
        Ok(())
    }
}

pub unsafe trait UnsafeStore {
    unsafe fn raw_load(&self) -> Result<(), Box<dyn Error>>;
}

trait PrivateTrait {
    fn allowed_private(&self) -> Result<(), String>;
}

pub(crate) trait CrateTrait {
    fn allowed_crate(&self) -> Result<(), String>;
}

pub struct Dummy;
impl PrivateTrait for Dummy {
    fn allowed_private(&self) -> Result<(), String> {
        Ok(())
    }
}
"#;
            assert_eq!(
                finding_symbols(src),
                vec![
                    "SecretStore::legacy_save",
                    "SecretStore::default_bad",
                    "UnsafeStore::raw_load",
                ]
            );
        }

        #[test]
        fn checks_pub_type_aliases_and_resolves_local_result_aliases() {
            let src = r#"
pub enum AppError { Failed }

pub type BadAlias<T> = Result<T, String>;
pub type BadQualifiedAlias<T> = std::result::Result<T, Box<dyn std::error::Error + Send>>;
pub type BadStrAlias<T> = Result<T, &'static str>;
pub type GoodAlias<T> = Result<T, AppError>;
pub type GoodMapAlias = std::collections::BTreeMap<String, String>;
pub type ClosureAlias = std::sync::Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

type LocalBadResult<T> = Result<T, String>;
type LocalGoodResult<T> = Result<T, AppError>;
type LocalErrAlias = String;
type GenericResult<T, E> = std::result::Result<T, E>;

pub fn uses_local_bad() -> LocalBadResult<usize> { Ok(0) }
pub fn uses_local_good() -> LocalGoodResult<String> { Ok(String::new()) }
pub fn uses_local_err_alias() -> Result<(), LocalErrAlias> { Ok(()) }
pub fn uses_generic_good() -> GenericResult<String, AppError> { Ok(String::new()) }
pub fn uses_generic_bad() -> GenericResult<usize, String> { Ok(0) }

pub mod crate_result_ok {
    pub enum ModError { Bad }
    pub type Result<T> = std::result::Result<T, ModError>;
    pub fn ok_fn() -> Result<String> { Ok(String::new()) }
}

pub mod crate_result_bad {
    type Result<T> = std::result::Result<T, String>;
    pub fn bad_fn() -> Result<()> { Ok(()) }
}
"#;
            assert_eq!(
                finding_symbols(src),
                vec![
                    "BadAlias",
                    "BadQualifiedAlias",
                    "BadStrAlias",
                    "uses_local_bad",
                    "uses_local_err_alias",
                    "uses_generic_bad",
                    "crate_result_bad::bad_fn",
                ]
            );
        }

        #[test]
        fn ignores_pub_fn_on_private_types_but_checks_public_and_imported_types() {
            let src = r#"
struct PrivateHelper;

impl PrivateHelper {
    pub fn helper(&self) -> Result<(), String> {
        Ok(())
    }
}

pub(crate) struct CrateHelper;

impl CrateHelper {
    pub fn helper(&self) -> Result<(), String> {
        Ok(())
    }
}

impl DeclaredLaterPrivate {
    pub fn helper(&self) -> Result<(), String> {
        Ok(())
    }
}
struct DeclaredLaterPrivate;

pub struct PublicService<T>(T);

impl<T: Clone> PublicService<T> {
    pub fn bad(&self) -> Result<T, String> {
        Err(String::new())
    }
    pub fn good(&self) -> Result<T, MyError> {
        Err(MyError)
    }
}

impl ImportedLibraryState {
    pub fn bad_imported(&self) -> Result<(), String> {
        Ok(())
    }
}

pub struct HrtbOwner<T>(T);

impl<T> HrtbOwner<T>
where
    for<'a> &'a T: IntoIterator,
{
    pub fn bad_with_hrtb_where(&self) -> Result<(), String> {
        Ok(())
    }
}
"#;
            assert_eq!(
                finding_symbols(src),
                vec![
                    "PublicService::bad",
                    "ImportedLibraryState::bad_imported",
                    "HrtbOwner::bad_with_hrtb_where",
                ]
            );
        }

        #[test]
        fn ignores_comments_strings_raw_strings_char_literals_and_cfg_test() {
            let src = concat!(
                "// pub fn in_line_comment() -> Result<(), String> {}\n",
                "/// pub fn in_doc_comment() -> Result<(), String> {}\n",
                "//! pub fn in_inner_doc() -> Result<(), String> {}\n",
                "/* pub fn in_block_comment() -> Result<(), String> {} */\n",
                "/* outer /* inner */ pub fn in_nested_block() -> Result<(), String> {} */\n",
                "pub const STR_LIT: &str = \"pub fn in_str() -> Result<(), String> {}\";\n",
                "pub const ESC_STR: &str = \"\\\"pub fn in_esc() -> Result<(), String> {}\\\"\";\n",
                "pub const RAW_0: &str = r\"pub fn in_raw0() -> Result<(), String> {}\";\n",
                "pub const RAW_1: &str = r#\"pub fn in_raw1() -> Result<(), String> {}\"#;\n",
                "pub const RAW_2: &str = r##\"\"# pub fn in_raw2() -> Result<(), String> {}\"##;\n",
                "pub const BRAW: &[u8] = br#\"pub fn in_braw() -> Result<(), String> {}\"#;\n",
                "pub const UNBALANCED_RAW: &str = r#\"{{{ \" pub fn fake() -> Result<(), String>\"#;\n",
                "pub fn char_lits() {\n",
                "    let _ = '{';\n",
                "    let _ = '}';\n",
                "    let _ = '\"';\n",
                "    let _ = '\\'';\n",
                "    let _ = b'{';\n",
                "}\n",
                "#[doc = r#\"pub fn in_doc_attr() -> Result<(), String> {}\"#]\n",
                "pub fn doc_attr_ok() {}\n",
                "#[cfg(test)]\n",
                "pub fn cfg_test_fn() -> Result<(), String> { Ok(()) }\n",
                "#[allow(dead_code)]\n",
                "#[cfg(all(debug_assertions, test))]\n",
                "pub fn cfg_all_test_fn() -> Result<(), String> { Ok(()) }\n",
                "#[cfg(all(unix, not(test)))]\n",
                "pub fn cfg_all_not_test_bad() -> Result<(), String> { Ok(()) }\n",
                "#[cfg(test)]\n",
                "mod tests {\n",
                "    pub fn inside_test_mod() -> Result<(), String> { Ok(()) }\n",
                "    pub trait TestTrait { fn m() -> Result<(), String>; }\n",
                "    pub type TestAlias<T> = Result<T, String>;\n",
                "}\n",
                "mod inner_cfg_test {\n",
                "    #![cfg(test)]\n",
                "    pub fn inside_inner_cfg_test() -> Result<(), String> { Ok(()) }\n",
                "}\n",
                "pub fn real_violation() -> Result<(), String> { Ok(()) }\n",
            );
            assert_eq!(
                finding_symbols(src),
                vec!["cfg_all_not_test_bad", "real_violation"]
            );
        }

        #[test]
        fn workspace_check_enforces_rule_4_baseline_staleness_and_crate_scoping() {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            std::fs::write(
                root.join("Cargo.toml"),
                concat!(
                    "[workspace]\n",
                    "members = [\n",
                    "  \"crates/soulsync-core\",\n",
                    "  \"crates/soulsync-sync\",\n",
                    "  \"webapp/src-tauri\",\n",
                    "]\n",
                ),
            )
            .unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-core/src")).unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-sync/src")).unwrap();
            std::fs::create_dir_all(root.join("webapp/src-tauri/src")).unwrap();

            // Empty crate src/ must fail rather than pass silently.
            std::fs::write(
                root.join("crates/soulsync-core/src/lib.rs"),
                "pub fn ok() -> Result<(), MyError> { Ok(()) }\n",
            )
            .unwrap();
            std::fs::write(
                root.join("webapp/src-tauri/src/commands.rs"),
                "pub fn tauri_ipc_cmd() -> Result<(), String> { Ok(()) }\n",
            )
            .unwrap();
            assert!(
                check_typed_error_invariant(root, "").is_err(),
                "empty crates/soulsync-sync/src must fail"
            );

            // Clean crates + Tauri IPC string error in webapp/src-tauri must pass.
            std::fs::write(
                root.join("crates/soulsync-sync/src/lib.rs"),
                concat!(
                    "use std::collections::BTreeMap;\n",
                    "pub enum SyncError { Failed }\n",
                    "pub fn typed() -> Result<BTreeMap<String, String>, SyncError> { Ok(BTreeMap::new()) }\n",
                    "pub fn with_cb(f: impl FnMut() -> Result<(), String>) -> usize { let _ = f; 0 }\n",
                    "pub(crate) fn internal() -> Result<(), String> { Ok(()) }\n",
                    "pub trait SyncStore { fn load(&self) -> Result<(), SyncError>; }\n",
                    "pub type SyncResult<T> = Result<T, SyncError>;\n",
                    "#[cfg(test)] pub fn test_helper() -> Result<(), String> { Ok(()) }\n",
                    "// pub fn commented() -> Result<(), String> { Ok(()) }\n",
                    "pub const DOC: &str = \"pub fn literal() -> Result<(), String> {}\";\n",
                ),
            )
            .unwrap();
            assert_eq!(check_typed_error_invariant(root, ""), Ok(()));

            // New violations across string, &str, &'static str, Box<dyn Error>,
            // #[cfg(debug_assertions)], pub trait, and pub type must fail with file,
            // symbol, and rule 4.
            std::fs::write(
                root.join("crates/soulsync-sync/src/bad.rs"),
                concat!(
                    "pub fn bad_string() -> Result<(), String> { Ok(()) }\n",
                    "pub fn bad_str() -> Result<(), &str> { Ok(()) }\n",
                    "pub fn bad_static_str() -> Result<(), &'static str> { Ok(()) }\n",
                    "pub fn bad_box_dyn() -> Result<(), Box<dyn std::error::Error + Send>> { Ok(()) }\n",
                    "#[cfg(debug_assertions)]\n",
                    "pub fn bad_debug() -> Result<(), String> { Ok(()) }\n",
                    "pub trait BadTrait { fn bad_method(&self) -> Result<(), String>; }\n",
                    "pub type BadAlias<T> = Result<T, String>;\n",
                ),
            )
            .unwrap();
            let errors = check_typed_error_invariant(root, "")
                .expect_err("new forbidden public APIs must fail");
            assert_eq!(errors.len(), 7, "{errors:#?}");
            for symbol in [
                "bad_string",
                "bad_str",
                "bad_static_str",
                "bad_box_dyn",
                "bad_debug",
                "BadTrait::bad_method",
                "BadAlias",
            ] {
                let matched = errors.iter().find(|msg| msg.contains(symbol));
                let msg = matched.unwrap_or_else(|| {
                    panic!("expected failure naming `{symbol}`, got {errors:#?}")
                });
                assert!(
                    msg.contains("crates/soulsync-sync/src/bad.rs"),
                    "missing file path in {msg}"
                );
                assert!(
                    msg.contains("CODING_STANDARDS.md") && msg.contains("rule 4"),
                    "missing rule 4 citation in {msg}"
                );
                assert!(
                    msg.contains("never add"),
                    "missing baseline guidance in {msg}"
                );
            }
            std::fs::remove_file(root.join("crates/soulsync-sync/src/bad.rs")).unwrap();

            // Baseline entry allows legacy function in soulsync-core regardless of line moves.
            std::fs::write(
                root.join("crates/soulsync-core/src/legacy.rs"),
                "\n\npub fn legacy_fn() -> Result<(), String> { Ok(()) }\n",
            )
            .unwrap();
            let baseline = "# comment\ncrates/soulsync-core/src/legacy.rs legacy_fn\n";
            assert_eq!(check_typed_error_invariant(root, baseline), Ok(()));

            // Migrating the legacy function to a typed error makes the baseline entry stale.
            std::fs::write(
                root.join("crates/soulsync-core/src/legacy.rs"),
                "pub enum LegacyError { Failed }\npub fn legacy_fn() -> Result<(), LegacyError> { Ok(()) }\n",
            )
            .unwrap();
            let stale_migrated = check_typed_error_invariant(root, baseline)
                .expect_err("migrated baseline entry must fail as stale");
            assert_eq!(stale_migrated.len(), 1, "{stale_migrated:#?}");
            assert!(
                stale_migrated[0].contains("crates/soulsync-core/src/legacy.rs legacy_fn"),
                "{stale_migrated:#?}"
            );

            // Deleting the legacy function also makes the baseline entry stale.
            std::fs::write(root.join("crates/soulsync-core/src/legacy.rs"), "").unwrap();
            let stale_deleted = check_typed_error_invariant(root, baseline)
                .expect_err("deleted baseline entry must fail as stale");
            assert_eq!(stale_deleted.len(), 1, "{stale_deleted:#?}");
            assert!(
                stale_deleted[0].contains("crates/soulsync-core/src/legacy.rs legacy_fn"),
                "{stale_deleted:#?}"
            );
            std::fs::remove_file(root.join("crates/soulsync-core/src/legacy.rs")).unwrap();

            // Baseline must reject any crates/soulsync-sync entry.
            let sync_baseline = "crates/soulsync-sync/src/lib.rs anything\n";
            assert!(
                check_typed_error_invariant(root, sync_baseline).is_err(),
                "soulsync-sync entries in baseline must be rejected"
            );

            // Workspace with no crates/ members must fail.
            let no_crates = tempfile::tempdir().unwrap();
            std::fs::write(
                no_crates.path().join("Cargo.toml"),
                "[workspace]\nmembers = [\"webapp/src-tauri\"]\n",
            )
            .unwrap();
            std::fs::create_dir_all(no_crates.path().join("webapp/src-tauri/src")).unwrap();
            std::fs::write(
                no_crates.path().join("webapp/src-tauri/src/lib.rs"),
                "pub fn ok() {}\n",
            )
            .unwrap();
            assert!(
                check_typed_error_invariant(no_crates.path(), "").is_err(),
                "workspace with no crates/ members must fail"
            );
        }
    }
}

mod song_table_sql_invariant {
    use std::collections::{BTreeSet, HashMap};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(super) struct SongTableSqlFinding {
        pub(super) line: usize,
        pub(super) table: String,
        pub(super) line_text: String,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum SpannedAtom {
        Char(char, usize),
        Placeholder(usize),
    }

    #[derive(Debug, Clone, Default)]
    struct SpannedText {
        atoms: Vec<SpannedAtom>,
    }

    #[derive(Debug, Clone)]
    enum RustToken {
        Str(SpannedText),
        Ident(String),
        ColonColon,
        Punct(char),
        Other,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum SqlToken {
        Ident {
            name: String,
            quoted: bool,
            byte_offset: usize,
        },
        StringLit {
            text: String,
            byte_offset: usize,
        },
        Placeholder {
            byte_offset: usize,
        },
        Dot,
        Comma,
        Semi,
        LParen,
        RParen,
        Other,
    }

    fn is_ident_start(ch: char) -> bool {
        ch == '_' || ch.is_alphabetic()
    }

    fn is_ident_continue(ch: char) -> bool {
        ch == '_' || ch.is_alphanumeric()
    }

    fn is_forbidden_table_name(ident: &str) -> bool {
        let lower = ident.to_ascii_lowercase();
        matches!(lower.as_str(), "songs" | "source_songs" | "album_files")
            || (lower.starts_with("delivered_") && lower.len() > "delivered_".len())
    }

    fn try_lex_raw_string(source: &str, start: usize) -> Option<(SpannedText, usize)> {
        let bytes = source.as_bytes();
        let prefix_len = if bytes.get(start..start + 2) == Some(b"br")
            || bytes.get(start..start + 2) == Some(b"cr")
        {
            2
        } else if bytes.get(start) == Some(&b'r') {
            1
        } else {
            return None;
        };

        let mut i = start + prefix_len;
        let mut hashes = 0usize;
        while bytes.get(i) == Some(&b'#') {
            hashes += 1;
            i += 1;
        }
        if bytes.get(i) != Some(&b'"') {
            return None;
        }
        let content_start = i + 1;
        i = content_start;

        while i < bytes.len() {
            if bytes[i] == b'"' {
                let mut matched = 0usize;
                while matched < hashes && bytes.get(i + 1 + matched) == Some(&b'#') {
                    matched += 1;
                }
                if matched == hashes {
                    let content = &source[content_start..i];
                    let atoms = content
                        .char_indices()
                        .map(|(rel, ch)| SpannedAtom::Char(ch, content_start + rel))
                        .collect();
                    return Some((SpannedText { atoms }, i + 1 + hashes));
                }
            }
            i += 1;
        }
        let content = &source[content_start..];
        let atoms = content
            .char_indices()
            .map(|(rel, ch)| SpannedAtom::Char(ch, content_start + rel))
            .collect();
        Some((SpannedText { atoms }, bytes.len()))
    }

    fn lex_quoted_string(source: &str, quote_idx: usize) -> (SpannedText, usize) {
        let bytes = source.as_bytes();
        let mut atoms = Vec::new();
        let mut i = quote_idx + 1;

        while i < bytes.len() {
            if bytes[i] == b'"' {
                return (SpannedText { atoms }, i + 1);
            }
            if bytes[i] == b'\\' {
                let esc_offset = i;
                i += 1;
                let Some(&esc) = bytes.get(i) else {
                    break;
                };
                match esc {
                    b'n' => {
                        atoms.push(SpannedAtom::Char('\n', esc_offset));
                        i += 1;
                    }
                    b'r' => {
                        atoms.push(SpannedAtom::Char('\r', esc_offset));
                        i += 1;
                    }
                    b't' => {
                        atoms.push(SpannedAtom::Char('\t', esc_offset));
                        i += 1;
                    }
                    b'0' => {
                        atoms.push(SpannedAtom::Char('\0', esc_offset));
                        i += 1;
                    }
                    b'\\' => {
                        atoms.push(SpannedAtom::Char('\\', esc_offset));
                        i += 1;
                    }
                    b'\'' => {
                        atoms.push(SpannedAtom::Char('\'', esc_offset));
                        i += 1;
                    }
                    b'"' => {
                        atoms.push(SpannedAtom::Char('"', esc_offset));
                        i += 1;
                    }
                    b'\n' => {
                        i += 1;
                        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
                            i += 1;
                        }
                    }
                    b'\r' if bytes.get(i + 1) == Some(&b'\n') => {
                        i += 2;
                        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
                            i += 1;
                        }
                    }
                    b'x' => {
                        if let Some(hex) = source.get(i + 1..i + 3) {
                            if let Ok(val) = u8::from_str_radix(hex, 16) {
                                atoms.push(SpannedAtom::Char(val as char, esc_offset));
                                i += 3;
                                continue;
                            }
                        }
                        i += 1;
                    }
                    b'u' if bytes.get(i + 1) == Some(&b'{') => {
                        if let Some(rel_close) = source[i + 2..].find('}') {
                            let hex = source[i + 2..i + 2 + rel_close].replace('_', "");
                            if let Ok(code) = u32::from_str_radix(&hex, 16) {
                                if let Some(ch) = char::from_u32(code) {
                                    atoms.push(SpannedAtom::Char(ch, esc_offset));
                                }
                            }
                            i += 2 + rel_close + 1;
                        } else {
                            i += 1;
                        }
                    }
                    _ => {
                        if let Some(ch) = source[i..].chars().next() {
                            atoms.push(SpannedAtom::Char(ch, esc_offset));
                            i += ch.len_utf8();
                        }
                    }
                }
            } else if let Some(ch) = source[i..].chars().next() {
                atoms.push(SpannedAtom::Char(ch, i));
                i += ch.len_utf8();
            } else {
                break;
            }
        }

        (SpannedText { atoms }, bytes.len())
    }

    fn skip_escaped_char_literal(bytes: &[u8], quote_idx: usize) -> usize {
        let mut i = (quote_idx + 3).min(bytes.len());
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                return i + 1;
            }
            i += 1;
        }
        bytes.len()
    }

    fn tokenize_rust(source: &str) -> Vec<RustToken> {
        let bytes = source.as_bytes();
        let mut tokens = Vec::new();
        let mut i = 0usize;

        while i < bytes.len() {
            let b = bytes[i];

            if b.is_ascii_whitespace() {
                i += 1;
                continue;
            }

            // Line comment (`//`, `///`, `//!`)
            if b == b'/' && bytes.get(i + 1) == Some(&b'/') {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }

            // Nested block comment (`/* ... */`)
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                let mut depth = 1usize;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                continue;
            }

            // Raw string literal (`r"..."`, `r#"..."#`, `br#"..."#`, `cr#"..."#`)
            if let Some((text, end)) = try_lex_raw_string(source, i) {
                tokens.push(RustToken::Str(text));
                i = end;
                continue;
            }

            // Raw identifier (`r#ident`)
            if b == b'r' && bytes.get(i + 1) == Some(&b'#') {
                if let Some(ch) = source[i + 2..].chars().next() {
                    if is_ident_start(ch) {
                        let start = i;
                        i += 2 + ch.len_utf8();
                        while let Some(next) = source[i..].chars().next() {
                            if is_ident_continue(next) {
                                i += next.len_utf8();
                            } else {
                                break;
                            }
                        }
                        tokens.push(RustToken::Ident(source[start..i].to_string()));
                        continue;
                    }
                }
            }

            // Byte or C string literal (`b"..."`, `c"..."`)
            if (b == b'b' || b == b'c') && bytes.get(i + 1) == Some(&b'"') {
                let (text, end) = lex_quoted_string(source, i + 1);
                tokens.push(RustToken::Str(text));
                i = end;
                continue;
            }

            // Byte char literal (`b'...'`)
            if b == b'b' && bytes.get(i + 1) == Some(&b'\'') {
                let q = i + 1;
                if bytes.get(q + 1) == Some(&b'\\') {
                    i = skip_escaped_char_literal(bytes, q);
                } else if let Some(ch) = source[q + 1..].chars().next() {
                    let after = q + 1 + ch.len_utf8();
                    i = if bytes.get(after) == Some(&b'\'') {
                        after + 1
                    } else {
                        after
                    };
                } else {
                    i = bytes.len();
                }
                tokens.push(RustToken::Other);
                continue;
            }

            // Normal string literal (`"..."`)
            if b == b'"' {
                let (text, end) = lex_quoted_string(source, i);
                tokens.push(RustToken::Str(text));
                i = end;
                continue;
            }

            // Char literal or lifetime
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\\') {
                    i = skip_escaped_char_literal(bytes, i);
                    tokens.push(RustToken::Other);
                    continue;
                }
                if let Some(ch) = source[i + 1..].chars().next() {
                    let after = i + 1 + ch.len_utf8();
                    if ch != '\'' && ch != '\n' && ch != '\r' && bytes.get(after) == Some(&b'\'') {
                        i = after + 1;
                        tokens.push(RustToken::Other);
                        continue;
                    }
                }
                i += 1;
                while let Some(next) = source[i..].chars().next() {
                    if is_ident_continue(next) {
                        i += next.len_utf8();
                    } else {
                        break;
                    }
                }
                tokens.push(RustToken::Other);
                continue;
            }

            // Multi-char punctuation (`::`, `->`, `=>`)
            if b == b':' && bytes.get(i + 1) == Some(&b':') {
                tokens.push(RustToken::ColonColon);
                i += 2;
                continue;
            }
            if (b == b'-' || b == b'=') && bytes.get(i + 1) == Some(&b'>') {
                tokens.push(RustToken::Other);
                i += 2;
                continue;
            }

            // Number literal
            if b.is_ascii_digit() {
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(RustToken::Other);
                continue;
            }

            let Some(ch) = source[i..].chars().next() else {
                break;
            };
            if is_ident_start(ch) {
                let start = i;
                i += ch.len_utf8();
                while let Some(next) = source[i..].chars().next() {
                    if is_ident_continue(next) {
                        i += next.len_utf8();
                    } else {
                        break;
                    }
                }
                tokens.push(RustToken::Ident(source[start..i].to_string()));
                continue;
            }

            tokens.push(RustToken::Punct(ch));
            i += ch.len_utf8();
        }

        tokens
    }

    fn atom_char(atoms: &[SpannedAtom], idx: usize) -> Option<char> {
        match atoms.get(idx) {
            Some(SpannedAtom::Char(ch, _)) => Some(*ch),
            _ => None,
        }
    }

    fn is_sql_ident_start(ch: char) -> bool {
        ch.is_ascii_alphabetic() || ch == '_'
    }

    fn is_sql_ident_continue(ch: char) -> bool {
        ch.is_ascii_alphanumeric() || ch == '_'
    }

    fn tokenize_sql(text: &SpannedText) -> Vec<SqlToken> {
        let atoms = &text.atoms;
        let mut tokens = Vec::new();
        let mut i = 0usize;

        while i < atoms.len() {
            match atoms[i] {
                SpannedAtom::Placeholder(byte_offset) => {
                    tokens.push(SqlToken::Placeholder { byte_offset });
                    i += 1;
                }
                SpannedAtom::Char(ch, byte_offset) => {
                    if ch.is_whitespace() {
                        i += 1;
                        continue;
                    }

                    // SQL line comment (`-- ...`)
                    if ch == '-' && atom_char(atoms, i + 1) == Some('-') {
                        i += 2;
                        while i < atoms.len() && atom_char(atoms, i) != Some('\n') {
                            i += 1;
                        }
                        continue;
                    }

                    // SQL block comment (`/* ... */`)
                    if ch == '/' && atom_char(atoms, i + 1) == Some('*') {
                        i += 2;
                        while i < atoms.len() {
                            if atom_char(atoms, i) == Some('*')
                                && atom_char(atoms, i + 1) == Some('/')
                            {
                                i += 2;
                                break;
                            }
                            i += 1;
                        }
                        continue;
                    }

                    // SQL single-quoted string literal (`'...'` with `''` escapes)
                    if ch == '\'' {
                        i += 1;
                        let mut val = String::new();
                        let mut had_placeholder = false;
                        while i < atoms.len() {
                            match atoms[i] {
                                SpannedAtom::Char('\'', _) => {
                                    if atom_char(atoms, i + 1) == Some('\'') {
                                        val.push('\'');
                                        i += 2;
                                    } else {
                                        i += 1;
                                        break;
                                    }
                                }
                                SpannedAtom::Char(c, _) => {
                                    val.push(c);
                                    i += 1;
                                }
                                SpannedAtom::Placeholder(_) => {
                                    had_placeholder = true;
                                    i += 1;
                                }
                            }
                        }
                        if had_placeholder {
                            tokens.push(SqlToken::Placeholder { byte_offset });
                        } else {
                            tokens.push(SqlToken::StringLit {
                                text: val,
                                byte_offset,
                            });
                        }
                        continue;
                    }

                    // SQL double-quoted or backtick-quoted identifier (`"..."` / `` `...` ``)
                    if ch == '"' || ch == '`' {
                        let quote = ch;
                        i += 1;
                        let mut name = String::new();
                        let mut had_placeholder = false;
                        let mut closed = false;
                        while i < atoms.len() {
                            match atoms[i] {
                                SpannedAtom::Char(c, _) if c == quote => {
                                    if atom_char(atoms, i + 1) == Some(quote) {
                                        name.push(quote);
                                        i += 2;
                                    } else {
                                        i += 1;
                                        closed = true;
                                        break;
                                    }
                                }
                                SpannedAtom::Char(c, _) => {
                                    name.push(c);
                                    i += 1;
                                }
                                SpannedAtom::Placeholder(_) => {
                                    had_placeholder = true;
                                    i += 1;
                                }
                            }
                        }
                        if closed && !had_placeholder && !name.is_empty() {
                            tokens.push(SqlToken::Ident {
                                name,
                                quoted: true,
                                byte_offset,
                            });
                        } else if had_placeholder {
                            tokens.push(SqlToken::Placeholder { byte_offset });
                        } else {
                            tokens.push(SqlToken::Other);
                        }
                        continue;
                    }

                    // SQLite bracket-quoted identifier (`[songs]`)
                    if ch == '[' {
                        let mut j = i + 1;
                        let mut name = String::new();
                        let mut had_placeholder = false;
                        let mut valid_ident = true;
                        let mut closed = false;
                        while j < atoms.len() {
                            match atoms[j] {
                                SpannedAtom::Char(']', _) => {
                                    closed = true;
                                    j += 1;
                                    break;
                                }
                                SpannedAtom::Char(c, _) => {
                                    if name.is_empty() {
                                        if !is_sql_ident_start(c) {
                                            valid_ident = false;
                                        }
                                    } else if !is_sql_ident_continue(c) {
                                        valid_ident = false;
                                    }
                                    name.push(c);
                                    j += 1;
                                }
                                SpannedAtom::Placeholder(_) => {
                                    had_placeholder = true;
                                    j += 1;
                                }
                            }
                        }
                        if closed && !had_placeholder && valid_ident && !name.is_empty() {
                            tokens.push(SqlToken::Ident {
                                name,
                                quoted: true,
                                byte_offset,
                            });
                            i = j;
                            continue;
                        }
                        if closed && had_placeholder {
                            tokens.push(SqlToken::Placeholder { byte_offset });
                            i = j;
                            continue;
                        }
                        tokens.push(SqlToken::Other);
                        i += 1;
                        continue;
                    }

                    // Bare identifier or keyword
                    if is_sql_ident_start(ch) {
                        let mut name = String::new();
                        name.push(ch);
                        i += 1;
                        while let Some(c) = atom_char(atoms, i) {
                            if is_sql_ident_continue(c) {
                                name.push(c);
                                i += 1;
                            } else {
                                break;
                            }
                        }
                        tokens.push(SqlToken::Ident {
                            name,
                            quoted: false,
                            byte_offset,
                        });
                        continue;
                    }

                    // Bind parameter (`?1`, `:name`, `@name`, `$name`) or number
                    if matches!(ch, '?' | ':' | '@' | '$') || ch.is_ascii_digit() {
                        i += 1;
                        while let Some(c) = atom_char(atoms, i) {
                            if is_sql_ident_continue(c) {
                                i += 1;
                            } else {
                                break;
                            }
                        }
                        tokens.push(SqlToken::Other);
                        continue;
                    }

                    let tok = match ch {
                        '.' => SqlToken::Dot,
                        ',' => SqlToken::Comma,
                        ';' => SqlToken::Semi,
                        '(' => SqlToken::LParen,
                        ')' => SqlToken::RParen,
                        _ => SqlToken::Other,
                    };
                    tokens.push(tok);
                    i += 1;
                }
            }
        }

        tokens
    }

    fn is_kw(tok: Option<&SqlToken>, word: &str) -> bool {
        matches!(
            tok,
            Some(SqlToken::Ident {
                name,
                quoted: false,
                ..
            }) if name.eq_ignore_ascii_case(word)
        )
    }

    fn is_conflict_action(tok: Option<&SqlToken>) -> bool {
        is_kw(tok, "ABORT")
            || is_kw(tok, "FAIL")
            || is_kw(tok, "IGNORE")
            || is_kw(tok, "REPLACE")
            || is_kw(tok, "ROLLBACK")
    }

    fn is_sql_stmt_boundary_before(tokens: &[SqlToken], idx: usize) -> bool {
        if idx == 0 {
            return true;
        }
        matches!(
            tokens.get(idx - 1),
            Some(
                SqlToken::Semi | SqlToken::LParen | SqlToken::RParen | SqlToken::Placeholder { .. }
            )
        ) || is_kw(tokens.get(idx - 1), "BEGIN")
            || is_kw(tokens.get(idx - 1), "THEN")
            || is_kw(tokens.get(idx - 1), "ELSE")
            || is_kw(tokens.get(idx - 1), "DO")
            || is_kw(tokens.get(idx - 1), "AS")
            || is_kw(tokens.get(idx - 1), "UNION")
            || is_kw(tokens.get(idx - 1), "EXCEPT")
            || is_kw(tokens.get(idx - 1), "INTERSECT")
            || is_kw(tokens.get(idx - 1), "ALL")
    }

    fn has_earlier_kw_in_stmt(tokens: &[SqlToken], idx: usize, keywords: &[&str]) -> bool {
        for tok in tokens[..idx].iter().rev() {
            if matches!(tok, SqlToken::Semi) {
                break;
            }
            if keywords.iter().any(|kw| is_kw(Some(tok), kw)) {
                return true;
            }
        }
        false
    }

    fn has_kw_in_stmt(tokens: &[SqlToken], idx: usize, keywords: &[&str]) -> bool {
        if has_earlier_kw_in_stmt(tokens, idx, keywords) {
            return true;
        }
        for tok in &tokens[idx..] {
            if matches!(tok, SqlToken::Semi) {
                break;
            }
            if keywords.iter().any(|kw| is_kw(Some(tok), kw)) {
                return true;
            }
        }
        false
    }

    fn is_sql_clause_keyword(tok: Option<&SqlToken>) -> bool {
        const CLAUSE_KWS: &[&str] = &[
            "WHERE",
            "JOIN",
            "INNER",
            "LEFT",
            "RIGHT",
            "FULL",
            "CROSS",
            "NATURAL",
            "ON",
            "USING",
            "SET",
            "VALUES",
            "SELECT",
            "DEFAULT",
            "ORDER",
            "GROUP",
            "HAVING",
            "LIMIT",
            "OFFSET",
            "UNION",
            "EXCEPT",
            "INTERSECT",
            "WINDOW",
            "RETURNING",
            "INDEXED",
            "NOT",
            "FOR",
        ];
        CLAUSE_KWS.iter().any(|kw| is_kw(tok, kw))
    }

    /// Skip an optional SQL table alias (`[AS] <ident>`) and optional `INDEXED BY <idx>` /
    /// `NOT INDEXED`, returning the index of the next token.
    fn skip_optional_table_alias_and_index(tokens: &[SqlToken], mut idx: usize) -> usize {
        if is_kw(tokens.get(idx), "AS") {
            if matches!(tokens.get(idx + 1), Some(SqlToken::Ident { .. })) {
                idx += 2;
            }
        } else if let Some(SqlToken::Ident { .. }) = tokens.get(idx) {
            if !is_sql_clause_keyword(tokens.get(idx)) && !is_kw(tokens.get(idx), "AS") {
                idx += 1;
            }
        }
        if is_kw(tokens.get(idx), "INDEXED")
            && is_kw(tokens.get(idx + 1), "BY")
            && matches!(tokens.get(idx + 2), Some(SqlToken::Ident { .. }))
        {
            idx += 3;
        } else if is_kw(tokens.get(idx), "NOT") && is_kw(tokens.get(idx + 1), "INDEXED") {
            idx += 2;
        }
        idx
    }

    /// Parse `[schema.]<table>` starting at `idx`.
    /// Returns `(Option<(table_name, byte_offset)>, next_idx)` where `next_idx` is right after the
    /// table reference (even if the table name is not forbidden).
    fn parse_table_ref(
        tokens: &[SqlToken],
        idx: usize,
    ) -> Option<(Option<(String, usize)>, usize)> {
        let mut table_idx = idx;
        if matches!(
            tokens.get(idx),
            Some(SqlToken::Ident { .. } | SqlToken::Placeholder { .. })
        ) && matches!(tokens.get(idx + 1), Some(SqlToken::Dot))
        {
            table_idx = idx + 2;
        }

        match tokens.get(table_idx) {
            Some(SqlToken::Ident {
                name, byte_offset, ..
            }) => {
                if is_forbidden_table_name(name) {
                    Some((
                        Some((name.to_ascii_lowercase(), *byte_offset)),
                        table_idx + 1,
                    ))
                } else if name.eq_ignore_ascii_case("delivered_")
                    && matches!(
                        tokens.get(table_idx + 1),
                        Some(SqlToken::Placeholder { .. })
                    )
                {
                    Some((
                        Some(("delivered_*".to_string(), *byte_offset)),
                        table_idx + 2,
                    ))
                } else {
                    Some((None, table_idx + 1))
                }
            }
            _ => None,
        }
    }

    fn skip_balanced_sql_parens(tokens: &[SqlToken], open_idx: usize) -> usize {
        if !matches!(tokens.get(open_idx), Some(SqlToken::LParen)) {
            return open_idx;
        }
        let mut depth = 1usize;
        let mut i = open_idx + 1;
        while i < tokens.len() && depth > 0 {
            match tokens[i] {
                SqlToken::LParen => depth += 1,
                SqlToken::RParen => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        i
    }

    fn scan_sql_text(text: &SpannedText, out: &mut Vec<(usize, String)>) {
        let tokens = tokenize_sql(text);
        let mut i = 0usize;

        while i < tokens.len() {
            // 1. `(CREATE [TEMP|TEMPORARY|VIRTUAL] | DROP | ALTER) TABLE [IF [NOT] EXISTS] [schema.]<table>`
            if is_kw(tokens.get(i), "TABLE") {
                let is_ddl = (i >= 1
                    && (is_kw(tokens.get(i - 1), "CREATE")
                        || is_kw(tokens.get(i - 1), "DROP")
                        || is_kw(tokens.get(i - 1), "ALTER")))
                    || (i >= 2
                        && is_kw(tokens.get(i - 2), "CREATE")
                        && (is_kw(tokens.get(i - 1), "TEMP")
                            || is_kw(tokens.get(i - 1), "TEMPORARY")
                            || is_kw(tokens.get(i - 1), "VIRTUAL")));
                if is_ddl {
                    let mut j = i + 1;
                    if is_kw(tokens.get(j), "IF") {
                        if is_kw(tokens.get(j + 1), "NOT") && is_kw(tokens.get(j + 2), "EXISTS") {
                            j += 3;
                        } else if is_kw(tokens.get(j + 1), "EXISTS") {
                            j += 2;
                        }
                    }
                    if let Some((Some((table, offset)), _)) = parse_table_ref(&tokens, j) {
                        out.push((offset, table));
                    }
                }
                i += 1;
                continue;
            }

            // 2. `(INSERT [OR <action>] | REPLACE) INTO [schema.]<table>` or standalone `INTO [schema.]<table> (...|VALUES|SELECT|DEFAULT)`
            if is_kw(tokens.get(i), "INTO") {
                let prefix_start = if i >= 3
                    && is_kw(tokens.get(i - 3), "INSERT")
                    && is_kw(tokens.get(i - 2), "OR")
                    && is_conflict_action(tokens.get(i - 1))
                {
                    Some(i - 3)
                } else if i >= 1
                    && (is_kw(tokens.get(i - 1), "INSERT") || is_kw(tokens.get(i - 1), "REPLACE"))
                {
                    Some(i - 1)
                } else {
                    None
                };

                if let Some((Some((table, offset)), after_table)) = parse_table_ref(&tokens, i + 1)
                {
                    let next_after = skip_optional_table_alias_and_index(&tokens, after_table);
                    let has_insert_tail = matches!(
                        tokens.get(after_table),
                        Some(SqlToken::LParen | SqlToken::Placeholder { .. })
                    ) || matches!(
                        tokens.get(next_after),
                        Some(SqlToken::LParen | SqlToken::Placeholder { .. })
                    ) || is_kw(tokens.get(next_after), "VALUES")
                        || is_kw(tokens.get(next_after), "SELECT")
                        || is_kw(tokens.get(next_after), "DEFAULT")
                        || is_kw(tokens.get(next_after), "WITH");

                    let is_sql = if let Some(p_start) = prefix_start {
                        is_sql_stmt_boundary_before(&tokens, p_start) || has_insert_tail
                    } else {
                        is_sql_stmt_boundary_before(&tokens, i) && has_insert_tail
                    };

                    if is_sql {
                        out.push((offset, table));
                    }
                }
                i += 1;
                continue;
            }

            // 3. `UPDATE [OR <action>] [schema.]<table> ...`
            if is_kw(tokens.get(i), "UPDATE") {
                let mut j = i + 1;
                let has_or_action =
                    is_kw(tokens.get(j), "OR") && is_conflict_action(tokens.get(j + 1));
                if has_or_action {
                    j += 2;
                }
                if let Some((Some((table, offset)), after_table)) = parse_table_ref(&tokens, j) {
                    let after_alias = skip_optional_table_alias_and_index(&tokens, after_table);
                    let followed_by_set = is_kw(tokens.get(after_table), "SET")
                        || is_kw(tokens.get(after_alias), "SET");
                    let standalone_fragment = is_sql_stmt_boundary_before(&tokens, i)
                        && (after_table == tokens.len()
                            || matches!(
                                tokens.get(after_table),
                                Some(SqlToken::Semi | SqlToken::Placeholder { .. })
                            ));
                    if followed_by_set || standalone_fragment || has_or_action {
                        out.push((offset, table));
                    }
                }
                i += 1;
                continue;
            }

            // 4. `FROM [schema.]<table> [, [schema.]<table> ...]` (SELECT, DELETE FROM, UPDATE ... FROM, standalone fragments)
            if is_kw(tokens.get(i), "FROM") {
                let after_delete = i >= 1 && is_kw(tokens.get(i - 1), "DELETE");
                let has_select_or_update = has_earlier_kw_in_stmt(&tokens, i, &["SELECT", "SET"]);
                let delete_is_sql = after_delete
                    && (is_sql_stmt_boundary_before(&tokens, i - 1)
                        || has_kw_in_stmt(
                            &tokens,
                            i + 1,
                            &["WHERE", "RETURNING", "ORDER", "LIMIT"],
                        ));

                let mut first_is_standalone_sql = false;
                if !has_select_or_update
                    && !delete_is_sql
                    && is_sql_stmt_boundary_before(&tokens, i)
                {
                    if let Some((_, after_first)) = parse_table_ref(&tokens, i + 1) {
                        let after_alias = skip_optional_table_alias_and_index(&tokens, after_first);
                        first_is_standalone_sql = after_first == tokens.len()
                            || matches!(
                                tokens.get(after_alias),
                                Some(
                                    SqlToken::Semi
                                        | SqlToken::RParen
                                        | SqlToken::Comma
                                        | SqlToken::Placeholder { .. }
                                )
                            )
                            || is_sql_clause_keyword(tokens.get(after_alias));
                    }
                }

                if has_select_or_update || delete_is_sql || first_is_standalone_sql {
                    let mut j = i + 1;
                    loop {
                        if matches!(tokens.get(j), Some(SqlToken::LParen)) {
                            j = skip_balanced_sql_parens(&tokens, j);
                            j = skip_optional_table_alias_and_index(&tokens, j);
                        } else if let Some((found, after_tbl)) = parse_table_ref(&tokens, j) {
                            if let Some((table, offset)) = found {
                                out.push((offset, table));
                            }
                            j = skip_optional_table_alias_and_index(&tokens, after_tbl);
                        } else {
                            break;
                        }
                        if matches!(tokens.get(j), Some(SqlToken::Comma)) {
                            j += 1;
                        } else {
                            break;
                        }
                    }
                }
                i += 1;
                continue;
            }

            // 5. `JOIN [schema.]<table>`
            if is_kw(tokens.get(i), "JOIN") {
                if let Some((Some((table, offset)), after_table)) = parse_table_ref(&tokens, i + 1)
                {
                    let has_join_modifier = i >= 1
                        && (is_kw(tokens.get(i - 1), "INNER")
                            || is_kw(tokens.get(i - 1), "LEFT")
                            || is_kw(tokens.get(i - 1), "RIGHT")
                            || is_kw(tokens.get(i - 1), "FULL")
                            || is_kw(tokens.get(i - 1), "CROSS")
                            || is_kw(tokens.get(i - 1), "NATURAL")
                            || is_kw(tokens.get(i - 1), "OUTER"));
                    let has_earlier_sql =
                        has_earlier_kw_in_stmt(&tokens, i, &["SELECT", "FROM", "UPDATE", "JOIN"]);
                    let after_alias = skip_optional_table_alias_and_index(&tokens, after_table);
                    let followed_by_sql = is_kw(tokens.get(after_alias), "ON")
                        || is_kw(tokens.get(after_alias), "USING")
                        || is_sql_clause_keyword(tokens.get(after_alias))
                        || matches!(
                            tokens.get(after_alias),
                            Some(SqlToken::Semi | SqlToken::RParen | SqlToken::Placeholder { .. })
                        );
                    let at_start_standalone = is_sql_stmt_boundary_before(&tokens, i)
                        && (after_table == tokens.len()
                            || matches!(
                                tokens.get(after_table),
                                Some(
                                    SqlToken::Semi
                                        | SqlToken::RParen
                                        | SqlToken::Placeholder { .. }
                                )
                            ));
                    if has_join_modifier
                        || has_earlier_sql
                        || followed_by_sql
                        || at_start_standalone
                    {
                        out.push((offset, table));
                    }
                }
                i += 1;
                continue;
            }

            // 6. `ON [schema.]<table>` (CREATE INDEX/TRIGGER ... ON, or JOIN ... ON <table>.<col>)
            if is_kw(tokens.get(i), "ON") {
                let is_index_or_trigger = has_earlier_kw_in_stmt(&tokens, i, &["INDEX", "TRIGGER"]);
                let is_join_clause = has_earlier_kw_in_stmt(&tokens, i, &["JOIN"]);

                if let Some((Some((table, offset)), after_table)) = parse_table_ref(&tokens, i + 1)
                {
                    let standalone_index_frag = is_sql_stmt_boundary_before(&tokens, i)
                        && matches!(tokens.get(after_table), Some(SqlToken::LParen));
                    if is_index_or_trigger || standalone_index_frag {
                        out.push((offset, table));
                    }
                } else if is_join_clause {
                    // Check `ON <table>.<col>` where `<table>` is forbidden.
                    if let Some(SqlToken::Ident {
                        name, byte_offset, ..
                    }) = tokens.get(i + 1)
                    {
                        if is_forbidden_table_name(name)
                            && matches!(tokens.get(i + 2), Some(SqlToken::Dot))
                        {
                            out.push((*byte_offset, name.to_ascii_lowercase()));
                        }
                    }
                }
                i += 1;
                continue;
            }

            // 7. `REFERENCES [schema.]<table>`
            if is_kw(tokens.get(i), "REFERENCES") {
                if let Some((Some((table, offset)), after_table)) = parse_table_ref(&tokens, i + 1)
                {
                    let followed_by_cols =
                        matches!(tokens.get(after_table), Some(SqlToken::LParen));
                    let has_ddl_context = has_kw_in_stmt(
                        &tokens,
                        i,
                        &[
                            "CREATE",
                            "TABLE",
                            "ALTER",
                            "FOREIGN",
                            "KEY",
                            "COLUMN",
                            "ADD",
                            "CONSTRAINT",
                            "INTEGER",
                            "TEXT",
                            "REAL",
                            "BLOB",
                            "NUMERIC",
                            "PRIMARY",
                            "CASCADE",
                            "RESTRICT",
                        ],
                    );
                    let standalone = is_sql_stmt_boundary_before(&tokens, i)
                        && (after_table == tokens.len()
                            || matches!(
                                tokens.get(after_table),
                                Some(
                                    SqlToken::LParen
                                        | SqlToken::Comma
                                        | SqlToken::RParen
                                        | SqlToken::Semi
                                )
                            ));
                    if followed_by_cols || has_ddl_context || standalone {
                        out.push((offset, table));
                    }
                }
                i += 1;
                continue;
            }

            // 8. `PRAGMA [schema.]<name>(<table>)`
            if is_kw(tokens.get(i), "PRAGMA") {
                let mut j = i + 1;
                if matches!(tokens.get(j), Some(SqlToken::Ident { .. }))
                    && matches!(tokens.get(j + 1), Some(SqlToken::Dot))
                {
                    j += 2;
                }
                if matches!(tokens.get(j), Some(SqlToken::Ident { .. }))
                    && matches!(tokens.get(j + 1), Some(SqlToken::LParen))
                {
                    match tokens.get(j + 2) {
                        Some(SqlToken::Ident {
                            name, byte_offset, ..
                        }) if is_forbidden_table_name(name) => {
                            out.push((*byte_offset, name.to_ascii_lowercase()));
                        }
                        Some(SqlToken::StringLit { text, byte_offset })
                            if is_forbidden_table_name(text) =>
                        {
                            out.push((*byte_offset, text.to_ascii_lowercase()));
                        }
                        _ => {}
                    }
                }
                i += 1;
                continue;
            }

            i += 1;
        }
    }

    fn line_number_and_text(source: &str, byte_offset: usize) -> (usize, String) {
        let clamped = byte_offset.min(source.len());
        let line_idx = source[..clamped].bytes().filter(|&b| b == b'\n').count();
        let line_text = source
            .lines()
            .nth(line_idx)
            .unwrap_or("")
            .trim()
            .to_string();
        (line_idx + 1, line_text)
    }

    fn is_rust_ident(tok: Option<&RustToken>, expected: &str) -> bool {
        matches!(tok, Some(RustToken::Ident(s)) if s == expected)
    }

    fn is_rust_punct(tok: Option<&RustToken>, expected: char) -> bool {
        matches!(tok, Some(RustToken::Punct(c)) if *c == expected)
    }

    fn find_matching_rust_delim(
        tokens: &[RustToken],
        open_idx: usize,
        open: char,
        close: char,
    ) -> Option<usize> {
        if !is_rust_punct(tokens.get(open_idx), open) {
            return None;
        }
        let mut depth = 1usize;
        let mut i = open_idx + 1;
        while i < tokens.len() {
            if is_rust_punct(Some(&tokens[i]), open) {
                depth += 1;
            } else if is_rust_punct(Some(&tokens[i]), close) {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            i += 1;
        }
        None
    }

    fn split_rust_top_level(tokens: &[RustToken], sep: char) -> Vec<&[RustToken]> {
        let mut parts = Vec::new();
        let mut start = 0usize;
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut brace = 0usize;
        for (i, tok) in tokens.iter().enumerate() {
            match tok {
                RustToken::Punct('(') => paren += 1,
                RustToken::Punct(')') => paren = paren.saturating_sub(1),
                RustToken::Punct('[') => bracket += 1,
                RustToken::Punct(']') => bracket = bracket.saturating_sub(1),
                RustToken::Punct('{') => brace += 1,
                RustToken::Punct('}') => brace = brace.saturating_sub(1),
                RustToken::Punct(c) if *c == sep && paren == 0 && bracket == 0 && brace == 0 => {
                    parts.push(&tokens[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
        }
        if start < tokens.len() {
            parts.push(&tokens[start..]);
        }
        parts
    }

    /// Match a macro invocation `[::] seg (:: seg)* ! (<delim> ... <close>)` starting at `start`.
    /// Returns `(macro_name, open_idx, close_idx)`.
    fn match_macro_invocation(tokens: &[RustToken], start: usize) -> Option<(&str, usize, usize)> {
        let mut i = start;
        if matches!(tokens.get(i), Some(RustToken::ColonColon)) {
            i += 1;
        }
        let mut last_name: Option<&str>;
        loop {
            match tokens.get(i) {
                Some(RustToken::Ident(seg)) => {
                    last_name = Some(seg.as_str());
                    i += 1;
                }
                _ => return None,
            }
            if matches!(tokens.get(i), Some(RustToken::ColonColon)) {
                i += 1;
            } else {
                break;
            }
        }
        let name = last_name?;
        if !is_rust_punct(tokens.get(i), '!') {
            return None;
        }
        let open_idx = i + 1;
        let close_idx = match tokens.get(open_idx) {
            Some(RustToken::Punct('(')) => find_matching_rust_delim(tokens, open_idx, '(', ')')?,
            Some(RustToken::Punct('[')) => find_matching_rust_delim(tokens, open_idx, '[', ']')?,
            Some(RustToken::Punct('{')) => find_matching_rust_delim(tokens, open_idx, '{', '}')?,
            _ => return None,
        };
        Some((name, open_idx, close_idx))
    }

    enum RustAttrOutcome {
        None,
        Normal,
        OuterCfgTest,
        InnerCfgTest,
        Unterminated,
    }

    fn is_rust_cfg_expr_test_only(expr: &[RustToken]) -> bool {
        if expr.len() == 1 && is_rust_ident(expr.first(), "test") {
            return true;
        }
        if expr.len() >= 3
            && is_rust_punct(expr.get(1), '(')
            && find_matching_rust_delim(expr, 1, '(', ')') == Some(expr.len() - 1)
        {
            let inner = &expr[2..expr.len() - 1];
            let parts = split_rust_top_level(inner, ',');
            if is_rust_ident(expr.first(), "all") {
                return parts.iter().any(|part| is_rust_cfg_expr_test_only(part));
            }
            if is_rust_ident(expr.first(), "any") {
                return !parts.is_empty()
                    && parts.iter().all(|part| is_rust_cfg_expr_test_only(part));
            }
        }
        false
    }

    fn is_rust_cfg_test_only_attr(attr_inner: &[RustToken]) -> bool {
        if attr_inner.len() >= 3
            && is_rust_ident(attr_inner.first(), "cfg")
            && is_rust_punct(attr_inner.get(1), '(')
            && find_matching_rust_delim(attr_inner, 1, '(', ')') == Some(attr_inner.len() - 1)
        {
            return is_rust_cfg_expr_test_only(&attr_inner[2..attr_inner.len() - 1]);
        }
        false
    }

    /// Match `#[test]`, `#[core::prelude::v1::test]`, `#[tokio::test]`, `#[tokio::test(...)]`.
    fn is_rust_test_attr(attr_inner: &[RustToken]) -> bool {
        let mut i = 0usize;
        if matches!(attr_inner.get(i), Some(RustToken::ColonColon)) {
            i += 1;
        }
        let mut last_seg: Option<&str>;
        loop {
            match attr_inner.get(i) {
                Some(RustToken::Ident(seg)) => {
                    last_seg = Some(seg.as_str());
                    i += 1;
                }
                _ => return false,
            }
            if matches!(attr_inner.get(i), Some(RustToken::ColonColon)) {
                i += 1;
            } else {
                break;
            }
        }
        if last_seg != Some("test") {
            return false;
        }
        if i == attr_inner.len() {
            return true;
        }
        is_rust_punct(attr_inner.get(i), '(')
            && find_matching_rust_delim(attr_inner, i, '(', ')') == Some(attr_inner.len() - 1)
    }

    fn consume_rust_attr(tokens: &[RustToken], i: &mut usize) -> RustAttrOutcome {
        if !is_rust_punct(tokens.get(*i), '#') {
            return RustAttrOutcome::None;
        }
        if is_rust_punct(tokens.get(*i + 1), '!') && is_rust_punct(tokens.get(*i + 2), '[') {
            if let Some(close) = find_matching_rust_delim(tokens, *i + 2, '[', ']') {
                let test_only = is_rust_cfg_test_only_attr(&tokens[*i + 3..close]);
                *i = close + 1;
                return if test_only {
                    RustAttrOutcome::InnerCfgTest
                } else {
                    RustAttrOutcome::Normal
                };
            }
            return RustAttrOutcome::Unterminated;
        }
        if is_rust_punct(tokens.get(*i + 1), '[') {
            if let Some(close) = find_matching_rust_delim(tokens, *i + 1, '[', ']') {
                let inner = &tokens[*i + 2..close];
                let test_only = is_rust_cfg_test_only_attr(inner) || is_rust_test_attr(inner);
                *i = close + 1;
                return if test_only {
                    RustAttrOutcome::OuterCfgTest
                } else {
                    RustAttrOutcome::Normal
                };
            }
            return RustAttrOutcome::Unterminated;
        }
        RustAttrOutcome::None
    }

    fn skip_rust_to_semicolon(tokens: &[RustToken], mut i: usize) -> usize {
        while i < tokens.len() {
            match tokens[i] {
                RustToken::Punct('{') => {
                    i = find_matching_rust_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                }
                RustToken::Punct('(') => {
                    i = find_matching_rust_delim(tokens, i, '(', ')')
                        .map_or(tokens.len(), |end| end + 1);
                }
                RustToken::Punct('[') => {
                    i = find_matching_rust_delim(tokens, i, '[', ']')
                        .map_or(tokens.len(), |end| end + 1);
                }
                RustToken::Punct(';') => return i + 1,
                _ => i += 1,
            }
        }
        tokens.len()
    }

    fn skip_rust_item_tail(
        tokens: &[RustToken],
        mut i: usize,
        stop_at_comma: bool,
        track_angles: bool,
    ) -> usize {
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut angle = 0usize;
        while i < tokens.len() {
            match tokens[i] {
                RustToken::Punct('(') => paren += 1,
                RustToken::Punct(')') => paren = paren.saturating_sub(1),
                RustToken::Punct('[') => bracket += 1,
                RustToken::Punct(']') => bracket = bracket.saturating_sub(1),
                RustToken::Punct('<') if track_angles && paren == 0 && bracket == 0 => angle += 1,
                RustToken::Punct('>') if track_angles && paren == 0 && bracket == 0 => {
                    angle = angle.saturating_sub(1);
                }
                RustToken::Punct('{') if paren == 0 && bracket == 0 && angle == 0 => {
                    return find_matching_rust_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                }
                RustToken::Punct('{') => {
                    i = find_matching_rust_delim(tokens, i, '{', '}')
                        .map_or(tokens.len(), |end| end + 1);
                    continue;
                }
                RustToken::Punct(';') if paren == 0 && bracket == 0 && angle == 0 => {
                    return i + 1;
                }
                RustToken::Punct(',')
                    if stop_at_comma && paren == 0 && bracket == 0 && angle == 0 =>
                {
                    return i + 1;
                }
                _ => {}
            }
            i += 1;
        }
        tokens.len()
    }

    fn skip_rust_attributed_unit(tokens: &[RustToken], mut i: usize) -> usize {
        // Skip visibility (`pub`, `pub(...)`)
        if is_rust_ident(tokens.get(i), "pub") {
            i += 1;
            if is_rust_punct(tokens.get(i), '(') {
                i = find_matching_rust_delim(tokens, i, '(', ')')
                    .map_or(tokens.len(), |end| end + 1);
            }
        }
        // Skip item/fn modifiers (`default`, `async`, `unsafe`, `const` before fn/unsafe/extern, `extern [abi]`)
        loop {
            let is_const_fn_mod = is_rust_ident(tokens.get(i), "const")
                && (is_rust_ident(tokens.get(i + 1), "fn")
                    || is_rust_ident(tokens.get(i + 1), "unsafe")
                    || is_rust_ident(tokens.get(i + 1), "extern"));
            if is_rust_ident(tokens.get(i), "default")
                || is_rust_ident(tokens.get(i), "async")
                || is_rust_ident(tokens.get(i), "unsafe")
                || is_const_fn_mod
            {
                i += 1;
            } else if is_rust_ident(tokens.get(i), "extern")
                && !is_rust_ident(tokens.get(i + 1), "crate")
            {
                let after_abi = if matches!(tokens.get(i + 1), Some(RustToken::Str(_))) {
                    i + 2
                } else {
                    i + 1
                };
                if is_rust_ident(tokens.get(after_abi), "fn") {
                    i = after_abi;
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        if is_rust_ident(tokens.get(i), "const")
            || is_rust_ident(tokens.get(i), "static")
            || is_rust_ident(tokens.get(i), "type")
            || is_rust_ident(tokens.get(i), "use")
            || is_rust_ident(tokens.get(i), "let")
        {
            return skip_rust_to_semicolon(tokens, i + 1);
        }
        if is_rust_ident(tokens.get(i), "extern") && is_rust_ident(tokens.get(i + 1), "crate") {
            return skip_rust_to_semicolon(tokens, i + 2);
        }
        if is_rust_ident(tokens.get(i), "fn")
            || is_rust_ident(tokens.get(i), "struct")
            || is_rust_ident(tokens.get(i), "enum")
            || is_rust_ident(tokens.get(i), "union")
            || is_rust_ident(tokens.get(i), "trait")
            || is_rust_ident(tokens.get(i), "impl")
            || is_rust_ident(tokens.get(i), "mod")
            || is_rust_ident(tokens.get(i), "extern")
        {
            return skip_rust_item_tail(tokens, i + 1, false, true);
        }
        if is_rust_ident(tokens.get(i), "if") {
            let mut next = skip_rust_item_tail(tokens, i + 1, false, false);
            while is_rust_ident(tokens.get(next), "else") {
                next = skip_rust_item_tail(tokens, next + 1, false, false);
            }
            return next;
        }
        if is_rust_punct(tokens.get(i), '{') {
            return find_matching_rust_delim(tokens, i, '{', '}')
                .map_or(tokens.len(), |end| end + 1);
        }
        if let Some((_, _, close_idx)) = match_macro_invocation(tokens, i) {
            let next = close_idx + 1;
            return if is_rust_punct(tokens.get(next), ';') {
                next + 1
            } else {
                next
            };
        }
        skip_rust_item_tail(tokens, i, true, false)
    }

    fn eval_static_string_expr(
        expr: &[RustToken],
        bindings: &HashMap<String, SpannedText>,
    ) -> Option<SpannedText> {
        if expr.len() == 1 {
            match &expr[0] {
                RustToken::Str(text) => return Some(text.clone()),
                RustToken::Ident(name) => return bindings.get(name).cloned(),
                _ => return None,
            }
        }
        if let Some((macro_name, open_idx, close_idx)) = match_macro_invocation(expr, 0) {
            if macro_name == "concat" && close_idx + 1 == expr.len() {
                let mut combined = Vec::new();
                for arg in split_rust_top_level(&expr[open_idx + 1..close_idx], ',') {
                    if arg.is_empty() {
                        continue;
                    }
                    if let Some(part) = eval_static_string_expr(arg, bindings) {
                        combined.extend(part.atoms);
                    } else {
                        combined.push(SpannedAtom::Char(' ', 0));
                    }
                }
                return Some(SpannedText { atoms: combined });
            }
        }
        None
    }

    fn stamp_text_with_offset(text: &SpannedText, offset: usize) -> Vec<SpannedAtom> {
        text.atoms
            .iter()
            .map(|atom| match atom {
                SpannedAtom::Char(ch, _) => SpannedAtom::Char(*ch, offset),
                SpannedAtom::Placeholder(_) => SpannedAtom::Placeholder(offset),
            })
            .collect()
    }

    fn expand_format_template(
        template: &SpannedText,
        positional: &[Option<SpannedText>],
        named: &HashMap<String, SpannedText>,
        bindings: &HashMap<String, SpannedText>,
    ) -> SpannedText {
        let atoms = &template.atoms;
        let mut out = Vec::with_capacity(atoms.len());
        let mut next_pos = 0usize;
        let mut i = 0usize;

        while i < atoms.len() {
            match atoms[i] {
                SpannedAtom::Placeholder(off) => {
                    out.push(SpannedAtom::Placeholder(off));
                    i += 1;
                }
                SpannedAtom::Char('{', off) => {
                    if atom_char(atoms, i + 1) == Some('{') {
                        out.push(SpannedAtom::Char('{', off));
                        i += 2;
                        continue;
                    }
                    let mut j = i + 1;
                    let mut spec = String::new();
                    let mut closed = false;
                    while j < atoms.len() {
                        match atoms[j] {
                            SpannedAtom::Char('}', _) => {
                                closed = true;
                                j += 1;
                                break;
                            }
                            SpannedAtom::Char(c, _) => {
                                spec.push(c);
                                j += 1;
                            }
                            SpannedAtom::Placeholder(_) => {
                                j += 1;
                            }
                        }
                    }
                    if !closed {
                        out.push(SpannedAtom::Char('{', off));
                        i += 1;
                        continue;
                    }
                    let arg_key = spec.split(':').next().unwrap_or("").trim();
                    let replacement = if arg_key.is_empty() {
                        let idx = next_pos;
                        next_pos += 1;
                        positional.get(idx).and_then(|opt| opt.as_ref())
                    } else if arg_key.chars().all(|c| c.is_ascii_digit()) {
                        arg_key
                            .parse::<usize>()
                            .ok()
                            .and_then(|idx| positional.get(idx))
                            .and_then(|opt| opt.as_ref())
                    } else {
                        named.get(arg_key).or_else(|| bindings.get(arg_key))
                    };

                    if let Some(rep) = replacement {
                        out.extend(stamp_text_with_offset(rep, off));
                    } else {
                        out.push(SpannedAtom::Placeholder(off));
                    }
                    i = j;
                }
                SpannedAtom::Char('}', off) => {
                    if atom_char(atoms, i + 1) == Some('}') {
                        out.push(SpannedAtom::Char('}', off));
                        i += 2;
                    } else {
                        out.push(SpannedAtom::Char('}', off));
                        i += 1;
                    }
                }
                SpannedAtom::Char(ch, off) => {
                    out.push(SpannedAtom::Char(ch, off));
                    i += 1;
                }
            }
        }

        SpannedText { atoms: out }
    }

    fn collect_const_string_bindings(
        tokens: &[RustToken],
        bindings: &mut HashMap<String, SpannedText>,
    ) {
        let mut i = 0usize;
        let mut pending_cfg_test = false;
        while i < tokens.len() {
            match consume_rust_attr(tokens, &mut i) {
                RustAttrOutcome::InnerCfgTest => return,
                RustAttrOutcome::OuterCfgTest => {
                    pending_cfg_test = true;
                    continue;
                }
                RustAttrOutcome::Normal => continue,
                RustAttrOutcome::Unterminated => break,
                RustAttrOutcome::None => {}
            }
            if pending_cfg_test {
                pending_cfg_test = false;
                i = skip_rust_attributed_unit(tokens, i);
                continue;
            }
            if is_rust_ident(tokens.get(i), "const") || is_rust_ident(tokens.get(i), "static") {
                if let Some((name, val_slice, next_i)) = parse_binding_init(tokens, i) {
                    if let Some(text) = eval_static_string_expr(val_slice, bindings) {
                        bindings.insert(name, text);
                    }
                    i = next_i;
                    continue;
                }
            }
            if is_rust_punct(tokens.get(i), '{') {
                i = find_matching_rust_delim(tokens, i, '{', '}')
                    .map_or(tokens.len(), |end| end + 1);
                continue;
            }
            i += 1;
        }
    }

    /// Parse `const|static|let [mut] <ident> [: <ty>] = <expr> ;` starting at `kw_idx`.
    fn parse_binding_init(
        tokens: &[RustToken],
        kw_idx: usize,
    ) -> Option<(String, &[RustToken], usize)> {
        let mut i = kw_idx + 1;
        if is_rust_ident(tokens.get(i), "mut") {
            i += 1;
        }
        let name = match tokens.get(i) {
            Some(RustToken::Ident(name)) => {
                i += 1;
                name.clone()
            }
            _ => return None,
        };
        // Skip optional `: <type>` up to `=` at depth 0
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut brace = 0usize;
        while i < tokens.len() {
            match tokens[i] {
                RustToken::Punct('(') => paren += 1,
                RustToken::Punct(')') => paren = paren.saturating_sub(1),
                RustToken::Punct('[') => bracket += 1,
                RustToken::Punct(']') => bracket = bracket.saturating_sub(1),
                RustToken::Punct('{') => brace += 1,
                RustToken::Punct('}') => brace = brace.saturating_sub(1),
                RustToken::Punct('=') if paren == 0 && bracket == 0 && brace == 0 => {
                    i += 1;
                    break;
                }
                RustToken::Punct(';') if paren == 0 && bracket == 0 && brace == 0 => {
                    return None;
                }
                _ => {}
            }
            i += 1;
        }
        let expr_start = i;
        paren = 0;
        bracket = 0;
        brace = 0;
        while i < tokens.len() {
            match tokens[i] {
                RustToken::Punct('(') => paren += 1,
                RustToken::Punct(')') => paren = paren.saturating_sub(1),
                RustToken::Punct('[') => bracket += 1,
                RustToken::Punct(']') => bracket = bracket.saturating_sub(1),
                RustToken::Punct('{') => brace += 1,
                RustToken::Punct('}') => brace = brace.saturating_sub(1),
                RustToken::Punct(';') if paren == 0 && bracket == 0 && brace == 0 => {
                    return Some((name, &tokens[expr_start..i], i + 1));
                }
                _ => {}
            }
            i += 1;
        }
        None
    }

    fn scan_format_macro_args(
        args_tokens: &[RustToken],
        template_arg_idx: usize,
        bindings: &HashMap<String, SpannedText>,
        raw_matches: &mut Vec<(usize, String)>,
    ) {
        let args = split_rust_top_level(args_tokens, ',');
        let Some(template_tokens) = args.get(template_arg_idx) else {
            scan_rust_scope(args_tokens, bindings, raw_matches);
            return;
        };
        let Some(template) = eval_static_string_expr(template_tokens, bindings) else {
            scan_rust_scope(args_tokens, bindings, raw_matches);
            return;
        };

        // Scan any pre-template arguments (e.g., writer expression in `write!(buf, ...)`)
        for pre in &args[..template_arg_idx] {
            scan_rust_scope(pre, bindings, raw_matches);
        }

        let mut positional: Vec<Option<SpannedText>> = Vec::new();
        let mut named: HashMap<String, SpannedText> = HashMap::new();

        for arg in &args[template_arg_idx + 1..] {
            if arg.is_empty() {
                continue;
            }
            if arg.len() >= 3 && is_rust_punct(arg.get(1), '=') {
                if let RustToken::Ident(arg_name) = &arg[0] {
                    let val_tokens = &arg[2..];
                    if let Some(val) = eval_static_string_expr(val_tokens, bindings) {
                        named.insert(arg_name.clone(), val);
                    } else {
                        scan_rust_scope(val_tokens, bindings, raw_matches);
                    }
                    continue;
                }
            }
            if let Some(val) = eval_static_string_expr(arg, bindings) {
                positional.push(Some(val));
            } else {
                positional.push(None);
                scan_rust_scope(arg, bindings, raw_matches);
            }
        }

        let expanded = expand_format_template(&template, &positional, &named, bindings);
        scan_sql_text(&expanded, raw_matches);
    }

    fn scan_rust_scope(
        tokens: &[RustToken],
        outer_bindings: &HashMap<String, SpannedText>,
        raw_matches: &mut Vec<(usize, String)>,
    ) {
        let mut bindings = outer_bindings.clone();
        collect_const_string_bindings(tokens, &mut bindings);

        let mut i = 0usize;
        let mut pending_cfg_test = false;
        while i < tokens.len() {
            match consume_rust_attr(tokens, &mut i) {
                RustAttrOutcome::InnerCfgTest => return,
                RustAttrOutcome::OuterCfgTest => {
                    pending_cfg_test = true;
                    continue;
                }
                RustAttrOutcome::Normal => continue,
                RustAttrOutcome::Unterminated => break,
                RustAttrOutcome::None => {}
            }

            if pending_cfg_test {
                pending_cfg_test = false;
                i = skip_rust_attributed_unit(tokens, i);
                continue;
            }

            // Track `let [mut] name = "<literal>";` bindings while still scanning the RHS.
            if is_rust_ident(tokens.get(i), "let") {
                if let Some((name, val_slice, _)) = parse_binding_init(tokens, i) {
                    if let Some(text) = eval_static_string_expr(val_slice, &bindings) {
                        bindings.insert(name, text);
                    } else {
                        bindings.remove(&name);
                    }
                }
                i += 1;
                continue;
            }

            // Handle `concat!`, `format!`, `format_args!`, `write!`, `writeln!`.
            if let Some((macro_name, open_idx, close_idx)) = match_macro_invocation(tokens, i) {
                let inner = &tokens[open_idx + 1..close_idx];
                match macro_name {
                    "concat" => {
                        let args = split_rust_top_level(inner, ',');
                        let mut combined = Vec::new();
                        for arg in args {
                            if arg.is_empty() {
                                continue;
                            }
                            if let Some(part) = eval_static_string_expr(arg, &bindings) {
                                combined.extend(part.atoms);
                            } else {
                                combined.push(SpannedAtom::Char(' ', 0));
                                scan_rust_scope(arg, &bindings, raw_matches);
                            }
                        }
                        scan_sql_text(&SpannedText { atoms: combined }, raw_matches);
                        i = close_idx + 1;
                        continue;
                    }
                    "format" | "format_args" => {
                        scan_format_macro_args(inner, 0, &bindings, raw_matches);
                        i = close_idx + 1;
                        continue;
                    }
                    "write" | "writeln" => {
                        scan_format_macro_args(inner, 1, &bindings, raw_matches);
                        i = close_idx + 1;
                        continue;
                    }
                    _ => {
                        scan_rust_scope(inner, &bindings, raw_matches);
                        i = close_idx + 1;
                        continue;
                    }
                }
            }

            // Recurse into delimited blocks so bindings stay scoped.
            if is_rust_punct(tokens.get(i), '{') {
                if let Some(close) = find_matching_rust_delim(tokens, i, '{', '}') {
                    scan_rust_scope(&tokens[i + 1..close], &bindings, raw_matches);
                    i = close + 1;
                    continue;
                }
            }
            if is_rust_punct(tokens.get(i), '(') {
                if let Some(close) = find_matching_rust_delim(tokens, i, '(', ')') {
                    scan_rust_scope(&tokens[i + 1..close], &bindings, raw_matches);
                    i = close + 1;
                    continue;
                }
            }
            if is_rust_punct(tokens.get(i), '[') {
                if let Some(close) = find_matching_rust_delim(tokens, i, '[', ']') {
                    scan_rust_scope(&tokens[i + 1..close], &bindings, raw_matches);
                    i = close + 1;
                    continue;
                }
            }

            if let RustToken::Str(text) = &tokens[i] {
                scan_sql_text(text, raw_matches);
            }
            i += 1;
        }
    }

    pub(super) fn scan_song_table_sql_findings(source: &str) -> Vec<SongTableSqlFinding> {
        let tokens = tokenize_rust(source);
        let mut raw_matches = Vec::new();
        scan_rust_scope(&tokens, &HashMap::new(), &mut raw_matches);
        raw_matches.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut seen = BTreeSet::new();
        let mut findings = Vec::new();
        for (byte_offset, table) in raw_matches {
            let (line, line_text) = line_number_and_text(source, byte_offset);
            if seen.insert((line, table.clone())) {
                findings.push(SongTableSqlFinding {
                    line,
                    table,
                    line_text,
                });
            }
        }
        findings
    }

    fn is_allowlisted_song_sql_path(rel_path: &str) -> bool {
        rel_path == "crates/soulsync-sync/src/songs/store.rs"
            || rel_path == "crates/soulsync-sync/src/migrations.rs"
            || rel_path.starts_with("crates/soulsync-sync/src/migrations/")
            || rel_path.starts_with("crates/soulsync-sync/src/importer/")
    }

    pub(super) fn check_song_table_sql_invariant(
        repo_root: &std::path::Path,
    ) -> Result<(), Vec<String>> {
        let members = super::workspace_members(repo_root).map_err(|err| vec![err])?;
        let mut files = Vec::new();
        for member in &members {
            let src_dir = repo_root.join(member).join("src");
            let before = files.len();
            super::rust_files(&src_dir, &mut files).map_err(|err| vec![err])?;
            if files.len() == before {
                return Err(vec![format!(
                    "scanned zero Rust source files under {}",
                    src_dir.display()
                )]);
            }
        }
        if files.is_empty() {
            return Err(vec![
                "scanned zero Rust source files across workspace".to_string()
            ]);
        }
        files.sort();

        let mut failures = Vec::new();
        for path in files {
            let rel_path =
                super::workspace_relative_posix_path(repo_root, &path).map_err(|err| vec![err])?;
            if is_allowlisted_song_sql_path(&rel_path) {
                continue;
            }
            let text = std::fs::read_to_string(&path)
                .map_err(|err| vec![format!("failed to read {}: {err}", path.display())])?;
            for finding in scan_song_table_sql_findings(&text) {
                failures.push(format!(
                    "{}:{}: SQL references forbidden table `{}` (`{}`). Keep song-table and delivery-table SQL inside SongStore (`crates/soulsync-sync/src/songs/store.rs`), sync migrations or the importer (`crates/soulsync-sync/src/importer/`) per CODING_STANDARDS.md rule 1.",
                    rel_path, finding.line, finding.table, finding.line_text
                ));
            }
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures)
        }
    }

    /// `CODING_STANDARDS.md` rule 1, second half: inside the `songs` module, every `SongStore`
    /// function that changes a status stays private, so only `SongLifecycle` can call it.
    ///
    /// The check reads `crates/soulsync-sync/src/songs/mod.rs` and `store.rs` as tokens:
    ///
    /// - `mod store;` must exist and carry no visibility, so `SongStore`'s `pub(super)` methods
    ///   stay inside `songs`.
    /// - A function in `store.rs` writes a status when one of its string literals (or a module
    ///   `const` string it names) holds SQL that sets `status` on `songs`, `source_songs`,
    ///   `album_files` or `pipeline_runs`, inserts such a row with any status other than the
    ///   table's initial one (`new`, `pending`, `queued`, `running`), writes a delivery record
    ///   (`source_songs.delivered_path`, `delivered_file_id`, `delivered_size`, or any write to
    ///   `delivered_album_files`), or calls another function of the file that writes one.
    /// - Only private, `pub(super)`, `pub(self)`, or `pub(in super|self)` functions may write a
    ///   status. `#[cfg(test)]` items are skipped.
    pub(crate) mod status_privacy {
        use std::collections::{BTreeSet, HashMap, HashSet};

        use super::{
            collect_const_string_bindings, consume_rust_attr, find_matching_rust_delim, is_kw,
            is_rust_ident, is_rust_punct, line_number_and_text, skip_rust_attributed_unit,
            tokenize_rust, tokenize_sql, RustAttrOutcome, RustToken, SpannedAtom, SpannedText,
            SqlToken,
        };

        pub(crate) const SONGS_MOD_PATH: &str = "crates/soulsync-sync/src/songs/mod.rs";
        pub(crate) const STORE_PATH: &str = "crates/soulsync-sync/src/songs/store.rs";

        /// Tables whose `status` only `SongLifecycle` may write, with the status a new row may
        /// start in.
        const STATUS_TABLES: [(&str, &str); 4] = [
            ("songs", "new"),
            ("source_songs", "pending"),
            ("album_files", "queued"),
            ("pipeline_runs", "running"),
        ];

        const DELIVERY_RECORD_COLUMNS: [&str; 3] =
            ["delivered_path", "delivered_file_id", "delivered_size"];

        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum FnVisibility {
            Restricted,
            Unrestricted,
        }

        #[derive(Debug)]
        struct StoreFn {
            name: String,
            visibility: FnVisibility,
            line: usize,
            body: std::ops::Range<usize>,
        }

        fn table_name(tok: Option<&SqlToken>) -> Option<String> {
            match tok {
                Some(SqlToken::Ident { name, .. }) => Some(name.to_ascii_lowercase()),
                _ => None,
            }
        }

        /// Skip an optional `schema.` prefix and return the table name and the index after it.
        fn parse_table(tokens: &[SqlToken], idx: usize) -> Option<(String, usize)> {
            let first = table_name(tokens.get(idx))?;
            if matches!(tokens.get(idx + 1), Some(SqlToken::Dot)) {
                let second = table_name(tokens.get(idx + 2))?;
                return Some((second, idx + 3));
            }
            Some((first, idx + 1))
        }

        fn initial_status(table: &str) -> Option<&'static str> {
            STATUS_TABLES
                .iter()
                .find(|(name, _)| *name == table)
                .map(|(_, initial)| *initial)
        }

        fn is_guarded_column(table: &str, column: &str) -> bool {
            let column = column.to_ascii_lowercase();
            (initial_status(table).is_some() && column == "status")
                || (table == "source_songs" && DELIVERY_RECORD_COLUMNS.contains(&column.as_str()))
        }

        fn is_set_clause_end(tok: Option<&SqlToken>) -> bool {
            matches!(tok, None | Some(SqlToken::Semi))
                || is_kw(tok, "WHERE")
                || is_kw(tok, "FROM")
                || is_kw(tok, "RETURNING")
                || is_kw(tok, "ON")
        }

        /// Column names assigned in the `SET` clause that starts after `set_idx`.
        fn set_targets(tokens: &[SqlToken], set_idx: usize) -> Vec<String> {
            let mut targets = Vec::new();
            let mut i = set_idx + 1;
            let mut at_target = true;
            let mut depth = 0usize;
            while i < tokens.len() && !(depth == 0 && is_set_clause_end(tokens.get(i))) {
                match &tokens[i] {
                    SqlToken::LParen if at_target => {
                        // `(a, b) = (...)`
                        let mut j = i + 1;
                        while j < tokens.len() && !matches!(tokens[j], SqlToken::RParen) {
                            if let SqlToken::Ident { name, .. } = &tokens[j] {
                                targets.push(name.to_ascii_lowercase());
                            }
                            j += 1;
                        }
                        i = j + 1;
                        at_target = false;
                        continue;
                    }
                    SqlToken::Ident { name, .. } if at_target => {
                        let mut column = name.clone();
                        // `alias.column`
                        if matches!(tokens.get(i + 1), Some(SqlToken::Dot)) {
                            if let Some(SqlToken::Ident { name, .. }) = tokens.get(i + 2) {
                                column = name.clone();
                                i += 2;
                            }
                        }
                        targets.push(column.to_ascii_lowercase());
                        at_target = false;
                    }
                    SqlToken::LParen => depth += 1,
                    SqlToken::RParen => depth = depth.saturating_sub(1),
                    SqlToken::Comma if depth == 0 => at_target = true,
                    _ => at_target = false,
                }
                i += 1;
            }
            targets
        }

        /// Describe every guarded write in one SQL text, or nothing.
        fn guarded_writes(text: &SpannedText) -> Vec<String> {
            let tokens = tokenize_sql(text);
            let mut writes = Vec::new();
            let mut insert_table: Option<String> = None;
            for i in 0..tokens.len() {
                if matches!(tokens[i], SqlToken::Semi) {
                    insert_table = None;
                }
                if is_kw(tokens.get(i), "UPDATE") {
                    let mut j = i + 1;
                    if is_kw(tokens.get(j), "OR") {
                        j += 2;
                    }
                    let table = if is_kw(tokens.get(j), "SET") {
                        // `ON CONFLICT ... DO UPDATE SET`
                        insert_table.clone()
                    } else {
                        parse_table(&tokens, j).map(|(name, next)| {
                            j = next;
                            name
                        })
                    };
                    let Some(table) = table else { continue };
                    while j < tokens.len()
                        && !is_kw(tokens.get(j), "SET")
                        && !matches!(tokens[j], SqlToken::Semi)
                    {
                        j += 1;
                    }
                    if table == "delivered_album_files" {
                        writes.push(format!("UPDATE {table}"));
                        continue;
                    }
                    if !is_kw(tokens.get(j), "SET") {
                        continue;
                    }
                    for column in set_targets(&tokens, j) {
                        if is_guarded_column(&table, &column) {
                            writes.push(format!("UPDATE {table} SET {column}"));
                        }
                    }
                }
                if is_kw(tokens.get(i), "DELETE") && is_kw(tokens.get(i + 1), "FROM") {
                    if let Some((table, _)) = parse_table(&tokens, i + 2) {
                        if table == "delivered_album_files" {
                            writes.push(format!("DELETE FROM {table}"));
                        }
                    }
                }
                if is_kw(tokens.get(i), "INSERT") || is_kw(tokens.get(i), "REPLACE") {
                    let mut j = i + 1;
                    while j < tokens.len()
                        && !is_kw(tokens.get(j), "INTO")
                        && !matches!(tokens[j], SqlToken::Semi)
                    {
                        j += 1;
                    }
                    if !is_kw(tokens.get(j), "INTO") {
                        continue;
                    }
                    let Some((table, after)) = parse_table(&tokens, j + 1) else {
                        continue;
                    };
                    insert_table = Some(table.clone());
                    if table == "delivered_album_files" {
                        writes.push(format!("INSERT INTO {table}"));
                        continue;
                    }
                    let Some(initial) = initial_status(&table) else {
                        continue;
                    };
                    if !matches!(tokens.get(after), Some(SqlToken::LParen)) {
                        if !is_kw(tokens.get(after), "DEFAULT") {
                            writes.push(format!("INSERT INTO {table} without a column list"));
                        }
                        continue;
                    }
                    let mut columns = Vec::new();
                    let mut k = after + 1;
                    while k < tokens.len() && !matches!(tokens[k], SqlToken::RParen) {
                        if let SqlToken::Ident { name, .. } = &tokens[k] {
                            columns.push(name.to_ascii_lowercase());
                        }
                        k += 1;
                    }
                    for column in &columns {
                        if table == "source_songs"
                            && DELIVERY_RECORD_COLUMNS.contains(&column.as_str())
                        {
                            writes.push(format!("INSERT INTO {table} ({column})"));
                        }
                    }
                    let Some(status_idx) = columns.iter().position(|c| c == "status") else {
                        continue;
                    };
                    k += 1;
                    if !is_kw(tokens.get(k), "VALUES")
                        || !matches!(tokens.get(k + 1), Some(SqlToken::LParen))
                    {
                        writes.push(format!("INSERT INTO {table} (status) from a query"));
                        continue;
                    }
                    let mut values: Vec<Vec<&SqlToken>> = vec![Vec::new()];
                    let mut depth = 0usize;
                    let mut m = k + 2;
                    while m < tokens.len() {
                        match &tokens[m] {
                            SqlToken::RParen if depth == 0 => break,
                            SqlToken::LParen => depth += 1,
                            SqlToken::RParen => depth -= 1,
                            SqlToken::Comma if depth == 0 => {
                                values.push(Vec::new());
                                m += 1;
                                continue;
                            }
                            _ => {}
                        }
                        if let Some(last) = values.last_mut() {
                            last.push(&tokens[m]);
                        }
                        m += 1;
                    }
                    let starts_initial = matches!(
                        values.get(status_idx).map(Vec::as_slice),
                        Some([SqlToken::StringLit { text, .. }]) if text == initial
                    );
                    if !starts_initial {
                        writes.push(format!(
                            "INSERT INTO {table} (status) with a status other than '{initial}'"
                        ));
                    }
                }
            }
            writes
        }

        fn parse_fn_visibility(tokens: &[RustToken], fn_idx: usize) -> FnVisibility {
            let mut i = fn_idx;
            // Step back over `const`, `async`, `unsafe`, `extern "abi"`.
            while i > 0 {
                let prev = &tokens[i - 1];
                let is_modifier = matches!(prev, RustToken::Ident(s) if matches!(s.as_str(), "const" | "async" | "unsafe" | "extern" | "default"))
                    || matches!(prev, RustToken::Str(_));
                if is_modifier {
                    i -= 1;
                } else {
                    break;
                }
            }
            if i == 0 {
                return FnVisibility::Restricted;
            }
            if is_rust_ident(tokens.get(i - 1), "pub") {
                return FnVisibility::Unrestricted;
            }
            if is_rust_punct(tokens.get(i - 1), ')') {
                // Find the matching `(` and check for `pub` before it.
                let mut depth = 0usize;
                let mut j = i - 1;
                loop {
                    match &tokens[j] {
                        RustToken::Punct(')') => depth += 1,
                        RustToken::Punct('(') => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    if j == 0 {
                        return FnVisibility::Restricted;
                    }
                    j -= 1;
                }
                if j > 0 && is_rust_ident(tokens.get(j - 1), "pub") {
                    let inner = &tokens[j + 1..i - 1];
                    let restricted = match inner {
                        [RustToken::Ident(s)] => s == "super" || s == "self",
                        [RustToken::Ident(kw), RustToken::Ident(s), ..] if kw == "in" => {
                            s == "super" || s == "self"
                        }
                        _ => false,
                    };
                    return if restricted {
                        FnVisibility::Restricted
                    } else {
                        FnVisibility::Unrestricted
                    };
                }
            }
            FnVisibility::Restricted
        }

        fn first_offset(tokens: &[RustToken], from: usize, to: usize) -> Option<usize> {
            tokens[from..to].iter().find_map(|tok| match tok {
                RustToken::Str(text) => text.atoms.first().map(|atom| match atom {
                    SpannedAtom::Char(_, off) | SpannedAtom::Placeholder(off) => *off,
                }),
                _ => None,
            })
        }

        /// Every non-test function in `tokens` with its visibility and body token range.
        fn collect_fns(source: &str, tokens: &[RustToken]) -> Vec<StoreFn> {
            let mut fns = Vec::new();
            let mut i = 0usize;
            let mut pending_cfg_test = false;
            while i < tokens.len() {
                match consume_rust_attr(tokens, &mut i) {
                    RustAttrOutcome::InnerCfgTest => return fns,
                    RustAttrOutcome::OuterCfgTest => {
                        pending_cfg_test = true;
                        continue;
                    }
                    RustAttrOutcome::Normal => continue,
                    RustAttrOutcome::Unterminated => break,
                    RustAttrOutcome::None => {}
                }
                if pending_cfg_test {
                    pending_cfg_test = false;
                    i = skip_rust_attributed_unit(tokens, i);
                    continue;
                }
                if is_rust_ident(tokens.get(i), "fn") {
                    if let Some(RustToken::Ident(name)) = tokens.get(i + 1) {
                        let visibility = parse_fn_visibility(tokens, i);
                        let mut j = i + 2;
                        let mut paren = 0usize;
                        let mut body = None;
                        while j < tokens.len() {
                            match tokens[j] {
                                RustToken::Punct('(') | RustToken::Punct('[') => paren += 1,
                                RustToken::Punct(')') | RustToken::Punct(']') => {
                                    paren = paren.saturating_sub(1)
                                }
                                RustToken::Punct(';') if paren == 0 => break,
                                RustToken::Punct('{') if paren == 0 => {
                                    if let Some(end) = find_matching_rust_delim(tokens, j, '{', '}')
                                    {
                                        body = Some(j + 1..end);
                                    }
                                    break;
                                }
                                _ => {}
                            }
                            j += 1;
                        }
                        if let Some(body) = body {
                            let offset = first_offset(tokens, body.start, body.end).unwrap_or(0);
                            let (line, _) = line_number_and_text(source, offset);
                            fns.push(StoreFn {
                                name: name.clone(),
                                visibility,
                                line,
                                body: body.clone(),
                            });
                            // Continue inside the body so nested test items are still skipped.
                            i = body.start;
                            continue;
                        }
                    }
                }
                i += 1;
            }
            fns
        }

        fn joined(texts: &[SpannedText]) -> SpannedText {
            let mut atoms = Vec::new();
            for text in texts {
                atoms.extend(text.atoms.iter().copied());
                atoms.push(SpannedAtom::Char(' ', 0));
            }
            SpannedText { atoms }
        }

        /// `name (line): reason` for each unrestricted function that writes a status, directly
        /// or through another function of the same file.
        pub(crate) fn unrestricted_status_writers(source: &str) -> Vec<String> {
            let tokens = tokenize_rust(source);
            let mut bindings: HashMap<String, SpannedText> = HashMap::new();
            collect_const_string_bindings(&tokens, &mut bindings);
            let fns = collect_fns(source, &tokens);
            let names: HashSet<&str> = fns.iter().map(|f| f.name.as_str()).collect();

            let mut reasons: HashMap<&str, String> = HashMap::new();
            let mut calls: HashMap<&str, BTreeSet<&str>> = HashMap::new();
            for f in &fns {
                let body = &tokens[f.body.clone()];
                let mut texts = Vec::new();
                for (k, tok) in body.iter().enumerate() {
                    match tok {
                        RustToken::Str(text) => texts.push(text.clone()),
                        RustToken::Ident(ident) => {
                            if let Some(text) = bindings.get(ident) {
                                texts.push(text.clone());
                            }
                            let is_call = is_rust_punct(body.get(k + 1), '(')
                                || matches!(body.get(k + 1), Some(RustToken::ColonColon));
                            if is_call && names.contains(ident.as_str()) && ident != &f.name {
                                if let Some(callee) = names.get(ident.as_str()) {
                                    calls.entry(f.name.as_str()).or_default().insert(*callee);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                let mut writes: Vec<String> = texts.iter().flat_map(guarded_writes).collect();
                writes.extend(guarded_writes(&joined(&texts)));
                if let Some(first) = writes.first() {
                    reasons.insert(f.name.as_str(), format!("its SQL runs {first}"));
                }
            }

            // Propagate through calls inside the file until nothing changes.
            loop {
                let mut changed = false;
                for f in &fns {
                    if reasons.contains_key(f.name.as_str()) {
                        continue;
                    }
                    if let Some(callee) = calls
                        .get(f.name.as_str())
                        .and_then(|callees| callees.iter().find(|c| reasons.contains_key(**c)))
                    {
                        reasons.insert(
                            f.name.as_str(),
                            format!("it calls `{callee}`, which writes a status"),
                        );
                        changed = true;
                    }
                }
                if !changed {
                    break;
                }
            }

            fns.iter()
                .filter(|f| f.visibility == FnVisibility::Unrestricted)
                .filter_map(|f| {
                    reasons
                        .get(f.name.as_str())
                        .map(|reason| format!("`{}` (line {}): {reason}", f.name, f.line))
                })
                .collect()
        }

        /// `Ok` when `mod store;` is declared without visibility and never glob re-exported.
        pub(crate) fn store_module_is_private(songs_mod_source: &str) -> Result<(), String> {
            let tokens = tokenize_rust(songs_mod_source);
            let mut declared = false;
            for i in 0..tokens.len() {
                if is_rust_ident(tokens.get(i), "mod")
                    && is_rust_ident(tokens.get(i + 1), "store")
                    && is_rust_punct(tokens.get(i + 2), ';')
                {
                    if i > 0
                        && (is_rust_ident(tokens.get(i - 1), "pub")
                            || is_rust_punct(tokens.get(i - 1), ')'))
                    {
                        return Err("`mod store` must be declared without visibility".to_string());
                    }
                    declared = true;
                }
                if is_rust_ident(tokens.get(i), "pub")
                    && tokens[i..]
                        .iter()
                        .take_while(|tok| !matches!(tok, RustToken::Punct(';')))
                        .any(|tok| matches!(tok, RustToken::Punct('*')))
                    && tokens[i..]
                        .iter()
                        .take_while(|tok| !matches!(tok, RustToken::Punct(';')))
                        .any(|tok| matches!(tok, RustToken::Ident(s) if s == "store"))
                {
                    return Err("`songs` must not glob re-export `store`".to_string());
                }
            }
            if declared {
                Ok(())
            } else {
                Err("`songs/mod.rs` must declare `mod store;`".to_string())
            }
        }

        pub(crate) fn check_song_status_privacy(
            repo_root: &std::path::Path,
        ) -> Result<(), Vec<String>> {
            let read = |rel: &str| {
                std::fs::read_to_string(repo_root.join(rel))
                    .map_err(|err| vec![format!("failed to read {rel}: {err}")])
            };
            let mod_source = read(SONGS_MOD_PATH)?;
            let store_source = read(STORE_PATH)?;
            let mut failures = Vec::new();
            if let Err(reason) = store_module_is_private(&mod_source) {
                failures.push(format!(
                    "{SONGS_MOD_PATH}: {reason}, so only `SongLifecycle` can call `SongStore`'s status writes (CODING_STANDARDS.md rule 1)."
                ));
            }
            let writers = unrestricted_status_writers(&store_source);
            if collect_fns(&store_source, &tokenize_rust(&store_source)).is_empty() {
                failures.push(format!("{STORE_PATH}: found no functions to check"));
            }
            for writer in writers {
                failures.push(format!(
                    "{STORE_PATH}: {writer}. Make it `pub(super)` or private and call it from `SongLifecycle` (CODING_STANDARDS.md rule 1)."
                ));
            }
            if failures.is_empty() {
                Ok(())
            } else {
                Err(failures)
            }
        }

        #[cfg(test)]
        mod tests {
            use super::*;

            fn writers(source: &str) -> Vec<String> {
                unrestricted_status_writers(source)
            }

            #[test]
            fn flags_unrestricted_functions_that_write_a_status_or_delivery_record() {
                let src = concat!(
                    "const RESET: &str = \"UPDATE songs SET status = 'new' WHERE status = 'searching'\";\n",
                    "impl SongStore {\n",
                    "    pub fn direct(&self) { tx.execute(\"UPDATE songs SET status = ?1 WHERE source_id = ?2\", []); }\n",
                    "    pub(crate) fn crate_wide(&self) { x(\"UPDATE album_files SET local_path = ?1, status = 'failed'\"); }\n",
                    "    pub fn through_const(&self) { tx.execute(RESET, []); }\n",
                    "    pub fn through_helper(&self) { write_member(tx); }\n",
                    "    pub fn bad_insert(&self) { x(\"INSERT INTO source_songs (song_id, status) VALUES (?1, 'delivered')\"); }\n",
                    "    pub fn bound_insert(&self) { x(\"INSERT INTO album_files (id, status) VALUES (?1, ?2)\"); }\n",
                    "    pub fn record(&self) { x(\"UPDATE source_songs SET delivered_file_id = ?1 WHERE song_id = ?2\"); }\n",
                    "    pub fn album_record(&self) { x(\"DELETE FROM delivered_album_files WHERE song_id = ?1\"); }\n",
                    "    pub fn run(&self) { x(\"UPDATE pipeline_runs SET finished_at = ?1, status = 'failed'\"); }\n",
                    "    pub fn upsert(&self) { x(\"INSERT INTO songs (source_id, status) VALUES (?1, 'new') ON CONFLICT (source_id) DO UPDATE SET status = excluded.status\"); }\n",
                    "    pub fn split(&self) { x(concat!(\"UPDATE source_songs \", \"SET status = 'missing'\")); }\n",
                    "}\n",
                    "fn write_member(tx: &T) { tx.execute(\"UPDATE main.source_songs AS ss SET (status, delivered_path) = (?1, ?2)\", []); }\n",
                );
                let found = writers(src);
                for name in [
                    "direct",
                    "crate_wide",
                    "through_const",
                    "through_helper",
                    "bad_insert",
                    "bound_insert",
                    "record",
                    "album_record",
                    "run",
                    "upsert",
                    "split",
                ] {
                    assert!(
                        found.iter().any(|f| f.starts_with(&format!("`{name}`"))),
                        "{name} not flagged in {found:#?}"
                    );
                }
                assert_eq!(found.len(), 11, "{found:#?}");
            }

            #[test]
            fn allows_restricted_writers_initial_inserts_reads_and_test_items() {
                let src = concat!(
                    "impl SongStore {\n",
                    "    pub(super) fn transition(&self) { x(\"UPDATE songs SET status = 'queued'\"); helper(); }\n",
                    "    pub(in super) fn transition_in(&self) { x(\"UPDATE album_files SET status = 'failed'\"); }\n",
                    "    fn private(&self) { x(\"UPDATE pipeline_runs SET status = 'failed'\"); }\n",
                    "    pub fn add_songs(&self) {\n",
                    "        x(\"INSERT OR IGNORE INTO songs (source_id, status, date_added) VALUES (?1, 'new', ?2)\");\n",
                    "        x(\"INSERT OR IGNORE INTO source_songs (song_id, source_pk, status) VALUES (?1, ?2, 'pending')\");\n",
                    "        insert_rows(tx);\n",
                    "    }\n",
                    "    pub fn reads(&self) { x(\"SELECT status FROM songs WHERE status = 'new'\"); }\n",
                    "    pub fn metadata(&self) { x(\"UPDATE songs SET local_path = ?1, last_status_note = ?2 WHERE status = 'queued'\"); }\n",
                    "    pub fn start(&self) { x(\"INSERT INTO pipeline_runs (run_number, status) VALUES (?1, 'running')\"); }\n",
                    "    #[cfg(test)]\n",
                    "    pub fn seed(&self) { x(\"UPDATE songs SET status = 'delivered'\"); }\n",
                    "}\n",
                    "fn helper() {}\n",
                    "fn insert_rows(tx: &T) { x(\"INSERT INTO album_files (source_id, status) VALUES (?1, 'queued')\"); }\n",
                    "#[cfg(test)]\n",
                    "mod tests { pub fn t() { x(\"UPDATE songs SET status = 'removed'\"); } }\n",
                );
                assert_eq!(writers(src), Vec::<String>::new());
            }

            #[test]
            fn store_module_must_stay_private_in_songs_mod() {
                assert_eq!(
                    store_module_is_private(
                        "mod lifecycle;\nmod store;\npub use store::SongStore;\n"
                    ),
                    Ok(())
                );
                for bad in [
                    "pub mod store;\n",
                    "pub(crate) mod store;\n",
                    "pub(super) mod store;\n",
                    "mod store;\npub use store::*;\n",
                    "mod lifecycle;\n",
                ] {
                    assert!(store_module_is_private(bad).is_err(), "{bad:?} must fail");
                }
            }
        }
    }

    #[cfg(test)]
    mod scanner_tests {
        use super::*;

        fn finding_pairs(source: &str) -> Vec<(usize, String)> {
            scan_song_table_sql_findings(source)
                .into_iter()
                .map(|f| (f.line, f.table))
                .collect()
        }

        #[test]
        fn catches_sql_clauses_on_song_and_delivery_tables() {
            let src = concat!(
                "fn queries() {\n",
                "    let _ = \"SELECT id FROM songs WHERE id = ?1\";\n",
                "    let _ = \"SELECT id FROM sources JOIN source_songs ON sources.id = source_songs.source_pk\";\n",
                "    let _ = \"SELECT id FROM sources LEFT OUTER JOIN album_files af ON af.song_id = sources.id\";\n",
                "    let _ = \"INSERT INTO songs (id) VALUES (?1)\";\n",
                "    let _ = \"INSERT OR IGNORE INTO source_songs (song_id) VALUES (?1)\";\n",
                "    let _ = \"UPDATE songs SET status = 'queued' WHERE id = ?1\";\n",
                "    let _ = \"UPDATE OR IGNORE album_files SET status = 'done'\";\n",
                "    let _ = \"DELETE FROM delivered_album_files WHERE song_id = ?1\";\n",
                "    let _ = \"CREATE TABLE IF NOT EXISTS delivered_tracks (id INTEGER)\";\n",
                "    let _ = \"DROP TABLE IF EXISTS SONGS\";\n",
                "    let _ = \"ALTER TABLE \\\"source_songs\\\" ADD COLUMN x TEXT\";\n",
                "    let _ = \"CREATE INDEX idx_af ON `album_files` (song_id)\";\n",
                "    let _ = \"CREATE TABLE tmp (song_id TEXT REFERENCES [songs](id))\";\n",
                "    let _ = \"SELECT * FROM main.songs\";\n",
                "    let _ = \"SELECT a.id FROM sources a, songs b WHERE a.id = b.id\";\n",
                "}\n",
            );
            assert_eq!(
                finding_pairs(src),
                vec![
                    (2, "songs".to_string()),
                    (3, "source_songs".to_string()),
                    (4, "album_files".to_string()),
                    (5, "songs".to_string()),
                    (6, "source_songs".to_string()),
                    (7, "songs".to_string()),
                    (8, "album_files".to_string()),
                    (9, "delivered_album_files".to_string()),
                    (10, "delivered_tracks".to_string()),
                    (11, "songs".to_string()),
                    (12, "source_songs".to_string()),
                    (13, "album_files".to_string()),
                    (14, "songs".to_string()),
                    (15, "songs".to_string()),
                    (16, "songs".to_string()),
                ]
            );
        }

        #[test]
        fn catches_multiline_raw_concat_and_format_templates_with_exact_lines() {
            let src = concat!(
                "const CONST_TABLE: &str = \"songs\";\n",                                            // 1
                "fn dynamic_queries(cols: &str, col: &str, status: &str, schema: &str, kind: &str, mut buf: String) {\n", // 2
                "    let _ = \"SELECT s.id\n",                                                       // 3
                "        FROM songs s\n",                                                            // 4
                "        JOIN source_songs ss ON ss.song_id = s.id\";\n",                            // 5
                "    let _ = \"SELECT * \\\n",                                                       // 6
                "        FROM album_files\";\n",                                                     // 7
                "    let _ = r#\"\n",                                                                // 8
                "        SELECT id\n",                                                               // 9
                "        FROM -- comment\n",                                                         // 10
                "            delivered_album_files\n",                                               // 11
                "    \"#;\n",                                                                        // 12
                "    let _ = r##\"SELECT * FROM /* inline */ \"songs\"\"##;\n",                      // 13
                "    let _ = br#\"DELETE FROM source_songs WHERE id = ?1\"#;\n",                     // 14
                "    let _ = format!(\"SELECT {cols} FROM songs WHERE id = ?1\");\n",                // 15
                "    let _ = format!(\"SELECT \\\"{col}\\\" FROM songs WHERE status = '{status}'\");\n", // 16
                "    let _ = format!(\"SELECT * FROM {schema}.songs\");\n",                          // 17
                "    let _ = format!(\"SELECT * FROM {} WHERE id = ?1\", \"songs\");\n",             // 18
                "    let _ = format!(\"DELETE FROM {0} WHERE song_id = ?1\", \"source_songs\");\n",  // 19
                "    let _ = format!(\"UPDATE {tbl} SET status = ?1\", tbl = \"album_files\");\n",   // 20
                "    let _ = format!(\"SELECT * FROM {}_songs\", \"source\");\n",                    // 21
                "    let _ = format!(\"SELECT * FROM delivered_{kind}\");\n",                        // 22
                "    let _ = format!(\"SELECT * FROM {CONST_TABLE} WHERE id = ?1\");\n",             // 23
                "    let local_tbl = \"delivered_album_files\";\n",                                  // 24
                "    let _ = format!(\"DELETE FROM {} WHERE song_id = ?1\", local_tbl);\n",          // 25
                "    let _ = concat!(\"SELECT * \", \"FROM \", \"songs\", \" WHERE id = 1\");\n",    // 26
                "    let _ = std::fmt::Write::write_fmt(&mut buf, format_args!(\"SELECT * FROM {}\", \"album_files\"));\n", // 27
                "    let _ = writeln!(buf, \"SELECT * FROM {}\", \"source_songs\");\n",              // 28
                "    let _ = format!(\n",                                                            // 29
                "        r#\"\n",                                                                    // 30
                "        UPDATE songs\n",                                                            // 31
                "        SET status = '{status}'\n",                                                 // 32
                "        \"#,\n",                                                                    // 33
                "    );\n",                                                                          // 34
                "}\n",                                                                               // 35
            );
            assert_eq!(
                finding_pairs(src),
                vec![
                    (4, "songs".to_string()),
                    (5, "source_songs".to_string()),
                    (7, "album_files".to_string()),
                    (11, "delivered_album_files".to_string()),
                    (13, "songs".to_string()),
                    (14, "source_songs".to_string()),
                    (15, "songs".to_string()),
                    (16, "songs".to_string()),
                    (17, "songs".to_string()),
                    (18, "songs".to_string()),
                    (19, "source_songs".to_string()),
                    (20, "album_files".to_string()),
                    (21, "source_songs".to_string()),
                    (22, "delivered_*".to_string()),
                    (23, "songs".to_string()),
                    (25, "delivered_album_files".to_string()),
                    (26, "songs".to_string()),
                    (27, "album_files".to_string()),
                    (28, "source_songs".to_string()),
                    (31, "songs".to_string()),
                ]
            );
        }

        #[test]
        fn ignores_identifiers_comments_doc_attrs_cfg_test_and_prose_but_checks_non_test_cfgs() {
            let src = concat!(
                "#![doc = \"UPDATE album_files SET status = 'done'\"]\n",                         // 1
                "// SELECT * FROM songs\n",                                                       // 2
                "/// DELETE FROM source_songs WHERE id = 1\n",                                    // 3
                "//! INSERT INTO delivered_album_files VALUES (1)\n",                             // 4
                "/* SELECT * FROM songs */\n",                                                    // 5
                "/* outer /* inner */ UPDATE songs SET status = 'done' */\n",                     // 6
                "#[doc = \"SELECT * FROM songs\"]\n",                                             // 7
                "#[doc = r#\"DELETE FROM source_songs\"#]\n",                                     // 8
                "#[deprecated(note = \"use FROM songs\")]\n",                                     // 9
                "fn songs(source_songs: usize, album_files: usize, delivered_album_files: usize) -> usize {\n", // 10
                "    let _ = \"No songs found\";\n",                                              // 11
                "    let _ = \"Failed to load source songs\";\n",                                 // 12
                "    let _ = \"Loaded 5 songs from source\";\n",                                  // 13
                "    let _ = \"Failed to update songs for source\";\n",                           // 14
                "    let _ = \"Could not update songs\";\n",                                      // 15
                "    let _ = \"Failed to load from songs\";\n",                                   // 16
                "    let _ = \"Read rows from songs store\";\n",                                  // 17
                "    let _ = \"from songs to tracks\";\n",                                        // 18
                "    let _ = \"Cannot insert into songs\";\n",                                    // 19
                "    let _ = \"Failed to delete from songs\";\n",                                 // 20
                "    let _ = \"Waiting on songs to sync\";\n",                                    // 21
                "    let _ = \"Error on source_songs lookup\";\n",                                // 22
                "    let _ = \"Table songs is empty\";\n",                                        // 23
                "    let _ = \"Could not join songs with sources\";\n",                           // 24
                "    let _ = \"Join songs by artist\";\n",                                        // 25
                "    let _ = \"This error references songs in the catalog\";\n",                  // 26
                "    let _ = format!(\"No {} found\", \"songs\");\n",                             // 27
                "    let _ = format!(\"Failed to update {} for source\", \"songs\");\n",          // 28
                "    let _ = \"SELECT * FROM sources WHERE id = ?1\";\n",                         // 29
                "    let _ = \"SELECT * FROM files WHERE name = 'from songs'\";\n",               // 30
                "    let _ = \"INSERT INTO pipeline_runs (note) VALUES ('DELETE FROM source_songs')\";\n", // 31
                "    let _ = \"SELECT * FROM songs_count\";\n",                                   // 32
                "    let _ = \"SELECT * FROM my_songs\";\n",                                      // 33
                "    let _ = \"SELECT * FROM delivered\";\n",                                     // 34
                "    let _ = \"SELECT * FROM album_files_v2\";\n",                                // 35
                "    let _ = \"SELECT songs FROM sources\";\n",                                   // 36
                "    #[cfg(test)]\n",                                                             // 37
                "    { let _ = \"SELECT * FROM songs\"; }\n",                                     // 38
                "    #[cfg(test)]\n",                                                             // 39
                "    let _ = \"DELETE FROM source_songs\";\n",                                    // 40
                "    source_songs + album_files + delivered_album_files\n",                       // 41
                "}\n",                                                                            // 42
                "#[cfg(test)]\n",                                                                 // 43
                "const TEST_ONLY_TBL: &str = \"songs\";\n",                                       // 44
                "fn uses_non_const_runtime_var(TEST_ONLY_TBL: &str) {\n",                         // 45
                "    let _ = format!(\"SELECT * FROM {TEST_ONLY_TBL}\");\n",                      // 46
                "}\n",                                                                            // 47
                "#[cfg(test)]\n",                                                                 // 48
                "mod tests {\n",                                                                  // 49
                "    fn q() { let _ = \"SELECT * FROM songs\"; }\n",                              // 50
                "}\n",                                                                            // 51
                "#[allow(dead_code)]\n",                                                          // 52
                "#[cfg(test)]\n",                                                                 // 53
                "fn test_helper() { let _ = \"DELETE FROM source_songs\"; }\n",                   // 54
                "#[cfg(test)]\n",                                                                 // 55
                "#[allow(dead_code)]\n",                                                          // 56
                "const TEST_SQL: &str = \"UPDATE album_files SET x = 1\";\n",                     // 57
                "#[cfg(all(debug_assertions, test))]\n",                                          // 58
                "fn cfg_all_test() { let _ = \"SELECT * FROM delivered_album_files\"; }\n",       // 59
                "#[cfg(any(test))]\n",                                                            // 60
                "fn cfg_any_test() { let _ = \"SELECT * FROM songs\"; }\n",                       // 61
                "mod inner_cfg_test {\n",                                                         // 62
                "    #![cfg(test)]\n",                                                            // 63
                "    fn q() { let _ = \"SELECT * FROM songs\"; }\n",                              // 64
                "}\n",                                                                            // 65
                "#[test]\n",                                                                      // 66
                "fn direct_test() { let _ = \"SELECT * FROM songs\"; }\n",                        // 67
                "#[tokio::test]\n",                                                               // 68
                "async fn tokio_test() { let _ = \"SELECT * FROM source_songs\"; }\n",            // 69
                "struct Dummy;\n",                                                                // 70
                "impl Dummy {\n",                                                                 // 71
                "    #[cfg(test)]\n",                                                             // 72
                "    fn test_method(&self) { let _ = \"SELECT * FROM album_files\"; }\n",         // 73
                "}\n",                                                                            // 74
                "#[cfg(not(test))]\n",                                                            // 75
                "fn prod_only() { let _ = \"SELECT * FROM songs\"; }\n",                          // 76
                "#[cfg(debug_assertions)]\n",                                                     // 77
                "fn debug_only() { let _ = \"DELETE FROM source_songs\"; }\n",                    // 78
                "#[cfg(any(test, feature = \"test-support\"))]\n",                                // 79
                "fn test_support() { let _ = \"UPDATE album_files SET x = 1\"; }\n",              // 80
                "#[cfg(all(unix, not(test)))]\n",                                                 // 81
                "fn unix_prod() { let _ = \"INSERT INTO delivered_album_files VALUES (1)\"; }\n", // 82
                "fn prod_after_cfg_test_if_comparison(a: usize, b: usize) {\n",                   // 83
                "    #[cfg(test)]\n",                                                             // 84
                "    if a < b { let _ = \"SELECT * FROM songs\"; }\n",                            // 85
                "    let _ = \"SELECT * FROM songs\";\n",                                         // 86
                "}\n",                                                                            // 87
            );
            assert_eq!(
                finding_pairs(src),
                vec![
                    (76, "songs".to_string()),
                    (78, "source_songs".to_string()),
                    (80, "album_files".to_string()),
                    (82, "delivered_album_files".to_string()),
                    (86, "songs".to_string()),
                ]
            );
        }

        #[test]
        fn workspace_check_enforces_rule_1_allowlist_empty_members_and_diagnostics() {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            std::fs::write(
                root.join("Cargo.toml"),
                concat!(
                    "[workspace]\n",
                    "members = [\n",
                    "  \"crates/soulsync-core\",\n",
                    "  \"crates/soulsync-sync\",\n",
                    "  \"webapp/src-tauri\",\n",
                    "]\n",
                ),
            )
            .unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-core/src")).unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-sync/src/songs")).unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-sync/src/migrations")).unwrap();
            std::fs::create_dir_all(root.join("webapp/src-tauri/src")).unwrap();

            std::fs::write(
                root.join("crates/soulsync-core/src/lib.rs"),
                "pub fn ok() {}\n",
            )
            .unwrap();
            std::fs::write(root.join("webapp/src-tauri/src/lib.rs"), "pub fn ok() {}\n").unwrap();

            // Empty src/ in crates/soulsync-sync must fail rather than pass silently.
            assert!(
                check_song_table_sql_invariant(root).is_err(),
                "empty crates/soulsync-sync/src must fail"
            );

            // Clean files plus allowlisted SongStore and migrations must pass.
            std::fs::write(
                root.join("crates/soulsync-sync/src/lib.rs"),
                concat!(
                    "// SELECT * FROM songs\n",
                    "/// DELETE FROM source_songs\n",
                    "pub fn summary() -> &'static str { \"No songs found\" }\n",
                    "pub fn err_msg() -> &'static str { \"Failed to load source songs\" }\n",
                    "#[cfg(test)]\n",
                    "mod tests {\n",
                    "    fn q() { let _ = \"SELECT * FROM songs\"; }\n",
                    "}\n",
                ),
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/songs/store.rs"),
                concat!(
                    "pub fn load() {\n",
                    "    let _ = \"SELECT * FROM songs JOIN source_songs ON songs.id = source_songs.song_id\";\n",
                    "    let _ = \"DELETE FROM album_files WHERE song_id = ?1\";\n",
                    "    let _ = \"INSERT INTO delivered_album_files (song_id) VALUES (?1)\";\n",
                    "}\n",
                ),
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/migrations.rs"),
                concat!(
                    "pub const DDL: &str = r#\"\n",
                    "CREATE TABLE songs (id TEXT PRIMARY KEY);\n",
                    "CREATE TABLE source_songs (song_id TEXT REFERENCES songs(id));\n",
                    "CREATE TABLE album_files (id INTEGER PRIMARY KEY);\n",
                    "CREATE TABLE delivered_album_files (id INTEGER PRIMARY KEY);\n",
                    "\"#;\n",
                ),
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/migrations/v1.rs"),
                "pub const DDL: &str = \"CREATE TABLE delivered_tracks (id INTEGER)\";\n",
            )
            .unwrap();
            // The Phase 6 importer is the third allowed owner, at any depth of its folder.
            std::fs::create_dir_all(root.join("crates/soulsync-sync/src/importer")).unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/importer/rows.rs"),
                "pub fn insert() { let _ = \"INSERT INTO songs (source_id) VALUES (?1)\"; }\n",
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/importer/reset.rs"),
                "pub fn reset() { let _ = \"DELETE FROM delivered_album_files\"; }\n",
            )
            .unwrap();
            assert_eq!(check_song_table_sql_invariant(root), Ok(()));

            // Forbidden SQL across every workspace crate (including raw, multiline, format!)
            // must fail naming the workspace-relative path, line number, table, and rule 1.
            std::fs::write(
                root.join("crates/soulsync-sync/src/sources.rs"),
                concat!(
                    "pub fn bad_sources(status: &str) {\n",
                    "    let _ = \"SELECT id FROM songs WHERE id = ?1\";\n",
                    "    let _ = format!(\"UPDATE source_songs SET status = '{status}'\");\n",
                    "}\n",
                ),
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-core/src/library_db.rs"),
                concat!(
                    "pub fn bad_core() {\n",
                    "    let _ = r#\"\n",
                    "        SELECT *\n",
                    "        FROM album_files\n",
                    "    \"#;\n",
                    "}\n",
                ),
            )
            .unwrap();
            std::fs::write(
                root.join("webapp/src-tauri/src/commands.rs"),
                concat!(
                    "pub fn bad_cmd() {\n",
                    "    let _ = \"DELETE FROM delivered_album_files WHERE song_id = ?1\";\n",
                    "}\n",
                ),
            )
            .unwrap();
            // Non-allowlisted lookalike paths (songs.rs, migrations_extra.rs, importer.rs,
            // crates/soulsync-core/src/songs/) must also fail.
            std::fs::write(
                root.join("crates/soulsync-sync/src/importer.rs"),
                "pub fn bad_importer() { let _ = \"INSERT INTO delivered_files (id) VALUES (?1)\"; }\n",
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/songs.rs"),
                "pub fn bad_flat_songs() { let _ = \"SELECT * FROM songs\"; }\n",
            )
            .unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-sync/src/importer_old")).unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/importer_old/mod.rs"),
                "pub fn bad_importer_lookalike() { let _ = \"SELECT * FROM source_songs\"; }\n",
            )
            .unwrap();
            std::fs::write(
                root.join("crates/soulsync-sync/src/migrations_extra.rs"),
                "pub fn bad_mig_extra() { let _ = \"DROP TABLE IF EXISTS songs\"; }\n",
            )
            .unwrap();
            std::fs::create_dir_all(root.join("crates/soulsync-core/src/songs")).unwrap();
            std::fs::write(
                root.join("crates/soulsync-core/src/songs/store.rs"),
                "pub fn bad_wrong_crate() { let _ = \"SELECT * FROM songs\"; }\n",
            )
            .unwrap();
            // Inside `songs`, only `store.rs` may hold song-table SQL: not `lifecycle.rs`.
            std::fs::write(
                root.join("crates/soulsync-sync/src/songs/lifecycle.rs"),
                "pub fn bad_lifecycle() { let _ = \"UPDATE songs SET status = 'new'\"; }\n",
            )
            .unwrap();

            let errors = check_song_table_sql_invariant(root)
                .expect_err("forbidden song-table SQL outside allowlist must fail");
            assert_eq!(errors.len(), 10, "{errors:#?}");

            let expected_checks = [
                (
                    "crates/soulsync-sync/src/sources.rs:2:",
                    "songs",
                    "SELECT id FROM songs WHERE id = ?1",
                ),
                (
                    "crates/soulsync-sync/src/sources.rs:3:",
                    "source_songs",
                    "UPDATE source_songs SET status",
                ),
                (
                    "crates/soulsync-core/src/library_db.rs:4:",
                    "album_files",
                    "FROM album_files",
                ),
                (
                    "webapp/src-tauri/src/commands.rs:2:",
                    "delivered_album_files",
                    "DELETE FROM delivered_album_files",
                ),
                (
                    "crates/soulsync-sync/src/importer.rs:1:",
                    "delivered_files",
                    "INSERT INTO delivered_files",
                ),
                (
                    "crates/soulsync-sync/src/songs.rs:1:",
                    "songs",
                    "SELECT * FROM songs",
                ),
                (
                    "crates/soulsync-sync/src/importer_old/mod.rs:1:",
                    "source_songs",
                    "SELECT * FROM source_songs",
                ),
                (
                    "crates/soulsync-sync/src/migrations_extra.rs:1:",
                    "songs",
                    "DROP TABLE IF EXISTS songs",
                ),
                (
                    "crates/soulsync-core/src/songs/store.rs:1:",
                    "songs",
                    "SELECT * FROM songs",
                ),
                (
                    "crates/soulsync-sync/src/songs/lifecycle.rs:1:",
                    "songs",
                    "UPDATE songs SET status",
                ),
            ];
            for (path_line, table, line_snippet) in expected_checks {
                let msg = errors
                    .iter()
                    .find(|m| m.contains(path_line) && m.contains(table))
                    .unwrap_or_else(|| {
                        panic!("expected failure for `{path_line}` and `{table}`, got {errors:#?}")
                    });
                assert!(
                    msg.contains(line_snippet),
                    "missing offending line snippet `{line_snippet}` in {msg}"
                );
                assert!(
                    msg.contains("CODING_STANDARDS.md") && msg.contains("rule 1"),
                    "missing rule 1 citation in {msg}"
                );
            }

            // Empty [workspace] members must fail.
            let empty_ws = tempfile::tempdir().unwrap();
            std::fs::write(
                empty_ws.path().join("Cargo.toml"),
                "[workspace]\nmembers = []\n",
            )
            .unwrap();
            assert!(
                check_song_table_sql_invariant(empty_ws.path()).is_err(),
                "empty workspace members must fail"
            );
        }
    }
}

mod tracing_test_support_invariant {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    const SHARED_SUPPORT_FILE: &str = "crates/soulsync-test-support/src/lib.rs";
    const HELPER_GUIDANCE: &str =
        "soulsync_test_support::capture_tracing` or `soulsync_test_support::capture_tracing_async";
    const FORBIDDEN_TRACING_APIS: [&str; 4] = [
        "with_subscriber",
        "set_default",
        "with_default",
        "set_global_default",
    ];

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TracingFinding {
        line: usize,
        api: String,
        line_text: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum TokKind {
        Ident(String),
        Str(String),
        Literal,
        Arrow,
        FatArrow,
        ColonColon,
        Punct(char),
    }

    #[derive(Debug, Clone)]
    struct SpannedTok {
        kind: TokKind,
        line: usize,
    }

    fn is_ident_start(ch: char) -> bool {
        ch == '_' || ch.is_alphabetic()
    }

    fn is_ident_continue(ch: char) -> bool {
        ch == '_' || ch.is_alphanumeric()
    }

    fn try_lex_raw_string(source: &str, start: usize) -> Option<(usize, String, usize)> {
        let bytes = source.as_bytes();
        let prefix_len = if bytes.get(start..start + 2) == Some(b"br")
            || bytes.get(start..start + 2) == Some(b"cr")
        {
            2
        } else if bytes.get(start) == Some(&b'r') {
            1
        } else {
            return None;
        };

        let mut i = start + prefix_len;
        let mut hashes = 0usize;
        while bytes.get(i) == Some(&b'#') {
            hashes += 1;
            i += 1;
        }
        if bytes.get(i) != Some(&b'"') {
            return None;
        }
        i += 1;
        let content_start = i;
        let mut newlines = 0usize;

        while i < bytes.len() {
            if bytes[i] == b'\n' {
                newlines += 1;
            }
            if bytes[i] == b'"' {
                let mut matched = 0usize;
                while matched < hashes && bytes.get(i + 1 + matched) == Some(&b'#') {
                    matched += 1;
                }
                if matched == hashes {
                    let text = source[content_start..i].to_string();
                    return Some((i + 1 + hashes, text, newlines));
                }
            }
            i += 1;
        }
        Some((bytes.len(), source[content_start..].to_string(), newlines))
    }

    fn lex_quoted_string(source: &str, quote_idx: usize) -> (usize, String, usize) {
        let bytes = source.as_bytes();
        let mut i = quote_idx + 1;
        let mut out = String::new();
        let mut newlines = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                if bytes.get(i + 1) == Some(&b'\n') {
                    newlines += 1;
                }
                if let Some(&esc) = bytes.get(i + 1) {
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        _ => out.push(esc as char),
                    }
                }
                i = (i + 2).min(bytes.len());
            } else if bytes[i] == b'"' {
                return (i + 1, out, newlines);
            } else {
                if bytes[i] == b'\n' {
                    newlines += 1;
                }
                let Some(ch) = source[i..].chars().next() else {
                    break;
                };
                out.push(ch);
                i += ch.len_utf8();
            }
        }
        (bytes.len(), out, newlines)
    }

    fn skip_escaped_char_literal(bytes: &[u8], quote_idx: usize) -> (usize, usize) {
        let mut i = (quote_idx + 3).min(bytes.len());
        let mut newlines = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\n' {
                newlines += 1;
            }
            if bytes[i] == b'\'' {
                return (i + 1, newlines);
            }
            i += 1;
        }
        (bytes.len(), newlines)
    }

    fn tokenize(source: &str) -> Vec<SpannedTok> {
        let bytes = source.as_bytes();
        let mut tokens = Vec::new();
        let mut i = 0usize;
        let mut line = 1usize;

        while i < bytes.len() {
            let b = bytes[i];

            if b == b'\n' {
                line += 1;
                i += 1;
                continue;
            }
            if b.is_ascii_whitespace() {
                i += 1;
                continue;
            }

            // Line comment (`//`, `///`, `//!`)
            if b == b'/' && bytes.get(i + 1) == Some(&b'/') {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }

            // Nested block comment (`/* ... */`)
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                let mut depth = 1usize;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'\n' {
                        line += 1;
                        i += 1;
                    } else if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                continue;
            }

            // Raw string literal
            if let Some((end, text, nl)) = try_lex_raw_string(source, i) {
                tokens.push(SpannedTok {
                    kind: TokKind::Str(text),
                    line,
                });
                line += nl;
                i = end;
                continue;
            }

            // Raw identifier (`r#ident`)
            if b == b'r' && bytes.get(i + 1) == Some(&b'#') {
                if let Some(ch) = source[i + 2..].chars().next() {
                    if is_ident_start(ch) {
                        let tok_line = line;
                        let name_start = i + 2;
                        i += 2 + ch.len_utf8();
                        while let Some(next) = source[i..].chars().next() {
                            if is_ident_continue(next) {
                                i += next.len_utf8();
                            } else {
                                break;
                            }
                        }
                        tokens.push(SpannedTok {
                            kind: TokKind::Ident(source[name_start..i].to_string()),
                            line: tok_line,
                        });
                        continue;
                    }
                }
            }

            // Byte or C string literal (`b"..."`, `c"..."`)
            if (b == b'b' || b == b'c') && bytes.get(i + 1) == Some(&b'"') {
                let tok_line = line;
                let (end, _text, nl) = lex_quoted_string(source, i + 1);
                tokens.push(SpannedTok {
                    kind: TokKind::Literal,
                    line: tok_line,
                });
                line += nl;
                i = end;
                continue;
            }

            // Byte char literal (`b'...'`)
            if b == b'b' && bytes.get(i + 1) == Some(&b'\'') {
                let tok_line = line;
                let q = i + 1;
                if bytes.get(q + 1) == Some(&b'\\') {
                    let (end, nl) = skip_escaped_char_literal(bytes, q);
                    line += nl;
                    i = end;
                } else if let Some(ch) = source[q + 1..].chars().next() {
                    let after = q + 1 + ch.len_utf8();
                    i = if bytes.get(after) == Some(&b'\'') {
                        after + 1
                    } else {
                        after
                    };
                } else {
                    i = bytes.len();
                }
                tokens.push(SpannedTok {
                    kind: TokKind::Literal,
                    line: tok_line,
                });
                continue;
            }

            // Quoted string literal (`"..."`)
            if b == b'"' {
                let tok_line = line;
                let (end, text, nl) = lex_quoted_string(source, i);
                tokens.push(SpannedTok {
                    kind: TokKind::Str(text),
                    line: tok_line,
                });
                line += nl;
                i = end;
                continue;
            }

            // Char literal or lifetime
            if b == b'\'' {
                let tok_line = line;
                if bytes.get(i + 1) == Some(&b'\\') {
                    let (end, nl) = skip_escaped_char_literal(bytes, i);
                    line += nl;
                    i = end;
                    tokens.push(SpannedTok {
                        kind: TokKind::Literal,
                        line: tok_line,
                    });
                    continue;
                }
                if let Some(ch) = source[i + 1..].chars().next() {
                    let after = i + 1 + ch.len_utf8();
                    if ch != '\'' && ch != '\n' && ch != '\r' && bytes.get(after) == Some(&b'\'') {
                        i = after + 1;
                        tokens.push(SpannedTok {
                            kind: TokKind::Literal,
                            line: tok_line,
                        });
                        continue;
                    }
                }
                i += 1;
                while let Some(next) = source[i..].chars().next() {
                    if is_ident_continue(next) {
                        i += next.len_utf8();
                    } else {
                        break;
                    }
                }
                tokens.push(SpannedTok {
                    kind: TokKind::Literal,
                    line: tok_line,
                });
                continue;
            }

            // `->`, `=>`, `::`
            if b == b'-' && bytes.get(i + 1) == Some(&b'>') {
                tokens.push(SpannedTok {
                    kind: TokKind::Arrow,
                    line,
                });
                i += 2;
                continue;
            }
            if b == b'=' && bytes.get(i + 1) == Some(&b'>') {
                tokens.push(SpannedTok {
                    kind: TokKind::FatArrow,
                    line,
                });
                i += 2;
                continue;
            }
            if b == b':' && bytes.get(i + 1) == Some(&b':') {
                tokens.push(SpannedTok {
                    kind: TokKind::ColonColon,
                    line,
                });
                i += 2;
                continue;
            }

            // Number literal
            if b.is_ascii_digit() {
                let tok_line = line;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(SpannedTok {
                    kind: TokKind::Literal,
                    line: tok_line,
                });
                continue;
            }

            // Identifier
            let Some(ch) = source[i..].chars().next() else {
                break;
            };
            if is_ident_start(ch) {
                let tok_line = line;
                let start = i;
                i += ch.len_utf8();
                while let Some(next) = source[i..].chars().next() {
                    if is_ident_continue(next) {
                        i += next.len_utf8();
                    } else {
                        break;
                    }
                }
                tokens.push(SpannedTok {
                    kind: TokKind::Ident(source[start..i].to_string()),
                    line: tok_line,
                });
                continue;
            }

            tokens.push(SpannedTok {
                kind: TokKind::Punct(ch),
                line,
            });
            i += ch.len_utf8();
        }

        tokens
    }

    fn is_ident(tok: Option<&SpannedTok>, expected: &str) -> bool {
        matches!(tok.map(|t| &t.kind), Some(TokKind::Ident(s)) if s == expected)
    }

    fn is_punct(tok: Option<&SpannedTok>, expected: char) -> bool {
        matches!(tok.map(|t| &t.kind), Some(TokKind::Punct(c)) if *c == expected)
    }

    fn find_matching(
        tokens: &[SpannedTok],
        open_idx: usize,
        open: char,
        close: char,
    ) -> Option<usize> {
        if !is_punct(tokens.get(open_idx), open) {
            return None;
        }
        let mut depth = 1usize;
        let mut i = open_idx + 1;
        while i < tokens.len() {
            if is_punct(Some(&tokens[i]), open) {
                depth += 1;
            } else if is_punct(Some(&tokens[i]), close) {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            i += 1;
        }
        None
    }

    fn split_top_level(tokens: &[SpannedTok], sep: char) -> Vec<&[SpannedTok]> {
        let mut parts = Vec::new();
        let mut start = 0usize;
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut brace = 0usize;
        for (i, tok) in tokens.iter().enumerate() {
            match tok.kind {
                TokKind::Punct('(') => paren += 1,
                TokKind::Punct(')') => paren = paren.saturating_sub(1),
                TokKind::Punct('[') => bracket += 1,
                TokKind::Punct(']') => bracket = bracket.saturating_sub(1),
                TokKind::Punct('{') => brace += 1,
                TokKind::Punct('}') => brace = brace.saturating_sub(1),
                TokKind::Punct(c) if c == sep && paren == 0 && bracket == 0 && brace == 0 => {
                    parts.push(&tokens[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
        }
        if start < tokens.len() {
            parts.push(&tokens[start..]);
        }
        parts
    }

    fn is_cfg_expr_including_test(expr: &[SpannedTok]) -> bool {
        if expr.len() == 1 && is_ident(expr.first(), "test") {
            return true;
        }
        if expr.len() >= 3
            && is_punct(expr.get(1), '(')
            && find_matching(expr, 1, '(', ')') == Some(expr.len() - 1)
        {
            let inner = &expr[2..expr.len() - 1];
            let parts = split_top_level(inner, ',');
            if is_ident(expr.first(), "all") || is_ident(expr.first(), "any") {
                return parts.iter().any(|part| is_cfg_expr_including_test(part));
            }
        }
        false
    }

    fn is_cfg_test_attr(inner: &[SpannedTok]) -> bool {
        if inner.len() >= 3
            && is_ident(inner.first(), "cfg")
            && is_punct(inner.get(1), '(')
            && find_matching(inner, 1, '(', ')') == Some(inner.len() - 1)
        {
            return is_cfg_expr_including_test(&inner[2..inner.len() - 1]);
        }
        false
    }

    /// Match `#[test]`, `#[core::prelude::v1::test]`, `#[tokio::test]`, `#[tokio::test(...)]`.
    fn is_test_fn_attr(inner: &[SpannedTok]) -> bool {
        let mut i = 0usize;
        if matches!(inner.get(i).map(|t| &t.kind), Some(TokKind::ColonColon)) {
            i += 1;
        }
        let mut last_seg: Option<&str>;
        loop {
            match inner.get(i).map(|t| &t.kind) {
                Some(TokKind::Ident(seg)) => {
                    last_seg = Some(seg.as_str());
                    i += 1;
                }
                _ => return false,
            }
            if matches!(inner.get(i).map(|t| &t.kind), Some(TokKind::ColonColon)) {
                i += 1;
            } else {
                break;
            }
        }
        if last_seg != Some("test") {
            return false;
        }
        if i == inner.len() {
            return true;
        }
        is_punct(inner.get(i), '(') && find_matching(inner, i, '(', ')') == Some(inner.len() - 1)
    }

    fn extract_path_attr(inner: &[SpannedTok]) -> Option<String> {
        if inner.len() == 3 && is_ident(inner.first(), "path") && is_punct(inner.get(1), '=') {
            if let TokKind::Str(p) = &inner[2].kind {
                return Some(p.clone());
            }
        }
        None
    }

    fn skip_to_semicolon(tokens: &[SpannedTok], mut i: usize) -> usize {
        while i < tokens.len() {
            match tokens[i].kind {
                TokKind::Punct('{') => {
                    i = find_matching(tokens, i, '{', '}').map_or(tokens.len(), |end| end + 1);
                }
                TokKind::Punct('(') => {
                    i = find_matching(tokens, i, '(', ')').map_or(tokens.len(), |end| end + 1);
                }
                TokKind::Punct('[') => {
                    i = find_matching(tokens, i, '[', ']').map_or(tokens.len(), |end| end + 1);
                }
                TokKind::Punct(';') => return i + 1,
                _ => i += 1,
            }
        }
        tokens.len()
    }

    fn skip_item_end(tokens: &[SpannedTok], mut i: usize) -> usize {
        // Skip optional visibility (`pub`, `pub(...)`) to inspect the item keyword.
        let mut kw = i;
        if is_ident(tokens.get(kw), "pub") {
            kw += 1;
            if is_punct(tokens.get(kw), '(') {
                kw = find_matching(tokens, kw, '(', ')').map_or(tokens.len(), |end| end + 1);
            }
        }
        let is_const_fn = is_ident(tokens.get(kw), "const")
            && (is_ident(tokens.get(kw + 1), "fn")
                || is_ident(tokens.get(kw + 1), "unsafe")
                || is_ident(tokens.get(kw + 1), "extern"));
        if !is_const_fn
            && (is_ident(tokens.get(kw), "const")
                || is_ident(tokens.get(kw), "static")
                || is_ident(tokens.get(kw), "type")
                || is_ident(tokens.get(kw), "use")
                || is_ident(tokens.get(kw), "let"))
        {
            return skip_to_semicolon(tokens, kw + 1);
        }

        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut angle = 0usize;
        while i < tokens.len() {
            match tokens[i].kind {
                TokKind::Punct('(') => paren += 1,
                TokKind::Punct(')') => paren = paren.saturating_sub(1),
                TokKind::Punct('[') => bracket += 1,
                TokKind::Punct(']') => bracket = bracket.saturating_sub(1),
                TokKind::Punct('<') if paren == 0 && bracket == 0 => angle += 1,
                TokKind::Punct('>') if paren == 0 && bracket == 0 => {
                    angle = angle.saturating_sub(1);
                }
                TokKind::Punct('{') if paren == 0 && bracket == 0 && angle == 0 => {
                    return find_matching(tokens, i, '{', '}').map_or(tokens.len(), |end| end + 1);
                }
                TokKind::Punct('{') => {
                    i = find_matching(tokens, i, '{', '}').map_or(tokens.len(), |end| end + 1);
                    continue;
                }
                TokKind::Punct(';') if paren == 0 && bracket == 0 && angle == 0 => {
                    return i + 1;
                }
                _ => {}
            }
            i += 1;
        }
        tokens.len()
    }

    fn scan_token_slice(
        tokens: &[SpannedTok],
        source_lines: &[&str],
        out: &mut Vec<TracingFinding>,
    ) {
        for tok in tokens {
            if let TokKind::Ident(name) = &tok.kind {
                if FORBIDDEN_TRACING_APIS.contains(&name.as_str()) {
                    let line_text = source_lines
                        .get(tok.line.saturating_sub(1))
                        .map(|s| s.trim().to_string())
                        .unwrap_or_default();
                    out.push(TracingFinding {
                        line: tok.line,
                        api: name.clone(),
                        line_text,
                    });
                }
            }
        }
    }

    /// Resolve an out-of-line `mod <name>;` (optionally with `#[path = "..."]`) relative to `file`.
    fn resolve_mod_file(file: &Path, mod_name: &str, explicit_path: Option<&str>) -> Vec<PathBuf> {
        let parent = match file.parent() {
            Some(p) => p,
            None => return Vec::new(),
        };
        if let Some(rel) = explicit_path {
            return vec![parent.join(rel)];
        }
        let file_stem = file.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        let search_dir = if matches!(file_stem, "lib" | "main" | "mod") {
            parent.to_path_buf()
        } else {
            parent.join(file_stem)
        };
        vec![
            search_dir.join(format!("{mod_name}.rs")),
            search_dir.join(mod_name).join("mod.rs"),
        ]
    }

    fn scan_test_items_in_tokens(
        tokens: &[SpannedTok],
        source_lines: &[&str],
        file_path: Option<&Path>,
        findings: &mut Vec<TracingFinding>,
        out_of_line_test_files: &mut Vec<PathBuf>,
    ) {
        let mut i = 0usize;
        let mut pending_test_attr = false;
        let mut pending_path_attr: Option<String> = None;

        while i < tokens.len() {
            // Inner attribute `#![...]`
            if is_punct(tokens.get(i), '#')
                && is_punct(tokens.get(i + 1), '!')
                && is_punct(tokens.get(i + 2), '[')
            {
                if let Some(close) = find_matching(tokens, i + 2, '[', ']') {
                    let inner = &tokens[i + 3..close];
                    if is_cfg_test_attr(inner) {
                        scan_token_slice(tokens, source_lines, findings);
                        return;
                    }
                    i = close + 1;
                    continue;
                }
            }

            // Outer attribute `#[...]`
            if is_punct(tokens.get(i), '#') && is_punct(tokens.get(i + 1), '[') {
                if let Some(close) = find_matching(tokens, i + 1, '[', ']') {
                    let inner = &tokens[i + 2..close];
                    if is_cfg_test_attr(inner) || is_test_fn_attr(inner) {
                        pending_test_attr = true;
                    }
                    if let Some(path_val) = extract_path_attr(inner) {
                        pending_path_attr = Some(path_val);
                    }
                    i = close + 1;
                    continue;
                }
            }

            if pending_test_attr {
                let item_start = i;
                // Skip optional visibility (`pub` / `pub(...)`) before checking `mod <name>;`.
                let mut kw_idx = i;
                if is_ident(tokens.get(kw_idx), "pub") {
                    kw_idx += 1;
                    if is_punct(tokens.get(kw_idx), '(') {
                        kw_idx = find_matching(tokens, kw_idx, '(', ')')
                            .map_or(tokens.len(), |end| end + 1);
                    }
                }
                if is_ident(tokens.get(kw_idx), "mod") {
                    if let Some(TokKind::Ident(mod_name)) = tokens.get(kw_idx + 1).map(|t| &t.kind)
                    {
                        if is_punct(tokens.get(kw_idx + 2), ';') {
                            if let Some(path) = file_path {
                                out_of_line_test_files.extend(resolve_mod_file(
                                    path,
                                    mod_name,
                                    pending_path_attr.as_deref(),
                                ));
                            }
                            pending_test_attr = false;
                            pending_path_attr = None;
                            i = kw_idx + 3;
                            continue;
                        }
                    }
                }

                let item_end = skip_item_end(tokens, item_start);
                scan_token_slice(&tokens[item_start..item_end], source_lines, findings);
                pending_test_attr = false;
                pending_path_attr = None;
                i = item_end;
                continue;
            }

            pending_path_attr = None;

            // Recurse into `{ ... }` blocks (e.g. non-test `mod inner { #[cfg(test)] mod tests { ... } }`).
            if is_punct(tokens.get(i), '{') {
                if let Some(close) = find_matching(tokens, i, '{', '}') {
                    scan_test_items_in_tokens(
                        &tokens[i + 1..close],
                        source_lines,
                        file_path,
                        findings,
                        out_of_line_test_files,
                    );
                    i = close + 1;
                    continue;
                }
            }

            i += 1;
        }
    }

    fn scan_full_file(source: &str) -> Vec<TracingFinding> {
        let tokens = tokenize(source);
        let lines: Vec<&str> = source.lines().collect();
        let mut findings = Vec::new();
        scan_token_slice(&tokens, &lines, &mut findings);
        findings
    }

    fn scan_src_file(
        source: &str,
        file_path: Option<&Path>,
    ) -> (Vec<TracingFinding>, Vec<PathBuf>) {
        let tokens = tokenize(source);
        let lines: Vec<&str> = source.lines().collect();
        let mut findings = Vec::new();
        let mut out_of_line = Vec::new();
        scan_test_items_in_tokens(&tokens, &lines, file_path, &mut findings, &mut out_of_line);
        (findings, out_of_line)
    }

    fn is_named_test_source(rel_path: &str) -> bool {
        rel_path.ends_with("/tests.rs")
            || rel_path.ends_with("_tests.rs")
            || rel_path.contains("/src/tests/")
    }

    pub(super) fn check_tracing_test_support_invariant(
        repo_root: &Path,
    ) -> Result<(), Vec<String>> {
        let members = super::workspace_members(repo_root).map_err(|err| vec![err])?;
        let support_abs = repo_root.join(SHARED_SUPPORT_FILE);
        if !support_abs.is_file() {
            return Err(vec![format!(
                "missing shared tracing test-support file `{SHARED_SUPPORT_FILE}`"
            )]);
        }

        let mut integration_test_files = Vec::new();
        let mut src_files = Vec::new();
        for member in &members {
            let member_root = repo_root.join(member);
            let tests_dir = member_root.join("tests");
            if tests_dir.is_dir() {
                super::rust_files(&tests_dir, &mut integration_test_files)
                    .map_err(|err| vec![err])?;
            }
            let src_dir = member_root.join("src");
            if src_dir.is_dir() {
                super::rust_files(&src_dir, &mut src_files).map_err(|err| vec![err])?;
            }
        }
        integration_test_files.sort();
        src_files.sort();

        if integration_test_files.is_empty() && src_files.is_empty() {
            return Err(vec![
                "scanned zero Rust test or source files across workspace".to_string(),
            ]);
        }

        let mut failures = Vec::new();

        // 1. Scan every integration test file in full.
        for path in &integration_test_files {
            let rel_path =
                super::workspace_relative_posix_path(repo_root, path).map_err(|err| vec![err])?;
            if rel_path == SHARED_SUPPORT_FILE {
                continue;
            }
            let text = fs::read_to_string(path)
                .map_err(|err| vec![format!("failed to read {}: {err}", path.display())])?;
            for finding in scan_full_file(&text) {
                failures.push(format!(
                    "{}:{}: test uses `{}` directly (`{}`). Capture tracing events only through `{HELPER_GUIDANCE}` per CODING_STANDARDS.md.",
                    rel_path, finding.line, finding.api, finding.line_text
                ));
            }
        }

        // 2. Scan unit test items inside `src/` and collect out-of-line `#[cfg(test)] mod ...;` files.
        let mut full_scan_src_files: BTreeSet<PathBuf> = BTreeSet::new();
        let mut src_findings_by_path: Vec<(PathBuf, String, Vec<TracingFinding>)> = Vec::new();
        for path in &src_files {
            let rel_path =
                super::workspace_relative_posix_path(repo_root, path).map_err(|err| vec![err])?;
            if rel_path == SHARED_SUPPORT_FILE {
                continue;
            }
            if is_named_test_source(&rel_path) {
                full_scan_src_files.insert(path.clone());
                continue;
            }
            let text = fs::read_to_string(path)
                .map_err(|err| vec![format!("failed to read {}: {err}", path.display())])?;
            let (findings, out_of_line) = scan_src_file(&text, Some(path));
            for candidate in out_of_line {
                if candidate.is_file() {
                    full_scan_src_files.insert(candidate);
                }
            }
            if !findings.is_empty() {
                src_findings_by_path.push((path.clone(), rel_path, findings));
            }
        }

        // Emit findings for src files that are NOT also scanned in full (to avoid duplicates).
        for (path, rel_path, findings) in src_findings_by_path {
            if full_scan_src_files.contains(&path) {
                continue;
            }
            for finding in findings {
                failures.push(format!(
                    "{}:{}: test uses `{}` directly (`{}`). Capture tracing events only through `{HELPER_GUIDANCE}` per CODING_STANDARDS.md.",
                    rel_path, finding.line, finding.api, finding.line_text
                ));
            }
        }

        // Scan any out-of-line or test-named `src/` files in full.
        for path in full_scan_src_files {
            let rel_path =
                super::workspace_relative_posix_path(repo_root, &path).map_err(|err| vec![err])?;
            if rel_path == SHARED_SUPPORT_FILE {
                continue;
            }
            let text = fs::read_to_string(&path)
                .map_err(|err| vec![format!("failed to read {}: {err}", path.display())])?;
            for finding in scan_full_file(&text) {
                failures.push(format!(
                    "{}:{}: test uses `{}` directly (`{}`). Capture tracing events only through `{HELPER_GUIDANCE}` per CODING_STANDARDS.md.",
                    rel_path, finding.line, finding.api, finding.line_text
                ));
            }
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures)
        }
    }

    #[cfg(test)]
    mod scanner_tests {
        use super::*;

        fn api_pairs(findings: Vec<TracingFinding>) -> Vec<(usize, String)> {
            findings.into_iter().map(|f| (f.line, f.api)).collect()
        }

        #[test]
        fn catches_all_four_forbidden_apis_and_ignores_comments_strings_and_lookalikes() {
            let src = concat!(
                "// with_subscriber set_default with_default set_global_default\n", // 1
                "/* set_default\n",                                                 // 2
                "   with_subscriber */\n",                                          // 3
                "const DOC: &str = \"set_default with_default set_global_default\";\n", // 4
                "const RAW: &str = r#\"with_subscriber\"#;\n",                      // 5
                "fn ok() {\n",                                                      // 6
                "    fake.set_default_response(None);\n",                           // 7
                "    fake.set_default_entries(vec![]);\n",                          // 8
                "}\n",                                                              // 9
                "fn bad() {\n",                                                     // 10
                "    use tracing::subscriber::set_default as sd;\n",                // 11
                "    let _ = fut.with_subscriber(sub);\n",                          // 12
                "    let _ = tracing::subscriber::with_default(sub, || {});\n",     // 13
                "    let _ = tracing::subscriber::set_global_default(sub);\n",      // 14
                "    let _ = r#set_default(sub);\n",                                // 15
                "}\n",                                                              // 16
            );
            assert_eq!(
                api_pairs(scan_full_file(src)),
                vec![
                    (11, "set_default".to_string()),
                    (12, "with_subscriber".to_string()),
                    (13, "with_default".to_string()),
                    (14, "set_global_default".to_string()),
                    (15, "set_default".to_string()),
                ]
            );
        }

        #[test]
        fn src_scanner_checks_test_scopes_only_and_ignores_production_code() {
            let src = concat!(
                "pub fn prod_startup() {\n",                                    // 1
                "    let _ = tracing::subscriber::set_global_default(sub);\n",  // 2
                "}\n",                                                          // 3
                "#[cfg(not(test))]\n",                                          // 4
                "pub fn prod_only() {\n",                                       // 5
                "    let _ = tracing::subscriber::set_global_default(sub);\n",  // 6
                "}\n",                                                          // 7
                "#[cfg(test)]\n",                                               // 8
                "const CHECK_LESS: bool = 1 < 2;\n",                            // 9
                "#[test]\n",                                                    // 10
                "fn unit_one() -> Result<(), ()> {\n",                          // 11
                "    let _g = tracing::subscriber::set_default(sub);\n",        // 12
                "    Ok(())\n",                                                 // 13
                "}\n",                                                          // 14
                "#[tokio::test(flavor = \"current_thread\")]\n",                // 15
                "async fn unit_two() {\n",                                      // 16
                "    async {}.with_subscriber(sub).await;\n",                   // 17
                "}\n",                                                          // 18
                "mod nested {\n",                                               // 19
                "    #[cfg(test)]\n",                                           // 20
                "    #[allow(dead_code)]\n",                                    // 21
                "    mod tests {\n",                                            // 22
                "        fn helper() {\n",                                      // 23
                "            tracing::subscriber::with_default(sub, || {});\n", // 24
                "        }\n",                                                  // 25
                "    }\n",                                                      // 26
                "}\n",                                                          // 27
            );
            let (findings, _) = scan_src_file(src, None);
            assert_eq!(
                api_pairs(findings),
                vec![
                    (12, "set_default".to_string()),
                    (17, "with_subscriber".to_string()),
                    (24, "with_default".to_string()),
                ]
            );
        }

        #[test]
        fn workspace_check_enforces_allowlist_out_of_line_tests_and_diagnostics() {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            fs::write(
                root.join("Cargo.toml"),
                concat!(
                    "[workspace]\n",
                    "members = [\n",
                    "  \"crates/soulsync-core\",\n",
                    "  \"crates/soulsync-sync\",\n",
                    "  \"crates/soulsync-test-support\",\n",
                    "  \"webapp/src-tauri\",\n",
                    "]\n",
                ),
            )
            .unwrap();
            fs::create_dir_all(root.join("crates/soulsync-core/src")).unwrap();
            fs::create_dir_all(root.join("crates/soulsync-sync/src")).unwrap();
            fs::create_dir_all(root.join("crates/soulsync-sync/tests")).unwrap();
            fs::create_dir_all(root.join("crates/soulsync-test-support/src")).unwrap();
            fs::create_dir_all(root.join("crates/soulsync-test-support/tests")).unwrap();
            fs::create_dir_all(root.join("webapp/src-tauri/src")).unwrap();

            // Missing shared support file must fail.
            assert!(
                check_tracing_test_support_invariant(root).is_err(),
                "missing shared support file must fail"
            );

            // Only `crates/soulsync-test-support/src/lib.rs` is allowlisted.
            fs::write(
                root.join("crates/soulsync-test-support/src/lib.rs"),
                "pub fn capture() { let _ = tracing::subscriber::set_global_default(s); }\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-core/src/lib.rs"),
                "pub fn ok() {}\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-sync/src/lib.rs"),
                "#[cfg(test)]\nmod external_tests;\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-sync/src/external_tests.rs"),
                "fn helper() { let _ = 1; }\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-sync/tests/ok_test.rs"),
                "fn ok() { let _ = soulsync_test_support::capture_tracing(|| {}); }\n",
            )
            .unwrap();
            fs::write(root.join("webapp/src-tauri/src/lib.rs"), "pub fn ok() {}\n").unwrap();

            assert_eq!(check_tracing_test_support_invariant(root), Ok(()));

            // Violations in integration tests, inline unit tests, out-of-line unit tests,
            // and non-allowlisted files inside `soulsync-test-support` must all fail.
            fs::write(
                root.join("crates/soulsync-sync/tests/bad_int.rs"),
                "fn bad() { let _g = tracing::subscriber::set_default(s); }\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-core/src/lib.rs"),
                "#[cfg(test)]\nmod tests { fn f() { fut.with_subscriber(s); } }\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-sync/src/external_tests.rs"),
                "fn helper() { tracing::subscriber::with_default(s, || {}); }\n",
            )
            .unwrap();
            fs::write(
                root.join("crates/soulsync-test-support/tests/bad_support_test.rs"),
                "fn bad() { let _ = tracing::subscriber::set_global_default(s); }\n",
            )
            .unwrap();

            let errors = check_tracing_test_support_invariant(root)
                .expect_err("forbidden tracing APIs outside shared helper must fail");
            assert_eq!(errors.len(), 4, "{errors:#?}");

            for (path_line, api) in [
                ("crates/soulsync-sync/tests/bad_int.rs:1:", "set_default"),
                ("crates/soulsync-core/src/lib.rs:2:", "with_subscriber"),
                (
                    "crates/soulsync-sync/src/external_tests.rs:1:",
                    "with_default",
                ),
                (
                    "crates/soulsync-test-support/tests/bad_support_test.rs:1:",
                    "set_global_default",
                ),
            ] {
                let msg = errors
                    .iter()
                    .find(|m| m.contains(path_line) && m.contains(api))
                    .unwrap_or_else(|| {
                        panic!("expected failure for `{path_line}` and `{api}`, got {errors:#?}")
                    });
                assert!(
                    msg.contains("soulsync_test_support::capture_tracing")
                        && msg.contains("soulsync_test_support::capture_tracing_async"),
                    "missing helper guidance in {msg}"
                );
            }
        }
    }
}

/// `CODING_STANDARDS.md` rule 7: no name the code defines uses an `_Avoid_` phrase of
/// `GLOSSARY.md`, or `retag`. Single-word `_Avoid_` terms stay a review judgement, because
/// most are the right word for another GLOSSARY term (`file` in `file_id`).
#[test]
fn no_defined_name_uses_a_glossary_avoid_term() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if let Err(failures) = glossary_avoid_term_invariant::check(
        &repo_root,
        glossary_avoid_term_invariant::ALLOWED_NAMES,
    ) {
        panic!(
            "CODING_STANDARDS.md rule 7: {} name(s) use a GLOSSARY.md _Avoid_ term:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

#[test]
fn the_avoid_term_check_flags_phrase_terms_and_the_fill_empty_avoid_word_and_skips_single_words_comments_strings_and_allowed_names(
) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::write(
        root.join("GLOSSARY.md"),
        "**Data folder**:\nThe folder.\n_Avoid_: app folder, data directory\n\n\
         **Queue**:\nUp Next.\n_Avoid_: playlist, when meaning the Up Next list\n\n\
         **Track**:\nOne file.\n_Avoid_: song, file, song link\n\n\
         **Recording**:\nOne take.\n_Avoid_: song, song link\n\n\
         **Menu bar app**:\nThe app.\n_Avoid_: tray app\n\n\
         **Fill-empty write**:\nWrites empty fields.\n_Avoid_: retag, overwrite\n",
    )
    .unwrap();
    for dir in [
        "crates/soulsync-core/src",
        "webapp/src-tauri/tests",
        "webapp/src/hooks",
    ] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    fs::write(
        root.join("crates/soulsync-core/src/lib.rs"),
        "// fn tray_app_comment() is a comment\n\
         pub struct SongLinkRow;\n\
         fn log() { tracing::info!(\"fn tray_app_in_a_string\"); let _ = r#\"enum TrayApp\"#; }\n\
         fn song_id_and_file_id_are_single_words() {}\n\
         pub fn open_the_tray_app_menu<'a>(x: &'a str, f: fn(u32) -> u32) -> char { '\"' }\n\
         /* mod app_folder_block_comment {} */\n\
         mod app_folders {}\n\
         fn retag_all() {}\n\
         fn retags() {}\n\
         fn songbird_is_one_word() {}\n",
    )
    .unwrap();
    fs::write(
        root.join("webapp/src-tauri/tests/naming.rs"),
        "#[test]\nfn a_data_folder_is_fine() {}\n#[test]\nfn the_data_directory_is_not() {}\n\
         #[test]\nfn a_song_in_the_queue_playlist_is_review_judgement() {}\n",
    )
    .unwrap();
    fs::write(
        root.join("webapp/src/hooks/useThing.tsx"),
        "// function trayAppComment() {}\n\
         const re = /\"/;\n\
         export function useSongTitle() { return `function trayAppTemplate() {}`; }\n\
         type SongLinkMeta = { a: string };\n\
         const TrayAppCard = () => null;\n\
         export const appFolderCount = 1;\n\
         const localAppFolderCount = 2;\n\
         const label = 'type TrayAppQuoted';\n\
         export const SERIALIZED_APP_FOLDER = 'app folder';\n",
    )
    .unwrap();

    let failures = glossary_avoid_term_invariant::check(
        root,
        &[(
            "webapp/src/hooks/useThing.tsx",
            "SERIALIZED_APP_FOLDER",
            "fixture: a serialized value",
        )],
    )
    .unwrap_err();
    let flagged: Vec<String> = failures
        .iter()
        .map(|failure| failure.split(" uses ").next().unwrap().to_string())
        .collect();
    assert_eq!(
        flagged,
        [
            "crates/soulsync-core/src/lib.rs:2: SongLinkRow",
            "crates/soulsync-core/src/lib.rs:5: open_the_tray_app_menu",
            "crates/soulsync-core/src/lib.rs:7: app_folders",
            "crates/soulsync-core/src/lib.rs:8: retag_all",
            "crates/soulsync-core/src/lib.rs:9: retags",
            "webapp/src-tauri/tests/naming.rs:4: the_data_directory_is_not",
            "webapp/src/hooks/useThing.tsx:4: SongLinkMeta",
            "webapp/src/hooks/useThing.tsx:5: TrayAppCard",
            "webapp/src/hooks/useThing.tsx:6: appFolderCount",
        ]
    );
    assert!(
        failures[1].contains("\"tray app\"") && failures[1].contains("Menu bar app"),
        "{failures:#?}"
    );
    assert!(
        failures[0]
            .ends_with("SongLinkRow uses \"song link\", an _Avoid_ term for Track or Recording"),
        "{failures:#?}"
    );
    assert!(
        failures[3].ends_with("retag_all uses \"retag\", an _Avoid_ term for Fill-empty write"),
        "{failures:#?}"
    );

    // An empty tree scans nothing and must fail rather than pass.
    let empty = tempfile::tempdir().unwrap();
    fs::write(empty.path().join("GLOSSARY.md"), "_Avoid_: song link\n").unwrap();
    assert!(glossary_avoid_term_invariant::check(empty.path(), &[]).is_err());
}

#[test]
fn the_avoid_term_check_fails_an_allowlist_entry_that_matches_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::write(
        root.join("GLOSSARY.md"),
        "**Menu bar app**:\nThe app.\n_Avoid_: tray app\n",
    )
    .unwrap();
    fs::create_dir_all(root.join("crates/soulsync-core/src")).unwrap();
    fs::write(
        root.join("crates/soulsync-core/src/lib.rs"),
        "fn open_the_tray_app_menu() {}\nfn open_the_menu() {}\n",
    )
    .unwrap();
    let used = (
        "crates/soulsync-core/src/lib.rs",
        "open_the_tray_app_menu",
        "fixture: a name that keeps its term",
    );

    // An entry for a name that keeps its term is used.
    assert_eq!(glossary_avoid_term_invariant::check(root, &[used]), Ok(()));

    // An entry for a name the file does not define, one for a name that uses no _Avoid_ term
    // and one for a file that does not exist each fail the check, and the failure names them.
    for unused in [
        (
            "crates/soulsync-core/src/lib.rs",
            "renamed_long_ago",
            "fixture",
        ),
        (
            "crates/soulsync-core/src/lib.rs",
            "open_the_menu",
            "fixture",
        ),
        (
            "crates/soulsync-core/src/gone.rs",
            "open_the_tray_app_menu",
            "fixture",
        ),
    ] {
        let failures = glossary_avoid_term_invariant::check(root, &[used, unused]).unwrap_err();
        assert_eq!(failures.len(), 1, "{failures:#?}");
        assert!(
            failures[0].contains(unused.0)
                && failures[0].contains(unused.1)
                && failures[0].contains("matches no defined name that uses an _Avoid_ term"),
            "{failures:#?}"
        );
    }
}

mod glossary_avoid_term_invariant {
    use std::fs;
    use std::path::{Path, PathBuf};

    /// The one single-word `_Avoid_` term the check enforces: the word of Fill-empty write
    /// that an earlier, separate check covered. Every other single word is left to review.
    const ENFORCED_SINGLE_WORD_TERMS: &[&str] = &["retag"];

    /// Names that must keep an `_Avoid_` term: (workspace-relative path, name, reason).
    pub(super) const ALLOWED_NAMES: &[(&str, &str, &str)] = &[
        (
            "crates/soulsync-sync/src/spotify/types.rs",
            "SpotifyPlaylistId",
            "Spotify's own playlist identifier, not a Folder ID",
        ),
        (
            "crates/soulsync-sync/src/spotify/fake.rs",
            "recorded_playlist_ids",
            "Spotify's own playlist identifiers, not Folder IDs",
        ),
        (
            "crates/soulsync-sync/src/spotify/mod.rs",
            "spotify_playlist_id_validates_22_char_base62_and_secret_types_redact_debug",
            "tests Spotify's own playlist identifier, not a Folder ID",
        ),
        (
            "crates/soulsync-sync/src/sources/spotify.rs",
            "extract_playlist_id",
            "extracts Spotify's own playlist identifier, not a Folder ID",
        ),
        (
            "crates/soulsync-sync/src/sources/spotify.rs",
            "extract_playlist_id_parses_urls_uris_and_bare_ids_and_rejects_invalid",
            "tests extraction of Spotify's own playlist identifier, not a Folder ID",
        ),
        (
            "crates/soulsync-sync/src/sources/types.rs",
            "to_config_json",
            "writes the `sources.config_json` database column",
        ),
        (
            "crates/soulsync-sync/src/sources/types.rs",
            "from_config_json",
            "reads the `sources.config_json` database column",
        ),
        (
            "crates/soulsync-core/src/settings.rs",
            "read_legacy_config_json",
            "reads the old desktop app's `config.json` file on disk, not the Settings store",
        ),
    ];

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Language {
        Rust,
        TypeScript,
    }

    /// One `_Avoid_` term and the GLOSSARY term it stands in for.
    struct AvoidTerm {
        text: String,
        words: Vec<String>,
        glossary_term: String,
    }

    impl AvoidTerm {
        /// Whether `window` of a name's words says this term, each word alone or plural.
        fn matches(&self, window: &[String]) -> bool {
            window.iter().zip(&self.words).all(|(word, term_word)| {
                word.strip_prefix(term_word.as_str())
                    .is_some_and(|rest| matches!(rest, "" | "s" | "es"))
            })
        }
    }

    /// Every enforced `_Avoid_` term of `glossary`: phrases of two or more words and
    /// `ENFORCED_SINGLE_WORD_TERMS`, minus qualifiers such as "when meaning ...".
    fn avoid_terms(glossary: &str) -> Vec<AvoidTerm> {
        let mut terms = Vec::new();
        let mut glossary_term = String::new();
        for line in glossary.lines() {
            if let Some(rest) = line.strip_prefix("**") {
                if let Some((term, _)) = rest.split_once("**:") {
                    glossary_term = term.to_string();
                }
            }
            let Some(list) = line.strip_prefix("_Avoid_:") else {
                continue;
            };
            for text in list.split(',').map(str::trim) {
                if text.starts_with("when ") {
                    continue;
                }
                let words = name_words(text);
                let enforced = words.len() >= 2
                    || ENFORCED_SINGLE_WORD_TERMS.contains(&text.to_lowercase().as_str());
                if enforced {
                    terms.push(AvoidTerm {
                        text: text.to_string(),
                        words,
                        glossary_term: glossary_term.clone(),
                    });
                }
            }
        }
        terms
    }

    /// The lowercase words of a snake_case, camelCase or PascalCase name, or of plain text.
    fn name_words(name: &str) -> Vec<String> {
        let chars: Vec<char> = name.chars().collect();
        let mut words = Vec::new();
        let mut word = String::new();
        for (i, &c) in chars.iter().enumerate() {
            if !c.is_ascii_alphanumeric() {
                if !word.is_empty() {
                    words.push(std::mem::take(&mut word));
                }
                continue;
            }
            let prev = i.checked_sub(1).map(|j| chars[j]);
            let next = chars.get(i + 1).copied();
            let starts_word = c.is_ascii_uppercase()
                && prev.is_some_and(|p| {
                    p.is_ascii_lowercase()
                        || p.is_ascii_digit()
                        || (p.is_ascii_uppercase() && next.is_some_and(|n| n.is_ascii_lowercase()))
                });
            if starts_word && !word.is_empty() {
                words.push(std::mem::take(&mut word));
            }
            word.push(c.to_ascii_lowercase());
        }
        if !word.is_empty() {
            words.push(word);
        }
        words
    }

    /// `src` with comments, string, character, template and regex literals blanked to
    /// spaces. Newlines stay, so byte offsets keep their line numbers.
    fn blank_comments_and_literals(src: &str, language: Language) -> String {
        let b = src.as_bytes();
        let mut out = b.to_vec();
        let blank = |out: &mut Vec<u8>, from: usize, to: usize| {
            for byte in &mut out[from..to.min(b.len())] {
                if *byte != b'\n' {
                    *byte = b' ';
                }
            }
        };
        let mut i = 0;
        let mut last_code = b'\n';
        while i < b.len() {
            let c = b[i];
            let next = b.get(i + 1).copied();
            let start = i;
            if c == b'/' && next == Some(b'/') {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            } else if c == b'/' && next == Some(b'*') {
                let mut depth = 0;
                while i < b.len() {
                    if b[i..].starts_with(b"/*") {
                        depth += 1;
                        i += 2;
                    } else if b[i..].starts_with(b"*/") {
                        depth -= 1;
                        i += 2;
                        if depth == 0 || language == Language::TypeScript {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            } else if language == Language::Rust
                && (c == b'r' || (c == b'b' && next == Some(b'r')))
                && !is_ident_byte(last_code_byte(b, start))
                && raw_string_end(b, i).is_some()
            {
                i = raw_string_end(b, i).unwrap_or(b.len());
            } else if c == b'"' || (language == Language::TypeScript && (c == b'\'' || c == b'`')) {
                i += 1;
                while i < b.len() && b[i] != c {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            } else if language == Language::Rust && c == b'\'' {
                if next == Some(b'\\') {
                    i += 2;
                    while i < b.len() && b[i] != b'\'' {
                        i += 1;
                    }
                    i += 1;
                } else if b.get(i + 2) == Some(&b'\'') {
                    i += 3;
                } else {
                    i += 1;
                    continue;
                }
            } else if language == Language::TypeScript
                && c == b'/'
                && b"(,=:[!&|?{};\n".contains(&last_code)
            {
                i += 1;
                let mut in_class = false;
                while i < b.len() && b[i] != b'\n' && (in_class || b[i] != b'/') {
                    match b[i] {
                        b'\\' => i += 1,
                        b'[' => in_class = true,
                        b']' => in_class = false,
                        _ => {}
                    }
                    i += 1;
                }
                i += 1;
            } else {
                if !c.is_ascii_whitespace() {
                    last_code = c;
                }
                i += 1;
                continue;
            }
            blank(&mut out, start, i);
            last_code = b'"';
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn is_ident_byte(c: u8) -> bool {
        c.is_ascii_alphanumeric() || c == b'_' || c == b'$'
    }

    fn last_code_byte(b: &[u8], at: usize) -> u8 {
        at.checked_sub(1).map_or(b' ', |j| b[j])
    }

    /// The end of a Rust raw string literal (`r"..."`, `r#"..."#`, `br#"..."#`) at `i`.
    fn raw_string_end(b: &[u8], i: usize) -> Option<usize> {
        let mut j = i + if b[i] == b'b' { 2 } else { 1 };
        let hashes = b[j..].iter().take_while(|&&c| c == b'#').count();
        j += hashes;
        if b.get(j) != Some(&b'"') {
            return None;
        }
        let mut closing = vec![b'"'];
        closing.extend(std::iter::repeat_n(b'#', hashes));
        let body = j + 1;
        (body..=b.len().saturating_sub(closing.len()))
            .find(|&k| b[k..].starts_with(&closing))
            .map(|k| k + closing.len())
    }

    /// Every name `code` defines, with its 1-based line. `code` has its comments and
    /// literals blanked.
    fn defined_names(code: &str, language: Language) -> Vec<(usize, String)> {
        let b = code.as_bytes();
        let mut names = Vec::new();
        let mut tokens = Vec::new();
        let mut i = 0;
        while i < b.len() {
            if is_ident_byte(b[i]) && !b[i].is_ascii_digit() {
                let start = i;
                while i < b.len() && is_ident_byte(b[i]) {
                    i += 1;
                }
                tokens.push((start, &code[start..i]));
            } else {
                i += 1;
            }
        }
        let line_of = |at: usize| code[..at].bytes().filter(|&c| c == b'\n').count() + 1;
        let adjacent = |from: usize, to: usize, allowed: &[u8]| {
            b[from..to]
                .iter()
                .all(|c| c.is_ascii_whitespace() || allowed.contains(c))
        };
        for pair in tokens.windows(2) {
            let ((kw_at, keyword), (name_at, name)) = (pair[0], pair[1]);
            let gap_ok = adjacent(kw_at + keyword.len(), name_at, b"*");
            let defines = match language {
                Language::Rust => {
                    matches!(keyword, "fn" | "struct" | "enum" | "trait" | "type" | "mod")
                }
                Language::TypeScript => {
                    matches!(
                        keyword,
                        "function" | "type" | "interface" | "class" | "enum"
                    ) || (keyword == "const"
                        && ts_const_is_defined_name(code, kw_at, name_at, name))
                }
            };
            if defines && gap_ok {
                names.push((line_of(name_at), name.to_string()));
            }
        }
        names
    }

    /// A TypeScript `const` counts as a defined name when it is exported, names a
    /// component (PascalCase), or holds a function.
    fn ts_const_is_defined_name(code: &str, kw_at: usize, name_at: usize, name: &str) -> bool {
        let before = code[..kw_at].trim_end();
        if before.ends_with("export") || name.starts_with(|c: char| c.is_ascii_uppercase()) {
            return true;
        }
        let after = code[name_at + name.len()..].trim_start();
        let Some(value) = after.strip_prefix('=') else {
            return false;
        };
        let value = value.trim_start();
        let value = value.strip_prefix("async").map_or(value, str::trim_start);
        if value.starts_with('(') || value.starts_with("function") {
            return true;
        }
        let ident: String = value
            .chars()
            .take_while(|&c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
            .collect();
        !ident.is_empty() && value[ident.len()..].trim_start().starts_with("=>")
    }

    fn source_paths(dir: &Path, extensions: &[&str], out: &mut Vec<PathBuf>) -> Result<(), String> {
        let entries =
            fs::read_dir(dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
        for entry in entries {
            let path = entry
                .map_err(|err| format!("failed to read entry under {}: {err}", dir.display()))?
                .path();
            let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if path.is_dir() {
                if !matches!(file_name, "target" | "node_modules" | "gen" | "src-tauri") {
                    source_paths(&path, extensions, out)?;
                }
            } else if path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| extensions.contains(&ext))
            {
                out.push(path);
            }
        }
        Ok(())
    }

    /// Fails with one `path:line: name uses "term" ...` line per name under `crates/`,
    /// `webapp/src-tauri/` (Rust) and `webapp/src/` (TypeScript) that contains an
    /// enforced `_Avoid_` term of `<repo_root>/GLOSSARY.md` as whole words. `allowed` lists
    /// (path, name, reason) entries that keep their term. An entry whose path defines no such
    /// name, or whose name uses no `_Avoid_` term, fails the check, so a stale entry cannot stay.
    pub(super) fn check(
        repo_root: &Path,
        allowed: &[(&str, &str, &str)],
    ) -> Result<(), Vec<String>> {
        let glossary = fs::read_to_string(repo_root.join("GLOSSARY.md"))
            .map_err(|err| vec![format!("failed to read GLOSSARY.md: {err}")])?;
        let terms = avoid_terms(&glossary);
        if terms.is_empty() {
            return Err(vec!["GLOSSARY.md lists no _Avoid_ terms".to_string()]);
        }
        let mut files = Vec::new();
        for (dir, extensions, language) in [
            ("crates", &["rs"][..], Language::Rust),
            ("webapp/src-tauri", &["rs"][..], Language::Rust),
            ("webapp/src", &["ts", "tsx"][..], Language::TypeScript),
        ] {
            let dir = repo_root.join(dir);
            if dir.is_dir() {
                let mut found = Vec::new();
                source_paths(&dir, extensions, &mut found).map_err(|err| vec![err])?;
                files.extend(found.into_iter().map(|path| (path, language)));
            }
        }
        let mut scanned = 0;
        let mut failures = Vec::new();
        let mut allowed_used = vec![false; allowed.len()];
        for (path, language) in files {
            let rel =
                super::workspace_relative_posix_path(repo_root, &path).map_err(|err| vec![err])?;
            let src = fs::read_to_string(&path)
                .map_err(|err| vec![format!("failed to read {rel}: {err}")])?;
            let code = blank_comments_and_literals(&src, language);
            for (line, name) in defined_names(&code, language) {
                scanned += 1;
                let words = name_words(&name);
                let mut hits: Vec<String> = Vec::new();
                for term in terms.iter().filter(|term| {
                    words
                        .windows(term.words.len())
                        .any(|window| term.matches(window))
                }) {
                    let hit = format!("\"{}\"", term.text);
                    match hits.iter_mut().find(|h| h.starts_with(&hit)) {
                        Some(h) => h.push_str(&format!(" or {}", term.glossary_term)),
                        None => {
                            hits.push(format!("{hit}, an _Avoid_ term for {}", term.glossary_term))
                        }
                    }
                }
                if hits.is_empty() {
                    continue;
                }
                match allowed.iter().position(|(p, n, _)| *p == rel && *n == name) {
                    Some(entry) => allowed_used[entry] = true,
                    None => failures.push(format!("{rel}:{line}: {name} uses {}", hits.join("; "))),
                }
            }
        }
        if scanned == 0 {
            return Err(vec!["scanned zero defined names".to_string()]);
        }
        for ((path, name, _), used) in allowed.iter().zip(allowed_used) {
            if !used {
                failures.push(format!(
                    "allowlist entry ({path}, {name}) matches no defined name that uses an _Avoid_ term; delete it"
                ));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures)
        }
    }
}
