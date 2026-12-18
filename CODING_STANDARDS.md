# Coding standards

These seven numbered rules govern code changes in SoulSync, and are enforced by `webapp/src-tauri/tests/repo_invariants.rs` and code review.

Tests capture tracing log lines only through `soulsync_test_support::capture_tracing` or `soulsync_test_support::capture_tracing_async`, because a bare thread-local subscriber lets parallel unsubscribed test threads cache `Interest::never()` for callsites and drop events process-wide.

## 1. Keep song-table SQL inside `SongStore`

Keep SQL that names `songs`, `source_songs`, `album_files`, or delivery tables inside `SongStore`, the sync crate migrations, or the importer. Do not write SQL that names those tables anywhere else. Inside the `songs` module, keep every `SongStore` function that changes song status private so only `SongLifecycle` can call it.

One SQL owner inside the `songs` module lets Rust module privacy limit status changes to `SongLifecycle`, so the compiler enforces allowed state transitions.

## 2. Do not use SQL `OR REPLACE` in production code

Do not use SQL `OR REPLACE` anywhere in production code.

In SQLite, `OR REPLACE` deletes the existing row and inserts a replacement row, so `ON DELETE CASCADE` removes dependent child rows.

## 3. Do not hold an app database lock across network calls or file copies

Do not hold any app database lock across network calls or file copies. Gather results from network calls or file copies first, then commit the changes in one short `AppDb::transaction()` call.

`AppDb` puts its writer and read-only connections behind mutexes, so a lock held across network calls or file copies stalls other desktop app operations.

## 4. Return typed error enums from new public crate interfaces

Return a typed error enum from every new public crate interface. Legacy baseline items in `webapp/src-tauri/src/typed_error_baseline.txt` keep their existing `Result<T, String>` return types until migrated. Rule 4 covers every new `pub` item under `crates/`, including items behind `#[cfg(debug_assertions)]`, while Tauri commands in `webapp/src-tauri/src/commands.rs` convert typed errors to `String` at the IPC boundary by design.

Typed error enums let engine callers and `EngineStatus` match on concrete failure variants instead of error strings.

## 5. Do not call `unwrap()` or `expect()` outside tests and startup

Do not call `unwrap()` or `expect()` outside tests and startup. Return an error to the caller or handle the absent value.

A panic after startup may poison an `AppDb` mutex or crash the single-process desktop app.

## 6. Parse external JSON into typed structs at the adapter

Parse external JSON from slskd, Spotify, Discogs, YouTube, and Anthropic into typed structs inside the adapter that reads the response. Do not pass untyped `serde_json::Value` data across module seams.

When an adapter parses JSON into a typed struct, external shapes stay inside that adapter and provider field changes fail there.

## 7. Use `GLOSSARY.md` names for modules, types, and tests

Name modules, types, and tests after the terms in `GLOSSARY.md`. Do not use any synonym listed under `_Avoid_` in `GLOSSARY.md`. `no_defined_name_uses_a_glossary_avoid_term` enforces the `_Avoid_` phrases of two or more words and `retag`. Review enforces the single-word terms. When your work adds or changes a term, update `GLOSSARY.md` and any affected ADR in `docs/adr/` in the same branch.

The check reads `crates/`, `webapp/src-tauri/` and `webapp/src/`. It covers these names:

- Rust: the name after `fn`, `struct`, `enum`, `trait`, `type` and `mod`. A test function is a `fn`, so it is covered.
- TypeScript: the name after `function`, `type`, `interface`, `class` and `enum`, and the name after `const` when it is exported, starts with a capital letter, or holds a function.

It skips Rust `const` and `static`, enum variants, struct fields, TypeScript enum members and object properties, test titles written as strings (`it("...")`), string values, and comments. Review those names.

An entry in `ALLOWED_NAMES` lets one name in one file keep an `_Avoid_` term. An entry that matches no such name fails the check, so delete the entry when you rename the name or when `GLOSSARY.md` stops listing the term.

`GLOSSARY.md` names keep distinct SoulSync concepts such as track and song, or custom tag and file tag, consistent across code, tests, and ADRs.
