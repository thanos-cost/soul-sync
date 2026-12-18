---
status: accepted, amended by ADR-0005
---

# The app database owns file identity

Custom tags and analysis results exist only in the desktop app, and they must follow a file through moves, folder renames, scans and library root changes. Track IDs cannot carry them, because a track ID is a hash of the path that the Python sync stack also computes, so it changes on every move. The app database therefore gives each file a file ID, custom tags and analysis results attach to the file ID, and each scan relinks files by path first, then by inode plus byte size among vanished files; track IDs stay the public identifiers, and file IDs never reach the webview.

## Considered options

- Rows keyed by library root and relative path, like the existing metadata and waveform caches. Every move would rewrite the path in four tables. After a library root change, a row keyed by root name and relative path would attach a custom tag to a different file that happens to have the same relative path.
- Rows keyed by a hash of the decoded audio. That key survives every rename and tag edit, but computing it needs a full read of every file.

## Consequences

- The app database lives in Application Support, not in Caches, because macOS may purge Caches and custom tags cannot be rebuilt.
- The app never deletes vanished files from the app database, so an unplugged or renamed volume can bring its files back with their custom tags.
- A copy to another volume gets a new file ID. A file moved in macOS Finder and then edited by another tool before the next scan has a new size and does not relink. In both cases the custom tags stay on the vanished file.
- Moves and folder renames add ID aliases, so the audio element can keep requesting the old track ID until the player changes track.
