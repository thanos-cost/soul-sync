use std::collections::HashMap;
use std::fs;
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use regex::Regex;
use unicode_normalization::UnicodeNormalization;

use crate::slskd::{DownloadTransfer, PeerUsername, RemotePath};
use crate::songs::{StagedBinding, StagedBindingRecord};
use crate::transfers::{TransferEnd, TransferState};

use super::{last_written, stamp_margin, StagedFile, StagedFolder, StagingError, StagingRoot};

/// Two transfers that end closer together than this cannot be ordered by the time slskd moved
/// their files. slskd sets `EndedAt` when the transfer completes, then writes the row, derives
/// the destination and only then moves the file (`DownloadService.cs:1442-1478`), each transfer
/// on its own task, so two moves can swap when their transfers end close together.
const MOVE_ORDER_MARGIN: Duration = Duration::from_secs(1);

/// Staged files the engine bound to a transfer (`staged_bindings`), by path.
#[derive(Debug, Clone, Default)]
pub(crate) struct BoundFiles {
    owners: HashMap<PathBuf, StagedBindingRecord>,
}

impl BoundFiles {
    pub(crate) fn new(bindings: Vec<StagedBindingRecord>) -> Self {
        Self {
            owners: bindings
                .into_iter()
                .map(|binding| (PathBuf::from(&binding.local_path), binding))
                .collect(),
        }
    }

    /// Record a binding the engine just wrote at `bound_at`. It takes the place of a stale
    /// binding at the same path.
    pub(crate) fn bind(&mut self, binding: &StagedBinding, bound_at: DateTime<Utc>) {
        self.owners.insert(
            PathBuf::from(&binding.local_path),
            StagedBindingRecord {
                local_path: binding.local_path.clone(),
                peer: binding.peer.clone(),
                remote_path: binding.remote_path.clone(),
                size: binding.size,
                bound_at,
                release: None,
            },
        );
    }

    fn owner(&self, path: &Path) -> Option<&StagedBindingRecord> {
        self.owners.get(path)
    }

    /// The binding of another transfer than `(username, filename)` at `path`. A file
    /// [`StagingIndex::locate_finished`] found there was judged stale against it, and the write
    /// that binds the file replaces it.
    pub(crate) fn replaced_by(
        &self,
        path: &Path,
        username: &PeerUsername,
        filename: &RemotePath,
    ) -> Option<&StagedBindingRecord> {
        self.owner(path)
            .filter(|binding| !(binding.peer == *username && binding.remote_path == *filename))
    }

    /// `true` when a binding of `(username, filename)` names a file, leaving out the bindings at
    /// `unnamed`, whose files they cannot name.
    fn holds_transfer(
        &self,
        username: &PeerUsername,
        filename: &RemotePath,
        unnamed: &[PathBuf],
    ) -> bool {
        self.owners.iter().any(|(path, binding)| {
            binding.peer == *username && binding.remote_path == *filename && !unnamed.contains(path)
        })
    }
}

/// The transfer whose finished file [`StagingIndex::locate_finished`] looks for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FinishedTransfer<'a> {
    pub(crate) username: &'a PeerUsername,
    pub(crate) filename: &'a RemotePath,
    /// The size the engine recorded for the transfer.
    pub(crate) size: NonZeroU64,
    /// slskd's row for the transfer this poll, `None` when slskd no longer lists it. A row of
    /// another size than `size` is another transfer of the same remote file, not this one's.
    pub(crate) row: Option<&'a DownloadTransfer>,
    /// When the engine queued the transfer (`date_queued`), on the engine's clock. A file last
    /// written before then, and a row that ended before then, belong to an earlier transfer.
    /// `None` when the song has no queue time the engine wrote; then no file is ruled out by age.
    pub(crate) queued_at: Option<DateTime<Utc>>,
}

/// What [`StagingIndex::locate_finished`] found.
#[derive(Debug)]
pub(crate) enum Located {
    /// The transfer's own finished file.
    Found(StagedFile),
    /// No file at the transfer's finished location is its own yet.
    NotFound,
    /// Files of the transfer's size wait at its finished location, but which one slskd moved for
    /// this transfer cannot be proven: more files than finished transfers, transfers that ended
    /// too close together, or no row to order by. None is taken; the stall limit decides.
    Unprovable,
}

/// Finds the local file slskd wrote for a remote Soulseek path.
///
/// The rules match how slskd stages a finished file: it lands at
/// `<downloads>/<source_directory>/<file>` or `<downloads>/<file>`, with only `\0`, `/`, and `\`
/// replaced by `_` on macOS, root prefixes (`C:\`, UNC, `@@share`) stripped, and a
/// `_<18 digits>` collision suffix before the extension when the name was taken. A download whose
/// move failed stays at `<incomplete>/<username>/<remote folders>/<file>`.
#[derive(Debug, Clone)]
pub struct StagingIndex {
    downloads: StagingRoot,
    incomplete: Option<StagingRoot>,
}

impl StagingIndex {
    /// Index slskd's `downloads` folder and, when known, its `incomplete` folder.
    pub fn new(downloads: StagingRoot, incomplete: Option<StagingRoot>) -> Self {
        Self {
            downloads,
            incomplete,
        }
    }

    /// The staging folder that holds finished downloads.
    pub fn downloads(&self) -> &StagingRoot {
        &self.downloads
    }

    /// slskd's `incomplete` folder, when configured.
    pub fn incomplete(&self) -> Option<&StagingRoot> {
        self.incomplete.as_ref()
    }

    /// Locate the finished file of `transfer`, following slskd 0.26.2's sanitization and
    /// collision suffix rules.
    ///
    /// `DeriveDestination` puts the file in `<downloads>/<source_directory>`, the last remote
    /// folder after root stripping, or in `<downloads>` when the remote path has no folder.
    /// When the name was taken,
    /// `FileService.MoveFile` appended `_<DateTime.UtcNow.Ticks>` before the extension
    /// (`FileService.cs:558-567`). Only a file of the recorded size is a candidate. A binding
    /// can name a file that has the binding's size and was last written before the binding was
    /// made. A file bound to this transfer is its own when the binding can name it, and is a free
    /// candidate otherwise: another transfer's download at a path a stale binding of this
    /// transfer still names. A file `bound` to another transfer is no candidate while that
    /// binding can name it or a song or album holds the binding. A released binding whose file is
    /// gone, left when the engine stopped between a delete and the binding update, is stale: the
    /// file now at its path is not the one it names and is a free candidate.
    ///
    /// slskd moves the file with `File.Move` (`FileService.cs:573`), a rename that keeps the
    /// modification time of the download's last write. A file last written before the transfer
    /// was queued is therefore an earlier transfer's, bound or not, and is no candidate. So is a
    /// row that ended before then. Files an earlier attempt left, or files no transfer could be
    /// paired with, never block a later download into the same folder.
    ///
    /// Several transfers from several peers can share one finished location. The free
    /// candidates, the exact name first and then rising tick suffixes, are paired with the
    /// finished transfers among `rows` that move there with the same size and own no file yet,
    /// in the order their `endedAt` gives, since slskd moves the files in that order. When that
    /// pairing is not provable, the result is [`Located::Unprovable`].
    pub(crate) fn locate_finished<'a>(
        &self,
        transfer: &FinishedTransfer<'_>,
        rows: impl IntoIterator<Item = &'a DownloadTransfer>,
        bound: &BoundFiles,
    ) -> Result<Located, StagingError> {
        let Some(exact) = self.finished_location(transfer.filename) else {
            return Ok(Located::NotFound);
        };
        let (Some(folder), Some(name)) = (exact.parent(), exact.file_name()) else {
            return Ok(Located::NotFound);
        };
        let mut suffixed = collision_candidates(folder, &name.to_string_lossy())?;
        suffixed.sort_by_key(|candidate| candidate.0);
        let mut free = Vec::new();
        // Bound paths whose file the binding cannot name: that binding's transfer owns no file.
        let mut unnamed = Vec::new();
        for path in std::iter::once(exact.clone()).chain(suffixed.into_iter().map(|(_, p)| p)) {
            let Some(file) = self.accept(&self.downloads, &path, Some(transfer.size.get()))? else {
                continue;
            };
            if written_before(&file, transfer.queued_at)? {
                continue;
            }
            let Some(binding) = bound.owner(file.path()) else {
                free.push(file);
                continue;
            };
            let own =
                binding.peer == *transfer.username && binding.remote_path == *transfer.filename;
            if names(&file, binding, transfer.size)? {
                if own {
                    return Ok(Located::Found(file));
                }
                continue;
            }
            unnamed.push(file.path().to_path_buf());
            // A binding a song or album holds blocks its path even when it cannot name the file.
            if own || binding.release.is_some() {
                free.push(file);
            }
        }
        if free.is_empty() {
            return Ok(Located::NotFound);
        }
        // A listed row of another size is another transfer of the same remote file.
        let Some(own_row) = transfer.row.filter(|row| row.size == transfer.size.get()) else {
            // No row to order by: only a lone file that no other finished transfer can claim.
            let others = rows
                .into_iter()
                .filter(|row| self.moves_to(row, &exact, transfer, bound, &unnamed))
                .count();
            return Ok(if free.len() == 1 && others == 0 {
                Located::Found(free.remove(0))
            } else {
                Located::Unprovable
            });
        };
        let mut finished: Vec<&DownloadTransfer> = rows
            .into_iter()
            .filter(|row| {
                !(row.username == *transfer.username && row.filename == *transfer.filename)
                    && self.moves_to(row, &exact, transfer, bound, &unnamed)
            })
            .collect();
        finished.push(own_row);
        if free.len() < finished.len() {
            // A move slskd reported finished has not reached the folder yet.
            return Ok(Located::NotFound);
        }
        if free.len() > finished.len() {
            return Ok(Located::Unprovable);
        }
        if finished.len() == 1 {
            return Ok(Located::Found(free.remove(0)));
        }
        let mut ended = Vec::with_capacity(finished.len());
        for row in &finished {
            let Some(at) = row.ended_at.as_deref().and_then(parse_ended_at) else {
                return Ok(Located::Unprovable);
            };
            ended.push((at, std::ptr::eq(*row, own_row)));
        }
        ended.sort_by_key(|(at, _)| *at);
        let Some(rank) = ended.iter().position(|(_, own)| *own) else {
            return Ok(Located::Unprovable);
        };
        let margin = chrono::Duration::from_std(MOVE_ORDER_MARGIN).unwrap_or(chrono::Duration::MAX);
        let too_close = |a: usize, b: usize| ended[b].0 - ended[a].0 < margin;
        if (rank > 0 && too_close(rank - 1, rank))
            || (rank + 1 < ended.len() && too_close(rank, rank + 1))
        {
            return Ok(Located::Unprovable);
        }
        Ok(Located::Found(free.remove(rank)))
    }

    /// `true` when `row` is a finished, moved transfer of `transfer`'s size that slskd moves to
    /// `exact`, that owns no bound file yet, and that did not end before `transfer` was queued. A
    /// binding at one of the `unnamed` paths owns no file.
    fn moves_to(
        &self,
        row: &DownloadTransfer,
        exact: &Path,
        transfer: &FinishedTransfer<'_>,
        bound: &BoundFiles,
        unnamed: &[PathBuf],
    ) -> bool {
        TransferState::parse(&row.state) == TransferState::Completed(TransferEnd::Succeeded)
            && row.exception.is_none()
            && row.size == transfer.size.get()
            && self.finished_location(&row.filename).as_deref() == Some(exact)
            && !bound.holds_transfer(&row.username, &row.filename, unnamed)
            && !ended_before(row, transfer.queued_at)
    }

    /// Where slskd 0.26.2 moves the finished file for `filename` when the name is free:
    /// `<downloads>/<source_directory>/<file>`, or `<downloads>/<file>` when the remote path has
    /// no folder (`DeriveDestination`).
    /// `None` for a remote path with no file name.
    pub(crate) fn finished_location(&self, filename: &RemotePath) -> Option<PathBuf> {
        let remote = SanitizedRemote::parse(filename.as_str())?;
        let folder = match remote.folders.last() {
            Some(source_directory) => self.downloads.path().join(source_directory),
            None => self.downloads.path().to_path_buf(),
        };
        Some(folder.join(remote.name))
    }

    /// Locate the complete file of a `"Completed, Succeeded"` download whose move failed: it
    /// stays at `<incomplete>/<username>/<remote folders>/<file>` (slskd leaves
    /// `Completed, Succeeded` with `exception` set after a failed move,
    /// `DownloadService.cs:1346-1351`).
    /// `Ok(None)` when no `incomplete` folder is configured or the file is not there.
    pub(crate) fn locate_move_failed(
        &self,
        username: &PeerUsername,
        filename: &RemotePath,
        expected_size: Option<u64>,
    ) -> Result<Option<StagedFile>, StagingError> {
        let Some(incomplete) = self.incomplete.as_ref() else {
            return Ok(None);
        };
        let Some(remote) = SanitizedRemote::parse(filename.as_str()) else {
            return Ok(None);
        };
        let mut path = incomplete.path().join(sanitize_segment(username.as_str()));
        for folder in &remote.folders {
            path.push(folder);
        }
        path.push(&remote.name);
        self.accept(incomplete, &path, expected_size)
    }

    /// Locate the complete file of a `"Completed, Succeeded"` download that carries a move
    /// `exception`. The file stays in `incomplete/` when `File.Move` threw. It sits in
    /// `downloads/` when the move succeeded and `FileService.MoveFile` threw afterwards, while
    /// deleting the emptied `incomplete/` folder (`FileService.cs:575-597` at slskd 0.26.2). The
    /// `incomplete/` path is the transfer's alone, so only a binding to another transfer refuses
    /// it; in `downloads/` the rules of [`Self::locate_finished`] apply.
    pub(crate) fn locate_after_move_error<'a>(
        &self,
        transfer: &FinishedTransfer<'_>,
        rows: impl IntoIterator<Item = &'a DownloadTransfer>,
        bound: &BoundFiles,
    ) -> Result<Located, StagingError> {
        if let Some(found) = self.locate_move_failed(
            transfer.username,
            transfer.filename,
            Some(transfer.size.get()),
        )? {
            match bound.owner(found.path()) {
                Some(binding)
                    if binding.peer != *transfer.username
                        || binding.remote_path != *transfer.filename => {}
                _ => return Ok(Located::Found(found)),
            }
        }
        self.locate_finished(transfer, rows, bound)
    }

    /// Resolve an absolute staging path recorded on a song (`songs.local_path`,
    /// `album_files.local_path`) to a staged file in either folder. A path inside neither
    /// folder is `Err(StagingError::OutsideRoot)`.
    pub(crate) fn resolve_recorded_file(
        &self,
        recorded: &Path,
    ) -> Result<Option<StagedFile>, StagingError> {
        self.resolve_in_either(recorded, StagingRoot::resolve_file)
    }

    /// Resolve an album's recorded staging folder (`songs.local_path`) in either folder, never
    /// a staging folder itself.
    pub(crate) fn resolve_recorded_folder(
        &self,
        recorded: &Path,
    ) -> Result<Option<StagedFolder>, StagingError> {
        self.resolve_in_either(recorded, StagingRoot::resolve_folder)
    }

    fn resolve_in_either<T>(
        &self,
        recorded: &Path,
        resolve: impl Fn(&StagingRoot, &Path) -> Result<Option<T>, StagingError>,
    ) -> Result<Option<T>, StagingError> {
        let mut outside = None;
        for root in self.roots() {
            match resolve(root, recorded) {
                Err(err @ StagingError::OutsideRoot { .. }) => outside = Some(err),
                other => return other,
            }
        }
        match outside {
            Some(err) => Err(err),
            None => Ok(None),
        }
    }

    fn roots(&self) -> impl Iterator<Item = &StagingRoot> {
        std::iter::once(&self.downloads).chain(self.incomplete.iter())
    }

    fn accept(
        &self,
        root: &StagingRoot,
        path: &Path,
        expected_size: Option<u64>,
    ) -> Result<Option<StagedFile>, StagingError> {
        let found = match root.resolve_file(path) {
            Ok(found) => found,
            // A symlink or a folder where the file should be is not slskd's download.
            Err(StagingError::NotRegular { .. }) => None,
            Err(err) => return Err(err),
        };
        let Some(file) = found else {
            return Ok(None);
        };
        if let Some(size) = expected_size.filter(|size| *size > 0) {
            let len = fs::metadata(file.path())
                .map_err(|source| StagingError::Io {
                    op: "stat",
                    path: file.path().to_path_buf(),
                    source,
                })?
                .len();
            if len != size {
                return Ok(None);
            }
        }
        Ok(Some(file))
    }
}

/// A remote Soulseek path as slskd 0.26.2 maps it onto macOS: root stripped, split on `\` and
/// `/`, each segment sanitized.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SanitizedRemote {
    folders: Vec<String>,
    name: String,
}

impl SanitizedRemote {
    fn parse(raw: &str) -> Option<Self> {
        let stripped = strip_path_root(raw);
        let mut segments: Vec<String> = stripped
            .split(['\\', '/'])
            .filter(|segment| !segment.is_empty())
            .map(sanitize_segment)
            .collect();
        let name = segments.pop()?;
        Some(Self {
            folders: segments,
            name,
        })
    }
}

/// `FileSafety.StripPathRoot` (`FileSafety.cs:62-64`, `528-546`): a Windows drive root, a UNC
/// root, or a SoulseekQt `@@share` prefix of at least five letters or digits.
fn strip_path_root(raw: &str) -> &str {
    static ROOTS: OnceLock<Option<[Regex; 3]>> = OnceLock::new();
    let Some(patterns) = ROOTS.get_or_init(|| {
        Some([
            Regex::new(r"^[a-zA-Z]:[/\\]?").ok()?,
            Regex::new(r"^[/\\]{2}[^/\\]+[/\\]?").ok()?,
            Regex::new(r"^@@[a-zA-Z0-9]{5,}[/\\]?").ok()?,
        ])
    }) else {
        return raw;
    };
    let mut rest = raw;
    for pattern in patterns {
        if let Some(found) = pattern.find(rest) {
            rest = &rest[found.end()..];
        }
    }
    rest
}

/// `FileSafety.SanitizePathSegment` on macOS (`FileSafety.cs:430-480`): `\0`, `/` and `\` become
/// `_`, and a `.` or `..` segment becomes `_`. Case, Unicode form and length are kept.
fn sanitize_segment(segment: &str) -> String {
    if segment == "." || segment == ".." {
        return "_".to_string();
    }
    segment.replace(['\0', '/', '\\'], "_")
}

/// Files in `folder` named `<stem>_<15 or more digits><extension>` for `name`, with their tick
/// count. A missing folder has none.
fn collision_candidates(folder: &Path, name: &str) -> Result<Vec<(u128, PathBuf)>, StagingError> {
    let (stem, extension) = split_extension(name);
    let stem: String = stem.nfc().collect();
    let extension: String = extension.nfc().collect();
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => return Ok(Vec::new()),
        Err(source) => {
            return Err(StagingError::Io {
                op: "read_dir",
                path: folder.to_path_buf(),
                source,
            })
        }
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| StagingError::Io {
            op: "read_dir",
            path: folder.to_path_buf(),
            source,
        })?;
        let Some(entry_name) = entry
            .file_name()
            .to_str()
            .map(|n| n.nfc().collect::<String>())
        else {
            continue;
        };
        let Some(middle) = entry_name
            .strip_prefix(stem.as_str())
            .and_then(|rest| rest.strip_suffix(extension.as_str()))
            .and_then(|rest| rest.strip_prefix('_'))
        else {
            continue;
        };
        if middle.len() >= 15 && middle.bytes().all(|b| b.is_ascii_digit()) {
            if let Ok(ticks) = middle.parse::<u128>() {
                found.push((ticks, entry.path()));
            }
        }
    }
    Ok(found)
}

/// `Path.GetExtension` semantics: the extension starts at the last `.` of the name, unless that
/// dot is the first character.
fn split_extension(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(index) if index > 0 => name.split_at(index),
        _ => (name, ""),
    }
}

/// `true` when `file` was last written more than the stamp margin before `queued_at`. A download
/// that slskd shares with an earlier song's running transfer can end a moment before the later
/// song's queue time.
fn written_before(
    file: &StagedFile,
    queued_at: Option<DateTime<Utc>>,
) -> Result<bool, StagingError> {
    let Some(queued_at) = queued_at else {
        return Ok(false);
    };
    Ok(last_written(file.path())? + stamp_margin() < queued_at)
}

/// `true` when `binding` can name `file`, a candidate of `size`: the file has the size the
/// binding recorded and was last written no later than the stamp margin after the binding was
/// made. The engine binds a file after slskd wrote it, and nothing writes a staged file after
/// that, so the bound file was last written before `bound_at`.
fn names(
    file: &StagedFile,
    binding: &StagedBindingRecord,
    size: NonZeroU64,
) -> Result<bool, StagingError> {
    Ok(binding.size == size && last_written(file.path())? <= binding.bound_at + stamp_margin())
}

/// `true` when `row` ended more than the stamp margin before `queued_at`. A row with no `endedAt`
/// did not.
fn ended_before(row: &DownloadTransfer, queued_at: Option<DateTime<Utc>>) -> bool {
    match (row.ended_at.as_deref().and_then(parse_ended_at), queued_at) {
        (Some(ended), Some(queued_at)) => ended + stamp_margin() < queued_at,
        _ => false,
    }
}

/// slskd's `endedAt`, ISO 8601 UTC with `Z`.
fn parse_ended_at(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}
