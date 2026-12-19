//! Move only the files owned by a torrent. Stage every destination with
//! no-clobber semantics, commit the layout, then retire the old names.
use std::{
    collections::BTreeMap,
    fs::{self, File, Metadata, OpenOptions},
    io,
    path::{Component, Path, PathBuf},
    sync::{Arc, OnceLock},
};

use crate::{
    ManagedTorrent, ManagedTorrentState, Session, TorrentMetadata,
    storage::filesystem::{FilesystemStorage, opened_file::OpenedFile},
};

pub(crate) type Renames = BTreeMap<usize, PathBuf>;

/// Preserve borrowed paths returned by ManagedTorrent::output_folder across
/// moves. Each successful change of root adds one immutable path.
#[derive(Default)]
pub(crate) struct Folder {
    path: PathBuf,
    next: OnceLock<Box<Folder>>,
}

impl Folder {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            next: OnceLock::new(),
        }
    }
    fn latest(&self) -> &Self {
        let mut entry = self;
        while let Some(next) = entry.next.get() {
            entry = next;
        }
        entry
    }
    pub(crate) fn path(&self) -> &Path {
        &self.latest().path
    }
    fn publish(&self, path: PathBuf) {
        let current = self.latest();
        if path != current.path {
            current.next.get_or_init(|| Box::new(Self::new(path)));
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageEditError {
    #[error("Wait for initialization or verification to finish")]
    Busy,
    #[error("This session no longer manages the torrent")]
    Missing,
    #[error("This operation requires filesystem storage")]
    Unsupported,
    #[error("A file index must refer to a payload file")]
    InvalidFile,
    #[error("Choose a nonempty relative path without dot components or symlinks")]
    InvalidPath,
    #[error("A destination already exists")]
    Conflict,
    #[error("The source was replaced or modified")]
    Changed,
    #[error("Could not move the payload")]
    Io(#[source] io::Error),
    #[error("Could not pause or resume the torrent")]
    State(#[source] anyhow::Error),
    #[error("Could not save the new location. Both copies were kept")]
    Persistence(#[source] anyhow::Error),
    #[error("New location saved. Some original files remain")]
    Cleanup,
    #[error("The storage operation was interrupted")]
    Interrupted,
}

impl From<io::Error> for StorageEditError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::AlreadyExists {
            Self::Conflict
        } else {
            Self::Io(e)
        }
    }
}

type Result<T> = std::result::Result<T, StorageEditError>;

pub(crate) fn validate_relative(path: &Path) -> Result<()> {
    let raw = path.to_str().ok_or(StorageEditError::InvalidPath)?;
    if raw.is_empty()
        || raw.contains(['\0', ':'])
        || raw.split(['/', '\\']).any(|s| matches!(s, "" | "." | ".."))
        || path
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(StorageEditError::InvalidPath);
    }
    #[cfg(not(windows))]
    if raw.contains('\\') {
        return Err(StorageEditError::InvalidPath);
    }
    Ok(())
}

pub(crate) fn validate_renames(metadata: &TorrentMetadata, names: &Renames) -> Result<()> {
    for (&id, path) in names {
        if metadata.file_infos.get(id).is_none_or(|f| f.attrs.padding) {
            return Err(StorageEditError::InvalidFile);
        }
        validate_relative(path)?;
    }
    let mut seen = std::collections::HashSet::new();
    for (idx, file) in metadata
        .file_infos
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.attrs.padding)
    {
        if !seen.insert(names.get(&idx).unwrap_or(&file.relative_filename)) {
            return Err(StorageEditError::Conflict);
        }
    }
    Ok(())
}

fn prepare_parent(root: &Path, relative: &Path) -> Result<PathBuf> {
    validate_relative(relative)?;
    let mut parent = root.to_owned();
    for component in relative
        .parent()
        .ok_or(StorageEditError::InvalidPath)?
        .components()
    {
        parent.push(component);
        match fs::create_dir(&parent) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(&parent)?.is_dir() {
                    return Err(StorageEditError::InvalidPath);
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(root.join(relative))
}

#[cfg(unix)]
fn same_file(a: &Metadata, b: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}
#[cfg(not(unix))]
fn same_file(a: &Metadata, b: &Metadata) -> bool {
    a.created().ok() == b.created().ok()
        && a.modified().ok() == b.modified().ok()
        && a.len() == b.len()
}

fn unchanged(path: &Path, expected: &Metadata) -> bool {
    fs::symlink_metadata(path).is_ok_and(|actual| {
        actual.is_file()
            && same_file(&actual, expected)
            && actual.len() == expected.len()
            && actual.modified().ok() == expected.modified().ok()
    })
}

struct StagedFile {
    source: PathBuf,
    destination: PathBuf,
    before: Metadata,
    after: Metadata,
}
#[derive(Default)]
struct Transaction {
    staged: Vec<StagedFile>,
    installed: bool,
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.installed {
            return;
        }
        for file in &self.staged {
            if unchanged(&file.destination, &file.after) {
                let _ = fs::remove_file(&file.destination);
            }
        }
    }
}

impl Transaction {
    fn stage(&mut self, source: PathBuf, destination: &Path, original: File) -> Result<File> {
        let before = original.metadata()?;
        if !unchanged(&source, &before) {
            return Err(StorageEditError::Changed);
        }
        let file = match fs::hard_link(&source, destination) {
            Ok(()) => {
                if !unchanged(destination, &before) {
                    return Err(StorageEditError::Changed);
                }
                original
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::CrossesDevices
                        | io::ErrorKind::Unsupported
                        | io::ErrorKind::PermissionDenied
                ) =>
            {
                let mut target = OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(destination)?;
                let mut copy = || -> io::Result<()> {
                    let mut input = File::open(&source)?;
                    if !same_file(&input.metadata()?, &before)
                        || io::copy(&mut input, &mut target)? != before.len()
                    {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    target.set_permissions(before.permissions())?;
                    target.sync_all()
                };
                if let Err(err) = copy() {
                    if target.metadata().is_ok_and(|m| unchanged(destination, &m)) {
                        let _ = fs::remove_file(destination);
                    }
                    return Err(err.into());
                }
                target
            }
            Err(err) => return Err(err.into()),
        };
        let after = file.metadata()?;
        self.staged.push(StagedFile {
            source,
            destination: destination.to_owned(),
            before,
            after,
        });
        Ok(file)
    }

    fn validate(&self) -> Result<()> {
        if self
            .staged
            .iter()
            .all(|f| unchanged(&f.source, &f.before) && unchanged(&f.destination, &f.after))
        {
            Ok(())
        } else {
            Err(StorageEditError::Changed)
        }
    }

    fn cleanup(&self, shared: &std::collections::HashSet<PathBuf>) -> Result<()> {
        let mut failed = false;
        for f in &self.staged {
            if shared.contains(&f.source) {
                continue;
            }
            if !unchanged(&f.source, &f.before)
                || !unchanged(&f.destination, &f.after)
                || fs::remove_file(&f.source).is_err()
            {
                failed = true;
            }
        }
        if failed {
            Err(StorageEditError::Cleanup)
        } else {
            Ok(())
        }
    }
}

impl ManagedTorrent {
    /// The current physical file path, independent of the immutable metainfo
    /// name used for peer identities and web seed URLs.
    pub fn file_path(&self, index: usize) -> Option<PathBuf> {
        let metadata = self.metadata.load();
        let file = metadata.as_ref()?.file_infos.get(index)?;
        if file.attrs.padding {
            return None;
        }
        Some(self.shared.file_path(index, file))
    }

    fn install_location(&self, root: PathBuf, names: Renames) -> Result<Transaction> {
        let metadata = self.metadata.load_full().ok_or(StorageEditError::Busy)?;
        validate_renames(&metadata, &names)?;
        let old_root = self.output_folder();
        let old_names = self.shared.renames.read().clone();
        #[cfg(unix)]
        let file_cache = self.with_state(|state| {
            let ManagedTorrentState::Paused(paused) = state else {
                return Err(StorageEditError::Busy);
            };
            let fs = paused
                .files
                .filesystem()
                .ok_or(StorageEditError::Unsupported)?;
            Ok(fs.file_cache.clone())
        })?;
        fs::create_dir_all(&root)?;
        if !fs::symlink_metadata(&root)?.is_dir() {
            return Err(StorageEditError::InvalidPath);
        }
        let mut transaction = Transaction::default();
        let mut opened_files = Vec::with_capacity(metadata.file_infos.len());
        for (idx, info) in metadata.file_infos.iter().enumerate() {
            if info.attrs.padding {
                opened_files.push(OpenedFile::new_dummy());
                continue;
            }
            // Clone just the current source. Collecting all descriptors up
            // front would defeat the session cache on large directory moves.
            let file = self.with_state(|state| -> Result<File> {
                let ManagedTorrentState::Paused(paused) = state else {
                    return Err(StorageEditError::Busy);
                };
                let fs = paused
                    .files
                    .filesystem()
                    .ok_or(StorageEditError::Unsupported)?;
                let original = fs
                    .opened_files
                    .get(idx)
                    .ok_or(StorageEditError::InvalidFile)?;
                let file = original
                    .lock_read()
                    .map_err(|_| StorageEditError::Changed)?;
                Ok(file.try_clone()?)
            })?;
            let old = old_names.get(&idx).unwrap_or(&info.relative_filename);
            let new = names.get(&idx).unwrap_or(&info.relative_filename);
            let src = old_root.join(old);
            let dest = root.join(new);
            let file = if src != dest {
                // Never follow a substituted source directory during cleanup.
                checked_source(old_root, old)?;
                prepare_parent(&root, new)?;
                transaction.stage(src, &dest, file)?
            } else {
                file
            };
            opened_files.push(OpenedFile::new(
                dest,
                file,
                #[cfg(unix)]
                file_cache.as_ref(),
            )?);
        }
        transaction.validate()?;
        let mut state = self.locked.write();
        let ManagedTorrentState::Paused(paused) = &mut state.state else {
            return Err(StorageEditError::Busy);
        };
        *paused
            .files
            .filesystem_mut()
            .ok_or(StorageEditError::Unsupported)? = FilesystemStorage {
            #[cfg(unix)]
            file_cache,
            output_folder: root.clone(),
            opened_files,
            renames: names.clone(),
        };
        let mut renames = self.shared.renames.write();
        self.shared.options.output_folder.publish(root);
        *renames = names;
        drop(renames);
        self.shared.verified_resume.lock().take();
        transaction.installed = true;
        Ok(transaction)
    }
}

fn checked_source(root: &Path, relative: &Path) -> Result<()> {
    validate_relative(relative)?;
    let mut parent = root.to_owned();
    for component in relative
        .parent()
        .ok_or(StorageEditError::InvalidPath)?
        .components()
    {
        parent.push(component);
        if !fs::symlink_metadata(&parent)?.is_dir() {
            return Err(StorageEditError::InvalidPath);
        }
    }
    Ok(())
}

impl crate::torrent_state::ManagedTorrentShared {
    pub(crate) fn file_path(&self, index: usize, file: &crate::file_info::FileInfo) -> PathBuf {
        let names = self.renames.read();
        self.options
            .output_folder
            .path()
            .join(names.get(&index).unwrap_or(&file.relative_filename))
    }
}

enum Edit {
    Finish,
    Move(PathBuf),
    Rename(usize, PathBuf),
}

impl Session {
    /// Change the root directory while preserving the handle and selection.
    /// An absolute target is required. Existing destination files are refused.
    pub async fn move_storage(
        self: &Arc<Self>,
        torrent: &Arc<ManagedTorrent>,
        destination: PathBuf,
    ) -> Result<()> {
        if !destination.is_absolute()
            || destination.to_str().is_none()
            || destination
                .components()
                .any(|part| part == Component::ParentDir)
        {
            return Err(StorageEditError::InvalidPath);
        }
        self.edit_storage(torrent, Edit::Move(destination)).await
    }

    /// Change one relative disk path without changing the original info dictionary.
    pub async fn rename_file(
        self: &Arc<Self>,
        torrent: &Arc<ManagedTorrent>,
        index: usize,
        new_relative: PathBuf,
    ) -> Result<()> {
        validate_relative(&new_relative)?;
        self.edit_storage(torrent, Edit::Rename(index, new_relative))
            .await
    }

    pub(super) async fn finish_download(
        self: &Arc<Self>,
        handle: &Arc<ManagedTorrent>,
    ) -> Result<()> {
        self.edit_storage(handle, Edit::Finish).await
    }

    async fn edit_storage(
        self: &Arc<Self>,
        torrent: &Arc<ManagedTorrent>,
        edit: Edit,
    ) -> Result<()> {
        let session = self.clone();
        let handle = torrent.clone();
        // Cancellation of an HTTP request cannot interrupt the commit/cleanup
        // sequence and leave an originally active torrent paused.
        tokio::spawn(async move {
            let _operation = handle.shared.storage_edit.lock().await;
            if !session
                .get(handle.id().into())
                .is_some_and(|h| Arc::ptr_eq(&h, &handle))
                || session.activity.closing()
            {
                return Err(StorageEditError::Missing);
            }
            let mut root = handle.output_folder().to_owned();
            let mut names = handle.shared.renames.read().clone();
            let moving = !matches!(&edit, Edit::Rename(..));
            match edit {
                Edit::Finish => {
                    let Some(destination) = handle.pending_output_folder() else {
                        return Ok(());
                    };
                    if !handle
                        .with_chunk_tracker(|c| c.is_finished() && c.get_hns().selected_bytes > 0)
                        .unwrap_or_default()
                    {
                        return Ok(());
                    }
                    root = destination;
                }
                Edit::Move(target) => {
                    if root == target {
                        return Ok(());
                    }
                    root = target;
                }
                Edit::Rename(idx, name) => {
                    let original = handle.metadata.load_full().ok_or(StorageEditError::Busy)?;
                    let file = original
                        .file_infos
                        .get(idx)
                        .filter(|f| !f.attrs.padding)
                        .ok_or(StorageEditError::InvalidFile)?;
                    if names.get(&idx).unwrap_or(&file.relative_filename) == &name {
                        return Ok(());
                    }
                    if file.relative_filename == name {
                        names.remove(&idx);
                    } else {
                        names.insert(idx, name);
                    }
                }
            }
            let resume = {
                let state = handle.locked.read();
                if !matches!(
                    state.state,
                    ManagedTorrentState::Live(_) | ManagedTorrentState::Paused(_)
                ) {
                    return Err(StorageEditError::Busy);
                }
                !state.paused
            };
            if resume {
                handle.pause().await.map_err(StorageEditError::State)?;
            }
            let transaction = handle
                .shared
                .spawner
                .block_in_place_with_semaphore(|| handle.install_location(root, names))
                .await;
            if moving && transaction.is_ok() {
                handle.shared.staging.installed();
            }
            let restart = if resume && !session.activity.closing() {
                handle.start(false)
            } else {
                Ok(())
            };
            let transaction = transaction?;
            restart.map_err(StorageEditError::State)?;
            if let Some(store) = &session.persistence {
                store
                    .update_metadata(handle.id(), &handle)
                    .await
                    .map_err(StorageEditError::Persistence)?;
            }
            // Keep names used by another managed torrent (cross-seeding).
            let others = session.with_torrents(|it| {
                it.filter(|(id, _)| *id != handle.id())
                    .map(|(_, t)| t.clone())
                    .collect::<Vec<_>>()
            });
            let shared = others
                .iter()
                .flat_map(|other| {
                    let count = other
                        .metadata
                        .load()
                        .as_ref()
                        .map_or(0, |m| m.file_infos.len());
                    (0..count).filter_map(move |idx| other.file_path(idx))
                })
                .collect();
            handle
                .shared
                .spawner
                .block_in_place_with_semaphore(|| transaction.cleanup(&shared))
                .await
        })
        .await
        .map_err(|_| StorageEditError::Interrupted)?
    }

    pub(crate) fn storage_subfolder(&self, relative: &Path) -> Result<PathBuf> {
        validate_relative(relative)?;
        let root = fs::canonicalize(&self.output_folder)?;
        let target = prepare_parent(&root, &relative.join("payload"))?;
        Ok(target
            .parent()
            .ok_or(StorageEditError::InvalidPath)?
            .to_owned())
    }
}
