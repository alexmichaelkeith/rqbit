use std::{
    fs::OpenOptions,
    io::IoSlice,
    path::{Path, PathBuf},
};

use anyhow::Context;
use tracing::warn;

use crate::{
    storage::{StorageFactoryExt, filesystem::opened_file::OurFileExt},
    torrent_state::{ManagedTorrentShared, TorrentMetadata},
};

use crate::storage::{StorageFactory, TorrentStorage};

use super::opened_file::OpenedFile;

#[derive(Default, Clone, Copy)]
pub struct FilesystemStorageFactory {}

impl StorageFactory for FilesystemStorageFactory {
    type Storage = FilesystemStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<FilesystemStorage> {
        Ok(FilesystemStorage {
            #[cfg(unix)]
            file_cache: if shared
                .storage_factory
                .is_type_id(std::any::TypeId::of::<FilesystemStorageFactory>())
            {
                shared.session.upgrade().and_then(|s| s.file_cache.clone())
            } else {
                None // mmap and custom storage retain their own handle semantics
            },
            output_folder: shared.options.output_folder.path().to_owned(),
            renames: shared.renames.read().clone(),
            opened_files: Default::default(),
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.boxed()
    }
}

pub struct FilesystemStorage {
    #[cfg(unix)]
    pub(crate) file_cache: Option<std::sync::Arc<super::cache::FileCache>>,
    pub(crate) output_folder: PathBuf,
    pub(crate) renames: crate::session::relocate::Renames,
    pub(crate) opened_files: Vec<OpenedFile>,
}

impl FilesystemStorage {
    #[allow(dead_code)]
    pub(crate) fn take_fs(&self) -> anyhow::Result<Self> {
        Ok(Self {
            opened_files: self
                .opened_files
                .iter()
                .map(|f| f.take_clone())
                .collect::<anyhow::Result<Vec<_>>>()?,
            #[cfg(unix)]
            file_cache: self.file_cache.clone(),
            output_folder: self.output_folder.clone(),
            renames: self.renames.clone(),
        })
    }
}

impl TorrentStorage for FilesystemStorage {
    fn filesystem(&self) -> Option<&FilesystemStorage> {
        Some(self)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.opened_files
            .get(file_id)
            .context("no such file")?
            .lock_read()?
            .pread_exact(offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let of = self.opened_files.get(file_id).context("no such file")?;
        #[cfg(windows)]
        return of.try_mark_sparse()?.pwrite_all(offset, buf);
        #[cfg(not(windows))]
        return of.lock_read()?.pwrite_all(offset, buf);
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        let of = self.opened_files.get(file_id).context("no such file")?;
        #[cfg(windows)]
        return of.try_mark_sparse()?.pwrite_all_vectored(offset, bufs);
        #[cfg(not(windows))]
        return of.lock_read()?.pwrite_all_vectored(offset, bufs);
    }

    fn remove_file(&self, _file_id: usize, filename: &Path) -> anyhow::Result<()> {
        Ok(std::fs::remove_file(self.output_folder.join(filename))?)
    }

    fn preallocate_file(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        let file = self
            .opened_files
            .get(file_id)
            .context("no such file")?
            .lock_read()?;
        super::preallocate::reserve(&file, length).context("could not allocate disk space")
    }

    fn ensure_file_length(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        let f = &self.opened_files.get(file_id).context("no such file")?;
        #[cfg(windows)]
        f.try_mark_sparse()?;
        let file = f.lock_read()?;
        // ftruncate can update ctime even when the size is unchanged.
        if file.metadata()?.len() != len {
            file.set_len(len)?;
        }
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            opened_files: self
                .opened_files
                .iter()
                .map(|f| f.take_clone())
                .collect::<anyhow::Result<Vec<_>>>()?,
            #[cfg(unix)]
            file_cache: self.file_cache.clone(),
            output_folder: self.output_folder.clone(),
            renames: self.renames.clone(),
        }))
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        let path = self.output_folder.join(path);
        if !path.is_dir() {
            anyhow::bail!("cannot remove dir: {path:?} is not a directory")
        }
        if std::fs::read_dir(&path)?.count() == 0 {
            std::fs::remove_dir(&path).with_context(|| format!("error removing {path:?}"))
        } else {
            warn!("did not remove {path:?} as it was not empty");
            Ok(())
        }
    }

    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.open_payload(metadata, shared.options.allow_overwrite)
    }

    fn reopen_for_recheck(
        &self,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let mut reopened = Self {
            opened_files: Default::default(),
            #[cfg(unix)]
            file_cache: self.file_cache.clone(),
            output_folder: self.output_folder.clone(),
            renames: self.renames.clone(),
        };
        reopened.open_payload(metadata, true)?;
        Ok(Box::new(reopened))
    }
}

impl FilesystemStorage {
    fn open_payload(
        &mut self,
        metadata: &TorrentMetadata,
        allow_overwrite: bool,
    ) -> anyhow::Result<()> {
        let mut files = Vec::<OpenedFile>::new();
        for (idx, file_details) in metadata.file_infos.iter().enumerate() {
            let mut full_path = self.output_folder.clone();
            let relative_path = self
                .renames
                .get(&idx)
                .unwrap_or(&file_details.relative_filename);
            full_path.push(relative_path);

            if file_details.attrs.padding {
                files.push(OpenedFile::new_dummy());
                continue;
            };
            std::fs::create_dir_all(full_path.parent().context("bug: no parent")?)?;
            let f = if allow_overwrite {
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&full_path)
                    .with_context(|| format!("error opening {full_path:?} in read/write mode"))?
            } else {
                // create_new does not seem to work with read(true), so calling this twice.
                OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&full_path)
                    .with_context(|| {
                        format!(
                            "error creating a new file (because allow_overwrite = false) {:?}",
                            full_path
                        )
                    })?;
                OpenOptions::new().read(true).write(true).open(&full_path)?
            };
            files.push(OpenedFile::new(
                full_path,
                f,
                #[cfg(unix)]
                self.file_cache.as_ref(),
            )?);
        }

        self.opened_files = files;
        Ok(())
    }
}
