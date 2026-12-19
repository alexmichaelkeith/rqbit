//! Session-wide file descriptor reuse for ordinary filesystem storage.
//! An entry owns the location of its handle in an ordered map. Reads touch
//! only that entry and the LRU index. No global lock is held during I/O.
use std::{
    collections::BTreeMap,
    fs::{File, Metadata, OpenOptions},
    io,
    num::NonZeroUsize,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::Arc,
    time::SystemTime,
};

use parking_lot::Mutex;

#[derive(Debug, Default)]
struct Index {
    sequence: u64,
    files: BTreeMap<u64, Arc<File>>,
}

#[derive(Debug)]
pub(crate) struct FileCache {
    capacity: NonZeroUsize,
    index: Mutex<Index>,
}

impl FileCache {
    pub(crate) fn new(capacity: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            index: Default::default(),
        })
    }

    fn insert(&self, file: Arc<File>) -> u64 {
        let (position, evicted) = {
            let mut index = self.index.lock();
            index.sequence += 1;
            let position = index.sequence;
            index.files.insert(position, file);
            let evicted = if index.files.len() > self.capacity.get() {
                index.files.pop_first()
            } else {
                None
            };
            (position, evicted)
        };
        // A final close can block. In-flight reads keep an Arc until done.
        drop(evicted);
        position
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.index.lock().files.len()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
    created: Option<SystemTime>,
}

impl Identity {
    fn of(metadata: Metadata) -> io::Result<Self> {
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected a regular payload file",
            ));
        }
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            created: metadata.created().ok(),
        })
    }
}

#[derive(Debug)]
pub(super) struct Entry {
    cache: Arc<FileCache>,
    position: Mutex<u64>,
    identity: Identity,
}

impl Entry {
    pub(super) fn new(cache: &Arc<FileCache>, file: File) -> io::Result<Self> {
        let identity = Identity::of(file.metadata()?)?;
        let position = cache.insert(Arc::new(file));
        Ok(Self {
            cache: cache.clone(),
            position: Mutex::new(position),
            identity,
        })
    }

    pub(super) fn get(&self, path: &Path) -> io::Result<Arc<File>> {
        let mut position = self.position.lock();
        {
            let mut index = self.cache.index.lock();
            if let Some(file) = index.files.remove(&*position) {
                index.sequence += 1;
                *position = index.sequence;
                index.files.insert(*position, file.clone());
                return Ok(file);
            }
        }
        // No create or truncate on a cache miss. Refuse a symlink, new
        // inode or special file before performing any payload read/write.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
            .open(path)?;
        if self.identity != Identity::of(file.metadata()?)? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "payload file was replaced",
            ));
        }
        let file = Arc::new(file);
        *position = self.cache.insert(file.clone());
        Ok(file)
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        let file = self
            .cache
            .index
            .lock()
            .files
            .remove(self.position.get_mut());
        drop(file);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{FileExt, symlink},
    };

    #[test]
    fn file_cache_evicts_least_used_keeps_active_reads_and_rejects_substitution()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = FileCache::new(NonZeroUsize::new(2).unwrap());
        let add = |name: &str| -> io::Result<_> {
            let path = dir.path().join(name);
            fs::write(&path, name)?;
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            Ok((path, Entry::new(&cache, file)?))
        };
        let (a, first) = add("a")?;
        let (b, second) = add("b")?;
        let held = second.get(&b)?;
        let _ = first.get(&a)?;
        let (_, third) = add("c")?;
        assert_eq!(cache.len(), 2);
        assert_eq!(Arc::strong_count(&held), 1);
        assert!(
            cache
                .index
                .lock()
                .files
                .contains_key(&*first.position.lock())
        );
        fs::rename(&b, dir.path().join("original"))?;
        fs::write(&b, b"replacement")?;
        assert_eq!(
            second.get(&b).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let mut byte = [0];
        held.read_exact_at(&mut byte, 0)?;
        assert_eq!(byte, [b'b']);
        fs::remove_file(&b)?;
        symlink(dir.path().join("original"), &b)?;
        assert!(second.get(&b).is_err());
        drop((first, second, third));
        assert_eq!(cache.len(), 0);
        Ok(())
    }
}
