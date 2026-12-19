//! Cache only ranges that have reached the underlying storage. A piece
//! can span files and be evicted between successive block writes.
mod pool;
use pool::Cache;
pub use pool::{SharedWriteCache, WriteCacheStats};

use anyhow::Context;
use librqbit_core::lengths::{Lengths, ValidPieceIndex};
use parking_lot::RwLock;

use crate::{
    FileInfos, ManagedTorrentShared,
    storage::{StorageFactory, StorageFactoryExt, TorrentStorage},
    torrent_state::TorrentMetadata,
};

#[derive(Clone, Copy)]
pub struct WriteThroughCacheStorageFactory<U> {
    max_cache_bytes: u64,
    underlying: U,
}

impl<U> WriteThroughCacheStorageFactory<U> {
    pub fn new(max_cache_bytes: u64, underlying: U) -> Self {
        Self {
            max_cache_bytes,
            underlying,
        }
    }
}

impl<U: StorageFactory + Clone> StorageFactory for WriteThroughCacheStorageFactory<U> {
    type Storage = WriteThroughCacheStorage<U::Storage>;

    fn create(
        &self,
        shared: &crate::ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let lengths = metadata.info.lengths();
        let lru = RwLock::new(new_cache(self.max_cache_bytes, lengths));
        Ok(WriteThroughCacheStorage {
            lru,
            underlying: self.underlying.create(shared, metadata)?,
            lengths: *metadata.info.lengths(),
            file_infos: metadata.file_infos.clone(),
        })
    }

    fn is_type_id(&self, type_id: std::any::TypeId) -> bool {
        self.underlying.is_type_id(type_id)
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.clone().boxed()
    }
}

struct CachedPiece {
    data: Box<[u8]>,
    // Sorted, disjoint half-open ranges. Adjacent writes are coalesced.
    valid: Vec<std::ops::Range<usize>>,
}

impl CachedPiece {
    fn new(size: usize) -> Self {
        Self {
            data: vec![0; size].into_boxed_slice(),
            valid: Vec::new(),
        }
    }

    fn put(&mut self, offset: usize, data: &[u8]) {
        let end = offset + data.len();
        self.data[offset..end].copy_from_slice(data);
        let first = self.valid.partition_point(|r| r.end < offset);
        let after = self.valid.partition_point(|r| r.start <= end);
        let span = if first == after {
            offset..end
        } else {
            self.valid[first].start.min(offset)..self.valid[after - 1].end.max(end)
        };
        self.valid.splice(first..after, [span]);
    }

    fn get(&self, offset: usize, len: usize) -> Option<&[u8]> {
        let first = self.valid.partition_point(|r| r.end <= offset);
        let range = self.valid.get(first)?;
        (range.start <= offset && offset + len <= range.end)
            .then(|| &self.data[offset..offset + len])
    }
}

fn new_cache(budget: u64, lengths: &Lengths) -> Option<Cache> {
    SharedWriteCache::new(budget).open(lengths)
}

#[derive(Clone)]
struct SharedFactory<U> {
    pool: SharedWriteCache,
    underlying: U,
}

impl SharedWriteCache {
    /// Use one payload budget across all storage instances created by this
    /// factory or its clones. Pass the boxed result as default_storage_factory.
    pub fn wrap<U: StorageFactory + Clone>(
        &self,
        underlying: U,
    ) -> impl StorageFactory<Storage = WriteThroughCacheStorage<U::Storage>> + Clone + use<U> {
        SharedFactory {
            pool: self.clone(),
            underlying,
        }
    }
}

impl<U: StorageFactory + Clone> StorageFactory for SharedFactory<U> {
    type Storage = WriteThroughCacheStorage<U::Storage>;
    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(WriteThroughCacheStorage {
            lru: RwLock::new(self.pool.open(metadata.lengths())),
            underlying: self.underlying.create(shared, metadata)?,
            lengths: *metadata.lengths(),
            file_infos: metadata.file_infos.clone(),
        })
    }
    fn is_type_id(&self, type_id: std::any::TypeId) -> bool {
        self.underlying.is_type_id(type_id)
    }
    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.clone().boxed()
    }
}

pub struct WriteThroughCacheStorage<U> {
    lru: RwLock<Option<Cache>>,
    lengths: Lengths,
    file_infos: FileInfos,
    underlying: U,
}

impl<U> WriteThroughCacheStorage<U> {
    fn file_base(&self, file_id: usize, offset: u64, len: usize) -> anyhow::Result<u64> {
        let file = self.file_infos.get(file_id).context("invalid file")?;
        let end = offset
            .checked_add(len.try_into()?)
            .context("invalid offset")?;
        anyhow::ensure!(end <= file.len, "operation extends past end of file");
        Ok(file.offset_in_torrent)
    }

    fn invalidate(&self, file_id: usize) {
        if let Some(file) = self.file_infos.get(file_id)
            && let Some(cache) = self.lru.write().as_mut()
        {
            cache.invalidate(&file.piece_range);
        }
    }
}

impl<U: TorrentStorage> TorrentStorage for WriteThroughCacheStorage<U> {
    fn filesystem(&self) -> Option<&crate::storage::filesystem::FilesystemStorage> {
        self.underlying.filesystem()
    }

    fn filesystem_mut(&mut self) -> Option<&mut crate::storage::filesystem::FilesystemStorage> {
        if let Some(cache) = self.lru.get_mut().as_mut() {
            cache.clear();
        }
        self.underlying.filesystem_mut()
    }

    fn pread_exact(
        &self,
        file_id: usize,
        mut offset: u64,
        mut buf: &mut [u8],
    ) -> anyhow::Result<()> {
        let base = self.file_base(file_id, offset, buf.len())?;
        while !buf.is_empty() {
            let current = self
                .lengths
                .compute_current_piece(offset, base)
                .context("invalid piece")?;
            let n = buf.len().min(current.piece_remaining as usize);
            let (part, tail) = buf.split_at_mut(n);
            let hit =
                self.lru.read().as_ref().is_some_and(|cache| {
                    cache.read(current.id, current.piece_offset as usize, part)
                });
            if !hit {
                // No cache lock during a disk read. Never fill a hole from
                // a potentially stale read racing a subsequent write.
                self.underlying.pread_exact(file_id, offset, part)?;
            }
            offset += n as u64;
            buf = tail;
        }
        Ok(())
    }

    fn pwrite_all(&self, file_id: usize, mut offset: u64, mut buf: &[u8]) -> anyhow::Result<()> {
        let base = self.file_base(file_id, offset, buf.len())?;
        while !buf.is_empty() {
            let current = self
                .lengths
                .compute_current_piece(offset, base)
                .context("invalid piece")?;
            let n = buf.len().min(current.piece_remaining as usize);
            let (part, tail) = buf.split_at(n);
            let mut guard = self.lru.write();
            let Some(cache) = guard.as_mut() else {
                drop(guard);
                return self.underlying.pwrite_all(file_id, offset, buf);
            };
            if let Err(error) = self.underlying.pwrite_all(file_id, offset, part) {
                // The underlying writer may have changed a prefix.
                cache.remove(current.id);
                return Err(error);
            }
            cache.write(
                current.id,
                self.lengths.piece_length(current.id) as usize,
                current.piece_offset as usize,
                part,
            );
            offset += n as u64;
            buf = tail;
        }
        Ok(())
    }

    fn remove_file(&self, file_id: usize, filename: &std::path::Path) -> anyhow::Result<()> {
        self.invalidate(file_id);
        self.underlying.remove_file(file_id, filename)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.invalidate(file_id);
        self.underlying.ensure_file_length(file_id, length)
    }

    fn preallocate_file(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.invalidate(file_id);
        self.underlying.preallocate_file(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let mut guard = self.lru.write();
        let underlying = self.underlying.take()?;
        Ok(Box::new(WriteThroughCacheStorage {
            lru: RwLock::new(guard.take()),
            underlying,
            lengths: self.lengths,
            file_infos: self.file_infos.clone(),
        }))
    }

    fn reopen_for_recheck(
        &self,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Box<dyn TorrentStorage>> {
        // A force recheck must read storage, including previously cached bytes.
        let mut guard = self.lru.write();
        let underlying = self.underlying.reopen_for_recheck(metadata)?;
        let cold = guard.take();
        if let Some(cache) = &cold {
            cache.clear();
        }
        Ok(Box::new(WriteThroughCacheStorage {
            lru: RwLock::new(cold),
            underlying,
            lengths: self.lengths,
            file_infos: self.file_infos.clone(),
        }))
    }

    fn remove_directory_if_empty(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.underlying.remove_directory_if_empty(path)
    }

    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.underlying.init(shared, metadata)
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.underlying.on_piece_completed(piece_index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::test_util::{
        NUM_PIECES, PIECE_LEN, Probe, assert_forwards_defaults, lengths,
    };

    #[test]
    fn test_the_defaulted_methods_reach_the_underlying_storage() {
        let storage = WriteThroughCacheStorage {
            lru: RwLock::new(new_cache(u64::from(PIECE_LEN), &lengths())),
            lengths: lengths(),
            file_infos: vec![crate::file_info::FileInfo {
                relative_filename: "test.dat".into(),
                offset_in_torrent: 0,
                len: PIECE_LEN as u64 * NUM_PIECES as u64,
                piece_range: 0..NUM_PIECES,
                attrs: Default::default(),
            }],
            underlying: Probe::default(),
        };
        assert_forwards_defaults(&storage, &storage.underlying);
    }
    use crate::storage::filesystem::OurFileExt;
    use std::{
        fs::File,
        path::Path,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    struct Disk {
        file: File,
        reads: AtomicUsize,
        fail: AtomicBool,
    }

    impl TorrentStorage for Disk {
        fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
            Ok(())
        }
        fn pread_exact(&self, _: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.file.pread_exact(offset, buf)
        }
        fn pwrite_all(&self, _: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
            if self.fail.swap(false, Ordering::Relaxed) {
                self.file.pwrite_all(offset, &buf[..1])?;
                anyhow::bail!("injected partial write");
            }
            self.file.pwrite_all(offset, buf)
        }
        fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn ensure_file_length(&self, _: usize, len: u64) -> anyhow::Result<()> {
            Ok(self.file.set_len(len)?)
        }
        fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
            Ok(Box::new(Self {
                file: self.file.try_clone()?,
                reads: Default::default(),
                fail: Default::default(),
            }))
        }
    }

    fn fixture() -> anyhow::Result<WriteThroughCacheStorage<Disk>> {
        let file = tempfile::tempfile()?;
        file.pwrite_all(0, &vec![b'.'; usize::try_from(lengths().total_length())?])?;
        Ok(WriteThroughCacheStorage {
            lru: RwLock::new(new_cache(u64::from(PIECE_LEN), &lengths())),
            lengths: lengths(),
            file_infos: vec![crate::file_info::FileInfo {
                relative_filename: "file".into(),
                offset_in_torrent: 0,
                len: lengths().total_length(),
                piece_range: 0..NUM_PIECES,
                attrs: Default::default(),
            }],
            underlying: Disk {
                file,
                reads: Default::default(),
                fail: Default::default(),
            },
        })
    }

    #[test]
    fn write_through_cache_partial_rewrite_after_eviction_never_serves_zero_filled_holes()
    -> anyhow::Result<()> {
        let cache = fixture()?;
        cache.pwrite_all(0, 0, b"first")?;
        cache.pwrite_all(0, PIECE_LEN.into(), b"evict")?;
        cache.pwrite_all(0, 7, b"last")?;
        let mut first = [0; 11];
        cache.pread_exact(0, 0, &mut first)?;
        assert_eq!(&first, b"first..last");
        assert_eq!(cache.underlying.reads.load(Ordering::Relaxed), 1);
        // A disk miss outside a known span must not destroy a valid hit.
        cache.pread_exact(0, 7, &mut first[..4])?;
        assert_eq!(&first[..4], b"last");
        assert_eq!(cache.underlying.reads.load(Ordering::Relaxed), 1);
        cache.pwrite_all(0, 0, b"first")?;
        cache.pwrite_all(0, 4, b"t--l")?;
        cache.pread_exact(0, 0, &mut first)?;
        assert_eq!(&first, b"first--last");
        assert_eq!(cache.underlying.reads.load(Ordering::Relaxed), 1);
        let mut all = vec![0; PIECE_LEN as usize];
        cache.pread_exact(0, 0, &mut all)?;
        let mut actual = vec![0; all.len()];
        cache.underlying.file.pread_exact(0, &mut actual)?;
        assert_eq!(all, actual);
        Ok(())
    }

    #[test]
    fn write_through_cache_invalidates_failed_writes_and_rechecks_from_disk() -> anyhow::Result<()>
    {
        let cache = fixture()?;
        let mut bytes = [0; 4];
        cache.pwrite_all(0, 0, b"abcd")?;
        cache.underlying.fail.store(true, Ordering::Relaxed);
        assert!(cache.pwrite_all(0, 0, b"more").is_err());
        cache.pread_exact(0, 0, &mut bytes)?;
        assert_eq!(&bytes, b"mbcd");
        cache.pwrite_all(0, 0, b"safe")?;
        cache.underlying.file.pwrite_all(0, b"disk")?;
        let (_, meta) = TorrentMetadata::parse(crate::tests::tracker_lifecycle::metainfo(
            "http://127.0.0.1:1",
        ))?;
        let reopened = cache.reopen_for_recheck(&meta)?;
        reopened.pread_exact(0, 0, &mut bytes)?;
        assert_eq!(&bytes, b"disk");
        Ok(())
    }

    #[test]
    fn write_through_cache_splits_cross_piece_io_and_obeys_subpiece_budgets() -> anyhow::Result<()>
    {
        use std::io::IoSlice;
        let cache = fixture()?;
        let start = u64::from(PIECE_LEN) - 2;
        let bufs = [IoSlice::new(b"abc"), IoSlice::new(b"def")];
        assert_eq!(cache.pwrite_all_vectored(0, start, bufs)?, 6);
        let mut data = [0; 8];
        cache.pread_exact(0, start - 1, &mut data)?;
        assert_eq!(&data, b".abcdef.");
        assert!(new_cache(0, &lengths()).is_none());
        assert!(new_cache(u64::from(PIECE_LEN) - 1, &lengths()).is_none());
        assert!(cache.pwrite_all(0, u64::MAX, b"x").is_err());
        assert!(
            cache
                .pread_exact(0, lengths().total_length(), &mut data)
                .is_err()
        );
        let paused = cache.take()?;
        paused.pread_exact(0, start - 1, &mut data)?;
        assert_eq!(&data, b".abcdef.");
        Ok(())
    }

    #[test]
    fn write_through_cache_shared_budget_isolates_handles_and_evicts_globally() -> anyhow::Result<()>
    {
        let pool = SharedWriteCache::new(u64::from(PIECE_LEN) * 2);
        let make = || -> anyhow::Result<_> {
            let mut disk = fixture()?;
            *disk.lru.get_mut() = pool.open(&disk.lengths);
            Ok(disk)
        };
        let a = make()?;
        let b = make()?;
        assert_eq!(pool.stats().resident_bytes, 0);
        a.pwrite_all(0, 0, b"first")?;
        b.pwrite_all(0, 0, b"other")?;
        let mut bytes = [0; 5];
        a.pread_exact(0, 0, &mut bytes)?;
        assert_eq!(&bytes, b"first");
        a.pwrite_all(0, u64::from(PIECE_LEN), b"third")?;
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, stats.capacity_bytes);
        assert_eq!(
            (stats.resident_pieces, stats.evictions, stats.hits),
            (2, 1, 1)
        );
        b.pread_exact(0, 0, &mut bytes)?;
        assert_eq!(&bytes, b"other");
        assert_eq!(b.underlying.reads.load(Ordering::Relaxed), 1);
        assert_eq!(pool.stats().misses, 1);
        let paused = a.take()?;
        drop(a);
        assert_eq!(pool.stats().resident_pieces, 2);
        drop(paused);
        assert_eq!(pool.stats().resident_bytes, 0);
        b.pwrite_all(0, 0, b"newer")?;
        let c = make()?;
        c.pread_exact(0, 0, &mut bytes)?;
        assert_eq!(&bytes, b".....");
        drop(b);
        assert_eq!(pool.stats().resident_pieces, 0);
        Ok(())
    }

    #[test]
    fn write_through_cache_shared_budget_accounts_short_final_piece_and_multiple_sizes() {
        let pool = SharedWriteCache::new(65536);
        let long = Lengths::new(32768 * 2, 32768).unwrap();
        let short = Lengths::new(16384 + 3, 16384).unwrap();
        let a = pool.open(&long).unwrap();
        let b = pool.open(&short).unwrap();
        let first = long.validate_piece_index(0).unwrap();
        a.write(first, 32768, 0, b"long");
        b.write(first, 16384, 0, b"part");
        b.write(short.last_piece_id(), 3, 0, b"end");
        assert_eq!(pool.stats().resident_bytes, 32768 + 16384 + 3);
        a.write(long.last_piece_id(), 32768, 0, b"next");
        assert_eq!(pool.stats().resident_bytes, 32768 + 16384 + 3);
        assert_eq!(pool.stats().evictions, 1);
        assert!(!a.read(first, 0, &mut [0; 4]));
        let mut bytes = [0; 3];
        assert!(b.read(short.last_piece_id(), 0, &mut bytes));
        assert_eq!(&bytes, b"end");
        b.invalidate(&(0..2));
        assert_eq!(pool.stats().resident_bytes, 32768);
    }
}
