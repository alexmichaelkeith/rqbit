//! A shared LRU for completed writes. The owner is an instance of the
//! storage, not a torrent ID. Reusing an ID or verifying a different copy of
//! the same hash can never read a previous handle's cache.
use super::{CachedPiece, ValidPieceIndex};
use lru::LruCache;
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

/// The byte budget covers cached payload. Keys and coverage ranges use a
/// small additional amount of memory. No payload is allocated in advance.
#[derive(Clone)]
pub struct SharedWriteCache(Arc<Mutex<Pool>>);

#[derive(Clone, Copy, Default, Debug, Eq, PartialEq, serde::Serialize)]
pub struct WriteCacheStats {
    pub capacity_bytes: u64,
    pub resident_bytes: u64,
    pub resident_pieces: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

struct Pool {
    stats: WriteCacheStats,
    next_owner: u64,
    owners: HashMap<u64, HashSet<ValidPieceIndex>>,
    pieces: LruCache<(u64, ValidPieceIndex), CachedPiece>,
}

impl Pool {
    fn forget(&mut self, owner: u64, id: ValidPieceIndex, size: usize) {
        self.stats.resident_bytes -= size as u64;
        if let Some(owned) = self.owners.get_mut(&owner) {
            owned.remove(&id);
            if owned.is_empty() {
                self.owners.remove(&owner);
            }
        }
    }

    fn remove(&mut self, owner: u64, id: ValidPieceIndex) {
        if let Some(piece) = self.pieces.pop(&(owner, id)) {
            self.forget(owner, id, piece.data.len());
        }
    }
}

impl SharedWriteCache {
    pub fn new(capacity_bytes: u64) -> Self {
        Self(Arc::new(Mutex::new(Pool {
            stats: WriteCacheStats {
                capacity_bytes,
                ..Default::default()
            },
            next_owner: 0,
            owners: HashMap::new(),
            pieces: LruCache::unbounded(),
        })))
    }

    pub fn stats(&self) -> WriteCacheStats {
        let pool = self.0.lock();
        WriteCacheStats {
            resident_pieces: pool.pieces.len(),
            ..pool.stats
        }
    }

    pub(super) fn open(&self, lengths: &librqbit_core::lengths::Lengths) -> Option<Cache> {
        let mut pool = self.0.lock();
        // Keep the original middleware's below-one-piece bypass behavior.
        let piece = u64::from(lengths.default_piece_length()).min(lengths.total_length());
        if piece == 0 || piece > pool.stats.capacity_bytes {
            return None;
        }
        let owner = pool.next_owner;
        pool.next_owner = owner.checked_add(1)?;
        Some(Cache {
            shared: self.clone(),
            owner,
        })
    }
}

pub(super) struct Cache {
    shared: SharedWriteCache,
    owner: u64,
}

impl Cache {
    pub(super) fn read(&self, id: ValidPieceIndex, offset: usize, dst: &mut [u8]) -> bool {
        let mut pool = self.shared.0.lock();
        if let Some(src) = pool
            .pieces
            .get(&(self.owner, id))
            .and_then(|p| p.get(offset, dst.len()))
        {
            dst.copy_from_slice(src);
            pool.stats.hits += 1;
            true
        } else {
            pool.stats.misses += 1;
            false
        }
    }

    pub(super) fn write(&self, id: ValidPieceIndex, size: usize, offset: usize, data: &[u8]) {
        let mut pool = self.shared.0.lock();
        let key = (self.owner, id);
        if let Some(piece) = pool.pieces.get_mut(&key) {
            piece.put(offset, data);
            return;
        }
        if size as u64 > pool.stats.capacity_bytes {
            return;
        }
        while pool.stats.capacity_bytes - pool.stats.resident_bytes < size as u64 {
            let Some(((owner, idx), old)) = pool.pieces.pop_lru() else {
                return;
            };
            pool.forget(owner, idx, old.data.len());
            pool.stats.evictions += 1;
        }
        let mut piece = CachedPiece::new(size);
        piece.put(offset, data);
        pool.pieces.put(key, piece);
        pool.owners.entry(self.owner).or_default().insert(id);
        pool.stats.resident_bytes += size as u64;
    }

    pub(super) fn remove(&self, id: ValidPieceIndex) {
        self.shared.0.lock().remove(self.owner, id);
    }

    pub(super) fn invalidate(&self, range: &std::ops::Range<u32>) {
        let mut pool = self.shared.0.lock();
        let Some(owned) = pool.owners.get(&self.owner) else {
            return;
        };
        let matches = owned
            .iter()
            .copied()
            .filter(|p| range.contains(&p.get()))
            .collect::<Vec<_>>();
        for id in matches {
            pool.remove(self.owner, id);
        }
    }

    pub(super) fn clear(&self) {
        let mut pool = self.shared.0.lock();
        if let Some(keys) = pool.owners.remove(&self.owner) {
            for id in keys {
                if let Some(old) = pool.pieces.pop(&(self.owner, id)) {
                    pool.stats.resident_bytes -= old.data.len() as u64;
                }
            }
        }
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        self.clear();
    }
}
