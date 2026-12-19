//! Rarity buckets contain only unreserved pieces. A full peer bitfield or a
//! file selection change invalidates the index. Individual HAVE messages and
//! reservations update it in constant time.
use super::ValidPieceIndex;
use rand::RngExt;

pub(super) struct Rarity {
    by_priority: [Vec<Vec<ValidPieceIndex>>; 4],
    priorities: std::sync::Arc<[crate::FilePriority]>,
    position: Vec<u32>,
}

impl Rarity {
    pub(super) fn new(
        availability: &[u32],
        priorities: std::sync::Arc<[crate::FilePriority]>,
        pieces: impl Iterator<Item = ValidPieceIndex>,
    ) -> Self {
        let mut this = Self {
            by_priority: Default::default(),
            priorities,
            position: vec![u32::MAX; availability.len()],
        };
        for piece in pieces {
            if this.position[piece.get_usize()] == u32::MAX {
                this.insert(piece, availability[piece.get_usize()]);
            }
        }
        this
    }

    pub(super) fn insert(&mut self, piece: ValidPieceIndex, count: u32) {
        let count = count as usize;
        let rank = self
            .priorities
            .get(piece.get_usize())
            .copied()
            .unwrap_or_default();
        let by_count = &mut self.by_priority[rank as usize];
        if count >= by_count.len() {
            by_count.resize_with(count + 1, Vec::new);
        }
        let bucket = &mut by_count[count];
        self.position[piece.get_usize()] =
            u32::try_from(bucket.len()).expect("piece indices are bounded by u32");
        bucket.push(piece);
    }

    pub(super) fn remove(&mut self, piece: ValidPieceIndex, count: u32) -> bool {
        let pos = std::mem::replace(&mut self.position[piece.get_usize()], u32::MAX);
        if pos == u32::MAX {
            return false;
        }
        let rank = self
            .priorities
            .get(piece.get_usize())
            .copied()
            .unwrap_or_default();
        let bucket = &mut self.by_priority[rank as usize][count as usize];
        bucket.swap_remove(pos as usize);
        if let Some(moved) = bucket.get(pos as usize) {
            self.position[moved.get_usize()] = pos;
        }
        if bucket.is_empty() && bucket.capacity() > 1024 {
            *bucket = Vec::new();
        }
        true
    }

    pub(super) fn choose(
        &self,
        available: impl Fn(ValidPieceIndex) -> bool,
    ) -> Option<ValidPieceIndex> {
        let mut rng = rand::rng();
        for bucket in self.by_priority.iter().rev().flatten() {
            if bucket.is_empty() {
                continue;
            }
            let split = rng.random_range(0..bucket.len());
            let (start, end) = bucket.split_at(split);
            if let Some(&piece) = end.iter().chain(start).find(|&&p| available(p)) {
                return Some(piece);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rarity_keeps_distinct_pieces_across_file_boundaries_and_count_changes() {
        let lengths = librqbit_core::lengths::Lengths::new(3 * 16384, 16384).unwrap();
        let piece = |i| lengths.validate_piece_index(i).unwrap();
        let mut order = Rarity::new(
            &[2, 1, 2],
            Default::default(),
            [piece(0), piece(1), piece(1), piece(2)].into_iter(),
        );
        assert_eq!(order.choose(|_| true), Some(piece(1)));
        assert_eq!(order.choose(|p| p == piece(2)), Some(piece(2)));
        assert!(order.remove(piece(1), 1));
        assert!(!order.remove(piece(1), 1));
        order.insert(piece(1), 3);
        assert!(order.remove(piece(0), 2));
        assert_eq!(order.choose(|_| true), Some(piece(2)));
        assert!(order.remove(piece(2), 2));
        assert_eq!(order.choose(|_| true), Some(piece(1)));
        assert!(order.remove(piece(1), 3));
        assert_eq!(order.choose(|_| true), None);
    }
}
