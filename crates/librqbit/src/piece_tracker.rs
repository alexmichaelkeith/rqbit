//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use rand::RngExt;
mod rarity;
use rarity::Rarity;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    pub started: Instant,
    // At most one duplicate while draining the final pieces.
    duplicate: Option<PeerHandle>,
}

impl InflightPiece {
    fn includes(&self, peer: PeerHandle) -> bool {
        self.peer == peer || self.duplicate == Some(peer)
    }

    pub(crate) fn other(&self, peer: PeerHandle) -> Option<PeerHandle> {
        if self.peer == peer {
            self.duplicate
        } else {
            Some(self.peer)
        }
    }
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A second peer is racing the remaining blocks of a final piece.
    Endgame(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    /// File download ordering. An empty slice disables non-priority fallback.
    pub file_priorities: &'a [usize],
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece has one owner and at most one endgame helper
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    verifying: HashSet<ValidPieceIndex>,
    availability: Vec<u32>,
    rarity: Option<Rarity>,
    priorities: std::sync::Arc<[crate::FilePriority]>,
    picked_first: bool,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            availability: if chunks.has_all_pieces() {
                Vec::new()
            } else {
                vec![0; chunks.get_lengths().total_pieces() as usize]
            },
            rarity: None,
            priorities: Default::default(),
            picked_first: chunks.get_hns().have_bytes != 0,
            chunks,
            inflight: HashMap::new(),
            verifying: HashSet::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys().chain(self.verifying) {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // Updated under the same lock as reservations. Incoming bitfields are
    // byte-padded, so never use trailing bits as piece indices.
    pub(crate) fn change_availability(&mut self, bits: &crate::type_aliases::BS, added: bool) {
        self.rarity = None;
        let len = self.availability.len();
        if len == 0 {
            return;
        }
        for index in bits.iter_ones().take_while(|&i| i < len) {
            let count = &mut self.availability[index];
            *count = if added {
                count.saturating_add(1)
            } else {
                count.saturating_sub(1)
            };
        }
    }

    pub(crate) fn peer_have(&mut self, piece: ValidPieceIndex) {
        let Some(count) = self.availability.get_mut(piece.get_usize()) else {
            return;
        };
        let old = *count;
        *count = count.saturating_add(1);
        if let Some(index) = self.rarity.as_mut()
            && index.remove(piece, old)
        {
            index.insert(piece, *count);
        }
    }

    pub(crate) fn wants_chunk(&self, peer: PeerHandle, chunk: &ChunkInfo) -> bool {
        self.inflight
            .get(&chunk.piece_index)
            .is_some_and(|entry| entry.includes(peer))
            && !self.chunks.chunk_received(chunk)
    }

    pub(crate) fn set_file_priorities(&mut self, files: &FileInfos, ranks: &[crate::FilePriority]) {
        self.rarity = None;
        if self.chunks.has_all_pieces() || ranks.iter().all(|r| *r == crate::FilePriority::Normal) {
            self.priorities = Default::default();
            return;
        }
        let mut priorities = vec![crate::FilePriority::Low; self.availability.len()];
        for (file, &rank) in files.iter().zip(ranks) {
            if !file.attrs.padding && file.len != 0 {
                for value in &mut priorities[file.piece_range_usize()] {
                    *value = rank.max(*value);
                }
            }
        }
        self.priorities = priorities.into();
    }

    /// Respect explicit queue order before ordinary picking. When stealing,
    /// notify the previous owner after releasing the torrent and peer locks.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        if self.chunks.has_all_pieces() {
            return AcquireResult::NoneAvailable;
        }
        // Stream-only mode (no file priorities) must never do background work,
        // so stealing is then limited to the stream's own pieces.
        let priority: Vec<ValidPieceIndex> = req.priority_pieces.by_ref().collect();
        let stream_only = req.file_priorities.is_empty();
        let only = stream_only.then_some(priority.as_slice());
        // A piece held far longer than this peer needs is taken over first, so a
        // silent peer cannot stall a stream.
        if let Some(result) = self.try_steal(&req, 10.0, only) {
            return result;
        }
        for &piece in &priority {
            if !self.chunks.is_piece_have(piece)
                && !self.inflight.contains_key(&piece)
                && !self.verifying.contains(&piece)
                && (req.peer_has_piece)(piece)
            {
                return self.reserve_piece(piece, req.peer);
            }
        }
        if stream_only {
            // No background picking or endgame, but a stalled stream piece may
            // still move to a faster peer.
            return self
                .try_steal(&req, 3.0, only)
                .unwrap_or(AcquireResult::NoneAvailable);
        }

        if self.picked_first && req.file_priorities.len() == req.file_infos.len() {
            let index = self.rarity.get_or_insert_with(|| {
                Rarity::new(
                    &self.availability,
                    self.priorities.clone(),
                    self.chunks
                        .iter_queued_pieces(req.file_priorities, req.file_infos)
                        .filter(|p| !self.inflight.contains_key(p) && !self.verifying.contains(p)),
                )
            });
            if let Some(piece) = index.choose(&req.peer_has_piece) {
                return self.reserve_piece(piece, req.peer);
            }
        } else {
            // Reservoir sampling picks uniformly among equal-rarity candidates
            // without allocating a list of all outstanding pieces.
            let mut rng = rand::rng();
            let mut best = None;
            let mut rarity = (std::cmp::Reverse(crate::FilePriority::Low), u32::MAX);
            let mut ties = 0u64;
            for piece in self
                .chunks
                .iter_queued_pieces(req.file_priorities, req.file_infos)
            {
                let count = if self.picked_first {
                    self.availability[piece.get_usize()]
                } else {
                    0
                };
                let rank = self
                    .priorities
                    .get(piece.get_usize())
                    .copied()
                    .unwrap_or_default();
                let count = (std::cmp::Reverse(rank), count);
                if count > rarity
                    || !(req.peer_has_piece)(piece)
                    || self.inflight.contains_key(&piece)
                    || self.verifying.contains(&piece)
                {
                    continue;
                }
                if count < rarity {
                    rarity = count;
                    ties = 0;
                }
                ties += 1;
                if ties == 1 || rng.random_range(0..ties) == 0 {
                    best = Some(piece);
                }
            }
            if let Some(piece) = best {
                return self.reserve_piece(piece, req.peer);
            }
        }

        // Only race ordinary downloads once all selected work is assigned.
        // One helper per piece bounds redundant traffic and cancellation state.
        if self.in_endgame()
            && let Some((&piece, entry)) = self
                .inflight
                .iter_mut()
                .filter(|(piece, entry)| {
                    entry.peer != req.peer
                        && entry.duplicate.is_none()
                        && self.chunks.get_selected_pieces()[piece.get_usize()]
                        && (req.peer_has_piece)(**piece)
                })
                .min_by_key(|(_, entry)| entry.started)
        {
            entry.duplicate = Some(req.peer);
            return AcquireResult::Endgame(piece);
        }
        if let Some(result) = self.try_steal(&req, 3.0, None) {
            return result;
        }
        AcquireResult::NoneAvailable
    }

    pub(crate) fn in_endgame(&self) -> bool {
        (1..=16).contains(&self.inflight.len()) && !self.chunks.has_queued_pieces()
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.picked_first = true;
        if let Some(index) = self.rarity.as_mut() {
            index.remove(piece, self.availability[piece.get_usize()]);
        }
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                started: Instant::now(),
                duplicate: None,
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
        only: Option<&[ValidPieceIndex]>,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer && info.duplicate.is_none())
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .filter(|(p, _)| only.is_none_or(|only| only.contains(p)))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        info.peer = req.peer;
        info.started = Instant::now();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        let inflight = self.inflight.remove(&piece)?;
        self.verifying.insert(piece);
        Some(inflight.started.elapsed())
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.verifying.remove(&piece);
        self.chunks.mark_piece_downloaded(piece);
        if self.chunks.has_all_pieces() {
            // No further reservations until recheck builds a fresh tracker.
            // Keep only verified and selected bitfields for uploads and UI.
            self.rarity = None;
            self.availability = Vec::new();
            self.priorities = Default::default();
            self.inflight.shrink_to_fit();
            self.verifying.shrink_to_fit();
        }
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.verifying.remove(&piece);
        self.rarity = None;
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// Release reservations on a choke or disconnect. A racing peer keeps
    /// its assignment. Other incomplete pieces retain their written blocks.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        let before = self.inflight.len();
        self.inflight.retain(|piece, entry| {
            if entry.duplicate == Some(peer) {
                entry.duplicate = None;
            } else if entry.peer == peer {
                if let Some(replacement) = entry.duplicate.take() {
                    entry.peer = replacement;
                } else {
                    self.chunks.requeue_incomplete(*piece);
                    return false;
                }
            }
            true
        });
        let released = before - self.inflight.len();
        if released > 0 {
            self.rarity = None;
        }
        released
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Iterate over pieces that are currently assigned to peers.
    pub fn iter_inflight_pieces(&self) -> impl Iterator<Item = ValidPieceIndex> + '_ {
        self.inflight.keys().copied()
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        chunk_info: &ChunkInfo,
        wire_length: u32,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(chunk_info, wire_length)
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.rarity = None;
        let hns = self.chunks.update_only_files(file_infos, new_only_files)?;
        // The chunk tracker does not own reservations. Keep outstanding
        // requests separate from queued work, even across reselection.
        for &id in self.inflight.keys().chain(self.verifying.iter()) {
            self.chunks.reserve_needed_piece(id);
        }
        Ok(hns)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bitv::BitV as BitVTrait,
        type_aliases::{BF, FilePriorities},
    };
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn file_priorities_rank_random_start_and_cached_picker_after_streams() {
        use crate::FilePriority::*;
        let mut files = make_test_file_infos(4);
        let file = files.pop().unwrap();
        for i in 0..4 {
            files.push(crate::file_info::FileInfo {
                relative_filename: format!("{i}").into(),
                offset_in_torrent: file.len / 4 * i as u64,
                len: file.len / 4,
                piece_range: i..i + 1,
                attrs: Default::default(),
            });
        }
        let have = BF::from_boxed_slice(vec![0u8].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xf0u8].into_boxed_slice());
        let lengths = Lengths::new(4 * 16384, 16384).unwrap();
        let mut tracker = PieceTracker::new(
            ChunkTracker::new(have.into_dyn(), selected, lengths, &files).unwrap(),
        );
        let ids = make_default_file_priorities(&files);
        let choose = |tracker: &mut PieceTracker, stream: Option<u32>| {
            let lengths = *tracker.chunks.get_lengths();
            let result = tracker.acquire_piece(AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                priority_pieces: stream
                    .and_then(|i| lengths.validate_piece_index(i))
                    .into_iter(),
                file_priorities: &ids,
                file_infos: &files,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            });
            let AcquireResult::Reserved(p) = result else {
                panic!("expected reserved")
            };
            p.get()
        };
        tracker.set_file_priorities(&files, &[Low, Normal, High, Maximum]);
        assert_eq!(choose(&mut tracker, None), 3);
        assert_eq!(choose(&mut tracker, Some(0)), 0);
        assert_eq!(choose(&mut tracker, None), 2);
        tracker.set_file_priorities(&files, &[Low, Maximum, Normal, High]);
        assert_eq!(choose(&mut tracker, None), 1);
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                assert!(piece.get() < 5);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves two distinct pieces.
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        let previously_reserved: Vec<_> = tracker.iter_inflight_pieces().collect();
        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| previously_reserved.contains(&p),
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(p) => assert!(previously_reserved.contains(&p)),
            _ => panic!("Expected to reserve requeued piece after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 0,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }
    #[test]
    fn stalled_stream_piece_moves_to_a_faster_peer_in_stream_only_mode() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(4));
        let files = make_test_file_infos(4);
        let stream = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let first = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::once(stream),
            file_priorities: &[],
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        assert!(
            matches!(first, AcquireResult::Reserved(p) if p == stream),
            "{first:?}"
        );
        std::thread::sleep(Duration::from_millis(15));
        // Background completion is off, so file priorities are empty.
        let second = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::once(stream),
            file_priorities: &[],
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        match second {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!((piece, from_peer), (stream, peer(1)));
            }
            other => panic!("expected the stalled stream piece to be stolen, got {other:?}"),
        }
    }

    fn ordinary(tracker: &mut PieceTracker, id: u8) -> AcquireResult {
        let files = make_test_file_infos(tracker.chunks().get_lengths().total_pieces());
        tracker.acquire_piece(AcquireRequest {
            peer: peer(id),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &[0],
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        })
    }

    #[test]
    fn full_seed_discards_download_tables_and_ignores_peer_bitfields() {
        // A non-byte-aligned piece count ensures spare bits are ignored.
        let count = 1025;
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(count));
        let lengths = *tracker.chunks().get_lengths();
        let mut bits =
            BF::from_boxed_slice(vec![255; lengths.piece_bitfield_bytes()].into_boxed_slice());
        tracker.change_availability(&bits, true);
        let files = make_test_file_infos(count);
        tracker.set_file_priorities(&files, &[crate::FilePriority::High]);
        for i in 0..count {
            let piece = lengths.validate_piece_index(i).unwrap();
            tracker.mark_piece_hash_ok(piece);
            assert_eq!(tracker.chunks().has_all_pieces(), i + 1 == count);
        }
        for _ in 0..2 {
            assert_eq!(tracker.availability.capacity(), 0);
            assert!(tracker.rarity.is_none() && tracker.priorities.is_empty());
            tracker.peer_have(lengths.last_piece_id());
            tracker.change_availability(&bits, false);
            tracker.set_file_priorities(&files, &[crate::FilePriority::High]);
            assert!(matches!(
                ordinary(&mut tracker, 1),
                AcquireResult::NoneAvailable
            ));
            assert_eq!(tracker.availability.capacity(), 0);
            assert!(tracker.rarity.is_none() && tracker.priorities.is_empty());
            let mut chunks = tracker.into_chunks();
            let last = lengths.last_piece_id();
            let block = lengths.iter_chunk_infos(last).next().unwrap();
            assert!(chunks.chunk_received(&block));
            assert!(matches!(
                chunks.mark_chunk_downloaded(&block, block.size),
                Some(crate::chunk_tracker::ChunkMarkingResult::PreviouslyCompleted)
            ));
            bits.fill(false);
            tracker = PieceTracker::new(chunks);
        }
    }

    #[test]
    fn picker_starts_randomly_then_favors_rarest_remaining_piece() {
        let mut starts = HashSet::new();
        for _ in 0..32 {
            let mut tracker = PieceTracker::new(make_test_chunk_tracker(8));
            let AcquireResult::Reserved(first) = ordinary(&mut tracker, 1) else {
                panic!("missing first piece")
            };
            starts.insert(first);
            let rare = tracker
                .chunks()
                .get_lengths()
                .validate_piece_index((first.get() + 1) % 8)
                .unwrap();
            let mut bits = BF::from_boxed_slice(vec![255; 1].into_boxed_slice());
            tracker.change_availability(&bits, true);
            bits.set(rare.get_usize(), false);
            tracker.change_availability(&bits, true);
            assert!(matches!(ordinary(&mut tracker, 2), AcquireResult::Reserved(p) if p == rare));
            tracker.change_availability(&bits, false);
            assert_eq!(&tracker.availability, &[1; 8]);
            tracker.peer_have(rare);
            assert_eq!(tracker.availability[rare.get_usize()], 2);
        }
        assert!(starts.len() > 1);
    }

    #[test]
    fn picker_endgame_bounds_duplicates_and_promotes_surviving_peer() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(2));
        let AcquireResult::Reserved(first) = ordinary(&mut tracker, 1) else {
            panic!()
        };
        let AcquireResult::Reserved(second) = ordinary(&mut tracker, 2) else {
            panic!()
        };
        let AcquireResult::Endgame(raced) = ordinary(&mut tracker, 3) else {
            panic!()
        };
        let AcquireResult::Endgame(other) = ordinary(&mut tracker, 4) else {
            panic!()
        };
        assert_ne!(raced, other);
        assert!(matches!(
            ordinary(&mut tracker, 5),
            AcquireResult::NoneAvailable
        ));
        let lengths = *tracker.chunks().get_lengths();
        let chunk = lengths.iter_chunk_infos(raced).next().unwrap();
        let owner = if raced == first {
            peer(1)
        } else {
            assert_eq!(raced, second);
            peer(2)
        };
        assert!(tracker.wants_chunk(peer(3), &chunk));
        assert!(tracker.wants_chunk(owner, &chunk));
        assert_eq!(tracker.release_pieces_owned_by(owner), 0);
        assert_eq!(tracker.get_inflight(raced).unwrap().peer, peer(3));
        assert!(!tracker.wants_chunk(owner, &chunk));
        tracker.take_inflight(raced).unwrap();
        assert!(!tracker.wants_chunk(peer(3), &chunk));
        tracker.mark_piece_hash_ok(raced);
        assert!(tracker.chunks().is_piece_have(raced));
    }

    #[test]
    fn picker_no_background_work_while_verifying_or_when_queue_disabled() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
        let files = make_test_file_infos(1);
        let AcquireResult::Reserved(first) = ordinary(&mut tracker, 1) else {
            panic!()
        };
        let request = |priority: Vec<_>| AcquireRequest {
            peer: peer(2),
            peer_avg_time: Some(Duration::ZERO),
            priority_pieces: priority.into_iter(),
            file_priorities: &[],
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        };
        assert!(matches!(
            tracker.acquire_piece(request(vec![])),
            AcquireResult::NoneAvailable
        ));
        tracker.take_inflight(first);
        assert!(matches!(
            tracker.acquire_piece(request(vec![first])),
            AcquireResult::NoneAvailable
        ));
        tracker.mark_piece_hash_failed(first);
        assert!(
            matches!(tracker.acquire_piece(request(vec![first])), AcquireResult::Reserved(p) if p == first)
        );
    }
}
