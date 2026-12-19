//! BEP 3 upload selection. Ownership is per live torrent, including both
//! incoming and outgoing connections. Peers start choked.
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use librqbit_core::lengths::ChunkInfo;
use peer_binary_protocol::Message;
use tokio_util::sync::CancellationToken;

pub(super) const MAX_REQUESTS: usize = 250;
use rand::seq::IteratorRandom;
use tokio::time::Instant;

use super::{AtomicPeerCounters, PeerTx, TorrentStateLive, WriterRequest};

const UPLOAD_SLOTS: usize = 4;
const RECHOKE: Duration = Duration::from_secs(10);
const ROTATE: Duration = Duration::from_secs(30);

struct Candidate {
    pending: HashMap<ChunkInfo, CancellationToken>,
    tx: PeerTx,
    counters: Arc<AtomicPeerCounters>,
    sampled: Instant,
    received: u64,
    sent: u64,
}

impl Candidate {
    fn sample(&mut self, now: Instant, seeding: bool) -> u64 {
        let received = self.counters.fetched_bytes.load(Ordering::Relaxed);
        let sent = self.counters.uploaded_bytes.load(Ordering::Relaxed);
        let delta = if seeding {
            sent.saturating_sub(self.sent)
        } else {
            received.saturating_sub(self.received)
        };
        let elapsed = now
            .saturating_duration_since(self.sampled)
            .as_millis()
            .max(1);
        self.sampled = now;
        self.received = received;
        self.sent = sent;
        u64::try_from(u128::from(delta) * 1000 / elapsed).unwrap_or(u64::MAX)
    }

    fn signal(&mut self, unchoke: bool) {
        if !unchoke {
            for (_, cancel) in self.pending.drain() {
                cancel.cancel();
            }
        }
        let _ = self.tx.send(WriterRequest::Message(if unchoke {
            Message::Unchoke
        } else {
            Message::Choke
        }));
    }
}

#[derive(Default)]
pub(super) struct Choker {
    interested: HashMap<SocketAddr, Candidate>,
    slots: HashSet<SocketAddr>,
    optimistic: Option<(SocketAddr, Instant)>,
}

impl Choker {
    /// Bound outstanding requests even while the upload rate is very low.
    pub(super) fn queue(
        &mut self,
        peer: SocketAddr,
        chunk: ChunkInfo,
    ) -> Option<CancellationToken> {
        if !self.allows(peer) {
            return None;
        }
        let requests = &mut self.interested.get_mut(&peer)?.pending;
        if requests.len() >= MAX_REQUESTS || requests.contains_key(&chunk) {
            return None;
        }
        let cancel = CancellationToken::new();
        requests.insert(chunk, cancel.clone());
        Some(cancel)
    }

    pub(super) fn cancel(&mut self, peer: SocketAddr, chunk: &ChunkInfo) {
        if let Some(token) = self
            .interested
            .get_mut(&peer)
            .and_then(|p| p.pending.remove(chunk))
        {
            token.cancel();
        }
    }

    pub(super) fn start_read(
        &mut self,
        peer: SocketAddr,
        chunk: &ChunkInfo,
        cancel: &CancellationToken,
    ) -> bool {
        // A new request for the same block may have replaced a cancelled one.
        !cancel.is_cancelled()
            && self.allows(peer)
            && self
                .interested
                .get_mut(&peer)
                .is_some_and(|p| p.pending.remove(chunk).is_some())
    }

    pub(super) fn selected(&self) -> (HashSet<SocketAddr>, Option<SocketAddr>) {
        (self.slots.clone(), self.optimistic.map(|(addr, _)| addr))
    }

    pub(super) fn allows(&self, addr: SocketAddr) -> bool {
        self.slots.contains(&addr)
    }

    pub(super) fn interested(
        &mut self,
        addr: SocketAddr,
        tx: &PeerTx,
        counters: &Arc<AtomicPeerCounters>,
        now: Instant,
    ) {
        self.interested.entry(addr).or_insert_with(|| Candidate {
            pending: HashMap::new(),
            tx: tx.clone(),
            counters: counters.clone(),
            sampled: now,
            received: counters.fetched_bytes.load(Ordering::Relaxed),
            sent: counters.uploaded_bytes.load(Ordering::Relaxed),
        });
        self.fill(now);
    }

    pub(super) fn remove(&mut self, addr: SocketAddr, now: Instant) {
        if let Some(mut candidate) = self.interested.remove(&addr)
            && self.slots.remove(&addr)
        {
            candidate.signal(false);
            if self.optimistic.is_some_and(|(peer, _)| peer == addr) {
                self.optimistic = None;
            }
            self.fill(now);
        }
    }

    // Do not wait for a ten-second tick on startup or when a slot opens.
    fn fill(&mut self, now: Instant) {
        while self.slots.len() < UPLOAD_SLOTS {
            let Some(&addr) = self
                .interested
                .keys()
                .filter(|addr| !self.slots.contains(addr))
                .choose(&mut rand::rng())
            else {
                break;
            };
            self.slots.insert(addr);
            self.interested.get_mut(&addr).unwrap().signal(true);
            if self.slots.len() == UPLOAD_SLOTS && self.optimistic.is_none() {
                self.optimistic = Some((addr, now));
            }
        }
    }

    fn reevaluate(&mut self, now: Instant, seeding: bool) {
        let mut rates = self
            .interested
            .iter_mut()
            .map(|(&addr, candidate)| {
                let regular = self.slots.contains(&addr)
                    && self.optimistic.is_none_or(|(peer, _)| peer != addr);
                (
                    std::cmp::Reverse(candidate.sample(now, seeding)),
                    !regular,
                    addr,
                )
            })
            .collect::<Vec<_>>();
        rates.sort_unstable();
        let mut next = rates
            .iter()
            .take(UPLOAD_SLOTS - 1)
            .map(|&(_, _, addr)| addr)
            .collect::<HashSet<_>>();
        let candidates = &rates[next.len()..];
        self.optimistic = self
            .optimistic
            .filter(|(peer, since)| {
                !next.contains(peer) && now.saturating_duration_since(*since) < ROTATE
            })
            .or_else(|| {
                let old = self.optimistic.map(|(peer, _)| peer);
                candidates
                    .iter()
                    .map(|&(_, _, addr)| addr)
                    .filter(|addr| candidates.len() == 1 || Some(*addr) != old)
                    .choose(&mut rand::rng())
                    .map(|addr| (addr, now))
            });
        if let Some((peer, _)) = self.optimistic {
            next.insert(peer);
        }
        for addr in self.slots.difference(&next) {
            self.interested.get_mut(addr).unwrap().signal(false);
        }
        for addr in next.difference(&self.slots) {
            self.interested.get_mut(addr).unwrap().signal(true);
        }
        self.slots = next;
    }
}

impl TorrentStateLive {
    pub(super) async fn task_choker(self: Arc<Self>) -> crate::Result<()> {
        loop {
            self.choker_wakeup.notified().await;
            while !self.choker.lock().interested.is_empty() {
                tokio::time::sleep(RECHOKE).await;
                let seeding = self.stats.selected_complete.load(Ordering::Acquire);
                self.choker.lock().reevaluate(Instant::now(), seeding);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc::unbounded_channel;

    fn addr(port: u16) -> SocketAddr {
        ([127, 0, 0, 1], port).into()
    }

    #[test]
    fn queued_upload_cancel_and_reissue_do_not_consume_the_new_request() {
        use librqbit_core::lengths::Lengths;
        let lengths = Lengths::new(16384, 16384).unwrap();
        let chunk = lengths
            .iter_chunk_infos(lengths.validate_piece_index(0).unwrap())
            .next()
            .unwrap();
        let mut c = Choker::default();
        let peer = addr(1);
        let (tx, _rx) = unbounded_channel();
        c.interested(peer, &tx, &Arc::default(), Instant::now());
        let old = c.queue(peer, chunk).unwrap();
        assert!(c.queue(peer, chunk).is_none());
        c.cancel(peer, &chunk);
        let new = c.queue(peer, chunk).unwrap();
        assert!(old.is_cancelled());
        assert!(!c.start_read(peer, &chunk, &old));
        assert!(c.start_read(peer, &chunk, &new));
        assert!(!c.start_read(peer, &chunk, &new));
        let pending = c.queue(peer, chunk).unwrap();
        c.remove(peer, Instant::now());
        assert!(pending.is_cancelled());
    }

    #[test]
    fn choker_counts_optimistic_slot_and_rotates_at_thirty_seconds() {
        let mut c = Choker::default();
        let now = Instant::now();
        let (tx, mut rx) = unbounded_channel();
        for n in 1..=8 {
            c.interested(addr(n), &tx, &Arc::default(), now);
        }
        assert_eq!(c.slots.len(), 4);
        for _ in 0..4 {
            assert!(matches!(
                rx.try_recv(),
                Ok(WriterRequest::Message(Message::Unchoke))
            ));
        }
        assert!(rx.try_recv().is_err());
        let previous = c.optimistic.unwrap().0;
        for step in 1..=3 {
            c.reevaluate(now + RECHOKE * step, false);
            assert_eq!(c.slots.len(), 4);
            assert_eq!(c.allows(previous), step < 3);
        }
        assert!(matches!(
            rx.try_recv(),
            Ok(WriterRequest::Message(Message::Choke))
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(WriterRequest::Message(Message::Unchoke))
        ));
        assert!(rx.try_recv().is_err());
        c.remove(addr(1), now + ROTATE);
        assert!(!c.allows(addr(1)));
        assert_eq!(c.slots.len(), 4);
    }

    #[test]
    fn choker_ranks_recent_download_then_upload_when_seeding() {
        let mut c = Choker::default();
        let now = Instant::now();
        let (tx, _rx) = unbounded_channel();
        for n in 1..=8 {
            let stats = Arc::new(AtomicPeerCounters::default());
            c.interested(addr(n), &tx, &stats, now);
            stats
                .fetched_bytes
                .store(u64::from(n) * 2000, Ordering::Relaxed);
        }
        c.reevaluate(now + RECHOKE, false);
        for n in 6..=8 {
            assert!(c.allows(addr(n)));
        }
        for n in 1..=8 {
            c.interested[&addr(n)]
                .counters
                .uploaded_bytes
                .store(u64::from(9 - n) * 20, Ordering::Relaxed);
        }
        c.reevaluate(now + RECHOKE * 2, true);
        for n in 1..=3 {
            assert!(c.allows(addr(n)));
        }
        assert_eq!(c.slots.len(), 4);
    }
}
