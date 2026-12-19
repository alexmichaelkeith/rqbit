use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
};

use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;
use tracker_comms::{
    TorrentStatsProvider, TrackerComms, TrackerCommsStats, TrackerCommsStatsState, TrackerHandle,
};

use super::{AtomicStats, TorrentStateLive};
use crate::{torrent_state::Transfers, type_aliases::PeerStream};

#[derive(Default)]
pub(super) struct PrivatePeers {
    addresses: HashSet<SocketAddr>,
    connections: CancellationToken,
}

struct TrackerStats {
    transfers: Arc<Transfers>,
    live: Arc<AtomicStats>,
    total: u64,
    reports: Arc<parking_lot::RwLock<std::collections::BTreeMap<url::Url, crate::TrackerStatus>>>,
    private: Option<Arc<Mutex<PrivatePeers>>>,
}

impl TorrentStatsProvider for TrackerStats {
    fn get(&self) -> TrackerCommsStats {
        TrackerCommsStats {
            uploaded_bytes: self.transfers.uploaded.load(Ordering::Relaxed),
            downloaded_bytes: self.transfers.downloaded.load(Ordering::Relaxed),
            total_bytes: self.total,
            have_bytes: Some(self.live.have_bytes.load(Ordering::Acquire)),
            torrent_state: if self.live.selected_complete.load(Ordering::Acquire)
                && self.live.have_bytes.load(Ordering::Acquire) < self.total
            {
                TrackerCommsStatsState::PartialSeed
            } else {
                TrackerCommsStatsState::Live
            },
        }
    }

    fn on_status(&self, url: &url::Url, mut status: crate::TrackerStatus) {
        let mut reports = self.reports.write();
        if let Some(old) = reports.get(url) {
            status.counts.completed = status.counts.completed.or(old.counts.completed);
            status.counts.downloaders = status.counts.downloaders.or(old.counts.downloaders);
            status.counts.seeders = status.counts.seeders.or(old.counts.seeders);
            status.counts.leechers = status.counts.leechers.or(old.counts.leechers);
        }
        reports.insert(url.clone(), status);
    }

    fn on_scrape(&self, url: &url::Url, counts: crate::TrackerCounts) {
        if let Some(status) = self.reports.write().get_mut(url) {
            status.counts = counts;
        }
    }

    fn on_peers(&self, switched: bool, peers: &[SocketAddr]) {
        if let Some(swarm) = &self.private {
            let mut swarm = swarm.lock();
            if switched {
                swarm.connections.cancel();
                *swarm = PrivatePeers::default();
            }
            swarm.addresses.extend(peers);
        }
    }
}

impl TorrentStateLive {
    pub(crate) fn reannounce(&self) -> bool {
        if let Some(tracker) = self.trackers.lock().as_ref() {
            tracker.reannounce();
            true
        } else {
            false
        }
    }
    pub(super) fn selection_finished(&self, finished: bool) {
        if self
            .stats
            .selected_complete
            .swap(finished, Ordering::AcqRel)
            != finished
        {
            self.set_seeding(finished);
            if self.get_approx_have_bytes() < self.metadata.payload_length() {
                self.reannounce();
            }
        }
    }

    pub(crate) fn tracker_stats(&self) -> Box<dyn TorrentStatsProvider> {
        Box::new(TrackerStats {
            transfers: self.shared.transfers.clone(),
            live: self.stats.clone(),
            total: self.metadata.payload_length(),
            reports: self.shared.tracker_reports.clone(),
            private: self.private_peers.clone(),
        })
    }

    pub(crate) fn start_trackers(
        &self,
        comms: Arc<TrackerComms>,
        tiers: Vec<Vec<url::Url>>,
        private: bool,
    ) -> Option<PeerStream> {
        let (stream, handle) =
            comms.start_tiers(tiers, private, self.cancellation_token.child_token())?;
        *self.trackers.lock() = Some(handle);
        Some(stream)
    }

    pub(crate) fn tracker_scrape(&self) -> Option<tracker_comms::TrackerScrape> {
        self.trackers
            .lock()
            .as_ref()
            .map(|handle| handle.scrape.clone())
    }

    pub(crate) fn take_trackers(&self) -> Option<TrackerHandle> {
        self.trackers.lock().take()
    }

    // Recheck at connect time. Old tracker results may still be queued or in backoff.
    pub(super) fn peer_lifetime(&self, outgoing: Option<SocketAddr>) -> Option<CancellationToken> {
        if let Some(swarm) = &self.private_peers {
            let swarm = swarm.lock();
            if outgoing.is_some_and(|addr| !swarm.addresses.contains(&addr)) {
                return None;
            }
            return Some(swarm.connections.clone());
        }
        Some(self.cancellation_token.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_tracker_change_retires_connections_and_pending_addresses() {
        let private = Arc::new(Mutex::new(PrivatePeers::default()));
        let stats = TrackerStats {
            private: Some(private.clone()),
            total: 100,
            reports: Default::default(),
            live: Arc::default(),
            transfers: Arc::default(),
        };
        let addr = |port| ([127, 0, 0, 1], port).into();
        let old = private.lock().connections.clone();
        stats.on_peers(false, &[addr(1)]);
        stats.on_peers(false, &[addr(2)]);
        assert!(!old.is_cancelled());
        assert_eq!(private.lock().addresses.len(), 2);
        stats.on_peers(true, &[addr(3)]);
        assert!(old.is_cancelled());
        let new = private.lock();
        assert!(!new.connections.is_cancelled());
        assert_eq!(new.addresses, [addr(3)].into_iter().collect());
    }
}
