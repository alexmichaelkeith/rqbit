//! Session-level queue. A queued torrent owns initialized storage, but has no
//! peer or tracker tasks. Only explicit user pauses are persisted as pauses.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use parking_lot::RwLock;
use tokio::sync::Notify;
use tracing::{debug_span, warn};

use super::{ManagedTorrent, ManagedTorrentShared, ManagedTorrentState, streaming::TorrentStreams};
use crate::{Session, chunk_tracker::ChunkTracker, type_aliases::FileInfos};

/// Independent limits on live downloads and seeds. None means unlimited.
/// Some(0) suspends that class until the limit is raised.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct ActivityLimits {
    pub max_downloads: Option<usize>,
    pub max_seeds: Option<usize>,
}

pub(crate) struct ActivityQueue {
    limits: RwLock<ActivityLimits>,
    changed: Arc<Notify>,
    closing: AtomicBool,
}

impl ActivityQueue {
    pub(crate) fn new(limits: ActivityLimits) -> Self {
        Self {
            limits: RwLock::new(limits),
            changed: Default::default(),
            closing: AtomicBool::new(false),
        }
    }

    pub(crate) fn close(&self) {
        self.closing.store(true, Ordering::Release);
    }

    pub(crate) fn closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    pub(super) fn enabled(&self) -> bool {
        *self.limits.read() != ActivityLimits::default()
    }

    pub(crate) fn refresh(&self) {
        if self.enabled() {
            self.changed.notify_one();
        }
    }
}

impl ManagedTorrentShared {
    pub(super) fn refresh_activity(&self) {
        if let Some(session) = self.session.upgrade() {
            session.activity.refresh();
        }
    }
}

impl Session {
    pub fn activity_limits(&self) -> ActivityLimits {
        *self.activity.limits.read()
    }

    /// Update admission without changing any manual pause decisions.
    pub fn set_activity_limits(&self, limits: ActivityLimits) {
        *self.activity.limits.write() = limits;
        // Also wake when disabling both limits, to release the remaining queue.
        self.activity.changed.notify_one();
    }

    pub(crate) fn spawn_activity_queue(self: &Arc<Self>) {
        let changed = self.activity.changed.clone();
        let weak = Arc::downgrade(self);
        self.spawn(
            debug_span!(parent:self.rs(),"activity_queue"),
            "activity_queue",
            async move {
                loop {
                    changed.notified().await;
                    let Some(session) = weak.upgrade() else {
                        return Ok(());
                    };
                    if session.activity.closing() {
                        return Ok(());
                    }
                    session.balance_activity().await;
                }
            },
        );
    }

    async fn balance_activity(&self) {
        let limits = self.activity_limits();
        let mut downloads = limits.max_downloads.unwrap_or(usize::MAX);
        let mut seeds = limits.max_seeds.unwrap_or(usize::MAX);
        // Never acquire a torrent lock under the session's database lock.
        let handles = self.with_torrents(|it| it.map(|(_, h)| h.clone()).collect::<Vec<_>>());
        let mut candidates = handles
            .into_iter()
            .filter_map(|torrent| {
                let (streaming, seeding, live) = torrent.activity_snapshot()?;
                Some((!streaming, torrent.id(), seeding, live, torrent))
            })
            .collect::<Vec<_>>();
        // Torrent IDs keep queue order stable across restarts. A pending stream
        // (including a caller queue) takes precedence over background transfers.
        candidates.sort_unstable_by_key(|(background, id, ..)| (*background, *id));
        let mut activate = Vec::new();
        let mut stops = Vec::new();
        for (_, id, seeding, live, torrent) in candidates {
            if self.activity.closing() {
                break;
            }
            let available = if seeding { &mut seeds } else { &mut downloads };
            if *available > 0 {
                *available -= 1;
                if !live {
                    activate.push(torrent);
                }
            } else if live {
                match torrent.park_for_queue() {
                    Ok(Some(monitor)) => stops.push(monitor.stop()),
                    Ok(None) => {}
                    Err(error) => warn!(id,%error,"could not queue torrent"),
                }
            }
        }
        futures::future::join_all(stops).await;
        for torrent in activate {
            if self.activity.closing() {
                break;
            }
            if !self
                .get(torrent.id().into())
                .is_some_and(|h| Arc::ptr_eq(&h, &torrent))
            {
                continue;
            }
            if let Err(error) = torrent.start_from_queue() {
                warn!(id=torrent.id(),%error,"could not resume queued torrent");
            }
        }
    }
}

impl ManagedTorrent {
    /// A queued handle is eligible for automatic activation. A manually paused
    /// handle is not, even when a download or seed slot is free.
    pub fn is_queued(&self) -> bool {
        let state = self.locked.read();
        !state.paused && matches!(state.state, ManagedTorrentState::Paused(_))
    }

    fn activity_snapshot(&self) -> Option<(bool, bool, bool)> {
        let state = self.locked.read();
        if state.paused {
            return None;
        }
        let metadata = self.metadata.load_full()?;
        let classify = |streams: &TorrentStreams, chunks: &ChunkTracker, live| {
            let streaming = streams.has_pending_activity(chunks, &metadata.file_infos);
            (streaming, !streaming && chunks.is_finished(), live)
        };
        match &state.state {
            ManagedTorrentState::Paused(p) => Some(classify(&p.streams, &p.chunk_tracker, false)),
            ManagedTorrentState::Live(l) => {
                let guard = l.lock_read("activity");
                Some(classify(&l.streams, guard.get_chunks().ok()?, true))
            }
            _ => None,
        }
    }

    fn park_for_queue(&self) -> anyhow::Result<Option<tracker_comms::TrackerHandle>> {
        let mut state = self.locked.write();
        let ManagedTorrentState::Live(live) = &state.state else {
            return Ok(None);
        };
        let paused = live.pause()?;
        let trackers = live.take_trackers();
        state.state = ManagedTorrentState::Paused(paused);
        self.state_change_notify.notify_waiters();
        Ok(trackers)
    }
}

impl TorrentStreams {
    pub(super) fn has_pending_activity(&self, chunks: &ChunkTracker, files: &FileInfos) -> bool {
        // An explicit queue replaces native reader lookahead, including
        // Some(empty). An idle viewer must not hold a download slot.
        self.pending_requests(chunks).unwrap_or_else(|| {
            self.streamed_file_ids()
                .any(|id| !chunks.is_file_finished(&files[id]))
        })
    }
}
