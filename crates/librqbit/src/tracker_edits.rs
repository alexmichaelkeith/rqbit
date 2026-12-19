//! A public tracker's announce list can change without disturbing peer connections.
//! An empty override disables metainfo trackers. Session-wide public trackers
//! still apply. Private lists always come from the original metainfo.
use std::{collections::HashSet, sync::Arc};

use crate::{
    ManagedTorrent, ManagedTorrentState, Session,
    torrent_state::{ManagedTorrentHandle, spawn_peer_adder},
};
use url::Url;

#[derive(Debug, thiserror::Error)]
pub enum TrackerEditError {
    #[error("Private torrents keep their original announce list")]
    Private,
    #[error("Each tier must have at least one tracker")]
    EmptyTier,
    #[error("A tracker may appear in only one tier")]
    Duplicate,
    #[error("Use an HTTP, HTTPS, or UDP tracker URL with a host, and an explicit port for UDP")]
    Invalid,
    #[error("This session no longer manages the torrent")]
    Missing,
    #[error("The tracker update was interrupted")]
    Interrupted,
}

pub(crate) fn validate(tiers: &[Vec<Url>]) -> Result<(), TrackerEditError> {
    let mut seen = HashSet::new();
    for tier in tiers {
        if tier.is_empty() {
            return Err(TrackerEditError::EmptyTier);
        }
        for url in tier {
            if !url.has_host()
                || !matches!(url.scheme(), "http" | "https" | "udp")
                || url.port() == Some(0)
                || (url.scheme() == "udp" && url.port().is_none())
                || url.fragment().is_some()
            {
                return Err(TrackerEditError::Invalid);
            }
            if !seen.insert(url) {
                return Err(TrackerEditError::Duplicate);
            }
        }
    }
    Ok(())
}

impl ManagedTorrent {
    /// Full tracker URLs may contain credentials. Use TorrentStats.trackers
    /// for display. This list excludes session-wide defaults.
    pub fn tracker_tiers(&self) -> Vec<Vec<Url>> {
        self.shared
            .tracker_override
            .read()
            .clone()
            .unwrap_or_else(|| self.shared.tracker_tiers.clone())
    }
}

impl Session {
    /// Replace a public torrent's announce list, or clear the override with None.
    /// The tracker monitor stops before the new tiers can announce.
    pub async fn replace_tracker_tiers(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        tiers: Option<Vec<Vec<Url>>>,
    ) -> Result<(), TrackerEditError> {
        // A dropped HTTP request must not leave the override installed without
        // a monitor while the previous tracker is acknowledging its stop.
        let session = self.clone();
        let handle = handle.clone();
        tokio::spawn(async move { session.apply_tracker_tiers(&handle, tiers).await })
            .await
            .map_err(|_| TrackerEditError::Interrupted)?
    }

    async fn apply_tracker_tiers(
        &self,
        handle: &ManagedTorrentHandle,
        tiers: Option<Vec<Vec<Url>>>,
    ) -> Result<(), TrackerEditError> {
        let _guard = handle.shared.tracker_edits.lock().await;
        if !self
            .get(handle.id().into())
            .is_some_and(|current| Arc::ptr_eq(&current, handle))
        {
            return Err(TrackerEditError::Missing);
        }
        if handle
            .with_metadata(|m| m.info.info().private)
            .unwrap_or(true)
        {
            return Err(TrackerEditError::Private);
        }
        if let Some(tiers) = &tiers {
            validate(tiers)?;
        }
        if *handle.shared.tracker_override.read() == tiers {
            return Ok(());
        }
        let old = handle.with_state(|state| {
            *handle.shared.tracker_override.write() = tiers;
            let ManagedTorrentState::Live(live) = state else {
                return None;
            };
            Some((live.clone(), live.take_trackers()))
        });
        self.apply_seed_rules(handle);
        if let Some((live, monitor)) = old {
            if let Some(monitor) = monitor {
                monitor.stop().await;
            }
            // If paused or restarted during the stop round, the new state
            // already owns its monitor. Never spawn two for one live state.
            handle.with_state(|state| {
                if let ManagedTorrentState::Live(current) = state
                    && Arc::ptr_eq(&live, current)
                {
                    handle.shared.tracker_reports.write().clear();
                    if let Some(peers) = self.tracker_peers(current) {
                        spawn_peer_adder(current, peers);
                    }
                }
            });
        } else {
            handle.shared.tracker_reports.write().clear();
        }
        if !self
            .get(handle.id().into())
            .is_some_and(|current| Arc::ptr_eq(&current, handle))
        {
            return Err(TrackerEditError::Missing);
        }
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }
}
