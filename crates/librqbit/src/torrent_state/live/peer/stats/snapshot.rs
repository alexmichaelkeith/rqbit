use std::{collections::HashMap, sync::atomic::Ordering};

use serde::{Deserialize, Serialize};

use crate::{
    stream_connect::ConnectionKind,
    torrent_state::live::peer::{Peer, PeerState},
};

#[derive(Serialize, Deserialize)]
pub struct PeerCounters {
    pub incoming_connections: u32,
    pub fetched_bytes: u64,
    pub uploaded_bytes: u64,
    pub total_time_connecting_ms: u64,
    pub connection_attempts: u32,
    pub connections: u32,
    pub errors: u32,
    pub fetched_chunks: u32,
    pub downloaded_and_checked_pieces: u32,
    pub total_piece_download_ms: u64,
    pub times_stolen_from_me: u32,
    pub times_i_stole: u32,
}

#[derive(Serialize)]
pub struct PeerStats {
    pub counters: PeerCounters,
    pub state: &'static str,
    pub conn_kind: Option<ConnectionKind>,
    pub client_name: Option<String>,
    /// Present after a peer-wire handshake. HTTP web seeds have no peer wire.
    pub connection: Option<PeerConnectionSnapshot>,
}

#[derive(Serialize)]
pub struct PeerConnectionSnapshot {
    pub incoming: bool,
    /// Whether peer payloads are encrypted, including the negotiated MSE mode.
    pub encrypted: bool,
    pub peer_interested: bool,
    pub peer_choking: bool,
    pub interested: bool,
    pub choking: bool,
    pub optimistic: bool,
    pub available_pieces: usize,
    pub total_pieces: usize,
    pub pending_requests: usize,
    /// Approximate payload bytes/s over the last five one-second buckets.
    pub download_bps: u64,
    pub upload_bps: u64,
}

impl From<&super::atomic::PeerCountersAtomic> for PeerCounters {
    fn from(counters: &super::atomic::PeerCountersAtomic) -> Self {
        Self {
            incoming_connections: counters.incoming_connections.load(Ordering::Relaxed),
            fetched_bytes: counters.fetched_bytes.load(Ordering::Relaxed),
            uploaded_bytes: counters.uploaded_bytes.load(Ordering::Relaxed),
            total_time_connecting_ms: counters.total_time_connecting_ms.load(Ordering::Relaxed),
            connection_attempts: counters
                .outgoing_connection_attempts
                .load(Ordering::Relaxed),
            connections: counters.outgoing_connections.load(Ordering::Relaxed),
            errors: counters.errors.load(Ordering::Relaxed),
            fetched_chunks: counters.fetched_chunks.load(Ordering::Relaxed),
            downloaded_and_checked_pieces: counters
                .downloaded_and_checked_pieces
                .load(Ordering::Relaxed),
            total_piece_download_ms: counters.total_piece_download_ms.load(Ordering::Relaxed),
            times_i_stole: counters.times_i_stole.load(Ordering::Relaxed),
            times_stolen_from_me: counters.times_stolen_from_me.load(Ordering::Relaxed),
        }
    }
}

impl PeerStats {
    pub(crate) fn capture(
        peer: &Peer,
        total_pieces: usize,
        unchoked: bool,
        optimistic: bool,
    ) -> Self {
        let state = peer.get_state();
        Self {
            connection: peer.get_live().and_then(|live| {
                let wire = live.wire.as_ref()?;
                let traffic = wire.traffic.lock();
                let (download_bps, upload_bps) = traffic.rates(traffic.elapsed());
                Some(PeerConnectionSnapshot {
                    incoming: wire.incoming,
                    encrypted: wire.encrypted,
                    peer_interested: live.peer_interested,
                    peer_choking: traffic.peer_choking,
                    interested: traffic.interested,
                    choking: !unchoked,
                    optimistic,
                    available_pieces: live.available_pieces,
                    total_pieces,
                    pending_requests: live.inflight_requests.len(),
                    download_bps,
                    upload_bps,
                })
            }),
            counters: peer.stats.counters.as_ref().into(),
            state: state.name(),
            conn_kind: match state {
                PeerState::Live(l) => Some(l.connection_kind),
                _ => None,
            },
            client_name: match state {
                PeerState::Live(l) => l.client_name.clone(),
                _ => None,
            },
        }
    }
}

#[derive(Serialize)]
pub struct PeerStatsSnapshot {
    pub peers: HashMap<String, PeerStats>,
}

#[derive(Clone, Copy, Default, Deserialize)]
pub enum PeerStatsFilterState {
    #[serde(rename = "all")]
    All,
    #[default]
    #[serde(rename = "live")]
    Live,
}

impl PeerStatsFilterState {
    pub(crate) fn matches(&self, s: &PeerState) -> bool {
        matches!((self, s), (Self::All, _) | (Self::Live, PeerState::Live(_)))
    }
}

#[derive(Default, Deserialize)]
pub struct PeerStatsFilter {
    #[serde(default)]
    pub state: PeerStatsFilterState,
}
