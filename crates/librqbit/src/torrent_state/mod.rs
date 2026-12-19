pub(crate) mod activity;
pub mod initializing;
pub mod live;
pub mod paused;
pub mod stats;
mod streaming;
pub mod utils;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use arc_swap::ArcSwapOption;
use buffers::ByteBufOwned;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use librqbit_core::hash_id::Id20;
use librqbit_core::{
    constants::CHUNK_SIZE,
    lengths::{ChunkInfo, Lengths, ValidPieceIndex},
};

use librqbit_core::spawn_utils::spawn_with_cancel;
use librqbit_core::torrent_metainfo::ValidatedTorrentMetaV1Info;
pub use live::*;
use parking_lot::RwLock;

use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::warn;

use crate::Session;
use crate::chunk_tracker::ChunkTracker;
use crate::file_info::FileInfo;
use crate::limits::{Limits, PeerLimit, TorrentLimits};
use crate::session::TorrentId;
use crate::spawn_utils::BlockingSpawner;
use crate::storage::BoxStorageFactory;
use crate::stream_connect::StreamConnector;
use crate::torrent_state::stats::LiveStats;
use crate::type_aliases::FileInfos;
use crate::type_aliases::PeerStream;

use initializing::TorrentStateInitializing;

use self::paused::TorrentStatePaused;
pub use self::stats::{TorrentStats, TorrentStatsState};
pub use self::streaming::FileStream;

/// Piece availability and scheduling state captured for inspection.
#[derive(Debug)]
pub struct PieceSnapshot {
    pub states: Vec<PieceState>,
    pub piece_length: u32,
}

/// Availability and current scheduling state of a torrent piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PieceState {
    Missing,
    Verified,
    Queued,
    InFlight,
}

impl PieceSnapshot {
    fn from_have(have: &crate::type_aliases::BS, lengths: &Lengths) -> Self {
        Self {
            states: (0..lengths.total_pieces() as usize)
                .map(|index| {
                    if have.get(index).is_some_and(|bit| *bit) {
                        PieceState::Verified
                    } else {
                        PieceState::Missing
                    }
                })
                .collect(),
            piece_length: lengths.default_piece_length(),
        }
    }
}

// State machine transitions.
//
// - error -> initializing
// - initializing -> paused
// - paused -> live
// - live -> paused
//
// - initializing -> error
// - live -> error
pub enum ManagedTorrentState {
    Initializing(Arc<TorrentStateInitializing>),
    Paused(TorrentStatePaused),
    Live(Arc<TorrentStateLive>),
    Error(anyhow::Error),

    // This is used when swapping between states, outside world should never see it.
    None,
}

impl ManagedTorrentState {
    pub fn name(&self) -> &'static str {
        match self {
            ManagedTorrentState::Initializing(_) => "initializing",
            ManagedTorrentState::Paused(_) => "paused",
            ManagedTorrentState::Live(_) => "live",
            ManagedTorrentState::Error(_) => "error",
            ManagedTorrentState::None => "<invalid: none>",
        }
    }

    fn assert_paused(self) -> TorrentStatePaused {
        match self {
            Self::Paused(paused) => paused,
            _ => panic!("Expected paused state"),
        }
    }

    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(self, Self::None)
    }
}

pub(crate) struct ManagedTorrentLocked {
    // The torrent might not be in "paused" state technically,
    // but the intention might be for it to stay paused.
    //
    // This should change only on "unpause".
    pub(crate) paused: bool,
    pub(crate) state: ManagedTorrentState,
    pub(crate) only_files: Option<Vec<usize>>,
}

#[derive(Default)]
pub(crate) struct ManagedTorrentOptions {
    pub disable_trackers: bool,
    pub clean_resume_enabled: bool,
    pub force_tracker_interval: Option<Duration>,
    pub peer_connect_timeout: Option<Duration>,
    pub peer_read_write_timeout: Option<Duration>,
    pub peer_max_request_window: Option<usize>,
    pub allow_overwrite: bool,
    pub preallocate: bool,
    pub output_folder: crate::session::relocate::Folder,
    pub initial_peers: Vec<SocketAddr>,
    #[cfg(feature = "disable-upload")]
    pub _disable_upload: bool,
}

impl ManagedTorrentOptions {
    #[cfg(feature = "disable-upload")]
    pub fn disable_upload(&self) -> bool {
        self._disable_upload
    }

    #[cfg(not(feature = "disable-upload"))]
    pub const fn disable_upload(&self) -> bool {
        false
    }
}

// Torrent bencodee "info" + some precomputed fields based on it for frequent access.
pub struct TorrentMetadata {
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub torrent_bytes: Bytes,
    pub info_bytes: Bytes,
    pub file_infos: FileInfos,
}

impl TorrentMetadata {
    /// Total payload bytes, excluding BEP 52 piece-alignment gaps.
    pub fn payload_length(&self) -> u64 {
        self.info
            .v2
            .as_ref()
            .map_or_else(|| self.lengths().total_length(), |l| l.payload_length)
    }

    fn payload_piece_length(&self, piece: ValidPieceIndex) -> u32 {
        self.info.v2.as_ref().map_or_else(
            || self.lengths().piece_length(piece),
            |l| l.pieces[piece.get_usize()].bytes,
        )
    }

    pub fn v2_info_hash(&self) -> Option<librqbit_core::Id32> {
        self.info.v2.as_ref().map(|v| v.info_hash)
    }

    // BEP 52's last piece of each file can be short. Gaps in the aligned
    // storage layout are implicit and must never be requested on the wire.
    fn wire_length(&self, piece: ValidPieceIndex) -> u32 {
        if let Some(layout) = &self.info.v2 {
            return layout.pieces[piece.get() as usize].bytes;
        }
        self.lengths().piece_length(piece)
    }

    fn wire_chunk(&self, mut chunk: ChunkInfo) -> Option<ChunkInfo> {
        let remaining = self
            .wire_length(chunk.piece_index)
            .checked_sub(chunk.offset)?;
        chunk.size = chunk.size.min(remaining);
        (chunk.size > 0).then_some(chunk)
    }

    fn requested_chunk(
        &self,
        piece: ValidPieceIndex,
        begin: u32,
        length: u32,
    ) -> Option<ChunkInfo> {
        self.received_chunk(piece, begin, length).or_else(|| {
            if !self.info.v2.as_ref().is_some_and(|v| v.hybrid) {
                return None;
            }
            self.lengths()
                .chunk_info_from_received_data(piece, begin, length)
        })
    }

    fn received_chunk(&self, piece: ValidPieceIndex, begin: u32, length: u32) -> Option<ChunkInfo> {
        let storage_len = self
            .lengths()
            .piece_length(piece)
            .checked_sub(begin)?
            .min(CHUNK_SIZE);
        let chunk = self.wire_chunk(self.lengths().chunk_info_from_received_data(
            piece,
            begin,
            storage_len,
        )?)?;
        (chunk.size == length).then_some(chunk)
    }

    pub(crate) fn new(
        info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
        torrent_bytes: Bytes,
        info_bytes: Bytes,
    ) -> anyhow::Result<Self> {
        let file_infos = info
            .iter_file_details_ext()
            .map(|fd| {
                Ok::<_, anyhow::Error>(FileInfo {
                    relative_filename: fd.details.filename.to_pathbuf(),
                    offset_in_torrent: fd.offset,
                    piece_range: fd.pieces,
                    len: fd.details.len,
                    attrs: fd.details.attrs(),
                })
            })
            .collect::<anyhow::Result<Vec<FileInfo>>>()?;

        Ok(Self {
            info,
            torrent_bytes,
            info_bytes,
            file_infos,
        })
    }

    pub fn lengths(&self) -> &Lengths {
        self.info.lengths()
    }
}

/// Common information about torrent shared among all possible states.
///
// The reason it's not inlined into ManagedTorrent is to break the Arc cycle:
// ManagedTorrent contains the current torrent state, which in turn needs access to a bunch
// of stuff, but it shouldn't access the state.
pub struct ManagedTorrentShared {
    pub id: TorrentId,
    pub info_hash: Id20,
    pub(crate) alternate_hash: Option<Id20>,
    pub(crate) spawner: BlockingSpawner,
    pub trackers: HashSet<url::Url>,
    pub(crate) web_seeds: Vec<url::Url>,
    pub(crate) file_priorities: parking_lot::RwLock<Vec<crate::FilePriority>>,
    pub(crate) tracker_edits: tokio::sync::Mutex<()>,
    pub(crate) staging: crate::session::incomplete::Staging,
    pub(crate) storage_edit: tokio::sync::Mutex<()>,
    pub(crate) renames: parking_lot::RwLock<crate::session::relocate::Renames>,
    pub(crate) tracker_override: parking_lot::RwLock<Option<Vec<Vec<url::Url>>>>,
    pub(crate) tracker_tiers: Vec<Vec<url::Url>>,
    pub(crate) transfers: Arc<Transfers>,
    pub(crate) labels: parking_lot::RwLock<crate::TorrentLabels>,
    pub(crate) seeding: parking_lot::Mutex<live::seeding::Clock>,
    pub(crate) resumed_clean: std::sync::atomic::AtomicBool,
    pub(crate) verified_resume:
        parking_lot::Mutex<Option<crate::session_persistence::resume::CleanResume>>,
    pub(crate) tracker_reports:
        Arc<RwLock<std::collections::BTreeMap<url::Url, crate::TrackerStatus>>>,
    pub(crate) peer_limit: Arc<PeerLimit>,
    pub(crate) ratelimits: Limits,
    pub peer_id: Id20,
    pub span: tracing::Span,
    pub(crate) options: ManagedTorrentOptions,
    pub(crate) connector: Arc<StreamConnector>,
    pub(crate) storage_factory: BoxStorageFactory,
    pub(crate) session: Weak<Session>,

    // "dn" from magnet link
    pub(crate) magnet_name: Option<String>,

    pub(crate) client_name_and_version: String,
}

impl ManagedTorrentShared {
    pub(crate) fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

/// Payload traffic. Existing files and local verification do not contribute.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TransferTotals {
    pub uploaded_bytes: u64,
    pub downloaded_bytes: u64,
}

#[derive(Default)]
pub(crate) struct Transfers {
    pub uploaded: std::sync::atomic::AtomicU64,
    pub downloaded: std::sync::atomic::AtomicU64,
}

impl Transfers {
    pub(crate) fn snapshot(&self) -> TransferTotals {
        TransferTotals {
            uploaded_bytes: self.uploaded.load(Ordering::Relaxed),
            downloaded_bytes: self.downloaded.load(Ordering::Relaxed),
        }
    }
}

pub struct ManagedTorrent {
    // Static torrent configuration that doesn't change.
    pub shared: Arc<ManagedTorrentShared>,
    // Torrent metadata. Maybe be None when the magnet is resolving (not implemented yet)
    pub metadata: ArcSwapOption<TorrentMetadata>,
    pub(crate) state_change_notify: Notify,
    pub(crate) locked: RwLock<ManagedTorrentLocked>,
}

impl ManagedTorrent {
    /// Totals survive pause and resume. Session persistence also saves them across restarts.
    pub fn transfer_totals(&self) -> TransferTotals {
        self.shared.transfers.snapshot()
    }

    /// Number of accepted BEP 19 mirror URLs.
    pub fn web_seed_count(&self) -> usize {
        self.shared.web_seeds.len()
    }

    /// Current per-torrent caps in addition to any session limits.
    pub fn limits(&self) -> TorrentLimits {
        TorrentLimits {
            peer_limit: self.shared.peer_limit.get(),
            rates: self.shared.ratelimits.get_config(),
        }
    }

    /// Changing caps leaves existing peer connections intact. New peers wait
    /// for usage to fall under the cap. The settings survive pause/resume.
    pub fn set_limits(&self, config: TorrentLimits) {
        self.shared.peer_limit.set(Some(config.peer_limit));
        self.shared
            .ratelimits
            .set_upload_bps(config.rates.upload_bps);
        self.shared
            .ratelimits
            .set_download_bps(config.rates.download_bps);
    }

    /// Remove per-torrent limits and inherit the session peer cap.
    pub fn clear_limits(&self) {
        self.shared.peer_limit.set(None);
        self.shared.ratelimits.set_upload_bps(None);
        self.shared.ratelimits.set_download_bps(None);
    }

    /// Request a fresh announce, honoring the tracker's minimum interval.
    /// Returns false if the torrent is paused or has no active trackers.
    pub fn reannounce(&self) -> bool {
        self.live().is_some_and(|live| live.reannounce())
    }

    /// Refresh counts on the active announce endpoint without contacting backup trackers.
    pub async fn scrape_tracker(&self) -> Result<crate::TrackerCounts, crate::ScrapeError> {
        let scrape = self
            .live()
            .and_then(|live| live.tracker_scrape())
            .ok_or(crate::ScrapeError::Inactive)?;
        scrape.scrape().await
    }

    /// True after a clean JSON fast-resume that did not read any payload.
    pub fn resumed_without_recheck(&self) -> bool {
        self.shared.resumed_clean.load(Ordering::Acquire)
    }

    pub fn id(&self) -> TorrentId {
        self.shared.id
    }

    pub fn name(&self) -> Option<String> {
        if let Some(m) = &*self.metadata.load() {
            return m
                .info
                .name()
                .map(|n| n.into_owned())
                .or_else(|| self.shared.magnet_name.clone());
        }
        self.shared.magnet_name.clone()
    }

    pub fn shared(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    /// The resolved on-disk folder this torrent's files are written under.
    pub fn output_folder(&self) -> &Path {
        self.shared.options.output_folder.path()
    }

    pub fn with_metadata<R>(
        &self,
        mut f: impl FnMut(&Arc<TorrentMetadata>) -> R,
    ) -> anyhow::Result<R> {
        let r = self.metadata.load();
        let r = r.as_ref().context("torrent is not resolved")?;
        Ok(f(r))
    }

    /// The primary wire info hash and, for validated hybrids, the other
    /// swarm's 20-byte identifier. Both are valid for Session::get.
    pub fn swarm_hashes(&self) -> impl Iterator<Item = Id20> + '_ {
        std::iter::once(self.info_hash()).chain(self.shared.alternate_hash)
    }

    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }

    pub fn file_priorities(&self) -> Vec<crate::FilePriority> {
        self.shared.file_priorities.read().clone()
    }

    pub fn only_files(&self) -> Option<Vec<usize>> {
        self.locked.read().only_files.clone()
    }

    pub fn with_state<R>(&self, f: impl FnOnce(&ManagedTorrentState) -> R) -> R {
        f(&self.locked.read().state)
    }

    pub(crate) fn with_state_mut<R>(&self, f: impl FnOnce(&mut ManagedTorrentState) -> R) -> R {
        f(&mut self.locked.write().state)
    }

    pub(crate) fn with_chunk_tracker<R>(
        &self,
        f: impl FnOnce(&ChunkTracker) -> R,
    ) -> anyhow::Result<R> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Paused(p) => Ok(f(&p.chunk_tracker)),
            ManagedTorrentState::Live(l) => Ok(f(l
                .lock_read("chunk_tracker")
                .get_chunks()
                .context("error getting chunks")?)),
            _ => bail!("no chunk tracker, torrent neither paused nor live"),
        }
    }

    /// Get the live state if the torrent is live.
    pub fn live(&self) -> Option<Arc<TorrentStateLive>> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Live(live) => Some(live.clone()),
            _ => None,
        }
    }

    // Get live torrent but wait a bit until it's initialized if it is
    pub(crate) async fn live_wait_initializing(
        &self,
        duration: Duration,
    ) -> Option<Arc<TorrentStateLive>> {
        timeout(duration, self.wait_until_initialized())
            .await
            .ok()?
            .ok()?;
        self.live()
    }

    fn stop_with_error(&self, error: anyhow::Error) {
        let mut g = self.locked.write();

        match g.state.take() {
            ManagedTorrentState::Live(live) => {
                if let Err(err) = live.pause() {
                    warn!(
                        id = self.shared.id,
                        info_hash = ?self.shared.info_hash,
                        "error pausing live torrent during fatal error handling: {err:#}",
                    );
                }
            }
            ManagedTorrentState::Error(e) => {
                warn!(
                    id = self.shared.id,
                    info_hash = ?self.shared.info_hash,
                    "bug: torrent already was in error state when trying to stop it. Previous error was: {e:#}",
                );
            }
            ManagedTorrentState::None => {
                warn!(
                    id = self.shared.id,
                    info_hash = ?self.shared.info_hash,
                    "bug: torrent encountered in None state during fatal error handling"
                )
            }
            _ => {}
        };

        self.state_change_notify.notify_waiters();

        self.shared.refresh_activity();
        g.state = ManagedTorrentState::Error(error)
    }

    /// start_paused: if set, the torrent will initialize (check file integrity), but will not start
    pub(crate) fn start(self: &Arc<Self>, start_paused: bool) -> anyhow::Result<()> {
        self.start_internal(start_paused, false)
    }

    fn start_from_queue(self: &Arc<Self>) -> anyhow::Result<()> {
        self.start_internal(false, true)
    }

    fn start_internal(self: &Arc<Self>, start_paused: bool, admitted: bool) -> anyhow::Result<()> {
        fn _start<'a>(
            t: &'a Arc<ManagedTorrent>,
            start_paused: bool,
            session: Arc<Session>,
            g: Option<parking_lot::RwLockWriteGuard<'a, ManagedTorrentLocked>>,
            token: CancellationToken,
            admitted: bool,
        ) -> anyhow::Result<()> {
            let mut g = g.unwrap_or_else(|| t.locked.write());

            match &g.state {
                ManagedTorrentState::Live(_) => {
                    bail!("torrent is already live");
                }
                ManagedTorrentState::Initializing(init) => {
                    let init = init.clone();
                    init.clear_pause_request();
                    if !init.try_start_check() {
                        return Ok(());
                    }

                    let t = t.clone();
                    let span = t.shared().span.clone();
                    let token = token.clone();

                    spawn_with_cancel(
                        debug_span!(parent: span.clone(), "initialize_and_start"),
                        "initialize_and_start",
                        token.clone(),
                        async move {
                            let concurrent_init_semaphore =
                                session.concurrent_initialize_semaphore.clone();
                            let _permit = concurrent_init_semaphore
                                .acquire()
                                .await
                                .context("bug: concurrent init semaphore was closed")?;

                            let check_result = init.check().await;
                            init.finish_check();

                            match check_result {
                                Ok(paused) => {
                                    let mut g = t.locked.write();
                                    if let ManagedTorrentState::Initializing(_) = &g.state {
                                    } else {
                                        debug!(
                                            "no need to start torrent anymore, as it switched state from initializing"
                                        );
                                        return Ok(());
                                    }

                                    if paused.hns().finished() && paused.hns().selected_bytes > 0 {
                                        t.shared.schedule_move();
                                    }
                                    g.state = ManagedTorrentState::Paused(paused);
                                    t.state_change_notify.notify_waiters();
                                    _start(&t, g.paused, session, Some(g), token, false)
                                }
                                Err(err) => {
                                    if init.is_pause_requested() {
                                        debug!("initial check paused");
                                        t.state_change_notify.notify_waiters();
                                        return Ok(());
                                    }

                                    let result = anyhow::anyhow!("{:?}", err);
                                    t.locked.write().state = ManagedTorrentState::Error(err);
                                    t.state_change_notify.notify_waiters();
                                    Err(result)
                                }
                            }
                        },
                    );
                    Ok(())
                }
                ManagedTorrentState::Paused(_) => {
                    if start_paused || session.activity.closing() {
                        return Ok(());
                    }
                    if !admitted && session.activity.enabled() {
                        session.activity.refresh();
                        t.state_change_notify.notify_waiters();
                        return Ok(());
                    }
                    let paused = g.state.take().assert_paused();
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let live = TorrentStateLive::new(paused, tx, token.clone())?;
                    g.state = ManagedTorrentState::Live(live.clone());
                    t.state_change_notify.notify_waiters();

                    spawn_fatal_errors_receiver(t, rx, token);
                    if let Some(peer_rx) = session.live_peers(&live) {
                        spawn_peer_adder(&live, peer_rx);
                    }
                    Ok(())
                }
                ManagedTorrentState::Error(_) => {
                    let metadata = t.metadata.load_full().expect("TODO");
                    let initializing = Arc::new(TorrentStateInitializing::new(
                        t.shared.clone(),
                        metadata.clone(),
                        g.only_files.clone(),
                        t.shared
                            .storage_factory
                            .create_and_init(t.shared(), &metadata)?,
                        true,
                    ));
                    g.state = ManagedTorrentState::Initializing(initializing.clone());
                    t.state_change_notify.notify_waiters();

                    // Recurse.
                    _start(t, start_paused, session, Some(g), token, false)
                }
                ManagedTorrentState::None => bail!("bug: torrent is in empty state"),
            }
        }

        let session = self
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let mut g = self.locked.write();
        // The user can pause or remove an entry while the queue is awaiting
        // tracker responses. A stale admission must never undo that decision.
        if admitted && (g.paused || !matches!(&g.state, ManagedTorrentState::Paused(_))) {
            return Ok(());
        }
        g.paused = start_paused;
        let cancellation_token = session.cancellation_token().child_token();

        _start(
            self,
            start_paused,
            session,
            Some(g),
            cancellation_token,
            admitted,
        )
    }

    /// Discard saved verification state and schedule a complete check. This
    /// preserves the handle, file selection, limits and transfer accounting.
    pub async fn force_recheck(self: &Arc<Self>) -> std::result::Result<(), RecheckError> {
        let _operation = self.shared.storage_edit.lock().await;
        let (was_paused, was_live) = {
            let state = self.locked.read();
            match &state.state {
                ManagedTorrentState::Live(_) => (false, true),
                ManagedTorrentState::Paused(_) => (state.paused, false),
                _ => return Err(RecheckError::Busy),
            }
        };
        if was_live {
            self.pause().await.map_err(RecheckError::Pause)?;
        }
        self.shared
            .spawner
            .block_in_place_with_semaphore(|| {
                let mut g = self.locked.write();
                let ManagedTorrentState::Paused(paused) = &g.state else {
                    return Err(RecheckError::Busy);
                };
                let files = paused
                    .files
                    .reopen_for_recheck(&paused.metadata)
                    .map_err(RecheckError::Storage)?;
                let mut init = TorrentStateInitializing::new(
                    self.shared.clone(),
                    paused.metadata.clone(),
                    g.only_files.clone(),
                    files,
                    true,
                );
                init.streams = paused.streams.clone();
                self.shared.verified_resume.lock().take();
                self.shared.resumed_clean.store(false, Ordering::Release);
                g.state = ManagedTorrentState::Initializing(Arc::new(init));
                self.state_change_notify.notify_waiters();
                Ok::<_, RecheckError>(())
            })
            .await?;
        self.start(was_paused).map_err(RecheckError::Start)
    }

    pub fn is_paused(&self) -> bool {
        self.locked.read().paused
    }

    /// Pause the torrent if it's live.
    pub(crate) async fn pause(&self) -> anyhow::Result<()> {
        let trackers = self.pause_now()?;
        self.shared.refresh_activity();
        if let Some(trackers) = trackers {
            trackers.stop().await;
        }
        Ok(())
    }

    fn pause_now(&self) -> anyhow::Result<Option<tracker_comms::TrackerHandle>> {
        let mut g = self.locked.write();
        match &g.state {
            ManagedTorrentState::Live(live) => {
                let paused = live.pause()?;
                let trackers = live.take_trackers();
                g.state = ManagedTorrentState::Paused(paused);
                g.paused = true;
                self.state_change_notify.notify_waiters();
                Ok(trackers)
            }
            ManagedTorrentState::Initializing(init) => {
                let init = init.clone();
                g.paused = true;
                init.request_pause();
                self.state_change_notify.notify_waiters();
                Ok(None)
            }
            ManagedTorrentState::Paused(_) if !g.paused => {
                g.paused = true;
                self.state_change_notify.notify_waiters();
                Ok(None)
            }
            ManagedTorrentState::Paused(_) => {
                bail!("torrent is already paused");
            }
            ManagedTorrentState::Error(_) => {
                bail!("can't pause torrent in error state")
            }
            ManagedTorrentState::None => bail!("bug: torrent is in empty state"),
        }
    }

    /// Get stats.
    pub fn stats(&self) -> TorrentStats {
        use stats::TorrentStatsState as S;
        let mut active_tracker = None;
        let mut resp = TorrentStats {
            total_bytes: self
                .metadata
                .load()
                .as_ref()
                .map(|r| r.payload_length())
                .unwrap_or_default(),
            file_progress: Vec::new(),
            queued: false,
            state: S::Error,
            error: None,
            progress_bytes: 0,
            uploaded_bytes: 0,
            all_time: self.transfer_totals(),
            seeding: self.seed_stats(),
            labels: self.labels(),
            trackers: self
                .shared
                .tracker_reports
                .read()
                .values()
                .cloned()
                .collect(),
            finished: false,
            live: None,
        };

        {
            let g = self.locked.read();
            match &g.state {
                ManagedTorrentState::Initializing(i) => {
                    resp.state = S::Initializing { paused: g.paused };
                    resp.progress_bytes = i.checked_bytes.load(Ordering::Relaxed);
                }
                ManagedTorrentState::Paused(p) => {
                    resp.queued = !g.paused;
                    resp.state = S::Paused;
                    let hns = p.hns();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.file_progress = p.chunk_tracker.per_file_have_bytes().to_owned();
                }
                ManagedTorrentState::Live(l) => {
                    active_tracker = l.tracker_scrape().and_then(|s| s.active_position());
                    resp.state = S::Live;
                    let live_stats = LiveStats::from(l.as_ref());
                    let hns = l.get_hns().unwrap_or_default();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.uploaded_bytes = l.get_uploaded_bytes();
                    resp.file_progress = l
                        .lock_read("file_progress")
                        .get_chunks()
                        .ok()
                        .map(|c| c.per_file_have_bytes().to_owned())
                        .unwrap_or_default();
                    resp.live = Some(live_stats);
                }
                ManagedTorrentState::Error(e) => {
                    resp.state = S::Error;
                    resp.error = Some(format!("{e:?}"))
                }
                ManagedTorrentState::None => {
                    resp.state = S::Error;
                    resp.error = Some("bug: torrent in broken \"None\" state".to_string());
                }
            }
        }

        // Reports survive pause and unpause, registrations do not. Present
        // them in configured order regardless of private URL content.
        for report in &mut resp.trackers {
            report.active = active_tracker == Some((report.tier, report.position));
        }
        resp.trackers.sort_unstable_by_key(|r| (r.tier, r.position));
        resp
    }

    /// Capture verified, queued and in-flight pieces with their piece length.
    /// Verification and scheduling state are read under the same state lock.
    pub fn get_piece_snapshot(&self) -> Option<PieceSnapshot> {
        self.with_state(|s| match s {
            ManagedTorrentState::Live(l) => l.get_piece_snapshot(),
            ManagedTorrentState::Paused(p) => Some(PieceSnapshot::from_have(
                p.chunk_tracker.get_have_pieces().as_slice(),
                p.metadata.lengths(),
            )),
            _ => None,
        })
    }

    #[inline(never)]
    pub fn wait_until_initialized(&self) -> BoxFuture<'_, anyhow::Result<()>> {
        async move {
            // TODO: rewrite, this polling is horrible
            loop {
                let done = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) => Ok(false),
                    ManagedTorrentState::Error(e) => bail!("{:?}", e),
                    ManagedTorrentState::None => bail!("bug: torrent state is None"),
                    _ => Ok(true),
                })?;
                if done {
                    return Ok(());
                }
                let _ = timeout(
                    Duration::from_millis(100),
                    self.state_change_notify.notified(),
                )
                .await;
            }
        }
        .boxed()
    }

    #[inline(never)]
    pub fn wait_until_completed(&self) -> BoxFuture<'_, anyhow::Result<()>> {
        async move {
            loop {
                // Register before inspecting state so a demotion cannot strand
                // us waiting for a live state whose peer tasks already stopped.
                let changed = self.state_change_notify.notified();
                let live = self.with_state(|s| match s {
                    ManagedTorrentState::Live(l) => Ok(Some(l.clone())),
                    ManagedTorrentState::Error(e) => bail!("{:?}", e),
                    ManagedTorrentState::None => bail!("torrent has been removed"),
                    _ => Ok(None),
                })?;
                if let Some(live) = live {
                    tokio::select! {
                        _ = changed => continue,
                        _ = live.wait_until_completed() => break,
                    }
                } else if self.with_state(
                    |state| matches!(state,ManagedTorrentState::Paused(p) if p.hns().finished()),
                ) {
                    break;
                } else {
                    changed.await;
                }
            }
            self.finish_staging().await
        }
        .boxed()
    }

    // Returns true if needed to unpause torrent.
    // This is just implementation detail - it's easier to pause/unpause than to tinker with internals.
    pub(crate) fn update_only_files(&self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref().context("torrent is not resolved")?;
        let file_count = metadata.file_infos.len();
        for f in only_files.iter().copied() {
            if f >= file_count {
                anyhow::bail!("only_files contains invalid value {f}")
            }
        }

        // if live, need to update chunk tracker
        // - if already finished: need to pause, then unpause (to reopen files etc)
        // if paused, need to update chunk tracker

        let mut g = self.locked.write();
        match &mut g.state {
            ManagedTorrentState::Initializing(_) => bail!("can't update initializing torrent"),
            ManagedTorrentState::Error(_) => {}
            ManagedTorrentState::None => {}
            ManagedTorrentState::Paused(p) => {
                p.update_only_files(only_files)?;
                if p.hns().finished() && p.hns().selected_bytes > 0 {
                    self.shared.schedule_move();
                }
            }
            ManagedTorrentState::Live(l) => {
                l.update_only_files(only_files)?;
            }
        };

        g.only_files = Some(only_files.iter().copied().collect());
        self.shared.refresh_activity();
        Ok(())
    }
}

pub type ManagedTorrentHandle = Arc<ManagedTorrent>;

fn spawn_fatal_errors_receiver(
    state: &Arc<ManagedTorrent>,
    rx: tokio::sync::oneshot::Receiver<anyhow::Error>,
    token: CancellationToken,
) {
    let span = state.shared.span.clone();
    let id = state.shared.id;
    let info_hash = state.shared.info_hash;
    let state = Arc::downgrade(state);
    spawn_with_cancel::<&'static str>(
        debug_span!(parent: span, "fatal_errors_receiver"),
        "fatal_errors_receiver",
        token,
        async move {
            let e = match rx.await {
                Ok(e) => e,
                Err(_) => return Ok(()),
            };
            if let Some(state) = state.upgrade() {
                state.stop_with_error(e);
            } else {
                warn!(
                    ?id,
                    ?info_hash,
                    "tried to stop the torrent with error, but couldn't upgrade the arc"
                );
            }
            Ok(())
        },
    );
}

pub(crate) fn spawn_peer_adder(live: &Arc<TorrentStateLive>, mut peer_rx: PeerStream) {
    live.spawn(
        debug_span!(parent: live.torrent().span.clone(), "external_peer_adder"),
        format!("[{}]external_peer_adder", live.shared.id),
        {
            let live = live.clone();
            async move {
                let live = {
                    let weak = Arc::downgrade(&live);
                    drop(live);
                    weak
                };

                loop {
                    match timeout(Duration::from_secs(5), peer_rx.next()).await {
                        Ok(Some(peer)) => {
                            trace!(?peer, "received peer");
                            let live = match live.upgrade() {
                                Some(live) => live,
                                None => return Ok(()),
                            };
                            live.add_peer_if_not_seen(peer)?;
                        }
                        Ok(None) => {
                            debug!("peer_rx closed, closing peer adder");
                            return Ok(());
                        }
                        // If timeout, check if the torrent is live.
                        Err(_) if live.strong_count() == 0 => {
                            debug!("timed out waiting for peers, torrent isn't live, closing peer adder");
                            return Ok(());
                        }
                        Err(_) => continue,
                    }
                }
            }
        },
    );
}

#[derive(thiserror::Error, Debug)]
pub enum RecheckError {
    #[error("A recheck requires a live or paused torrent")]
    Busy,
    #[error("Could not pause the torrent")]
    Pause(#[source] anyhow::Error),
    #[error("Could not reopen the payload")]
    Storage(#[source] anyhow::Error),
    #[error("Could not schedule the integrity check")]
    Start(#[source] anyhow::Error),
}
