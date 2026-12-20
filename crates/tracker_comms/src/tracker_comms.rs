use std::collections::HashSet;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use futures::StreamExt;
use futures::stream::BoxStream;
use tracing::debug;
use tracing::trace;
use url::Url;

use crate::tracker_comms_http;
use crate::tracker_comms_http::TrackerRequestEvent as Event;
use crate::tracker_comms_udp;
use crate::tracker_comms_udp::UdpTrackerClient;
use librqbit_core::dns::HostResolver;
use librqbit_core::hash_id::Id20;
use rand::seq::SliceRandom;
use tokio::sync::Notify;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const DEFAULT_ANNOUNCE_PORT: u16 = 4240;
const PORT_CHANGE_REANNOUNCE_MIN_INTERVAL: Duration = Duration::from_secs(5);

struct AnnounceIntervals {
    regular: Duration,
    minimum: Duration,
}

#[cfg(test)]
mod port_tests;
mod scrape;
pub use scrape::{ScrapeError, TrackerCounts, TrackerScrape, TrackerStatus};

#[derive(Debug, thiserror::Error)]
#[error("tracker failure")]
pub(crate) struct TrackerFailure(pub String);

// Announce and single-hash scrape responses should be small. Enforce the
// same bound on decoded chunks even when no Content-Length is present.
const MAX_TRACKER_BYTES: usize = 2 * 1024 * 1024;

async fn read_body(mut response: reqwest::Response) -> anyhow::Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|n| n > MAX_TRACKER_BYTES as u64)
    {
        anyhow::bail!("tracker response is too large");
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > MAX_TRACKER_BYTES - bytes.len() {
            anyhow::bail!("tracker response is too large");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn message(url: &Url, text: &str) -> String {
    // Redact both the encoded URL and decoded values before truncation.
    // Mark spans in the original message so overlapping fields cannot
    // obscure a longer match or expand a prior replacement.
    if text.len() > 4096 || url.as_str().len() > 16 * 1024 {
        return "Tracker message omitted".into();
    }
    let text: String = text.chars().filter(|c| !c.is_control()).collect();
    let mut sensitive = vec![false; text.len()];
    let mut mark = |part: &str| {
        if part.is_empty() {
            return;
        }
        for (start, _) in text.match_indices(part) {
            sensitive[start..start + part.len()].fill(true);
        }
    };
    let fields = url
        .path_segments()
        .into_iter()
        .flatten()
        .filter(|v| !matches!(*v, "announce" | "announce.php"))
        .chain([url.username()])
        .chain(url.password())
        .chain(
            url.query()
                .into_iter()
                .flat_map(|q| q.split('&'))
                .map(|p| p.split_once('=').map_or(p, |(_, v)| v)),
        );
    for value in fields {
        mark(value);
        if let Ok(decoded) = urlencoding::decode(value) {
            mark(&decoded);
        }
    }
    for (_, value) in url.query_pairs() {
        mark(&value);
    }
    let mut output = String::new();
    let mut redacting = false;
    for (i, c) in text.char_indices() {
        if !sensitive[i] {
            output.push(c);
        } else if !redacting {
            output.push_str("[redacted]");
        }
        redacting = sensitive[i];
    }
    output.chars().take(512).collect()
}

pub struct TrackerComms {
    info_hash: Id20,
    peer_id: Id20,
    stats: Box<dyn TorrentStatsProvider>,
    force_tracker_interval: Option<Duration>,
    udp: UdpTrackerClient,
    announce_port_rx: watch::Receiver<Option<u16>>,
    reqwest_client: reqwest::Client,
    resolver: Option<Arc<dyn HostResolver>>,
    key: u32,
    // IDs are opaque and scoped to this torrent and exact announce URL.
    tracker_ids: parking_lot::Mutex<std::collections::HashMap<Url, String>>,
}

#[derive(Default)]
pub enum TrackerCommsStatsState {
    #[default]
    None,
    Initializing,
    Paused,
    PartialSeed,
    Live,
}

#[derive(Default)]
pub struct TrackerCommsStats {
    pub uploaded_bytes: u64,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    /// Verified bytes on disk, independent of traffic or file selection.
    pub have_bytes: Option<u64>,
    pub torrent_state: TrackerCommsStatsState,
}

impl TrackerCommsStats {
    pub fn get_left_to_download_bytes(&self) -> u64 {
        self.total_bytes
            .saturating_sub(self.have_bytes.unwrap_or(self.downloaded_bytes))
    }

    pub fn is_completed(&self) -> bool {
        self.total_bytes != 0 && self.get_left_to_download_bytes() == 0
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;

    /// Called before distributing peers so a private swarm can retire old connections.
    fn on_peers(&self, _switched: bool, _peers: &[SocketAddr]) {}
    fn on_status(&self, _url: &Url, _status: TrackerStatus) {}
    fn on_scrape(&self, _url: &Url, _counts: TrackerCounts) {}
}

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        Default::default()
    }
}

const STOP_DEADLINE: Duration = Duration::from_secs(2);
const REQUEST_DEADLINE: Duration = Duration::from_secs(20);

// Retain the configured order across BEP 12 shuffles and promotions. A
// sanitized origin alone cannot identify two private paths on one host.
#[derive(Clone, PartialEq, Eq)]
struct TrackerTarget {
    url: Url,
    tier: usize,
    position: usize,
}

pub struct TrackerHandle {
    pub scrape: TrackerScrape,
    completed: Arc<Notify>,
    refresh: Arc<Notify>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl TrackerHandle {
    /// Request an ordinary announce. Coalesce requests during the minimum interval.
    pub fn reannounce(&self) {
        self.refresh.notify_one();
    }

    pub fn completed(&self) {
        self.completed.notify_one();
    }

    /// End this registration without a stop event, for when a handle with the
    /// same peer id and port announces at once: the tracker then sees one
    /// continuous peer, and no late stop can unregister the successor.
    pub fn hand_over(mut self) {
        self.task.abort();
        // Drop cancels the token; the aborted task must not see that as a stop.
        self.stop = CancellationToken::new();
    }

    pub async fn stop(mut self) {
        self.stop.cancel();
        if tokio::time::timeout(STOP_DEADLINE, &mut self.task)
            .await
            .is_err()
        {
            self.task.abort();
        }
    }
}

impl Drop for TrackerHandle {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct AnnounceResponse {
    counts: TrackerCounts,
    warning: Option<String>,
    interval: AnnounceIntervals,
    peers: Vec<SocketAddr>,
}

#[derive(Clone, Copy, Debug)]
enum UdpTrackerResolveResult {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
    resolver: Option<&dyn HostResolver>,
) -> anyhow::Result<UdpTrackerResolveResult> {
    let res = match host {
        url::Host::Domain(name) => {
            // Use the first IPv4 and the first IPv6 addresses only.

            let mut v4: Option<SocketAddrV4> = None;
            let mut v6: Option<SocketAddrV6> = None;
            let addrs = match resolver {
                Some(resolver) => resolver.resolve(name, port).await?,
                None => tokio::net::lookup_host((name, port))
                    .await
                    .with_context(|| format!("error looking up hostname {name}"))?
                    .collect(),
            };
            for addr in addrs {
                match (v4, v6, addr) {
                    (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
                    (_, None, SocketAddr::V6(addr)) => v6 = Some(addr),
                    _ => continue,
                }
            }
            let res = match (v4, v6) {
                (Some(v4), Some(v6)) => UdpTrackerResolveResult::Two(v4, v6),
                (Some(v4), None) => UdpTrackerResolveResult::One(v4.into()),
                (None, Some(v6)) => UdpTrackerResolveResult::One(v6.into()),
                _ => anyhow::bail!("zero addresses returned looking up {name}"),
            };
            trace!(?res, "resolved");
            res
        }
        url::Host::Ipv4(addr) => UdpTrackerResolveResult::One((addr, port).into()),
        url::Host::Ipv6(addr) => UdpTrackerResolveResult::One((addr, port).into()),
    };
    Ok(res)
}

impl TrackerComms {
    fn announce_port_from(rx: &mut watch::Receiver<Option<u16>>) -> u16 {
        (*rx.borrow_and_update()).unwrap_or(DEFAULT_ANNOUNCE_PORT)
    }

    async fn sleep_until_interval_or_port_change(
        announce_port_rx: &mut watch::Receiver<Option<u16>>,
        interval: Duration,
        last_announce_at: Option<Instant>,
        minimum: Duration,
    ) {
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            changed = announce_port_rx.changed() => {
                if changed.is_ok() {
                    if let Some(last_announce_at) = last_announce_at {
                        let elapsed = last_announce_at.elapsed();
                        let minimum = minimum.max(PORT_CHANGE_REANNOUNCE_MIN_INTERVAL);
                        if elapsed < minimum {
                            tokio::time::sleep(minimum - elapsed).await;
                        }
                    }
                    debug!(
                        announce_port = ?*announce_port_rx.borrow(),
                        "announce port changed; waking tracker monitor for reannounce"
                    );
                } else {
                    tokio::time::sleep(interval).await;
                }
            }
        }
    }

    // TODO: fix too many args
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        info_hash: Id20,
        peer_id: Id20,
        trackers: HashSet<Url>,
        stats: Box<dyn TorrentStatsProvider>,
        force_interval: Option<Duration>,
        announce_port: u16,
        reqwest_client: reqwest::Client,
        udp_client: UdpTrackerClient,
    ) -> Option<BoxStream<'static, SocketAddr>> {
        Self::start_with_options(
            info_hash,
            peer_id,
            trackers,
            stats,
            force_interval,
            watch::channel(Some(announce_port)).1,
            reqwest_client,
            udp_client,
            None,
        )
    }

    /// Start with live port updates and optional caller-supplied DNS.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_options(
        info_hash: Id20,
        peer_id: Id20,
        trackers: HashSet<Url>,
        stats: Box<dyn TorrentStatsProvider>,
        force_interval: Option<Duration>,
        announce_port_rx: watch::Receiver<Option<u16>>,
        reqwest_client: reqwest::Client,
        udp_client: UdpTrackerClient,
        resolver: Option<Arc<dyn HostResolver>>,
    ) -> Option<BoxStream<'static, SocketAddr>> {
        let trackers = trackers.into_iter().filter(supported).collect::<Vec<_>>();
        if trackers.is_empty() {
            return None;
        }
        let comms = Arc::new(Self::new(
            info_hash,
            peer_id,
            stats,
            force_interval,
            announce_port_rx,
            reqwest_client,
            udp_client,
            resolver,
        ));
        // The legacy API takes an unordered set of independent trackers.
        let streams = trackers.into_iter().map(move |url| {
            let comms = comms.clone();
            async_stream::stream! {
                let (mut peers, _handle) = comms.start_tiers(vec![vec![url]], false, CancellationToken::new()).unwrap();
                while let Some(peer) = peers.next().await {
                    yield peer;
                }
            }.boxed()
        });
        Some(futures::stream::select_all(streams).boxed())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        info_hash: Id20,
        peer_id: Id20,
        stats: Box<dyn TorrentStatsProvider>,
        force_tracker_interval: Option<Duration>,
        announce_port_rx: watch::Receiver<Option<u16>>,
        reqwest_client: reqwest::Client,
        udp: UdpTrackerClient,
        resolver: Option<Arc<dyn HostResolver>>,
    ) -> Self {
        Self {
            info_hash,
            peer_id,
            stats,
            force_tracker_interval,
            announce_port_rx,
            reqwest_client,
            udp,
            resolver,
            key: rand::random(),
            tracker_ids: Default::default(),
        }
    }

    /// BEP 12 tiers. BEP 27 keeps a private swarm on the successful URL until it fails.
    pub fn start_tiers(
        self: Arc<Self>,
        tiers: Vec<Vec<Url>>,
        private: bool,
        stop: CancellationToken,
    ) -> Option<(BoxStream<'static, SocketAddr>, TrackerHandle)> {
        let mut seen = HashSet::new();
        let mut targets = Vec::with_capacity(tiers.len());
        for (tier, urls) in tiers.into_iter().enumerate() {
            let mut row = Vec::with_capacity(urls.len());
            for (position, url) in urls.into_iter().enumerate() {
                if supported(&url) && seen.insert(url.clone()) {
                    row.push(TrackerTarget {
                        url,
                        tier,
                        position,
                    });
                }
            }
            if !row.is_empty() {
                row.shuffle(&mut rand::rng());
                targets.push(row);
            }
        }
        let tiers = targets;
        if tiers.is_empty() {
            return None;
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let completed = Arc::new(Notify::new());
        let refresh = Arc::new(Notify::new());
        let initially_complete = self.stats.get().is_completed();
        let scraper = TrackerScrape {
            comms: self.clone(),
            active: Default::default(),
            stop: stop.clone(),
        };
        let task = tokio::spawn({
            let active_url = scraper.active.clone();
            let completed = completed.clone();
            let refresh = refresh.clone();
            let stop = stop.clone();
            async move {
                self.monitor(
                    tiers,
                    private,
                    tx,
                    stop,
                    completed,
                    refresh,
                    initially_complete,
                    active_url,
                )
                .await;
            }
        });
        let stream = async_stream::stream! {
            while let Some(peer) = rx.recv().await {
                yield peer;
            }
        };
        Some((
            stream.boxed(),
            TrackerHandle {
                scrape: scraper,
                completed,
                refresh,
                stop,
                task,
            },
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn monitor(
        &self,
        mut tiers: Vec<Vec<TrackerTarget>>,
        private: bool,
        tx: tokio::sync::mpsc::Sender<SocketAddr>,
        stop: CancellationToken,
        completed: Arc<Notify>,
        refresh: Arc<Notify>,
        mut completion_sent: bool,
        active_url: Arc<parking_lot::Mutex<Option<TrackerTarget>>>,
    ) {
        let mut port_rx = self.announce_port_rx.clone();
        let mut active: Option<Url> = None;
        let mut pending_start = None;
        // Keep the completion future outside the cancellable monitor. If a
        // user pauses immediately at 100%, finish this same request once.
        let mut pending_completion = None;
        let mut retry = Duration::from_secs(10);
        let run = async {
            loop {
                let mut success = None;
                for tier in &mut tiers {
                    for i in 0..tier.len() {
                        let target = &tier[i];
                        let url = &target.url;
                        let starting = active.as_ref() != Some(url);
                        let event = if starting {
                            pending_start = Some(url.clone());
                            Some(Event::Started)
                        } else if !completion_sent && self.stats.get().is_completed() {
                            completion_sent = true;
                            Some(Event::Completed)
                        } else {
                            None
                        };
                        let port = Self::announce_port_from(&mut port_rx);
                        let sent = Instant::now();
                        let result = if matches!(event, Some(Event::Completed)) {
                            let target = url.clone();
                            let request = pending_completion.insert(Box::pin(async move {
                                self.announce(&target, event, port).await
                            }));
                            let result = tokio::time::timeout(REQUEST_DEADLINE, request).await;
                            pending_completion = None;
                            result
                        } else {
                            tokio::time::timeout(REQUEST_DEADLINE, self.announce(url, event, port))
                                .await
                        };
                        pending_start = None;
                        let endpoint = format!(
                            "{}://{}",
                            url.scheme(),
                            &url[url::Position::BeforeHost..url::Position::AfterPort]
                        );
                        let response = match result {
                            Ok(Ok(response)) => response,
                            err => {
                                let failure = match err {
                                    Ok(Err(error)) => error
                                        .downcast_ref::<TrackerFailure>()
                                        .map(|e| message(url, &e.0))
                                        .unwrap_or_else(|| "Announce failed".into()),
                                    _ => "Announce timed out".into(),
                                };
                                self.stats.on_status(
                                    url,
                                    TrackerStatus {
                                        tier: target.tier,
                                        position: target.position,
                                        active: !starting,
                                        endpoint,
                                        failure: Some(failure),
                                        ..Default::default()
                                    },
                                );
                                continue;
                            }
                        };
                        *active_url.lock() = Some(target.clone());
                        self.stats.on_status(
                            url,
                            TrackerStatus {
                                tier: target.tier,
                                position: target.position,
                                active: true,
                                endpoint,
                                counts: response.counts,
                                warning: response.warning.clone(),
                                failure: None,
                            },
                        );
                        let switched = active.is_some() && starting;
                        let previous = active.replace(url.clone());
                        self.stats.on_peers(switched, &response.peers);
                        if let Some(previous) = previous.filter(|_| switched) {
                            // Retire the old registration without letting a failed
                            // tracker block peer delivery or the new lifecycle.
                            let _ = tokio::time::timeout(
                                Duration::from_millis(750),
                                self.announce(&previous, Some(Event::Stopped), port),
                            )
                            .await;
                        }
                        // Move the winner to the front without reordering other URLs.
                        tier[..=i].rotate_right(1);
                        success = Some((response, sent));
                        break;
                    }
                    if success.is_some() {
                        break;
                    }
                }
                let Some((response, sent)) = success else {
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_secs(600));
                    continue;
                };
                if private {
                    let winner = tiers
                        .iter()
                        .position(|tier| tier.first().map(|target| &target.url) == active.as_ref())
                        .unwrap();
                    tiers[..=winner].rotate_right(1);
                }
                retry = Duration::from_secs(10);
                for peer in response.peers {
                    if tx.send(peer).await.is_err() {
                        return;
                    }
                }
                if !completion_sent && self.stats.get().is_completed() {
                    continue;
                }
                let regular = self
                    .force_tracker_interval
                    .unwrap_or(response.interval.regular);
                tokio::select! {
                    _ = completed.notified(), if !completion_sent => {}
                    _ = async {
                        tokio::time::sleep_until(sent + response.interval.minimum).await;
                        refresh.notified().await
                    } => {}
                    _ = Self::sleep_until_interval_or_port_change(
                        &mut port_rx, regular, Some(sent), response.interval.minimum,
                    ) => {}
                }
            }
        };
        tokio::select! {
            biased;
            _ = stop.cancelled() => {}
            _ = tx.closed() => {}
            _ = run => {}
        }
        // A pause can race both the initial response and final verification.
        let port = Self::announce_port_from(&mut port_rx);
        let finish = async {
            if let Some(url) = active.as_ref().or(pending_start.as_ref()) {
                if let Some(request) = pending_completion {
                    let _ = tokio::time::timeout(Duration::from_millis(750), request).await;
                } else if !completion_sent && self.stats.get().is_completed() {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(750),
                        self.announce(url, Some(Event::Completed), port),
                    )
                    .await;
                }
                // A stop during failover can race an unacknowledged start.
                // Both registrations must fit within the same shutdown budget.
                let main = self.announce(url, Some(Event::Stopped), port);
                let pending = async {
                    if let Some(next) = pending_start.as_ref().filter(|next| *next != url) {
                        let _ = self.announce(next, Some(Event::Stopped), port).await;
                    }
                };
                let _ = tokio::join!(main, pending);
            }
        };
        let _ = tokio::time::timeout(STOP_DEADLINE, finish).await;
    }

    async fn announce(
        &self,
        url: &Url,
        event: Option<Event>,
        port: u16,
    ) -> anyhow::Result<AnnounceResponse> {
        if url.scheme() != "udp" {
            return self.tracker_one_request_http(url, event, port).await;
        }
        let addrs = udp_tracker_to_socket_addrs(
            url.host().context("missing host")?,
            url.port().context("missing port")?,
            self.resolver.as_deref(),
        )
        .await?;
        // BEP 41 carries the encoded path and query without authority or fragment.
        let url_data = &url[url::Position::BeforePath..url::Position::AfterQuery];
        let request = |addr| self.tracker_one_request_udp(addr, event, port, url_data.as_bytes());
        match addrs {
            UdpTrackerResolveResult::One(addr) => request(addr).await,
            UdpTrackerResolveResult::Two(v4, v6) => {
                // A routed interface may have DNS records for both families
                // while only one can reach the tracker. Never hold a successful
                // reply for the other family's ten-second network timeout.
                let v4 = request(v4.into());
                let v6 = request(v6.into());
                tokio::pin!(v4, v6);
                let (first, other) = tokio::select! {
                    r = &mut v4 => (r, v6),
                    r = &mut v6 => (r, v4),
                };
                match first {
                    Err(e) => other.await.or(Err(e)),
                    Ok(mut result) => {
                        if let Ok(Ok(second)) =
                            tokio::time::timeout(Duration::from_millis(250), other).await
                        {
                            result.peers.extend(second.peers);
                        }
                        Ok(result)
                    }
                }
            }
        }
    }

    async fn tracker_one_request_http(
        &self,
        tracker_url: &Url,
        event: Option<tracker_comms_http::TrackerRequestEvent>,
        announce_port: u16,
    ) -> anyhow::Result<AnnounceResponse> {
        let stats = self.stats.get();
        let event = if matches!(stats.torrent_state, TrackerCommsStatsState::PartialSeed)
            && !matches!(event, Some(Event::Stopped | Event::Completed))
        {
            Some(Event::Paused)
        } else {
            event
        };
        let tracker_id = self.tracker_ids.lock().get(tracker_url).cloned();
        let request = tracker_comms_http::TrackerRequest {
            info_hash: &self.info_hash,
            peer_id: &self.peer_id,
            port: announce_port,
            uploaded: stats.uploaded_bytes,
            downloaded: stats.downloaded_bytes,
            left: stats.get_left_to_download_bytes(),
            compact: true,
            no_peer_id: false,
            event,
            ip: None,
            numwant: None,
            key: Some(self.key),
            trackerid: tracker_id.as_deref(),
        };

        debug!(
            port = announce_port,
            event = event.is_some(),
            "announcing to HTTP tracker"
        );
        let mut url = tracker_url.clone();

        let mut queries = request.as_querystring();
        if let Some(url_query) = url.query() {
            queries.push_str(&format!("&{}", url_query));
        }
        url.set_query(Some(&queries));

        let response: reqwest::Response = self.reqwest_client.get(url).send().await?;
        if !response.status().is_success() {
            anyhow::bail!("tracker responded with {:?}", response.status());
        }
        let bytes = read_body(response).await?;
        if let Ok((error, _)) =
            bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
        {
            anyhow::bail!(TrackerFailure(
                String::from_utf8_lossy(error.failure_reason.as_ref()).into_owned()
            ))
        };
        let response = bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse>(&bytes)
            .map_err(|e| {
                tracing::trace!("error deserializing TrackerResponse: {e:#}");
                e.into_kind()
            })?
            .0;

        if let Some(id) = response.tracker_id.filter(|v| v.0.len() <= 1024) {
            self.tracker_ids.lock().insert(
                tracker_url.clone(),
                urlencoding::encode_binary(id.as_ref()).into_owned(),
            );
        }
        // Keep Instant arithmetic representable for arbitrary wire integers.
        let minimum = response.min_interval.unwrap_or(0).min(u64::from(u32::MAX));
        let interval = response
            .interval
            .min(u64::from(u32::MAX))
            .max(minimum)
            .max(5);
        Ok(AnnounceResponse {
            counts: TrackerCounts {
                seeders: response.complete,
                leechers: response.incomplete,
                completed: response.downloaded,
                downloaders: response.downloaders,
            },
            warning: response
                .warning_message
                .map(|msg| message(tracker_url, &String::from_utf8_lossy(msg.as_ref()))),
            peers: response.iter_peers().collect(),
            interval: AnnounceIntervals {
                regular: Duration::from_secs(interval),
                minimum: Duration::from_secs(minimum),
            },
        })
    }

    async fn tracker_one_request_udp(
        &self,
        addr: SocketAddr,
        event: Option<Event>,
        announce_port: u16,
        url_data: &[u8],
    ) -> anyhow::Result<AnnounceResponse> {
        use tracker_comms_udp::{
            AnnounceFields, EVENT_COMPLETED, EVENT_NONE, EVENT_STARTED, EVENT_STOPPED,
        };
        let stats = self.stats.get();
        let request = AnnounceFields {
            info_hash: self.info_hash,
            peer_id: self.peer_id,
            downloaded: stats.downloaded_bytes,
            left: stats.get_left_to_download_bytes(),
            uploaded: stats.uploaded_bytes,
            event: match event {
                None => EVENT_NONE,
                Some(Event::Started) => EVENT_STARTED,
                Some(Event::Completed) => EVENT_COMPLETED,
                Some(Event::Stopped) => EVENT_STOPPED,
                Some(Event::Paused) => EVENT_NONE,
            },
            key: self.key,
            port: announce_port,
        };
        let response = self
            .udp
            .announce_with_url_data(addr, request, url_data)
            .await?;
        Ok(AnnounceResponse {
            counts: TrackerCounts {
                seeders: Some(response.seeders.into()),
                leechers: Some(response.leechers.into()),
                completed: None,
                downloaders: None,
            },
            warning: None,
            peers: response.addrs,
            interval: AnnounceIntervals {
                regular: Duration::from_secs(response.interval.max(5) as u64),
                minimum: PORT_CHANGE_REANNOUNCE_MIN_INTERVAL,
            },
        })
    }
}

fn supported(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https" | "udp")
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use librqbit_core::dns::{HostResolver, ResolveFuture};

    use super::{UdpTrackerResolveResult, udp_tracker_to_socket_addrs};

    struct TestResolver;

    impl HostResolver for TestResolver {
        fn resolve<'a>(&'a self, host: &'a str, port: u16) -> ResolveFuture<'a> {
            Box::pin(async move {
                assert_eq!(host, "tracker.invalid");
                Ok(vec![
                    (Ipv4Addr::new(192, 0, 2, 7), port).into(),
                    (Ipv6Addr::LOCALHOST, port).into(),
                ])
            })
        }
    }

    #[tokio::test]
    async fn udp_tracker_uses_supplied_resolver() {
        let resolved = udp_tracker_to_socket_addrs(
            url::Host::Domain("tracker.invalid"),
            6969,
            Some(&TestResolver),
        )
        .await
        .unwrap();

        match resolved {
            UdpTrackerResolveResult::Two(v4, v6) => {
                assert_eq!(*v4.ip(), Ipv4Addr::new(192, 0, 2, 7));
                assert_eq!(v4.port(), 6969);
                assert_eq!(*v6.ip(), Ipv6Addr::LOCALHOST);
                assert_eq!(v6.port(), 6969);
            }
            other => panic!("expected dual-stack result, got {other:?}"),
        }
    }
}
