pub(crate) mod incomplete;
pub(crate) mod relocate;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::Read,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::{
    ApiError, CreateTorrentOptions, FileInfos, ManagedTorrent, ManagedTorrentShared,
    api::TorrentIdOrHash,
    api_error::WithStatus,
    bitv_factory::{BitVFactory, NonPersistentBitVFactory},
    create_torrent,
    create_torrent_file::CreateTorrentResult,
    dht_utils::{ReadMetainfoResult, read_metainfo_from_peer_receiver},
    ip_ranges::IpRanges,
    limits::{Limits, LimitsConfig},
    listen::{Accept, ListenerOptions},
    merge_streams::merge_streams,
    peer_connection::PeerConnectionOptions,
    read_buf::ReadBuf,
    session_persistence::{SessionPersistenceStore, json::JsonSessionPersistenceStore},
    session_stats::SessionStats,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactoryExt, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
    stream_connect::{
        ConnectionKind, ConnectionOptions, SocksProxyConfig, StreamConnector, StreamConnectorArgs,
    },
    torrent_state::{
        ManagedTorrentHandle, ManagedTorrentLocked, ManagedTorrentOptions, ManagedTorrentState,
        TorrentMetadata, TorrentStateLive, initializing::TorrentStateInitializing,
    },
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite, PeerStream},
};
use anyhow::{Context, bail};
use arc_swap::ArcSwapOption;
use bencode::bencode_serialize_to_writer;
use buffers::ByteBufOwned;
use bytes::Bytes;
use clone_to_owned::CloneToOwned;
use dht::{Dht, DhtBuilder, DhtConfig, DhtPersistenceConfig, Id20, PersistentDht, dht_listen_addr};
use futures::{
    FutureExt, Stream, StreamExt, TryFutureExt,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use http::StatusCode;
use itertools::Itertools;
use librqbit_core::{
    crate_version,
    directories::get_configuration_directory,
    dns::HostResolver,
    magnet::Magnet,
    peer_id::generate_azereus_style,
    spawn_utils::spawn_with_cancel,
    torrent_metainfo::{TorrentMetaV1Owned, ValidatedTorrentMetaV1Info},
};
use librqbit_lsd::{LocalServiceDiscovery, LocalServiceDiscoveryOptions};
use librqbit_utp::BindDevice;
use parking_lot::RwLock;
use peer_binary_protocol::Handshake;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};
use tracker_comms::{TrackerComms, UdpTrackerClient};

pub const SUPPORTED_SCHEMES: [&str; 3] = ["http:", "https:", "magnet:"];

pub type TorrentId = usize;

pub(crate) struct ParsedTorrentFile {
    pub(crate) meta: TorrentMetaV1Owned,
    pub(crate) v2: Option<Arc<librqbit_core::v2::V2Layout>>,
    torrent_bytes: Bytes,
}

impl ParsedTorrentFile {
    fn into_metadata(self) -> anyhow::Result<TorrentMetadata> {
        let mut info = self.meta.info.data.validate()?;
        info.v2 = self.v2;
        TorrentMetadata::new(info, self.torrent_bytes, self.meta.info.raw_bytes.0)
    }
}

impl TorrentMetadata {
    /// Validate a .torrent and return its primary peer-wire identifier
    /// and metadata, without opening files or contacting the swarm.
    pub fn parse(bytes: impl Into<Bytes>) -> anyhow::Result<(Id20, Self)> {
        let torrent = torrent_from_bytes(bytes.into())?;
        Ok((torrent.meta.info_hash, torrent.into_metadata()?))
    }
}

pub(crate) fn torrent_from_bytes(bytes: Bytes) -> anyhow::Result<ParsedTorrentFile> {
    // Avoid building a second object tree for legacy torrents.
    if bytes.windows(15).any(|s| s == b"12:meta version")
        || bytes.windows(11).any(|s| s == b"9:file tree")
    {
        let mut raw: librqbit_core::v2::TorrentMetaV2 =
            bencode::from_bytes(&bytes).map_err(|e| e.into_kind())?;
        if raw.info.data.meta_version.is_some() || raw.info.data.file_tree.is_some() {
            use sha1w::{ISha1, Sha1};
            let raw_bytes = raw.info.raw_bytes.clone();
            let announce = raw.announce.take();
            let announce_list = std::mem::take(&mut raw.announce_list);
            let (data, layout) = raw.validate()?;
            let info_hash = if layout.hybrid {
                let mut hash = Sha1::new();
                hash.update(raw_bytes.as_ref());
                Id20::new(hash.finish())
            } else {
                layout.info_hash.truncate_for_dht()
            };
            return Ok(ParsedTorrentFile {
                meta: TorrentMetaV1Owned {
                    announce,
                    announce_list,
                    info_hash,
                    info: bencode::WithRawBytes { data, raw_bytes },
                    comment: None,
                    created_by: None,
                    creation_date: None,
                    encoding: None,
                    publisher: None,
                    publisher_url: None,
                },
                v2: Some(Arc::new(layout)),
                torrent_bytes: bytes,
            });
        }
    }
    let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&bytes)?;
    Ok(ParsedTorrentFile {
        meta: parsed.clone_to_owned(Some(&bytes)),
        v2: None,
        torrent_bytes: bytes,
    })
}

#[derive(Default)]
pub struct SessionDatabase {
    torrents: HashMap<TorrentId, ManagedTorrentHandle>,
    mse_keys: HashMap<[u8; 20], Id20>,
    by_hash: HashMap<Id20, TorrentId>,
}

impl SessionDatabase {
    fn add_torrent(&mut self, torrent: ManagedTorrentHandle, id: TorrentId) {
        for hash in torrent.swarm_hashes() {
            self.mse_keys.insert(crate::mse::lookup_key(hash), hash);
            self.by_hash.insert(hash, id);
        }
        self.torrents.insert(id, torrent);
    }

    fn remove_torrent(&mut self, id: TorrentId) -> Option<ManagedTorrentHandle> {
        let handle = self.torrents.remove(&id)?;
        for hash in handle.swarm_hashes() {
            self.mse_keys.remove(&crate::mse::lookup_key(hash));
            self.by_hash.remove(&hash);
        }
        Some(handle)
    }
}

pub struct Session {
    pub(crate) seed_rules: parking_lot::RwLock<crate::SeedRules>,
    pub(crate) activity: crate::torrent_state::activity::ActivityQueue,
    // Core state and services
    pub(crate) db: RwLock<SessionDatabase>,
    next_id: AtomicUsize,
    pub(crate) bitv_factory: Arc<dyn BitVFactory>,
    spawner: BlockingSpawner,

    // Network
    peer_id: Id20,
    announce_port_tx: watch::Sender<Option<u16>>,
    listen_addr: Option<SocketAddr>,
    dht: Option<Dht>,
    #[cfg(unix)]
    pub(crate) file_cache: Option<Arc<crate::storage::filesystem::cache::FileCache>>,
    pub(crate) connector: Arc<StreamConnector>,
    reqwest_client: reqwest::Client,
    tracker_client: reqwest::Client,
    pub(crate) web_seed_client: Option<reqwest::Client>,
    web_seed_origins: Vec<url::Url>,
    resolver: Option<Arc<dyn HostResolver>>,
    udp_tracker_client: UdpTrackerClient,
    disable_trackers: bool,

    // Lifecycle management
    cancellation_token: CancellationToken,
    _cancellation_token_drop_guard: DropGuard,

    // Runtime settings
    output_folder: PathBuf,
    peer_opts: PeerConnectionOptions,
    default_storage_factory: Option<BoxStorageFactory>,
    persistence: Option<Arc<dyn SessionPersistenceStore>>,
    trackers: HashSet<url::Url>,

    lsd: Option<LocalServiceDiscovery>,

    // Limits and throttling
    pub(crate) concurrent_initialize_semaphore: Arc<tokio::sync::Semaphore>,
    pub ratelimits: Limits,

    pub blocklist: IpRanges,
    pub allowlist: Option<IpRanges>,

    // Monitoring / tracing / logging
    pub(crate) stats: Arc<SessionStats>,
    root_span: Option<tracing::Span>,

    // Feature flags
    #[cfg(feature = "disable-upload")]
    _disable_upload: bool,
    pub ipv4_only: bool,
    pub peer_limit: Option<usize>,
    client_name_and_version: String,
}

#[derive(Clone)]
struct ReqwestDnsResolver {
    inner: Arc<dyn HostResolver>,
}

impl reqwest::dns::Resolve for ReqwestDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let inner = self.inner.clone();
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs = inner
                .resolve(&host, 0)
                .await
                .map_err(|err| -> Box<dyn std::error::Error + Send + Sync> { err.into() })?;
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// A 40 character hex string is a v1 info hash. Checking the length alone
/// also matches URLs that happen to be 40 characters long, such as
/// https://nyaa.si/download/1234567.torrent.
fn is_bare_info_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn torrent_from_url(
    reqwest_client: &reqwest::Client,
    url: &str,
) -> anyhow::Result<ParsedTorrentFile> {
    let response = reqwest_client
        .get(url)
        .send()
        .await
        .context("error downloading torrent metadata")?;
    if !response.status().is_success() {
        bail!("GET {} returned {}", url, response.status())
    }
    let b = response
        .bytes()
        .await
        .with_context(|| format!("error reading response body from {url}"))?;
    torrent_from_bytes(b).context("error decoding torrent")
}

fn compute_only_files_regex<ByteBuf: AsRef<[u8]>>(
    torrent: &ValidatedTorrentMetaV1Info<ByteBuf>,
    filename_re: &str,
) -> anyhow::Result<Vec<usize>> {
    let filename_re = regex::Regex::new(filename_re).context("filename regex is incorrect")?;
    let mut only_files = Vec::new();
    for (idx, fd) in torrent.iter_file_details().enumerate() {
        let full_path = fd.filename.to_pathbuf();
        if filename_re.is_match(full_path.to_str().unwrap()) {
            only_files.push(idx);
        }
    }
    if only_files.is_empty() {
        bail!("none of the filenames match the given regex")
    }
    Ok(only_files)
}

fn compute_only_files(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    only_files: Option<Vec<usize>>,
    only_files_regex: Option<String>,
    list_only: bool,
) -> anyhow::Result<Option<Vec<usize>>> {
    match (only_files, only_files_regex) {
        (Some(_), Some(_)) => {
            bail!("only_files and only_files_regex are mutually exclusive");
        }
        (Some(only_files), None) => {
            let total_files = info.iter_file_lengths().count();
            for id in only_files.iter().copied() {
                if id >= total_files {
                    bail!("file id {} is out of range", id);
                }
            }
            Ok(Some(only_files))
        }
        (None, Some(filename_re)) => {
            let only_files = compute_only_files_regex(info, &filename_re)?;
            for (idx, fd) in info.iter_file_details().enumerate() {
                if !only_files.contains(&idx) {
                    continue;
                }
                if !list_only {
                    info!(filename=?fd.filename, "will download");
                }
            }
            Ok(Some(only_files))
        }
        (None, None) => Ok(None),
    }
}

fn merge_two_optional_streams<T>(
    s1: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
    s2: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
) -> Option<BoxStream<'static, T>> {
    match (s1, s2) {
        (Some(s1), None) => Some(Box::pin(s1)),
        (None, Some(s2)) => Some(Box::pin(s2)),
        (Some(s1), Some(s2)) => Some(Box::pin(merge_streams(s1, s2))),
        (None, None) => None,
    }
}

// Recreate discovery sources after a port change, dropping their old tasks
// before registering replacements. Tracker monitors update independently.
fn discovery_stream_with_port_updates(
    mut port_rx: watch::Receiver<Option<u16>>,
    mut make_stream: impl FnMut(Option<u16>) -> BoxStream<'static, SocketAddr> + Send + 'static,
) -> BoxStream<'static, SocketAddr> {
    Box::pin(async_stream::stream! {
        loop {
            let port = *port_rx.borrow_and_update();
            let mut stream = make_stream(port);
            let mut watch_open = true;
            loop {
                tokio::select! {
                    biased;
                    changed = port_rx.changed(), if watch_open => {
                        if changed.is_ok() {
                            break;
                        }
                        watch_open = false;
                    }
                    peer = stream.next() => match peer {
                        Some(peer) => yield peer,
                        None => return,
                    }
                }
            }
        }
    })
}

/// Options for adding new torrents to the session.
//
// Serialize/deserialize is for Tauri.
#[derive(Default, Serialize, Deserialize)]
pub struct AddTorrentOptions {
    /// Start in paused state.
    #[serde(default)]
    pub paused: bool,
    /// A regex to only download files matching it.
    pub only_files_regex: Option<String>,
    /// An explicit list of file IDs to download.
    /// To see the file indices, run with "list_only".
    pub only_files: Option<Vec<usize>>,
    /// Allow writing on top of existing files, including when resuming a torrent.
    /// You probably want to set it, however for safety it's not default.
    ///
    /// Even when all the torrent pieces have been written, `overwrite` needs to
    /// be enabled in order to resume/seed the torrent.
    #[serde(default)]
    pub overwrite: bool,
    /// Reserve disk space for selected file extensions before starting.
    #[serde(default)]
    pub preallocate: bool,
    /// On-disk file names previously returned by the storage API.
    #[serde(skip)]
    pub renamed_files: std::collections::BTreeMap<usize, PathBuf>,
    /// Initial priorities, one per entry in metadata.file_infos (including padding).
    #[serde(default)]
    pub file_priorities: Option<Vec<crate::FilePriority>>,
    /// Only list the files in the torrent without starting it.
    #[serde(default)]
    pub list_only: bool,
    /// The output folder for the torrent. If not set, the session's default one will be used.
    pub output_folder: Option<String>,
    /// Stage under this root in a subdirectory named for the torrent hash.
    /// Relative paths are resolved against the session directory.
    #[serde(default)]
    pub incomplete_folder: Option<PathBuf>,
    /// Sub-folder within session's default output folder. Will error if "output_folder" if also set.
    /// By default, multi-torrent files are downloaded to a sub-folder.
    pub sub_folder: Option<String>,
    /// Peer connection options, timeouts etc. If not set, session's defaults will be used.
    pub peer_opts: Option<PeerConnectionOptions>,

    /// Force a refresh interval for polling trackers.
    pub force_tracker_interval: Option<Duration>,

    #[serde(default)]
    pub disable_trackers: bool,

    /// Resolve a magnet using only trackers listed in that magnet. Suppresses
    /// DHT, local discovery, caller peers and session tracker defaults until
    /// the actual private flag can be checked.
    #[serde(default)]
    pub tracker_only_metadata: bool,

    #[serde(default)]
    pub ratelimits: LimitsConfig,

    /// Initial peers to start of with.
    pub initial_peers: Option<Vec<SocketAddr>>,

    /// Max concurrent connected peers.
    pub peer_limit: Option<usize>,

    /// This is used to restore the session from serialized state.
    pub preferred_id: Option<usize>,

    /// Initial traffic counters from an embedding application or persistence.
    /// Never accept counters from an HTTP or desktop add request.
    #[serde(skip)]
    pub initial_transfer_totals: crate::TransferTotals,
    /// Previously accumulated active seeding time in milliseconds.
    #[serde(skip)]
    pub initial_seed_time_ms: u64,
    /// Pause when any configured limit is reached. All disabled by default.
    #[serde(default)]
    pub seed_limits: crate::SeedLimits,
    #[serde(default)]
    pub labels: crate::TorrentLabels,

    #[serde(skip)]
    pub storage_factory: Option<BoxStorageFactory>,

    /// Replace the public metainfo tiers. None keeps the original list.
    #[serde(default)]
    pub tracker_tiers: Option<Vec<Vec<url::Url>>>,
    // Custom trackers
    pub trackers: Option<Vec<String>>,
}

pub struct ListOnlyResponse {
    pub info_hash: Id20,
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub only_files: Option<Vec<usize>>,
    pub output_folder: PathBuf,
    pub seen_peers: Vec<SocketAddr>,
    pub torrent_bytes: Bytes,
}

#[allow(clippy::large_enum_variant)]
pub enum AddTorrentResponse {
    AlreadyManaged(TorrentId, ManagedTorrentHandle),
    ListOnly(ListOnlyResponse),
    Added(TorrentId, ManagedTorrentHandle),
}

impl AddTorrentResponse {
    pub fn into_handle(self) -> Option<ManagedTorrentHandle> {
        match self {
            Self::AlreadyManaged(_, handle) => Some(handle),
            Self::ListOnly(_) => None,
            Self::Added(_, handle) => Some(handle),
        }
    }
}

pub fn read_local_file_including_stdin(filename: &str) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    if filename == "-" {
        std::io::stdin()
            .read_to_end(&mut buf)
            .context("error reading stdin")?;
    } else {
        std::fs::File::open(filename)
            .context("error opening")?
            .read_to_end(&mut buf)
            .context("error reading")?;
    }
    Ok(buf)
}

pub enum AddTorrent<'a> {
    Url(Cow<'a, str>),
    TorrentFileBytes(Bytes),
}

impl<'a> AddTorrent<'a> {
    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_cli_argument(path: &'a str) -> anyhow::Result<Self> {
        if SUPPORTED_SCHEMES.iter().any(|s| path.starts_with(s)) {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        if path.len() == 40 && !Path::new(path).exists() && Magnet::parse(path).is_ok() {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        Self::from_local_filename(path)
    }

    pub fn from_url(url: impl Into<Cow<'a, str>>) -> Self {
        Self::Url(url.into())
    }

    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::TorrentFileBytes(bytes.into())
    }

    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_local_filename(filename: &str) -> anyhow::Result<Self> {
        let file = read_local_file_including_stdin(filename)
            .with_context(|| format!("error reading local file {filename:?}"))?;
        Ok(Self::TorrentFileBytes(file.into()))
    }

    pub fn into_bytes(self) -> Bytes {
        match self {
            Self::Url(s) => s.into_owned().into_bytes().into(),
            Self::TorrentFileBytes(b) => b,
        }
    }
}

pub enum SessionPersistenceConfig {
    /// The filename for persistence. By default uses an OS-specific folder.
    Json { folder: Option<PathBuf> },
    #[cfg(feature = "postgres")]
    Postgres { connection_string: String },
}

impl SessionPersistenceConfig {
    pub fn default_json_persistence_folder() -> anyhow::Result<PathBuf> {
        let dir = get_configuration_directory("session")?;
        Ok(dir.data_dir().to_owned())
    }
}

/// Configuration for the DHT subsystem.
/// Set to `None` in `SessionOptions::dht` to disable DHT entirely.
pub struct DhtSessionConfig {
    /// Bootstrap nodes (host:port or ip:port). Uses built-in defaults if None.
    pub bootstrap_addrs: Option<Vec<String>>,
    /// The DHT listen port. Priority: this explicit port -> persisted port
    /// (when persistence is enabled) -> random. The bind IP is derived from
    /// `SessionOptions::ipv4_only` (`0.0.0.0` if true, `[::]` otherwise).
    /// Use `SessionOptions::bind_device_name` to scope the bind to a specific
    /// network interface.
    pub port: Option<u16>,
    /// Persistence behavior. If None, persistence is disabled.
    pub persistence: Option<DhtPersistenceConfig>,
}

impl Default for DhtSessionConfig {
    fn default() -> Self {
        Self {
            bootstrap_addrs: None,
            port: None,
            persistence: Some(DhtPersistenceConfig::default()),
        }
    }
}

pub struct SessionOptions {
    /// Maximum idle file descriptors retained across ordinary filesystem
    /// torrents. In-flight I/O may temporarily retain additional descriptors.
    /// None keeps a dedicated handle per file.
    #[cfg(unix)]
    pub max_open_files: Option<std::num::NonZeroUsize>,
    /// Optional share limits by category or exact tracker host.
    pub seed_rules: crate::SeedRules,
    /// Queue downloads and seeds separately. Unlimited by default.
    pub activity_limits: crate::ActivityLimits,
    /// Peer wire protocol policy for inbound and outbound TCP and uTP.
    pub encryption: crate::EncryptionPolicy,
    /// Trusted HTTP(S) origins for BEP 19 mirrors in public torrents.
    /// Empty by default. Origins match the scheme, host and effective port.
    pub web_seed_origins: Vec<url::Url>,
    /// DHT configuration. Set to None to disable DHT entirely.
    /// Defaults to DHT enabled with persistence.
    pub dht: Option<DhtSessionConfig>,

    /// What network device to bind to for DHT, BT-UDP, BT-TCP, trackers and LSD.
    /// On OSX will use IP(V6)_BOUND_IF, on Linux will use SO_BINDTODEVICE.
    pub bind_device_name: Option<String>,

    /// Caller-supplied hostname resolution; errors never fall back to system DNS.
    pub host_resolver: Option<Arc<dyn HostResolver>>,

    /// Disable tracker communication
    pub disable_trackers: bool,

    /// Enable fastresume, to restore state quickly after restart.
    pub fastresume: bool,

    /// Turn on to dump session contents into a file periodically, so that on next start
    /// all remembered torrents will continue where they left off.
    pub persistence: Option<SessionPersistenceConfig>,

    /// The peer ID to use. If not specified, a random one will be generated.
    pub peer_id: Option<Id20>,

    /// Options for listening on TCP and/or uTP for incoming connections.
    pub listen: Option<ListenerOptions>,
    /// Options for connecting to peers (for outgiong connections).
    pub connect: Option<ConnectionOptions>,

    pub default_storage_factory: Option<BoxStorageFactory>,

    pub cancellation_token: Option<CancellationToken>,

    /// how many concurrent torrent initializations can happen
    pub concurrent_init_limit: Option<usize>,

    /// How many blocking threads does the tokio runtime have.
    /// Will limit blocking work to that number to avoid starving the runtime.
    pub runtime_worker_threads: Option<usize>,

    /// the root span to use. If not set will be None.
    pub root_span: Option<tracing::Span>,

    pub ratelimits: LimitsConfig,

    pub blocklist_url: Option<String>,
    pub allowlist_url: Option<String>,

    // The list of tracker URLs to always use for each torrent.
    pub trackers: HashSet<url::Url>,

    /// Default peer limit per torrent.
    pub peer_limit: Option<usize>,

    #[cfg(feature = "disable-upload")]
    pub disable_upload: bool,

    /// Disable LSD multicast
    pub disable_local_service_discovery: bool,

    /// Force IPv4 only.
    pub ipv4_only: bool,

    /// Override the client name and version used in User-Agent headers and
    /// peer extended handshakes. Defaults to "rqbit X.Y.Z".
    pub client_name_and_version: Option<String>,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            activity_limits: Default::default(),
            #[cfg(unix)]
            max_open_files: None,
            seed_rules: Default::default(),
            encryption: Default::default(),
            web_seed_origins: Vec::new(),
            dht: Some(DhtSessionConfig::default()),
            bind_device_name: None,
            host_resolver: None,
            disable_trackers: false,
            fastresume: false,
            persistence: None,
            peer_id: None,
            listen: Some(ListenerOptions::default()),
            connect: None,
            default_storage_factory: None,
            cancellation_token: None,
            concurrent_init_limit: None,
            runtime_worker_threads: None,
            root_span: None,
            ratelimits: LimitsConfig::default(),
            blocklist_url: None,
            allowlist_url: None,
            trackers: HashSet::new(),
            peer_limit: None,
            #[cfg(feature = "disable-upload")]
            disable_upload: false,
            disable_local_service_discovery: false,
            ipv4_only: false,
            client_name_and_version: None,
        }
    }
}

#[cfg(test)]
fn torrent_file_from_info_bytes(info_bytes: &[u8], trackers: &[url::Url]) -> anyhow::Result<Bytes> {
    torrent_with_layers(info_bytes, trackers, None)
}
fn torrent_with_layers(
    info_bytes: &[u8],
    trackers: &[url::Url],
    layers: Option<&std::collections::BTreeMap<ByteBufOwned, ByteBufOwned>>,
) -> anyhow::Result<Bytes> {
    #[derive(Serialize)]
    struct Tmp<'a> {
        announce: &'a str,
        #[serde(rename = "announce-list")]
        announce_list: &'a [&'a [url::Url]],
        info: bencode::raw_value::RawValue<&'a [u8]>,
        #[serde(rename = "piece layers", skip_serializing_if = "Option::is_none")]
        layers: Option<&'a std::collections::BTreeMap<ByteBufOwned, ByteBufOwned>>,
    }

    let mut w = Vec::new();
    // Magnet tr parameters are individual tiers in the live handle.
    // Preserve the same ordering in a list-only export and after restart.
    let tiers = trackers.iter().map(std::slice::from_ref).collect_vec();
    let v = Tmp {
        info: bencode::raw_value::RawValue(info_bytes),
        announce: trackers.first().map(|s| s.as_str()).unwrap_or(""),
        announce_list: &tiers,
        layers,
    };
    bencode_serialize_to_writer(&v, &mut w)?;
    Ok(w.into())
}

struct MetadataStats(crate::TransferTotals);

impl tracker_comms::TorrentStatsProvider for MetadataStats {
    fn get(&self) -> tracker_comms::TrackerCommsStats {
        // Size is unknown before metadata arrives. Report a nonzero amount
        // remaining so a lookup is never treated as a seed.
        tracker_comms::TrackerCommsStats {
            uploaded_bytes: self.0.uploaded_bytes,
            downloaded_bytes: self.0.downloaded_bytes,
            total_bytes: 1,
            have_bytes: Some(0),
            torrent_state: tracker_comms::TrackerCommsStatsState::Initializing,
        }
    }
}

pub(crate) struct CheckedIncomingConnection {
    pub encrypted: bool,
    pub kind: ConnectionKind,
    pub addr: SocketAddr,
    pub reader: BoxAsyncReadVectored,
    pub writer: BoxAsyncWrite,
    pub read_buf: ReadBuf,
    pub handshake: Handshake,
}

struct InternalAddResult {
    info_hash: Id20,
    expected_v2: Option<librqbit_core::Id32>,
    metadata: Option<TorrentMetadata>,
    tiers: Vec<Vec<url::Url>>,
    name: Option<String>,
}

/// Resolve mutually exclusive network settings before starting *any* task.
/// The SOCKS connector only supports TCP CONNECT. Direct peer listeners,
/// discovery and UDP tracker requests would bypass that proxy.
fn prepare_proxy(opts: &mut SessionOptions) -> anyhow::Result<Option<SocksProxyConfig>> {
    let Some(url) = opts.connect.as_ref().and_then(|c| c.proxy_url.as_deref()) else {
        return Ok(None);
    };
    if opts.bind_device_name.is_some() {
        bail!("SOCKS proxy cannot be combined with a bound network device");
    }
    let config = SocksProxyConfig::parse(url).context("invalid SOCKS proxy configuration")?;
    opts.listen = None;
    opts.dht = None;
    opts.disable_local_service_discovery = true;
    Ok(Some(config))
}

impl Session {
    /// Create a new session with default options.
    /// The passed in folder will be used as a default unless overridden per torrent.
    /// It will run a DHT server/client, a TCP listener and .
    #[inline(never)]
    pub fn new(default_output_folder: PathBuf) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        Self::new_with_opts(default_output_folder, SessionOptions::default())
    }

    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    pub fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    /// Create a new session with options.
    #[inline(never)]
    pub fn new_with_opts(
        default_output_folder: PathBuf,
        mut opts: SessionOptions,
    ) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        async move {
            let seed_rules = std::mem::take(&mut opts.seed_rules).normalized()?;
            let proxy_config = prepare_proxy(&mut opts)?;
            let peer_id = opts
                .peer_id
                .unwrap_or_else(|| generate_azereus_style(*b"rQ", crate_version!()));
            let token = opts.cancellation_token.take().unwrap_or_default();

            #[cfg(feature = "disable-upload")]
            if opts.disable_upload {
                warn!("uploading disabled");
            }

            let bind_device = match opts.bind_device_name.as_ref() {
                Some(name) => Some(
                    BindDevice::new_from_name(name)
                        .with_context(|| format!("error creating bind device {name}"))?,
                ),
                None => None,
            };
            let resolver = opts.host_resolver.take();

            let listen_result = if let Some(mut listen_opts) = opts.listen.take() {
                listen_opts.ipv4_only |= opts.ipv4_only;
                Some(
                    listen_opts
                        .start(
                            opts.root_span.as_ref().and_then(|s| s.id()),
                            token.child_token(),
                            bind_device.as_ref(),
                        )
                        .await
                        .context("error starting listeners")?,
                )
            } else {
                None
            };

            let dht = if let Some(dht_config) = opts.dht.take() {
                let dht = if let Some(persistence_config) = dht_config.persistence {
                    PersistentDht::create_with_resolver(
                        persistence_config,
                        dht_config.port,
                        opts.ipv4_only,
                        dht_config.bootstrap_addrs,
                        Some(token.clone()),
                        bind_device.as_ref(),
                        resolver.clone(),
                    )
                    .await
                    .context("error initializing persistent DHT")?
                } else {
                    let listen_addr = dht_listen_addr(dht_config.port, None, opts.ipv4_only);
                    DhtBuilder::with_config(DhtConfig {
                        bootstrap_addrs: dht_config.bootstrap_addrs,
                        cancellation_token: Some(token.child_token()),
                        bind_device: bind_device.as_ref(),
                        resolver: resolver.clone(),
                        listen_addr: Some(listen_addr),
                        ..Default::default()
                    })
                    .await
                    .context("error initializing DHT")?
                };

                Some(dht)
            } else {
                None
            };
            let peer_opts = opts
                .connect
                .as_ref()
                .and_then(|p| p.peer_opts)
                .unwrap_or_default();

            async fn persistence_factory(
                opts: &SessionOptions,
                spawner: BlockingSpawner,
            ) -> anyhow::Result<(
                Option<Arc<dyn SessionPersistenceStore>>,
                Arc<dyn BitVFactory>,
            )> {
                macro_rules! make_result {
                    ($store:expr) => {
                        if opts.fastresume {
                            Ok((Some($store.clone()), $store))
                        } else {
                            Ok((Some($store), Arc::new(NonPersistentBitVFactory {})))
                        }
                    };
                }

                match &opts.persistence {
                    Some(SessionPersistenceConfig::Json { folder }) => {
                        let folder = match folder.as_ref() {
                            Some(f) => f.clone(),
                            None => SessionPersistenceConfig::default_json_persistence_folder()?,
                        };

                        let s = Arc::new(
                            JsonSessionPersistenceStore::new(folder, spawner)
                                .await
                                .context("error initializing JsonSessionPersistenceStore")?,
                        );

                        make_result!(s)
                    }
                    #[cfg(feature = "postgres")]
                    Some(SessionPersistenceConfig::Postgres { connection_string }) => {
                        use crate::session_persistence::postgres::PostgresSessionStorage;
                        let p = Arc::new(PostgresSessionStorage::new(connection_string).await?);
                        make_result!(p)
                    }
                    None => Ok((None, Arc::new(NonPersistentBitVFactory {}))),
                }
            }

            const DEFAULT_BLOCKING_THREADS_IF_NOT_SET: usize = 8;
            let spawner = BlockingSpawner::new(
                opts.runtime_worker_threads
                    .unwrap_or(DEFAULT_BLOCKING_THREADS_IF_NOT_SET),
            );

            let (persistence, bitv_factory) = persistence_factory(&opts, spawner.clone())
                .await
                .context("error initializing session persistence store")?;

            let previous = match &persistence {
                Some(store) => store.session_totals().await.context("could not load session counters")?,
                None => Default::default(),
            };

            let proxy_url = opts.connect.as_ref().and_then(|s| s.proxy_url.as_ref());
            let client_name_and_version = opts
                .client_name_and_version
                .unwrap_or_else(|| crate::client_name_and_version().to_owned());

            let http_builder = || -> anyhow::Result<reqwest::ClientBuilder> {
                let builder = if let Some(proxy_url) = proxy_url {
                    let proxy = reqwest::Proxy::all(proxy_url)
                        .map_err(|_| anyhow::anyhow!("invalid SOCKS proxy for HTTP"))?;
                    reqwest::Client::builder().proxy(proxy)
                } else {
                    #[allow(unused_mut)]
                    let mut b = reqwest::Client::builder();
                    #[cfg(not(windows))]
                    if let Some(bd) = opts.bind_device_name.as_ref() {
                        b = b.interface(bd).no_proxy();
                    }
                    #[cfg(windows)]
                    if let Some(device) = bind_device.as_ref() {
                        b = b
                            .local_address(std::net::IpAddr::V4(device.source_ipv4()))
                            .no_proxy();
                    }
                    b
                };
                let builder = if let Some(resolver) = resolver.as_ref() {
                    builder.dns_resolver(Arc::new(ReqwestDnsResolver {
                        inner: resolver.clone(),
                    }))
                } else {
                    builder
                };

                Ok(builder.user_agent(&client_name_and_version))
            };
            let reqwest_client = http_builder()?.build()
                .context("error building HTTP(S) client")?;
            // Follow local path changes only. An announce redirect to another
            // origin could disclose a private torrent's identity or passkey.
            let tracker_client = http_builder()?.redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.previous().len() >= 5 || attempt.previous().first()
                    .is_some_and(|first| first.origin() != attempt.url().origin()) {
                    attempt.stop()
                } else {
                    attempt.follow()
                }
            })).referer(false).build().context("error building tracker HTTP client")?;
            let web_seed_client = if opts.web_seed_origins.is_empty() {
                None
            } else {
                // A redirect could escape the configured origin.
                let mut builder = http_builder()?.redirect(reqwest::redirect::Policy::none());
                if proxy_url.is_none() {
                    builder = builder.no_proxy();
                }
                Some(builder.build()?)
            };

            let stream_connector = Arc::new(
                StreamConnector::new(StreamConnectorArgs {
                    encryption: opts.encryption,
                    enable_tcp: opts.connect.as_ref().map(|c| c.enable_tcp).unwrap_or(true),
                    socks_proxy_config: proxy_config,
                    utp_socket: listen_result.as_ref().and_then(|l| l.utp_socket.clone()),
                    bind_device: bind_device.clone(),
                    ipv4_only: opts.ipv4_only,
                })
                .await
                .context("error creating stream connector")?,
            );

            let blocklist = if let Some(blocklist_url) = opts.blocklist_url {
                info!("loading p2p blocklist");
                let bl = IpRanges::load_from_url(&reqwest_client, &blocklist_url)
                    .await
                    .context("error reading peer blocklist")?;
                info!(len = bl.len(), "loaded blocklist");
                bl
            } else {
                IpRanges::default()
            };

            let allowlist = if let Some(allowlist_url) = opts.allowlist_url {
                info!("loading p2p allowlist");
                let al = IpRanges::load_from_url(&reqwest_client, &allowlist_url)
                    .await
                    .context("error reading peer allowlist")?;
                info!(len = al.len(), "loaded allowlist");
                Some(al)
            } else {
                None
            };

            let udp_tracker_client = UdpTrackerClient::new(token.clone(), bind_device.as_ref())
                .await
                .context("error creating UDP tracker client")?;

            let lsd = {
                if opts.disable_local_service_discovery {
                    None
                } else {
                    LocalServiceDiscovery::new(LocalServiceDiscoveryOptions {
                        cancel_token: token.clone(),
                        bind_device: bind_device.as_ref(),
                        ..Default::default()
                    })
                    .await
                    .inspect_err(|e| warn!("error starting local service discovery: {e:#}"))
                    .ok()
                }
            };

            let initial_announce_port = listen_result
                .as_ref()
                .and_then(|l| l.announce_port)
                .filter(|port| *port != 0);
            let (announce_port_tx, _) = watch::channel(initial_announce_port);

            let session = Arc::new(Self {
                seed_rules: parking_lot::RwLock::new(seed_rules),
                activity: crate::torrent_state::activity::ActivityQueue::new(opts.activity_limits),
                persistence,
                bitv_factory,
                peer_id,
                dht,
                peer_opts,
                spawner: spawner.clone(),
                output_folder: default_output_folder,
                next_id: AtomicUsize::new(0),
                db: RwLock::new(Default::default()),
                _cancellation_token_drop_guard: token.clone().drop_guard(),
                cancellation_token: token,
                announce_port_tx,
                listen_addr: listen_result.as_ref().map(|l| l.addr),
                default_storage_factory: opts.default_storage_factory,
                reqwest_client,
                tracker_client,
                web_seed_client,
                web_seed_origins: opts.web_seed_origins.into_iter()
                    .filter(|u| opts.encryption != crate::EncryptionPolicy::Required || u.scheme() == "https")
                    .collect(),
                resolver,
                #[cfg(unix)]
                file_cache: opts.max_open_files.map(crate::storage::filesystem::cache::FileCache::new),
                connector: stream_connector,
                root_span: opts.root_span,
                stats: Arc::new(SessionStats { previous, ..Default::default() }),
                concurrent_initialize_semaphore: Arc::new(tokio::sync::Semaphore::new(
                    opts.concurrent_init_limit.unwrap_or(3),
                )),
                udp_tracker_client,
                ratelimits: Limits::new(opts.ratelimits),
                ipv4_only: opts.ipv4_only,
                trackers: opts.trackers,
                disable_trackers: opts.disable_trackers,
                peer_limit: opts.peer_limit,
                client_name_and_version,

                #[cfg(feature = "disable-upload")]
                _disable_upload: opts.disable_upload,
                blocklist,
                allowlist,
                lsd,
            });

            session.spawn_activity_queue();

            if let Some(mut listen) = listen_result {
                if let Some(tcp) = listen.tcp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    session.spawn(
                        debug_span!(parent: session.rs(), "tcp_listen", addr = ?listen.addr),
                        "tcp_listen",
                        {
                            let this = session.clone();
                            async move {
                                this.task_listener(tcp, max_pending_incoming_handshake_checks)
                                    .await
                            }
                        },
                    );
                }
                if let Some(utp) = listen.utp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    session.spawn(
                        debug_span!(parent: session.rs(), "utp_listen", addr = ?listen.addr),
                        "utp_listen",
                        {
                            let this = session.clone();
                            async move {
                                this.task_listener(utp, max_pending_incoming_handshake_checks)
                                    .await
                            }
                        },
                    );
                }
                if listen.enable_upnp_port_forwarding
                    && let Some(announce_port) = listen.announce_port
                {
                    info!(port = announce_port, "starting UPnP port forwarder");
                    let bind_device = bind_device.clone();
                    session.spawn(
                        debug_span!(parent: session.rs(), "upnp_forward", port = announce_port),
                        "upnp_forward",
                        Self::task_upnp_port_forwarder(announce_port, bind_device),
                    );
                }
            }

            if let Some(persistence) = session.persistence.as_ref() {
                info!("will use {persistence:?} for session persistence");

                let mut ps = persistence.stream_all().await?;
                let mut added_all = false;
                let mut futs = FuturesUnordered::new();

                while !added_all || !futs.is_empty() {
                    // NOTE: this closure exists purely to workaround rustfmt screwing up when inlining it.
                    let add_torrent_span = |info_hash: &Id20| -> tracing::Span {
                        debug_span!(parent: session.rs(), "add_torrent", info_hash=?info_hash)
                    };
                    tokio::select! {
                        Some(res) = futs.next(), if !futs.is_empty() => {
                            if let Err(e) = res {
                                error!("error adding torrent to session: {e:#}");
                            }
                        }
                        st = ps.next(), if !added_all => {
                            match st {
                                Some(st) => {
                                    let (id, st) = st?;
                                    let expected = *st.info_hash();
                                    let span = add_torrent_span(&expected);
                                    let (add_torrent, mut opts) = match st.into_add_torrent() {
                                        Ok(add) => add,
                                        Err(error) => {
                                            warn!(id, %error, "skipping invalid saved torrent");
                                            continue;
                                        }
                                    };
                                    opts.preferred_id = Some(id);
                                    let fut = session.add_torrent_with_hash(add_torrent, Some(opts),Some(expected));
                                    let fut = fut.instrument(span);
                                    futs.push(fut);
                                },
                                None => added_all = true
                            };
                        }
                    };
                }
            }

            if session.persistence.is_some() {
                let weak = Arc::downgrade(&session);
                spawn_with_cancel(
                    debug_span!(parent: session.rs(), "transfer_checkpoints"),
                    "transfer_checkpoints",
                    session.cancellation_token.clone(),
                    async move {
                        loop {
                            tokio::time::sleep(Duration::from_secs(60)).await;
                            let Some(session) = weak.upgrade() else {
                                return Ok::<(), anyhow::Error>(());
                            };
                            session.checkpoint_transfers().await;
                        }
                    },
                );
            }
            session.start_speed_estimator_updater();

            Ok(session)
        }
        .boxed()
    }

    /// Apply the same address policy to payload, metadata and inbound peers.
    /// IPv4-mapped IPv6 addresses must also match IPv4 rules.
    pub(crate) fn peer_endpoint_allowed(&self, addr: SocketAddr, incoming: bool) -> bool {
        let ip = addr.ip();
        if addr.port() == 0
            || ip.to_canonical().is_unspecified()
            || (self.ipv4_only && ip.is_ipv6())
        {
            return false;
        }
        if !self.blocklist.has(ip) && self.allowlist.as_ref().is_none_or(|list| list.has(ip)) {
            return true;
        }
        let counters = &self.stats.counters;
        let blocked = if incoming {
            &counters.blocked_incoming
        } else {
            &counters.blocked_outgoing
        };
        blocked.fetch_add(1, Ordering::Relaxed);
        false
    }

    async fn check_incoming_connection(
        self: Arc<Self>,
        addr: SocketAddr,
        kind: ConnectionKind,
        reader: BoxAsyncReadVectored,
        writer: BoxAsyncWrite,
    ) -> anyhow::Result<(Arc<TorrentStateLive>, CheckedIncomingConnection)> {
        let rwtimeout = self
            .peer_opts
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        if !self.peer_endpoint_allowed(addr, true) {
            bail!("incoming peer address is not permitted");
        }

        let ((mut reader, writer), negotiated, encrypted) = tokio::time::timeout(
            rwtimeout.min(Duration::from_secs(4)),
            crate::mse::accept(
                reader,
                writer,
                self.connector.encryption,
                |key| self.db.read().mse_keys.get(&key).copied(),
                &self.spawner,
            ),
        )
        .await
        .context("peer encryption handshake timed out")??;
        let mut read_buf = ReadBuf::new();
        let h = read_buf
            .read_handshake(&mut reader, rwtimeout)
            .await
            .context("error reading handshake")?;
        if negotiated.is_some_and(|hash| hash != h.info_hash) {
            bail!("encrypted handshake and peer handshake name different torrents");
        }
        trace!("received handshake from {addr}: {:?}", h);

        if h.peer_id == self.peer_id {
            bail!("seems like we are connecting to ourselves, ignoring");
        }

        let torrent = self
            .get(h.info_hash.into())
            .with_context(|| format!("didn't find a matching torrent {:?}", h.info_hash))?;
        let id = torrent.id();
        let live = torrent
            .live_wait_initializing(Duration::from_secs(5))
            .await
            .with_context(|| format!("torrent {id} is not live, ignoring connection"))?;

        Ok((
            live,
            CheckedIncomingConnection {
                encrypted,
                addr,
                reader,
                writer,
                kind,
                handshake: h,
                read_buf,
            },
        ))
    }

    async fn task_listener<A: Accept>(
        self: Arc<Self>,
        l: A,
        max_pending_incoming_handshake_checks: usize,
    ) -> anyhow::Result<()> {
        let mut futs = FuturesUnordered::new();
        let session = Arc::downgrade(&self);
        drop(self);

        loop {
            tokio::select! {
                r = l.accept(), if futs.len() < max_pending_incoming_handshake_checks => {
                    match r {
                        Ok((addr, (read, write))) => {
                            trace!("accepted connection from {addr}");
                            let session = session.upgrade().context("session is dead")?;
                            let span = debug_span!(parent: session.rs(), "incoming", addr=%addr);
                            futs.push(
                                session.check_incoming_connection(addr, A::KIND, Box::new(read), Box::new(write))
                                    .map_err(|e| {
                                        debug!("error checking incoming connection: {e:#}");
                                        e
                                    })
                                    .instrument(span)
                            );
                        }
                        Err(e) => {
                            warn!("error accepting: {e:#}");
                            // Whatever is the reason, ensure we are not stuck trying to
                            // accept indefinitely.
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            continue
                        }
                    }
                },
                Some(Ok((live, checked))) = futs.next(), if !futs.is_empty() => {
                    let (addr, kind) = (checked.addr, checked.kind);
                    if let Err(e) = live.add_incoming_peer(checked) {
                        warn!(?addr, ?kind, "error handing over incoming connection: {e:#}");
                    }
                },
                else => continue,
            }
        }
    }

    async fn task_upnp_port_forwarder(
        port: u16,
        bind_device: Option<BindDevice>,
    ) -> anyhow::Result<()> {
        let pf = librqbit_upnp::UpnpPortForwarder::new(vec![port], None, bind_device)?;
        pf.run_forever().await
    }

    pub fn get_dht(&self) -> Option<&Dht> {
        self.dht.as_ref()
    }

    fn merge_peer_opts(&self, other: Option<PeerConnectionOptions>) -> PeerConnectionOptions {
        let other = match other {
            Some(o) => o,
            None => self.peer_opts,
        };
        PeerConnectionOptions {
            connect_timeout: other.connect_timeout.or(self.peer_opts.connect_timeout),
            read_write_timeout: other
                .read_write_timeout
                .or(self.peer_opts.read_write_timeout),
            keep_alive_interval: other
                .keep_alive_interval
                .or(self.peer_opts.keep_alive_interval),
            max_request_window: other
                .max_request_window
                .or(self.peer_opts.max_request_window),
        }
    }

    /// Spawn a task in the context of the session.
    #[track_caller]
    pub fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(span, name, self.cancellation_token.clone(), fut);
    }

    pub(crate) fn rs(&self) -> Option<tracing::Id> {
        self.root_span.as_ref().and_then(|s| s.id())
    }

    async fn checkpoint_transfers(&self) {
        let Some(store) = &self.persistence else {
            return;
        };
        let snapshots = self.with_torrents(|torrents| {
            torrents
                .map(|(id, torrent)| crate::session_persistence::Checkpoint {
                    id,
                    hash: torrent.info_hash(),
                    totals: torrent.transfer_totals(),
                    seed_time_ms: torrent.seed_stats().elapsed_ms,
                    network: crate::session_persistence::NetworkSettings::from_handle(torrent),
                })
                .collect_vec()
        });
        if let Err(error) = store.checkpoint(&snapshots, self.transfer_totals()).await {
            warn!(%error, "could not persist torrent transfer counters");
        }
    }

    /// Stop the session and all managed tasks.
    pub async fn stop(&self) {
        self.activity.close();
        let torrents = self
            .db
            .read()
            .torrents
            .values()
            .cloned()
            .collect::<Vec<_>>();
        // Keep the UDP tracker socket alive through the bounded stop round.
        futures::future::join_all(torrents.iter().map(|torrent| async {
            let _operation = torrent.shared.storage_edit.lock().await;
            if let Err(e) = torrent.pause().await {
                debug!("error pausing torrent: {e:#}");
            }
        }))
        .await;
        self.checkpoint_transfers().await;
        if self.bitv_factory.uses_clean_snapshots()
            && let Some(store) = &self.persistence
            && let Err(error) = store.save_clean(&torrents).await
        {
            warn!(%error, "could not save fast resume file stamps");
        }
        self.cancellation_token.cancel();
        // this sucks, but hopefully will be enough
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// Run a callback given the currently managed torrents.
    pub fn with_torrents<R>(
        &self,
        callback: impl Fn(&mut dyn Iterator<Item = (TorrentId, &ManagedTorrentHandle)>) -> R,
    ) -> R {
        callback(&mut self.db.read().torrents.iter().map(|(id, t)| (*id, t)))
    }

    /// Add a torrent to the session.
    #[inline(never)]
    pub fn add_torrent<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
    ) -> BoxFuture<'a, anyhow::Result<AddTorrentResponse>> {
        self.add_torrent_with_hash(add, opts, None)
    }

    fn add_torrent_with_hash<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
        restored_hash: Option<Id20>,
    ) -> BoxFuture<'a, anyhow::Result<AddTorrentResponse>> {
        async move {
            let mut opts = opts.unwrap_or_default();
            let add_res = match add {
                AddTorrent::Url(magnet)
                    if magnet.starts_with("magnet:") || is_bare_info_hash(&magnet) =>
                {
                    let magnet = Magnet::parse(&magnet)
                        .context("provided path is not a valid magnet URL")?;
                    let expected_v2 = magnet.as_id32();
                    let info_hash = magnet
                        .as_id20()
                        .or_else(|| expected_v2.map(|h| h.truncate_for_dht()))
                        .context("missing magnet info hash")?;
                    if let Some(so) = magnet.get_select_only() {
                        // Only overwrite opts.only_files if user didn't specify
                        if opts.only_files.is_none() {
                            opts.only_files = Some(so);
                        }
                    }

                    InternalAddResult {
                        info_hash,
                        expected_v2,
                        tiers: magnet
                            .trackers
                            .into_iter()
                            .filter_map(|t| url::Url::parse(&t).ok())
                            .map(|url| vec![url])
                            .collect(),
                        metadata: None,
                        name: magnet.name,
                    }
                }
                other => {
                    let torrent = match other {
                        AddTorrent::Url(url)
                            if url.starts_with("http://") || url.starts_with("https://") =>
                        {
                            torrent_from_url(&self.reqwest_client, &url).await?
                        }
                        AddTorrent::Url(url) => {
                            bail!(
                                "unsupported URL {:?}. Supporting magnet:, http:, and https",
                                url
                            )
                        }
                        AddTorrent::TorrentFileBytes(bytes) => {
                            torrent_from_bytes(bytes).context("error decoding torrent")?
                        }
                    };

                    let parse = |tracker: &ByteBufOwned| {
                        url::Url::parse(std::str::from_utf8(tracker.as_ref()).ok()?).ok()
                    };
                    let mut tiers: Vec<Vec<_>> =
                        if torrent.meta.announce_list.iter().flatten().next().is_some() {
                            torrent
                                .meta
                                .announce_list
                                .iter()
                                .map(|tier| tier.iter().filter_map(parse).collect())
                                .collect()
                        } else {
                            vec![torrent.meta.announce.iter().filter_map(parse).collect()]
                        };
                    if !torrent.meta.info.data.private
                        && let Some(custom) = &opts.trackers
                    {
                        tiers.push(
                            custom
                                .iter()
                                .filter_map(|t| url::Url::parse(t).ok())
                                .collect(),
                        );
                    }

                    InternalAddResult {
                        info_hash: match restored_hash {
                            Some(hash)
                                if hash == torrent.meta.info_hash
                                    || torrent.v2.as_ref().is_some_and(|v| {
                                        v.info_hash.truncate_for_dht() == hash
                                    }) =>
                            {
                                hash
                            }
                            Some(_) => {
                                anyhow::bail!("stored metainfo no longer matches the saved torrent")
                            }
                            None => torrent.meta.info_hash,
                        },
                        expected_v2: None,
                        metadata: Some(torrent.into_metadata()?),
                        tiers,
                        name: None,
                    }
                }
            };

            self.add_torrent_internal(add_res, opts, restored_hash.is_some())
                .await
        }
        .instrument(debug_span!(parent: self.rs(), "add_torrent"))
        .boxed()
    }

    fn get_default_subfolder_for_torrent(
        &self,
        info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
        magnet_name: Option<&str>,
    ) -> anyhow::Result<Option<PathBuf>> {
        let files = info
            .iter_file_details()
            .map(|fd| Ok((fd.filename.to_pathbuf(), fd.len)))
            .collect::<anyhow::Result<Vec<(PathBuf, u64)>>>()?;
        if files.len() < 2 {
            return Ok(None);
        }

        fn check_valid(pb: &Path) -> anyhow::Result<()> {
            if pb.components().any(|x| !matches!(x, Component::Normal(_))) {
                bail!("path traversal in torrent name detected")
            }
            Ok(())
        }

        if let Some(name) = info.name()
            && !name.is_empty()
        {
            let pb = PathBuf::from(name.as_ref());
            check_valid(&pb)?;
            return Ok(Some(pb));
        };
        if let Some(name) = magnet_name {
            let pb = PathBuf::from(name);
            check_valid(&pb)?;
            return Ok(Some(pb));
        }
        // Let the subfolder name be the longest filename
        let longest = files
            .iter()
            .max_by_key(|(_, l)| l)
            .unwrap()
            .0
            .file_stem()
            .context("can't determine longest filename")?;
        Ok::<_, anyhow::Error>(Some(PathBuf::from(longest)))
    }

    async fn add_torrent_internal(
        self: &Arc<Self>,
        add_res: InternalAddResult,
        mut opts: AddTorrentOptions,
        restoring: bool,
    ) -> anyhow::Result<AddTorrentResponse> {
        let InternalAddResult {
            info_hash,
            expected_v2,
            metadata,
            tiers,
            name,
        } = add_res;
        let trackers = tiers.iter().flatten().cloned().collect_vec();
        let mut seen_peers = Vec::new();
        let known = metadata
            .is_none()
            .then(|| self.get(info_hash.into()))
            .flatten();
        let metadata = match (metadata, known) {
            (Some(metadata), _) => metadata,
            (None, Some(existing)) => {
                // Re-adding either identity of a private hybrid must never
                // disclose the hash to discovery or to new magnet trackers.
                let metadata = existing
                    .metadata
                    .load_full()
                    .context("no managed metadata")?;
                if expected_v2.is_some() && expected_v2 != metadata.v2_info_hash() {
                    bail!("magnet v2 identity does not match managed torrent");
                }
                if !opts.list_only {
                    return Ok(AddTorrentResponse::AlreadyManaged(existing.id(), existing));
                }
                // Share the validated info and layers only. The original file
                // may carry a private tracker passkey outside the info dict.
                #[derive(serde::Deserialize)]
                struct Layers {
                    #[serde(rename = "piece layers")]
                    layers: Option<std::collections::BTreeMap<ByteBufOwned, ByteBufOwned>>,
                }
                let layers: Layers =
                    bencode::from_bytes(&metadata.torrent_bytes).map_err(|e| e.into_kind())?;
                let bytes =
                    torrent_with_layers(&metadata.info_bytes, &trackers, layers.layers.as_ref())?;
                TorrentMetadata::parse(bytes)?.1
            }
            (None, None) => {
                if opts.tracker_only_metadata {
                    opts.initial_peers = None;
                }
                let peer_limit = opts.peer_limit.or(self.peer_limit).unwrap_or(128).min(128);
                if peer_limit == 0 {
                    bail!("metadata lookup requires an available peer slot");
                }
                let (peer_rx, monitor) = self.magnet_peers(info_hash, tiers.clone(), &opts);
                let peer_rx = peer_rx.context("no permitted way to resolve magnet metadata")?;
                let resolved = tokio::select! {
                    biased;
                    _ = self.cancellation_token.cancelled() => Err(anyhow::anyhow!("session stopped during metadata lookup")),
                    result = self.resolve_magnet(info_hash, expected_v2,peer_rx,&trackers,opts.peer_opts,peer_limit) => result,
                };
                // The live handle announces with the same peer id and port, so
                // it takes over this registration. A stop here would cost up to
                // the stop deadline on every magnet add and show private
                // trackers started, stopped, started. Say goodbye when the
                // lookup failed or the torrent starts paused.
                if let Some(monitor) = monitor {
                    if resolved.is_ok() && !opts.paused {
                        monitor.hand_over();
                    } else {
                        monitor.stop().await;
                    }
                }
                let resolved = resolved?;
                // Never retain discovery streams or untrusted peers after learning private=1.
                if !resolved.metadata.info.info().private {
                    seen_peers = resolved.seen_peers;
                }
                resolved.metadata
            }
        };
        opts.seed_limits.validate()?;
        let labels = opts.labels.normalized()?;
        if !opts.renamed_files.is_empty() {
            relocate::validate_renames(&metadata, &opts.renamed_files)?;
        }
        let file_priorities = opts
            .file_priorities
            .take()
            .unwrap_or_else(|| vec![crate::FilePriority::Normal; metadata.file_infos.len()]);
        crate::FilePriority::validate(&file_priorities, metadata.file_infos.len())?;
        let private = metadata.info.info().private;
        if let Some(tiers) = &opts.tracker_tiers {
            if private {
                return Err(crate::TrackerEditError::Private.into());
            }
            crate::tracker_edits::validate(tiers)?;
        }
        let web_seeds = if private {
            vec![]
        } else {
            crate::torrent_state::live::web_seed::approved(
                &metadata.torrent_bytes,
                &self.web_seed_origins,
            )
        };
        let alternate_hash = metadata.info.v2.as_ref().filter(|v| v.hybrid).map(|v| {
            let v2 = v.info_hash.truncate_for_dht();
            if v2 != info_hash {
                return v2;
            }
            use sha1w::{ISha1, Sha1};
            let mut legacy = Sha1::new();
            legacy.update(&metadata.info_bytes);
            Id20::new(legacy.finish())
        });
        if private {
            opts.initial_peers = None;
        } else if !opts.list_only {
            opts.initial_peers
                .get_or_insert_default()
                .extend(seen_peers.iter().copied());
        }

        trace!("Torrent metadata: {:#?}", &metadata.info.info());

        let only_files = compute_only_files(
            &metadata.info,
            opts.only_files,
            opts.only_files_regex,
            opts.list_only,
        )?;

        let output_folder = match (opts.output_folder, opts.sub_folder) {
            (None, None) => self.output_folder.join(
                self.get_default_subfolder_for_torrent(&metadata.info, name.as_deref())?
                    .unwrap_or_default(),
            ),
            (Some(o), None) => PathBuf::from(o),
            (Some(_), Some(_)) => {
                bail!("you can't provide both output_folder and sub_folder")
            }
            (None, Some(s)) => self.output_folder.join(s),
        };

        if opts.list_only {
            return Ok(AddTorrentResponse::ListOnly(ListOnlyResponse {
                info_hash,
                info: metadata.info,
                only_files,
                output_folder,
                seen_peers,
                torrent_bytes: metadata.torrent_bytes,
            }));
        }

        let (output_folder, final_output) = if let Some(base) = opts.incomplete_folder {
            let destination = std::path::absolute(output_folder)?;
            let staging = self
                .spawner
                .block_in_place_with_semaphore(|| self.staging_path(&base, &info_hash.as_string()))
                .await?;
            if staging == destination {
                (destination, None)
            } else {
                (staging, Some(destination))
            }
        } else {
            (output_folder, None)
        };

        let storage_factory = opts
            .storage_factory
            .take()
            .or_else(|| self.default_storage_factory.as_ref().map(|f| f.clone_box()))
            .unwrap_or_else(|| FilesystemStorageFactory::default().boxed());

        let id = if let Some(id) = opts.preferred_id {
            id
        } else if let Some(p) = self.persistence.as_ref() {
            p.next_id().await?
        } else {
            self.next_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        };

        let _permit = self.spawner.semaphore().acquire_owned().await?;

        let (managed_torrent, metadata) = {
            let mut g = self.db.write();
            // Both identities of a validated hybrid share files, transfer
            // accounting, one tracker monitor, and the same admission cap.
            if let Some(existing) = std::iter::once(info_hash)
                .chain(alternate_hash)
                .find_map(|hash| g.by_hash.get(&hash).copied())
                .or_else(|| g.torrents.contains_key(&id).then_some(id))
            {
                return Ok(AddTorrentResponse::AlreadyManaged(
                    existing,
                    g.torrents[&existing].clone(),
                ));
            }

            let span = debug_span!(parent: self.rs(), "torrent", id);
            let peer_opts = self.merge_peer_opts(opts.peer_opts);
            let metadata = Arc::new(metadata);
            let minfo = Arc::new(ManagedTorrentShared {
                id,
                span,
                info_hash,
                alternate_hash,
                trackers: trackers.into_iter().collect(),
                tracker_tiers: tiers,
                tracker_override: parking_lot::RwLock::new(opts.tracker_tiers),
                tracker_edits: Default::default(),
                storage_edit: Default::default(),
                staging: incomplete::Staging::new(final_output),
                renames: parking_lot::RwLock::new(opts.renamed_files),
                file_priorities: parking_lot::RwLock::new(file_priorities),
                web_seeds,
                verified_resume: Default::default(),
                resumed_clean: Default::default(),
                tracker_reports: Default::default(),
                peer_limit: crate::limits::PeerLimit::new(
                    opts.peer_limit,
                    self.peer_limit.unwrap_or(128),
                ),
                ratelimits: Limits::new(opts.ratelimits),
                labels: parking_lot::RwLock::new(labels),
                seeding: parking_lot::Mutex::new(crate::torrent_state::live::seeding::Clock::new(
                    opts.initial_seed_time_ms,
                    opts.seed_limits,
                )),
                transfers: Arc::new(crate::torrent_state::Transfers {
                    uploaded: opts.initial_transfer_totals.uploaded_bytes.into(),
                    downloaded: opts.initial_transfer_totals.downloaded_bytes.into(),
                }),
                spawner: self.spawner.clone(),
                peer_id: self.peer_id,
                storage_factory,
                options: ManagedTorrentOptions {
                    force_tracker_interval: opts.force_tracker_interval,
                    disable_trackers: opts.disable_trackers,
                    clean_resume_enabled: self.bitv_factory.uses_clean_snapshots(),
                    peer_connect_timeout: peer_opts.connect_timeout,
                    peer_read_write_timeout: peer_opts.read_write_timeout,
                    peer_max_request_window: peer_opts.max_request_window,
                    allow_overwrite: opts.overwrite,
                    preallocate: opts.preallocate,
                    output_folder: relocate::Folder::new(output_folder),
                    initial_peers: opts.initial_peers.clone().unwrap_or_default(),
                    #[cfg(feature = "disable-upload")]
                    _disable_upload: self._disable_upload,
                },
                connector: self.connector.clone(),
                session: Arc::downgrade(self),
                magnet_name: name,
                client_name_and_version: self.client_name_and_version.clone(),
            });

            let initializing = Arc::new(TorrentStateInitializing::new(
                minfo.clone(),
                metadata.clone(),
                only_files.clone(),
                self.spawner
                    .block_in_place(|| minfo.storage_factory.create_and_init(&minfo, &metadata))?,
                false,
            ));
            let handle = Arc::new(ManagedTorrent {
                locked: RwLock::new(ManagedTorrentLocked {
                    paused: opts.paused,
                    state: ManagedTorrentState::Initializing(initializing),
                    only_files,
                }),
                state_change_notify: Notify::new(),
                shared: minfo,
                metadata: ArcSwapOption::new(Some(metadata.clone())),
            });

            self.apply_seed_rules(&handle);
            g.add_torrent(handle.clone(), id);
            (handle, metadata)
        };

        if !restoring
            && let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.store(id, &managed_torrent).await
        {
            self.db.write().remove_torrent(id);
            return Err(e);
        }

        let _e = managed_torrent.shared.span.clone().entered();

        managed_torrent
            .start(opts.paused)
            .context("error starting torrent")?;

        if let Some(name) = metadata.info.name() {
            info!(?name, "added torrent");
        }

        Ok(AddTorrentResponse::Added(id, managed_torrent))
    }

    pub fn get(&self, id: TorrentIdOrHash) -> Option<ManagedTorrentHandle> {
        match id {
            TorrentIdOrHash::Id(id) => self.db.read().torrents.get(&id).cloned(),
            TorrentIdOrHash::Hash(hash) => {
                let db = self.db.read();
                db.torrents.get(db.by_hash.get(&hash)?).cloned()
            }
        }
    }

    pub async fn delete(&self, id: TorrentIdOrHash, delete_files: bool) -> anyhow::Result<()> {
        let id = match id {
            TorrentIdOrHash::Id(id) => id,
            TorrentIdOrHash::Hash(h) => self
                .db
                .read()
                .by_hash
                .get(&h)
                .copied()
                .context("no such torrent in db")?,
        };
        let current = self.get(id.into()).context("no such torrent in db")?;
        let _operation = current.shared.storage_edit.lock().await;
        let removed = {
            let mut db = self.db.write();
            if !db
                .torrents
                .get(&id)
                .is_some_and(|h| Arc::ptr_eq(h, &current))
            {
                bail!("torrent already removed")
            }
            db.remove_torrent(id)
        }
        .with_context(|| format!("torrent with id {id} did not exist"))?;

        self.activity.refresh();
        if let Err(e) = removed.pause().await {
            debug!("error pausing torrent before deletion: {e:#}")
        }

        let metadata = removed.metadata.load_full().expect("TODO");

        let storage = removed
            .with_state_mut(|s| match s.take() {
                ManagedTorrentState::Initializing(p) => p.files.take().ok(),
                ManagedTorrentState::Paused(p) => Some(p.files),
                ManagedTorrentState::Live(l) => l
                    .pause()
                    // inspect_err not available in 1.75
                    .map_err(|e| {
                        warn!(?id, "error pausing torrent: {e:#}");
                        e
                    })
                    .ok()
                    .map(|p| p.files),
                _ => None,
            })
            .map(Ok)
            .unwrap_or_else(|| {
                removed
                    .shared
                    .storage_factory
                    .create(removed.shared(), &metadata)
            });

        if let Some(p) = self.persistence.as_ref() {
            if let Err(error) = p.checkpoint(&[], self.transfer_totals()).await {
                warn!(%error,"could not checkpoint session traffic before removal");
            }
            if let Err(e) = p.delete(id).await {
                error!(
                    ?id,
                    "error deleting torrent from persistence database: {e:#}"
                );
            } else {
                debug!(?id, "deleted torrent from persistence database")
            }
        }

        match (storage, delete_files) {
            (Err(e), true) => return Err(e).context("torrent deleted, but could not delete files"),
            (Ok(storage), true) => {
                debug!("will delete files");
                let mut files = metadata.file_infos.clone();
                for (idx, name) in removed.shared.renames.read().iter() {
                    files[*idx].relative_filename = name.clone();
                }
                remove_files_and_dirs(&files, &storage);
                if removed.output_folder() != self.output_folder
                    && let Err(e) = storage.remove_directory_if_empty(Path::new(""))
                {
                    warn!(?id, "error removing {:?}: {e:#}", removed.output_folder())
                }
            }
            (_, false) => {
                debug!("not deleting files")
            }
        };

        info!(id, "deleted torrent");
        Ok(())
    }

    pub fn make_peer_rx_managed_torrent(
        self: &Arc<Self>,
        t: &Arc<ManagedTorrent>,
        announce: bool,
    ) -> Option<PeerStream> {
        // Private torrents have a single tracker monitor, owned by the live state.
        if t.with_metadata(|m| m.info.info().private).unwrap_or(true) {
            return None;
        }
        self.make_peer_rx(
            t.info_hash(),
            t.tracker_tiers().into_iter().flatten().collect(),
            announce,
            t.shared().options.force_tracker_interval,
            t.shared().options.initial_peers.clone(),
            t.shared().options.disable_trackers,
        )
    }

    fn discovery(&self, info_hash: Id20, announce: bool) -> Option<PeerStream> {
        if self.dht.is_none() && self.lsd.is_none() {
            None
        } else {
            let dht = self.dht.clone();
            let lsd = self.lsd.clone();
            let make_stream = move |port| {
                merge_two_optional_streams(
                    dht.as_ref().map(|dht| dht.get_peers(info_hash, port)),
                    lsd.as_ref().map(|lsd| lsd.announce(info_hash, port)),
                )
                .expect("discovery source exists")
            };
            Some(if announce {
                discovery_stream_with_port_updates(self.announce_port_tx.subscribe(), make_stream)
            } else {
                // Metadata-only lookups must never start announcing on updates.
                make_stream(None)
            })
        }
    }

    pub(crate) fn live_peers(&self, live: &Arc<TorrentStateLive>) -> Option<PeerStream> {
        let shared = &live.shared;
        let private = live.info().info().private;
        let other = if private {
            None
        } else {
            merge_two_optional_streams(
                self.discovery(shared.info_hash, true),
                Some(futures::stream::iter(shared.options.initial_peers.clone())),
            )
        };
        merge_two_optional_streams(other, self.tracker_peers(live))
    }

    pub(crate) fn tracker_peers(&self, live: &Arc<TorrentStateLive>) -> Option<PeerStream> {
        let shared = &live.shared;
        if self.disable_trackers || shared.options.disable_trackers {
            return None;
        }
        let private = live.info().info().private;
        let mut tiers = shared
            .tracker_override
            .read()
            .clone()
            .unwrap_or_else(|| shared.tracker_tiers.clone());
        if !private {
            tiers.extend(self.trackers.iter().cloned().map(|url| vec![url]));
        }
        if self.connector.uses_proxy() {
            for tier in &mut tiers {
                tier.retain(|url| url.scheme() != "udp");
            }
        }
        let comms = Arc::new(TrackerComms::new(
            shared.info_hash,
            self.peer_id,
            live.tracker_stats(),
            shared.options.force_tracker_interval,
            self.announce_port_tx.subscribe(),
            self.tracker_client.clone(),
            self.udp_tracker_client.clone(),
            self.resolver.clone(),
        ));
        live.start_trackers(comms, tiers, private)
    }

    fn magnet_peers(
        &self,
        info_hash: Id20,
        mut tiers: Vec<Vec<url::Url>>,
        opts: &AddTorrentOptions,
    ) -> (Option<PeerStream>, Option<tracker_comms::TrackerHandle>) {
        let other = if opts.tracker_only_metadata {
            None
        } else {
            tiers.extend(self.trackers.iter().cloned().map(|t| vec![t]));
            merge_two_optional_streams(
                self.discovery(info_hash, false),
                opts.initial_peers
                    .clone()
                    .filter(|p| !p.is_empty())
                    .map(|peers| futures::stream::iter(peers).boxed()),
            )
        };
        if self.disable_trackers || opts.disable_trackers {
            return (other, None);
        }
        if self.connector.uses_proxy() {
            for tier in &mut tiers {
                tier.retain(|url| url.scheme() != "udp");
            }
        }
        let comms = Arc::new(TrackerComms::new(
            info_hash,
            self.peer_id,
            Box::new(MetadataStats(opts.initial_transfer_totals)),
            opts.force_tracker_interval,
            self.announce_port_tx.subscribe(),
            self.tracker_client.clone(),
            self.udp_tracker_client.clone(),
            self.resolver.clone(),
        ));
        let Some((trackers, monitor)) = comms.start_tiers(
            tiers,
            opts.tracker_only_metadata,
            self.cancellation_token.child_token(),
        ) else {
            return (other, None);
        };
        (
            merge_two_optional_streams(other, Some(trackers)),
            Some(monitor),
        )
    }

    // Get a peer stream from both DHT and trackers.
    fn make_peer_rx(
        self: &Arc<Self>,
        info_hash: Id20,
        mut trackers: Vec<url::Url>,
        announce: bool,
        force_tracker_interval: Option<Duration>,
        initial_peers: Vec<SocketAddr>,
        disable_trackers: bool,
    ) -> Option<PeerStream> {
        let discovery_rx = self.discovery(info_hash, announce);
        if self.disable_trackers || disable_trackers {
            trackers.clear();
        } else {
            trackers.extend(self.trackers.iter().cloned());
        }
        if self.connector.uses_proxy() {
            trackers.retain(|url| url.scheme() != "udp");
        }
        let tracker_rx = TrackerComms::start_with_options(
            info_hash,
            self.peer_id,
            trackers.into_iter().collect(),
            Box::new(()),
            force_tracker_interval,
            self.announce_port_tx.subscribe(),
            self.tracker_client.clone(),
            self.udp_tracker_client.clone(),
            self.resolver.clone(),
        );

        let initial_peers_rx = if initial_peers.is_empty() {
            None
        } else {
            Some(futures::stream::iter(initial_peers))
        };
        merge_two_optional_streams(
            merge_two_optional_streams(discovery_rx, tracker_rx),
            initial_peers_rx,
        )
    }

    pub(crate) async fn try_update_persistence_metadata(&self, handle: &ManagedTorrentHandle) {
        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.update_metadata(handle.id(), handle).await
        {
            warn!(storage=?p, error=?e, "error updating metadata")
        }
    }

    pub async fn pause(&self, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        let _operation = handle.shared.storage_edit.lock().await;
        handle.pause().await?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn unpause(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        let _operation = handle.shared.storage_edit.lock().await;
        handle.start(false)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    /// Replace priorities atomically. Current inflight blocks may finish.
    pub async fn update_file_priorities(
        &self,
        handle: &ManagedTorrentHandle,
        levels: Vec<crate::FilePriority>,
    ) -> Result<(), crate::FilePriorityError> {
        handle.with_state(|state| {
            let mut ranks = handle.shared.file_priorities.write();
            crate::FilePriority::validate(&levels, ranks.len())?;
            if let ManagedTorrentState::Live(live) = state {
                live.update_file_priorities(&levels);
            }
            *ranks = levels;
            Ok(())
        })?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn update_only_files(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        only_files: &HashSet<usize>,
    ) -> anyhow::Result<()> {
        handle.update_only_files(only_files)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    pub fn announce_port(&self) -> Option<u16> {
        *self.announce_port_tx.borrow()
    }

    pub fn set_announce_port(&self, announce_port: Option<u16>) {
        let announce_port = announce_port.filter(|port| *port != 0);
        self.announce_port_tx.send_if_modified(|current| {
            if *current == announce_port {
                return false;
            }
            *current = announce_port;
            true
        });
    }

    async fn resolve_magnet(
        self: &Arc<Self>,
        info_hash: Id20,
        expected_v2: Option<librqbit_core::Id32>,
        peer_rx: PeerStream,
        trackers: &[url::Url],
        peer_opts: Option<PeerConnectionOptions>,
        peer_limit: usize,
    ) -> anyhow::Result<ResolveMagnetResult> {
        let filtered =
            peer_rx.filter(|addr| std::future::ready(self.peer_endpoint_allowed(*addr, false)));
        match read_metainfo_from_peer_receiver(
            self.peer_id,
            info_hash,
            expected_v2,
            peer_limit,
            self.spawner.clone(),
            filtered,
            Some(self.merge_peer_opts(peer_opts)),
            self.connector.clone(),
            self.client_name_and_version.clone(),
        )
        .await
        {
            ReadMetainfoResult::Found {
                info,
                info_bytes,
                v2,
                rx,
                seen,
            } => {
                // Discard pre-metadata discovery before starting any managed sources.
                drop(rx);
                trace!(?info, "received result from DHT");
                let mut info = info.validate()?;
                let layers = if let Some((layout, layers)) = v2 {
                    info.v2 = Some(Arc::new(layout));
                    Some(layers)
                } else {
                    None
                };
                Ok(ResolveMagnetResult {
                    metadata: TorrentMetadata::new(
                        info,
                        torrent_with_layers(info_bytes.as_ref(), trackers, layers.as_ref())?,
                        info_bytes.0,
                    )?,
                    seen_peers: {
                        let seen = seen.into_iter().collect_vec();
                        for peer in &seen {
                            trace!(?peer, "seen")
                        }
                        seen
                    },
                })
            }
            ReadMetainfoResult::ChannelClosed { .. } => {
                bail!("input address stream exhausted, no way to discover torrent metainfo")
            }
        }
    }

    pub async fn create_and_serve_torrent(
        self: &Arc<Self>,
        path: &Path,
        opts: CreateTorrentOptions<'_>,
    ) -> Result<(CreateTorrentResult, ManagedTorrentHandle), ApiError> {
        self.create_and_serve_torrent_with_format(path, opts, None)
            .await
    }

    /// None preserves the original creation API. Select V2 or Hybrid for BEP 52.
    pub async fn create_and_serve_torrent_with_format(
        self: &Arc<Self>,
        path: &Path,
        opts: CreateTorrentOptions<'_>,
        format: Option<crate::TorrentFormat>,
    ) -> Result<(CreateTorrentResult, ManagedTorrentHandle), ApiError> {
        if !path.exists() {
            return Err(ApiError::from((
                StatusCode::BAD_REQUEST,
                "path doesn't exist",
            )));
        }

        let mut renamed_files = std::collections::BTreeMap::new();
        if path.is_file() && opts.name.is_some() {
            let original = path.file_name().context("missing source filename")?;
            renamed_files.insert(0, PathBuf::from(original));
        }
        let torrent = match format {
            Some(format) => crate::create_torrent_v2(path, opts, format, &self.spawner).await,
            None => create_torrent(path, opts, &self.spawner).await,
        }
        .with_status(StatusCode::BAD_REQUEST)?;

        let bytes = torrent.as_bytes()?;

        let handle = self
            .add_torrent(
                AddTorrent::TorrentFileBytes(bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    renamed_files,
                    output_folder: Some(
                        torrent
                            .output_folder
                            .to_str()
                            .context("invalid utf-8")?
                            .to_owned(),
                    ),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("error adding to session")?;

        Ok((torrent, handle))
    }
}

pub(crate) struct ResolveMagnetResult {
    pub metadata: TorrentMetadata,
    pub seen_peers: Vec<SocketAddr>,
}

fn remove_files_and_dirs(infos: &FileInfos, files: &dyn TorrentStorage) {
    let mut all_dirs = HashSet::new();
    for (id, fi) in infos.iter().enumerate() {
        if fi.attrs.padding {
            continue;
        }
        let mut fname = &*fi.relative_filename;
        if let Err(e) = files.remove_file(id, fname) {
            warn!(?fi.relative_filename, error=?e, "could not delete file");
        } else {
            debug!(?fi.relative_filename, "deleted the file")
        }
        while let Some(parent) = fname.parent() {
            if parent != Path::new("") {
                all_dirs.insert(parent);
            }
            fname = parent;
        }
    }

    let all_dirs = {
        let mut v = all_dirs.into_iter().collect::<Vec<_>>();
        v.sort_unstable_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
        v
    };
    for dir in all_dirs {
        if let Err(e) = files.remove_directory_if_empty(dir) {
            warn!("error removing {dir:?}: {e:#}");
        } else {
            debug!("removed {dir:?}")
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn socks_proxy_policy_precedes_all_listeners_and_discovery() -> anyhow::Result<()> {
        let mut opts = super::SessionOptions {
            connect: Some(super::ConnectionOptions {
                proxy_url: Some("socks5h://[::1]:9000".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(opts.listen.is_some() && opts.dht.is_some());
        let proxy = super::prepare_proxy(&mut opts)?.unwrap();
        assert_eq!(proxy.host, "::1");
        assert!(
            opts.listen.is_none() && opts.dht.is_none() && opts.disable_local_service_discovery
        );
        opts.bind_device_name = Some("unavailable".into());
        assert!(super::prepare_proxy(&mut opts).is_err());
        opts.bind_device_name = None;
        opts.connect.as_mut().unwrap().proxy_url = Some("socks5://127.0.0.1:0".into());
        assert!(super::prepare_proxy(&mut opts).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn discovery_port_updates_drop_old_sources_and_keep_peer_delivery() {
        use futures::StreamExt;
        use tokio::sync::{mpsc, watch};
        use tokio_util::sync::CancellationToken;
        let (tx, rx) = watch::channel(Some(41000));
        let (created_tx, mut created_rx) = mpsc::unbounded_channel();
        let make = move |port: Option<u16>| {
            let cancel = CancellationToken::new();
            let guard = cancel.clone().drop_guard();
            let (peer_tx, mut peer_rx) = mpsc::unbounded_channel();
            created_tx.send((port, cancel, peer_tx)).unwrap();
            Box::pin(async_stream::stream! {
                let _guard = guard;
                while let Some(peer) = peer_rx.recv().await { yield peer; }
            }) as futures::stream::BoxStream<'static, std::net::SocketAddr>
        };
        let mut stream = super::discovery_stream_with_port_updates(rx, make);
        let next = stream.next();
        tokio::pin!(next);
        assert!(futures::poll!(next.as_mut()).is_pending());
        let (port, old_cancel, old_peers) = created_rx.recv().await.unwrap();
        assert_eq!(port, Some(41000));
        tx.send_replace(Some(41001));
        tx.send_replace(None);
        assert!(futures::poll!(next.as_mut()).is_pending());
        assert!(
            old_cancel.is_cancelled(),
            "old announcement tasks must stop"
        );
        let (port, current_cancel, peers) = created_rx.recv().await.unwrap();
        assert_eq!(port, None);
        assert!(old_peers.send(([127, 0, 0, 1], 41000).into()).is_err());
        let peer = ([127, 0, 0, 1], 42000).into();
        peers.send(peer).unwrap();
        assert_eq!(next.await, Some(peer));
        drop(tx);
        peers.send(peer).unwrap();
        assert_eq!(stream.next().await, Some(peer));
        drop(stream);
        assert!(current_cancel.is_cancelled());
    }
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use buffers::ByteBuf;
    use itertools::Itertools;
    use librqbit_core::torrent_metainfo::{TorrentMetaV1, torrent_from_bytes};

    use super::{HostResolver, Session, SessionOptions};

    #[tokio::test]
    async fn incoming_listener_survives_failed_handshakes_at_backlog_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        crate::tests::test_util::setup_test_logging();
        let directory = tempfile::tempdir().unwrap();
        let session = Session::new_with_opts(
            directory.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_local_service_discovery: true,
                listen: Some(crate::ListenerOptions {
                    listen_addr: ([127, 0, 0, 1], 0).into(),
                    max_pending_incoming_handshake_checks: 1,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // A single invalid handshake fills the cap. The next connection must
        // still be accepted and rejected, rather than losing the listener.
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut peer = tokio::net::TcpStream::connect(session.listen_addr().unwrap())
                    .await
                    .unwrap();
                peer.write_all(&[0; 68]).await.unwrap();
                let mut response = [0; 1];
                match peer.read(&mut response).await {
                    Ok(0) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
                    other => panic!("invalid handshake was not rejected: {other:?}"),
                }
            })
            .await
            .expect("listener stopped processing incoming handshakes");
        }
        session.stop().await;
    }

    #[tokio::test]
    async fn announce_port_survives_without_trackers_and_notifies_only_on_change() {
        crate::tests::test_util::setup_test_logging();
        let directory = tempfile::tempdir().unwrap();
        let session = Session::new_with_opts(
            directory.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                listen: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // A VPN port can arrive before the first torrent starts a tracker.
        session.set_announce_port(Some(43123));
        assert_eq!(session.announce_port(), Some(43123));
        let mut tracker = session.announce_port_tx.subscribe();
        assert_eq!(*tracker.borrow_and_update(), Some(43123));
        session.set_announce_port(Some(43123));
        assert!(!tracker.has_changed().unwrap());
        session.set_announce_port(Some(43124));
        assert!(tracker.has_changed().unwrap());
        assert_eq!(*tracker.borrow_and_update(), session.announce_port());

        drop(tracker);
        session.set_announce_port(None);
        let tracker = session.announce_port_tx.subscribe();
        assert_eq!(*tracker.borrow(), None);
        session.set_announce_port(Some(0));
        assert_eq!(session.announce_port(), None);
        assert!(!tracker.has_changed().unwrap());
        session.stop().await;
    }

    #[tokio::test]
    async fn injected_http_resolver_errors_do_not_fall_back_to_system_dns() {
        struct Resolver(Arc<AtomicUsize>);
        impl HostResolver for Resolver {
            fn resolve<'a>(&'a self, _: &'a str, _: u16) -> librqbit_core::dns::ResolveFuture<'a> {
                Box::pin(async move {
                    self.0.fetch_add(1, Ordering::Relaxed);
                    anyhow::bail!("injected DNS failure")
                })
            }
        }
        crate::tests::test_util::setup_test_logging();
        let calls = Arc::new(AtomicUsize::new(0));
        let directory = tempfile::tempdir().unwrap();
        let session = Session::new_with_opts(
            directory.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                listen: None,
                host_resolver: Some(Arc::new(Resolver(calls.clone()))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let error = session
            .reqwest_client
            .get("http://resolver.invalid/")
            .send()
            .await
            .unwrap_err();
        assert!(calls.load(Ordering::Relaxed) > 0);
        assert!(format!("{error:?}").contains("injected DNS failure"));
        session.stop().await;
    }

    use super::{is_bare_info_hash, torrent_file_from_info_bytes};

    #[test]
    fn test_is_bare_info_hash() {
        assert!(is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a10"
        ));
        assert!(is_bare_info_hash(
            "08ADA5A7A6183AAE1E09D831DF6748D566095A10"
        ));
        // 40 characters, but a URL.
        assert!(!is_bare_info_hash(
            "https://nyaa.si/download/2164312.torrent"
        ));
        assert!(!is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a1"
        ));
    }

    #[test]
    fn test_torrent_file_from_info_and_bytes() {
        fn get_trackers(info: &TorrentMetaV1<ByteBuf>) -> Vec<url::Url> {
            info.iter_announce()
                .filter_map(|t| std::str::from_utf8(t.as_ref()).ok().map(|t| t.to_owned()))
                .filter_map(|t| t.parse().ok())
                .collect_vec()
        }

        let orig_full_torrent =
            include_bytes!("../resources/ubuntu-21.04-desktop-amd64.iso.torrent");
        let parsed = torrent_from_bytes(&orig_full_torrent[..]).unwrap();
        let parsed_trackers = get_trackers(&parsed);

        let generated_torrent =
            torrent_file_from_info_bytes(parsed.info.raw_bytes.as_ref(), &parsed_trackers).unwrap();
        let generated_parsed = torrent_from_bytes(generated_torrent.as_ref()).unwrap();
        assert_eq!(parsed.info_hash, generated_parsed.info_hash);
        assert_eq!(parsed.info, generated_parsed.info);
        assert_eq!(parsed_trackers, get_trackers(&generated_parsed));
    }
}
