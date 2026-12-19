//!
//! This crate provides everything necessary to download [torrents](https://en.wikipedia.org/wiki/BitTorrent).
//!
//! # Quick usage example
//!
//! ```no_run
//! use librqbit::*;
//!
//! tokio_test::block_on(async {
//!     let session = Session::new("/tmp/where-to-download".into()).await.unwrap();
//!     let managed_torrent_handle = session.add_torrent(
//!        AddTorrent::from_url("magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862"),
//!        None // options
//!     ).await.unwrap().into_handle().unwrap();
//!     managed_torrent_handle.wait_until_completed().await.unwrap();
//! })
//! ```
//!
//! # Overview
//! The main type to start off with is [`Session`].
//!
//! It also proved useful to use the [`Api`] when building the rqbit desktop app, as it provides
//! a facade that works with simple serializable types.
//!

#![warn(clippy::cast_possible_truncation)]

macro_rules! aframe {
    ($e:expr) => {{
        #[cfg(feature = "async-bt")]
        {
            async_backtrace::frame!($e)
        }
        #[cfg(not(feature = "async-bt"))]
        {
            $e
        }
    }};
}

#[macro_use]
mod stat_gen;

pub mod api;
mod api_error;
mod bitv;
mod bitv_factory;
mod chunk_tracker;
mod create_torrent_file;
mod dht_utils;
mod error;
pub mod file_info;
pub use file_info::{FilePriority, FilePriorityError};
mod file_ops;
#[cfg(feature = "http-api")]
pub mod http_api;
#[cfg(feature = "http-api-client")]
pub mod http_api_client;
#[cfg(any(feature = "http-api", feature = "http-api-client"))]
pub mod http_api_types;
mod ip_ranges;
pub mod limits;
mod listen;
mod merge_streams;
mod mse;
mod peer_connection;
mod peer_info_reader;
mod piece_tracker;
mod read_buf;
mod session;
pub use session::relocate::StorageEditError;
mod session_persistence;
pub mod session_stats;
pub mod spawn_utils;

pub mod storage;
mod stream_connect;
mod torrent_state;
#[cfg(feature = "tracing-subscriber-utils")]
pub mod tracing_subscriber_config_utils;
mod type_aliases;
#[cfg(all(feature = "http-api", feature = "upnp-serve-adapter"))]
pub mod upnp_server_adapter;
mod vectored_traits;
#[cfg(feature = "watch")]
pub mod watch;

pub use error::{Error, Result};

pub use api::Api;
pub use api_error::{ApiError, WithStatus, WithStatusError};
pub use create_torrent_file::{
    CreateTorrentOptions, CreateTorrentResult, TorrentFormat, create_torrent, create_torrent_v2,
};
pub use dht;
pub use librqbit_core::spawn_utils::spawn as librqbit_spawn;
pub use listen::{ListenerMode, ListenerOptions};
pub use mse::{EncryptionPolicy, MseError};
pub use peer_connection::PeerConnectionOptions;
pub use session::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, DhtSessionConfig, ListOnlyResponse,
    SUPPORTED_SCHEMES, Session, SessionOptions, SessionPersistenceConfig,
};
pub use stream_connect::ConnectionOptions;
pub use torrent_state::activity::ActivityLimits;
pub use torrent_state::live::seeding::{SeedLimit, SeedLimitError, SeedLimits, SeedStats};
/// The native asynchronous reader returned by [`ManagedTorrent::stream`].
///
/// Embedders can name this type when wrapping or storing readers:
///
/// ```no_run
/// use librqbit::FileStream;
/// use tokio::io::AsyncReadExt;
///
/// async fn read_prefix(mut reader: FileStream) -> std::io::Result<Vec<u8>> {
///     let mut bytes = vec![0; 1024];
///     reader.read_exact(&mut bytes).await?;
///     Ok(bytes)
/// }
/// ```
pub use torrent_state::{FileStream, RecheckError};
pub use torrent_state::{
    ManagedTorrent, ManagedTorrentShared, ManagedTorrentState, PieceSnapshot, PieceState,
    TorrentMetadata, TorrentStats, TorrentStatsState, TransferTotals,
};
mod seed_rules;
mod tracker_edits;
pub use seed_rules::{SeedRuleError, SeedRules, TorrentLabels};
pub use tracker_comms::{ScrapeError, TrackerCounts, TrackerStatus};
pub use tracker_edits::TrackerEditError;
pub use type_aliases::FileInfos;

pub use buffers::*;
pub use clone_to_owned::CloneToOwned;
pub use librqbit_core::dns::{HostResolver, ResolveFuture};
pub use librqbit_core::lengths::{Lengths, ValidPieceIndex};
pub use librqbit_core::magnet::*;
pub use librqbit_core::peer_id::*;
pub use librqbit_core::torrent_metainfo::*;
pub use librqbit_core::{Id32, v2};

#[cfg(test)]
mod tests;

/// The cargo version of librqbit.
pub const fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

pub const fn client_name_and_version() -> &'static str {
    concat!("rqbit ", env!("CARGO_PKG_VERSION"))
}

pub fn try_increase_nofile_limit() -> anyhow::Result<u64> {
    Ok(rlimit::increase_nofile_limit(1024 * 1024)?)
}

// Expose the same socket types used by the session and VPN DNS adapters.
pub use librqbit_dualstack_sockets as dualstack_sockets;
