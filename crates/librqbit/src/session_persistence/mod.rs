pub mod json;
#[cfg(feature = "postgres")]
pub mod postgres;
pub(crate) mod resume;

use std::{collections::HashSet, path::PathBuf};

use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use librqbit_core::Id20;
use librqbit_core::magnet::Magnet;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    AddTorrent, AddTorrentOptions, bitv_factory::BitVFactory, session::TorrentId,
    torrent_state::ManagedTorrentHandle,
};

#[derive(Serialize, Deserialize, Clone)]
pub struct SerializedTorrent {
    #[serde(
        serialize_with = "serialize_info_hash",
        deserialize_with = "deserialize_info_hash"
    )]
    info_hash: Id20,
    #[serde(skip)]
    torrent_bytes: Bytes,
    trackers: HashSet<String>,
    output_folder: PathBuf,
    #[serde(default)]
    final_output: Option<PathBuf>,
    #[serde(default)]
    renamed_files: crate::session::relocate::Renames,
    only_files: Option<Vec<usize>>,
    is_paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tracker_override: Option<Vec<Vec<url::Url>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    file_priorities: Option<Vec<crate::FilePriority>>,
    #[serde(default)]
    totals: crate::TransferTotals,
    #[serde(default)]
    seed_time_ms: u64,
    #[serde(default)]
    seed_limits: crate::SeedLimits,
    #[serde(default)]
    labels: crate::TorrentLabels,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    clean: Option<resume::CleanResume>,
}

impl SerializedTorrent {
    pub fn info_hash(&self) -> &Id20 {
        &self.info_hash
    }
    pub fn into_add_torrent(self) -> anyhow::Result<(AddTorrent<'static>, AddTorrentOptions)> {
        let add_torrent = if !self.torrent_bytes.is_empty() {
            AddTorrent::TorrentFileBytes(self.torrent_bytes)
        } else {
            let magnet = Magnet::from_id20(
                self.info_hash,
                self.trackers.into_iter().collect(),
                self.only_files.clone(),
            )
            .to_string();
            AddTorrent::from_url(magnet)
        };

        let (output_folder, incomplete_folder) = match self.final_output {
            Some(destination) => {
                let base = self
                    .output_folder
                    .parent()
                    .context("missing staging root")?;
                (destination, Some(base.to_owned()))
            }
            None => (self.output_folder, None),
        };
        let opts = AddTorrentOptions {
            incomplete_folder,
            paused: self.is_paused,
            renamed_files: self.renamed_files,
            tracker_tiers: self.tracker_override,
            file_priorities: self.file_priorities,
            initial_transfer_totals: self.totals,
            initial_seed_time_ms: self.seed_time_ms,
            seed_limits: self.seed_limits,
            labels: self.labels,
            output_folder: Some(output_folder.to_str().context("broken path")?.to_owned()),
            only_files: self.only_files,
            overwrite: true,
            ..Default::default()
        };

        Ok((add_torrent, opts))
    }
}

// TODO: make this info_hash first, ID-second.
#[async_trait]
pub trait SessionPersistenceStore: core::fmt::Debug + Send + Sync + BitVFactory {
    async fn session_totals(&self) -> anyhow::Result<crate::TransferTotals>;

    /// Update counters only. Shutdown pauses sockets without changing the
    /// desired startup state and must not resurrect a removed torrent.
    async fn checkpoint(
        &self,
        snapshots: &[(TorrentId, Id20, crate::TransferTotals, u64)],
        session: crate::TransferTotals,
    ) -> anyhow::Result<()>;
    async fn save_clean(&self, _torrents: &[ManagedTorrentHandle]) -> anyhow::Result<()> {
        Ok(())
    }

    async fn next_id(&self) -> anyhow::Result<TorrentId>;
    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()>;
    async fn delete(&self, id: TorrentId) -> anyhow::Result<()>;
    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent>;
    async fn update_metadata(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<()>;
    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>>;
}

fn serialize_info_hash<S>(id: &Id20, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    id.as_string().serialize(serializer)
}

fn deserialize_info_hash<'de, D>(deserializer: D) -> Result<Id20, D::Error>
where
    D: Deserializer<'de>,
{
    Id20::deserialize(deserializer)
}
