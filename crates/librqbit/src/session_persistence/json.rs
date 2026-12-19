use std::{
    any::TypeId,
    collections::HashMap,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use crate::{
    api::TorrentIdOrHash,
    bitv::{BitV, DiskBackedBitV},
    bitv_factory::BitVFactory,
    session::TorrentId,
    spawn_utils::BlockingSpawner,
    storage::filesystem::FilesystemStorageFactory,
    torrent_state::ManagedTorrentHandle,
    type_aliases::BF,
};
use anyhow::{Context, bail};
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use itertools::Itertools;
use librqbit_core::Id20;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, trace, warn};

use super::{SerializedTorrent, SessionPersistenceStore};

#[derive(Serialize, Deserialize, Default)]
struct SerializedSessionDatabase {
    #[serde(default)]
    session: Option<crate::TransferTotals>,
    torrents: HashMap<usize, SerializedTorrent>,
}

pub struct JsonSessionPersistenceStore {
    output_folder: PathBuf,
    db_filename: PathBuf,
    next_id: AtomicUsize,
    db_content: tokio::sync::RwLock<SerializedSessionDatabase>,
    clean: parking_lot::Mutex<HashMap<Id20, super::resume::CleanResume>>,
    spawner: BlockingSpawner,
}

impl std::fmt::Debug for JsonSessionPersistenceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON database: {:?}", self.output_folder)
    }
}

impl JsonSessionPersistenceStore {
    pub async fn new(output_folder: PathBuf, spawner: BlockingSpawner) -> anyhow::Result<Self> {
        let db_filename = output_folder.join("session.json");
        tokio::fs::create_dir_all(&output_folder)
            .await
            .with_context(|| {
                format!("couldn't create directory {output_folder:?} for session storage")
            })?;

        let mut db: SerializedSessionDatabase = match tokio::fs::File::open(&db_filename).await {
            Ok(f) => {
                let mut buf = Vec::new();
                let mut rdr = tokio::io::BufReader::new(f);
                rdr.read_to_end(&mut buf).await?;

                serde_json::from_reader(&buf[..]).context("error deserializing session database")?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => {
                return Err(e).context(format!("error opening session file {db_filename:?}"));
            }
        };

        // Clear every clean flag in one atomic write before starting any
        // torrent. Restoring a large seed collection then needs no per-handle
        // rewrite of the entire session or of its unchanged metainfo.
        let clean: HashMap<_, _> = db
            .torrents
            .values_mut()
            .filter_map(|t| Some((t.info_hash, t.clean.take()?)))
            .collect();
        let next_id = db
            .torrents
            .keys()
            .copied()
            .max()
            .map_or(0, |n| n.saturating_add(1));
        if !clean.is_empty() {
            Self::write_db(&db_filename, &db).await?;
        }
        Ok(Self {
            next_id: AtomicUsize::new(next_id),
            clean: parking_lot::Mutex::new(clean),
            db_filename,
            output_folder,
            db_content: tokio::sync::RwLock::new(db),
            spawner,
        })
    }

    async fn to_hash(&self, id: TorrentIdOrHash) -> anyhow::Result<Id20> {
        match id {
            TorrentIdOrHash::Id(id) => self
                .db_content
                .read()
                .await
                .torrents
                .get(&id)
                .map(|v| *v.info_hash())
                .context("not found"),
            TorrentIdOrHash::Hash(h) => Ok(h),
        }
    }

    async fn write_atomic(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
        // Never truncate the last good copy or follow a pre-existing temp
        // symlink. Session and torrent files may contain private tracker URLs.
        let tmp = path.with_extension(format!("{:016x}.tmp", rand::random::<u64>()));
        let mut opts = tokio::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts
            .open(&tmp)
            .await
            .with_context(|| format!("creating {tmp:?}"))?;
        let result = async {
            file.write_all(bytes).await?;
            file.flush().await?;
            drop(file);
            tokio::fs::rename(&tmp, path).await
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
        result.with_context(|| format!("saving {path:?}"))
    }

    async fn write_db(path: &Path, db: &SerializedSessionDatabase) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(db).context("serializing session database")?;
        Self::write_atomic(path, &bytes).await
    }

    async fn flush(&self) -> anyhow::Result<()> {
        let db = self.db_content.write().await;
        Self::write_db(&self.db_filename, &db).await
    }

    fn torrent_bytes_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.torrent"))
    }

    fn bitv_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.bitv"))
    }

    async fn update_db(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
        write_torrent_file: bool,
    ) -> anyhow::Result<()> {
        if !torrent
            .shared
            .storage_factory
            .is_type_id(TypeId::of::<FilesystemStorageFactory>())
        {
            bail!("storages other than FilesystemStorageFactory are not supported");
        }

        let st = SerializedTorrent {
            network: super::NetworkSettings::from_handle(torrent),
            trackers: torrent
                .shared()
                .trackers
                .iter()
                .map(|u| u.to_string())
                .collect(),
            info_hash: torrent.info_hash(),
            // we don't serialize this here, but to a file instead.
            torrent_bytes: Default::default(),
            only_files: torrent.only_files().clone(),
            is_paused: torrent.is_paused(),
            totals: torrent.transfer_totals(),
            seed_time_ms: torrent.seed_stats().elapsed_ms,
            seed_limits: torrent.configured_seed_limits(),
            labels: torrent.labels(),
            clean: None,
            tracker_override: torrent.shared.tracker_override.read().clone(),
            file_priorities: Some(torrent.file_priorities()),
            output_folder: torrent.output_folder().to_owned(),
            final_output: torrent.pending_output_folder(),
            renamed_files: torrent.shared.renames.read().clone(),
        };

        let mut db = self.db_content.write().await;
        if write_torrent_file {
            anyhow::ensure!(
                !db.torrents.contains_key(&id),
                "torrent id is already persisted"
            );
            let torrent_bytes = torrent
                .metadata
                .load()
                .as_ref()
                .map(|i| i.torrent_bytes.clone())
                .filter(|bytes| !bytes.is_empty())
                .context("cannot persist torrent without metainfo")?;
            Self::write_atomic(&self.torrent_bytes_filename(&st.info_hash), &torrent_bytes).await?;
            self.next_id
                .fetch_max(id.saturating_add(1), Ordering::Relaxed);
        } else if db
            .torrents
            .get(&id)
            .is_none_or(|t| t.info_hash != st.info_hash)
        {
            // A metadata update racing removal must not reinsert the torrent.
            bail!("torrent is no longer persisted");
        }
        let previous = db.torrents.insert(id, st);
        if let Err(error) = Self::write_db(&self.db_filename, &db).await {
            match previous {
                Some(old) => {
                    db.torrents.insert(id, old);
                }
                None => {
                    db.torrents.remove(&id);
                }
            }
            return Err(error);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl BitVFactory for JsonSessionPersistenceStore {
    fn uses_clean_snapshots(&self) -> bool {
        true
    }
    fn take_clean_snapshot(&self, hash: Id20) -> Option<super::resume::CleanResume> {
        self.clean.lock().remove(&hash)
    }

    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        match DiskBackedBitV::new(filename, self.spawner.clone()).await {
            Ok(bitv) => Ok(Some(bitv.into_dyn())),
            Err(e) => {
                if let Some(e) = e.downcast_ref::<std::io::Error>()
                    && matches!(e.kind(), std::io::ErrorKind::NotFound)
                {
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }

    async fn clear(&self, id: TorrentIdOrHash) -> anyhow::Result<()> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        tokio::fs::remove_file(&filename)
            .await
            .with_context(|| format!("error removing {filename:?}"))
    }

    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        Self::write_atomic(&filename, b.as_raw_slice()).await?;
        trace!(?filename, "stored initial check bitfield");
        Ok(DiskBackedBitV::new(filename.clone(), self.spawner.clone())
            .await
            .with_context(|| format!("error constructing MmapBitV from file {filename:?}"))?
            .into_dyn())
    }
}

#[async_trait]
impl SessionPersistenceStore for JsonSessionPersistenceStore {
    async fn session_totals(&self) -> anyhow::Result<crate::TransferTotals> {
        let mut db = self.db_content.write().await;
        if let Some(totals) = db.session {
            return Ok(totals);
        }
        // One-time migration. Older stores only know about still-managed
        // torrents. Never add those counters a second time after a restart.
        let mut totals = crate::TransferTotals::default();
        for t in db.torrents.values() {
            totals.uploaded_bytes = totals
                .uploaded_bytes
                .saturating_add(t.totals.uploaded_bytes);
            totals.downloaded_bytes = totals
                .downloaded_bytes
                .saturating_add(t.totals.downloaded_bytes);
        }
        db.session = Some(totals);
        Ok(totals)
    }

    async fn checkpoint(
        &self,
        snapshots: &[super::Checkpoint],
        session: crate::TransferTotals,
    ) -> anyhow::Result<()> {
        let mut dirty = false;
        {
            let mut db = self.db_content.write().await;
            let totals = db.session.get_or_insert_default();
            if session.downloaded_bytes > totals.downloaded_bytes
                || session.uploaded_bytes > totals.uploaded_bytes
            {
                totals.downloaded_bytes = totals.downloaded_bytes.max(session.downloaded_bytes);
                totals.uploaded_bytes = totals.uploaded_bytes.max(session.uploaded_bytes);
                dirty = true;
            }
            for &super::Checkpoint {
                id,
                hash,
                totals,
                seed_time_ms,
                network,
            } in snapshots
            {
                let Some(t) = db.torrents.get_mut(&id) else {
                    continue;
                };
                if hash == t.info_hash
                    && (totals.uploaded_bytes > t.totals.uploaded_bytes
                        || totals.downloaded_bytes > t.totals.downloaded_bytes
                        || seed_time_ms > t.seed_time_ms
                        || network != t.network)
                {
                    t.network = network;
                    t.seed_time_ms = t.seed_time_ms.max(seed_time_ms);
                    t.totals.uploaded_bytes = t.totals.uploaded_bytes.max(totals.uploaded_bytes);
                    t.totals.downloaded_bytes =
                        t.totals.downloaded_bytes.max(totals.downloaded_bytes);
                    dirty = true;
                }
            }
        }
        if dirty {
            self.flush().await?;
        }
        Ok(())
    }

    async fn save_clean(&self, torrents: &[ManagedTorrentHandle]) -> anyhow::Result<()> {
        // Drain all modified bitfields concurrently. No torrent or database
        // guard is held while waiting for disk writes.
        let writes = torrents.iter().filter_map(|torrent| {
            torrent.with_state_mut(|state| {
                let crate::ManagedTorrentState::Paused(paused) = state else {
                    return None;
                };
                let have = paused.chunk_tracker.get_have_pieces_mut();
                let done = have.finish_writes()?;
                let mut snapshot = torrent.shared.verified_resume.lock().take()?;
                snapshot.seal(&torrent.shared, have);
                Some(async move {
                    done.await.ok()?;
                    Some((torrent, snapshot))
                })
            })
        });
        let snapshots = futures::future::join_all(writes).await;
        {
            let mut db = self.db_content.write().await;
            for (torrent, snapshot) in snapshots.into_iter().flatten() {
                if let Some(record) = db.torrents.get_mut(&torrent.id())
                    && record.info_hash == torrent.info_hash()
                    && torrent.with_state(|s| matches!(s, crate::ManagedTorrentState::Paused(_)))
                {
                    record.clean = Some(snapshot);
                }
            }
        }
        self.flush().await
    }

    async fn next_id(&self) -> anyhow::Result<TorrentId> {
        // Reserve before yielding. Concurrent adds may all be waiting for
        // disk workers before the first store() publishes its entry.
        self.next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| anyhow::anyhow!("torrent id space exhausted"))
    }

    async fn delete(&self, id: TorrentId) -> anyhow::Result<()> {
        debug!(?id, "attempting to delete");
        let mut db = self.db_content.write().await;
        if let Some(t) = db.torrents.remove(&id) {
            if let Err(error) = Self::write_db(&self.db_filename, &db).await {
                db.torrents.insert(id, t);
                return Err(error);
            }
            self.clean.lock().remove(&t.info_hash);
            for tf in [
                self.torrent_bytes_filename(&t.info_hash),
                self.bitv_filename(&t.info_hash),
            ] {
                if let Err(e) = tokio::fs::remove_file(&tf).await {
                    warn!(error=?e, filename=?tf, "error removing");
                } else {
                    debug!(filename=?tf, "removed");
                }
            }
        } else {
            bail!("error deleting: didn't find torrent id={id}")
        }

        Ok(())
    }

    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent> {
        let mut st = self
            .db_content
            .read()
            .await
            .torrents
            .get(&id)
            .cloned()
            .context("no torrent found")?;
        st.torrent_bytes = tokio::fs::read(self.torrent_bytes_filename(&st.info_hash))
            .await
            .context("reading saved torrent file")?
            .into();
        anyhow::ensure!(!st.torrent_bytes.is_empty(), "empty saved torrent file");
        Ok(st)
    }

    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>> {
        let all_ids = self
            .db_content
            .read()
            .await
            .torrents
            .keys()
            .copied()
            .collect_vec();
        Ok(futures::stream::iter(all_ids)
            .filter_map(move |id| async move {
                match self.get(id).await {
                    Ok(st) => Some(Ok((id, st))),
                    Err(error) => {
                        warn!(id, %error, "skipping unavailable metainfo, keeping saved torrent");
                        None
                    }
                }
            })
            .boxed())
    }

    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        self.update_db(id, torrent, true).await
    }

    async fn update_metadata(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<()> {
        self.update_db(id, torrent, false).await
    }
}
