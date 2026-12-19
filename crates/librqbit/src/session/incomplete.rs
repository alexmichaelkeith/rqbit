//! An opt-in staging root. A complete selected payload moves through the
//! same no-clobber transaction used for an explicit storage move.
use crate::{ManagedTorrent, ManagedTorrentShared, Session, StorageEditError};
use parking_lot::Mutex;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Notify;
use tracing::debug_span;

#[derive(Default)]
struct Pending {
    target: Option<PathBuf>,
    moving: bool,
    failed: bool,
}

#[derive(Default)]
pub(crate) struct Staging {
    state: Mutex<Pending>,
    changed: Notify,
}

impl Staging {
    pub(crate) fn new(target: Option<PathBuf>) -> Self {
        Self {
            state: Mutex::new(Pending {
                target,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    pub(super) fn installed(&self) {
        let mut state = self.state.lock();
        state.target = None;
        state.failed = false;
    }

    async fn wait(&self) -> anyhow::Result<()> {
        loop {
            let changed = self.changed.notified();
            {
                let state = self.state.lock();
                if !state.moving {
                    anyhow::ensure!(
                        !state.failed,
                        "download verified, but the storage move failed. Check the current location"
                    );
                    return Ok(());
                }
            }
            changed.await;
        }
    }
}

impl ManagedTorrent {
    /// Final location while files are still staged, including after a failed move.
    pub fn pending_output_folder(&self) -> Option<PathBuf> {
        self.shared.staging.state.lock().target.clone()
    }

    pub fn storage_move_failed(&self) -> bool {
        self.shared.staging.state.lock().failed
    }

    pub(crate) async fn finish_staging(&self) -> anyhow::Result<()> {
        if self.pending_output_folder().is_some()
            && self.with_chunk_tracker(|c| c.get_hns().selected_bytes > 0)?
        {
            self.shared.schedule_move();
        }
        self.shared.staging.wait().await
    }
}

impl ManagedTorrentShared {
    pub(crate) fn schedule_move(self: &Arc<Self>) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut state = self.staging.state.lock();
        if state.target.is_none() || state.moving || state.failed || session.activity.closing() {
            return;
        }
        state.moving = true;
        drop(state);
        let shared = self.clone();
        // The operation may pause this live state. Its lifetime belongs to
        // the session, not the peer that supplied the final piece.
        tokio::spawn(
            async move {
                let result = match session.get(shared.id.into()) {
                    Some(handle) if Arc::ptr_eq(&handle.shared, &shared) => {
                        session.finish_download(&handle).await
                    }
                    _ => Err(StorageEditError::Missing),
                };
                let mut state = shared.staging.state.lock();
                state.moving = false;
                if let Err(error) = result {
                    state.failed = true;
                    tracing::warn!(id=shared.id,%error,"could not finish staged download");
                }
                shared.staging.changed.notify_waiters();
            }
            .instrument(debug_span!(parent:self.span.clone(),"finish_download")),
        );
    }
}

use tracing::Instrument;

impl Session {
    pub(super) fn staging_path(
        &self,
        base: &Path,
        hash: &str,
    ) -> Result<PathBuf, StorageEditError> {
        let base = if base.is_absolute() {
            std::fs::create_dir_all(base)?;
            base.to_path_buf()
        } else {
            std::fs::create_dir_all(&self.output_folder)?;
            self.storage_subfolder(base)?
        };
        // The hash distinguishes multi-file torrents with identical file names.
        let folder = base.join(hash);
        match std::fs::create_dir(&folder) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !std::fs::symlink_metadata(&folder)?.is_dir() {
                    return Err(StorageEditError::InvalidPath);
                }
            }
            Err(e) => return Err(e.into()),
        }
        Ok(folder)
    }
}
