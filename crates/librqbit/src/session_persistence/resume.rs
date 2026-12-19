//! A clean JSON shutdown can vouch for an unchanged bitfield on the next
//! startup. File stamps are captured when the files are checked, not first
//! observed at shutdown. Any discrepancy forces an integrity check.
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::Path,
    time::{Duration, UNIX_EPOCH},
};

use crate::{ManagedTorrentShared, TorrentMetadata, bitv::BitV};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FileStamp {
    len: u64,
    modified: Duration,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    change: (i64, i64),
}

impl FileStamp {
    fn read(path: &Path) -> Option<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let md = fs::symlink_metadata(path).ok()?;
        if !md.is_file() {
            return None;
        }
        Some(Self {
            len: md.len(),
            modified: md.modified().ok()?.duration_since(UNIX_EPOCH).ok()?,
            #[cfg(unix)]
            device: md.dev(),
            #[cfg(unix)]
            inode: md.ino(),
            #[cfg(unix)]
            change: (md.ctime(), md.ctime_nsec()),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CleanResume {
    files: Vec<Option<FileStamp>>,
    bitfield_sha256: [u8; 32],
}

impl CleanResume {
    pub(crate) fn capture(
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
        have: &dyn BitV,
    ) -> Option<Self> {
        let files = metadata
            .file_infos
            .iter()
            .map(|file| {
                if file.attrs.padding {
                    Some(None)
                } else {
                    Some(Some(FileStamp::read(
                        &shared.options.output_folder.join(&file.relative_filename),
                    )?))
                }
            })
            .collect::<Option<_>>()?;
        let mut snapshot = Self {
            files,
            bitfield_sha256: [0; 32],
        };
        snapshot.seal(shared, have);
        Some(snapshot)
    }

    // Update only files touched by a newly verified piece. A replacement
    // inode means the path may no longer name the file we wrote through.
    pub(crate) fn refresh(
        shared: &ManagedTorrentShared,
        idx: usize,
        file: &crate::file_info::FileInfo,
    ) {
        if !shared.options.clean_resume_enabled || file.attrs.padding {
            return;
        }
        let mut state = shared.verified_resume.lock();
        let Some(snapshot) = state.as_mut() else {
            return;
        };
        let Some(stamp) = snapshot.files.get_mut(idx).and_then(Option::as_mut) else {
            *state = None;
            return;
        };
        let Some(current) =
            FileStamp::read(&shared.options.output_folder.join(&file.relative_filename))
        else {
            *state = None;
            return;
        };
        #[cfg(unix)]
        if (current.device, current.inode) != (stamp.device, stamp.inode) {
            *state = None;
            return;
        }
        *stamp = current;
    }

    pub(crate) fn seal(&mut self, shared: &ManagedTorrentShared, have: &dyn BitV) {
        use sha1w::{ISha256, Sha256};
        let mut digest = Sha256::new();
        digest.update(&shared.info_hash.0);
        digest.update(have.as_bytes());
        self.bitfield_sha256 = digest.finish();
    }
}
