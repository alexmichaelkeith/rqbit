use anyhow::Context;
use std::{fs, sync::Arc, time::Duration};
use tokio::time::timeout;

use super::tracker_lifecycle::{isolated, v2_pair_info};
use crate::{
    AddTorrent, AddTorrentOptions, ManagedTorrent, Session, SessionOptions,
    SessionPersistenceConfig, StorageEditError,
};

async fn pair(
    root: &std::path::Path,
    state: &std::path::Path,
) -> anyhow::Result<(Arc<Session>, Arc<ManagedTorrent>)> {
    let (info, _) = v2_pair_info();
    let torrent = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let dir = root.join("pair");
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("a"), b"abc")?;
    fs::write(dir.join("b"), b"de")?;
    let session = open(root, state).await?;
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("pair")?;
    timeout(Duration::from_secs(5), t.wait_until_completed()).await??;
    Ok((session, t))
}

async fn open(root: &std::path::Path, state: &std::path::Path) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        root.into(),
        SessionOptions {
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(state.into()),
            }),
            disable_trackers: true,
            fastresume: true,
            ..isolated()
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_edits_move_rename_recheck_restart_and_delete_only_owned_files()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let (session, t) = pair(root.path(), state.path()).await?;
    let old = t.output_folder();
    let hash = t.info_hash();
    fs::write(old.join("unrelated"), b"keep")?;
    session.rename_file(&t, 0, "video/part.bin".into()).await?;
    assert!(t.live().is_some());
    assert!(!old.join("a").exists());
    assert_eq!(fs::read(t.file_path(0).unwrap())?, b"abc");
    assert_eq!(t.file_path(1), None);
    assert_eq!(t.info_hash(), hash);
    session.pause(&t).await?;
    session.move_storage(&t, target.path().to_owned()).await?;
    assert!(t.is_paused());
    assert_eq!(t.output_folder(), target.path());
    assert_eq!(fs::read(old.join("unrelated"))?, b"keep");
    assert!(!old.join("b").exists());
    assert_eq!(fs::read(target.path().join("video/part.bin"))?, b"abc");
    assert_eq!(fs::read(target.path().join("b"))?, b"de");
    t.force_recheck().await?;
    timeout(Duration::from_secs(4), t.wait_until_initialized()).await??;
    assert!(t.stats().finished && t.is_paused());
    let id = t.id();
    session.stop().await;
    drop((session, t));
    let session = open(root.path(), state.path()).await?;
    let t = session.get(id.into()).context("restored")?;
    timeout(Duration::from_secs(4), t.wait_until_initialized()).await??;
    assert!(t.stats().finished && t.is_paused());
    assert_eq!(t.info_hash(), hash);
    assert_eq!(t.file_path(0), Some(target.path().join("video/part.bin")));
    assert!(!target.path().join("a").exists());
    fs::write(target.path().join("keep"), b"keep")?;
    session.delete(id.into(), true).await?;
    assert!(!target.path().join("video/part.bin").exists());
    assert!(!target.path().join("b").exists());
    assert_eq!(fs::read(target.path().join("keep"))?, b"keep");
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_edits_reject_traversal_symlinks_and_roll_back_conflicts() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let (session, t) = pair(root.path(), state.path()).await?;
    for path in [
        "../outside",
        "/absolute",
        "dir/../outside",
        "./bad",
        "C:\\temp",
        "",
    ] {
        assert!(matches!(
            session.rename_file(&t, 0, path.into()).await,
            Err(StorageEditError::InvalidPath)
        ));
    }
    assert!(matches!(
        session.rename_file(&t, 1, "padding".into()).await,
        Err(StorageEditError::InvalidFile)
    ));
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target.path(), t.output_folder().join("link"))?;
        assert!(matches!(
            session.rename_file(&t, 0, "link/outside".into()).await,
            Err(StorageEditError::InvalidPath)
        ));
        assert!(!target.path().join("outside").exists());
    }
    fs::write(target.path().join("b"), b"keep")?;
    assert!(matches!(
        session.move_storage(&t, target.path().to_owned()).await,
        Err(StorageEditError::Conflict)
    ));
    assert!(t.live().is_some());
    assert_eq!(fs::read(target.path().join("b"))?, b"keep");
    assert!(!target.path().join("a").exists());
    assert_eq!(fs::read(t.file_path(0).unwrap())?, b"abc");
    assert_eq!(fs::read(t.file_path(2).unwrap())?, b"de");
    fs::write(root.path().join("replacement"), b"bad")?;
    fs::rename(root.path().join("replacement"), t.file_path(0).unwrap())?;
    assert!(matches!(
        session.rename_file(&t, 0, "other".into()).await,
        Err(StorageEditError::Changed)
    ));
    assert_eq!(fs::read(t.file_path(0).unwrap())?, b"bad");
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_folder_restores_then_moves_only_after_selected_files_verify()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let (info, _) = v2_pair_info();
    let bytes = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let session = open(root.path(), state.path()).await?;
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                paused: true,
                incomplete_folder: Some("pending".into()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("incomplete")?;
    timeout(Duration::from_secs(5), t.wait_until_initialized()).await??;
    let staging = t.output_folder().to_owned();
    let target = root.path().join("pair");
    assert_eq!(t.pending_output_folder().as_deref(), Some(target.as_path()));
    assert_eq!(
        staging.file_name().unwrap(),
        t.info_hash().as_string().as_str()
    );
    assert!(!target.exists());
    fs::write(staging.join("a"), b"abc")?;
    let id = t.id();
    session.stop().await;
    drop((t, session));
    let session = open(root.path(), state.path()).await?;
    let t = session.get(id.into()).context("restored")?;
    timeout(Duration::from_secs(5), t.wait_until_initialized()).await??;
    assert_eq!(t.output_folder(), staging);
    assert_eq!(t.stats().progress_bytes, 3);
    assert_eq!(t.pending_output_folder(), Some(target.clone()));
    assert!(!target.exists());
    fs::write(staging.join("b"), b"de")?;
    t.force_recheck().await?;
    timeout(Duration::from_secs(5), t.wait_until_completed()).await??;
    assert_eq!(t.output_folder(), target);
    assert!(t.is_paused() && !t.storage_move_failed());
    assert_eq!(t.pending_output_folder(), None);
    assert_eq!(fs::read(target.join("a"))?, b"abc");
    assert_eq!(fs::read(target.join("b"))?, b"de");
    assert!(!staging.join("a").exists());
    assert!(!staging.join("b").exists());
    session.stop().await;
    drop((session, t));
    let session = open(root.path(), state.path()).await?;
    let t = session.get(id.into()).context("restored completed")?;
    timeout(Duration::from_secs(5), t.wait_until_completed()).await??;
    assert_eq!(t.output_folder(), target);
    assert_eq!(t.pending_output_folder(), None);
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_folder_conflict_keeps_verified_payload_for_manual_recovery()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let (info, _) = v2_pair_info();
    let bytes = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let session = open(root.path(), state.path()).await?;
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                incomplete_folder: Some("pending".into()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("incomplete")?;
    timeout(Duration::from_secs(5), t.wait_until_initialized()).await??;
    let old = t.output_folder().to_owned();
    fs::write(old.join("a"), b"abc")?;
    fs::write(old.join("b"), b"de")?;
    fs::create_dir(root.path().join("pair"))?;
    fs::write(root.path().join("pair/b"), b"untouched")?;
    t.force_recheck().await?;
    assert!(
        timeout(Duration::from_secs(5), t.wait_until_completed())
            .await?
            .is_err()
    );
    assert!(t.storage_move_failed());
    assert!(t.live().is_some());
    assert_eq!(fs::read(root.path().join("pair/b"))?, b"untouched");
    assert_eq!(fs::read(old.join("a"))?, b"abc");
    assert_eq!(fs::read(old.join("b"))?, b"de");
    assert!(!root.path().join("pair/a").exists());
    session
        .move_storage(&t, root.path().join("recovered"))
        .await?;
    assert!(!t.storage_move_failed());
    timeout(Duration::from_secs(5), t.wait_until_completed()).await??;
    assert_eq!(fs::read(root.path().join("recovered/b"))?, b"de");
    session.stop().await;
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_cache_two_handles_serve_many_files_across_torrents_moves_and_resume()
-> anyhow::Result<()> {
    use crate::{CreateTorrentOptions, TorrentFormat};
    use tokio::io::AsyncReadExt;
    super::test_util::setup_test_logging();
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let moved = tempfile::tempdir()?;
    let open = || {
        Session::new_with_opts(
            root.path().into(),
            SessionOptions {
                max_open_files: std::num::NonZeroUsize::new(2),
                disable_trackers: true,
                fastresume: true,
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let cache = session.file_cache.as_ref().unwrap().clone();
    let mut handles = Vec::new();
    for name in ["first", "second"] {
        let path = root.path().join(name);
        fs::create_dir(&path)?;
        for i in 0..40 {
            fs::write(path.join(format!("{i:02}")), format!("{name}-{i}"))?;
        }
        let (_, torrent) = session
            .create_and_serve_torrent_with_format(
                &path,
                CreateTorrentOptions {
                    piece_length: Some(16384),
                    ..Default::default()
                },
                Some(TorrentFormat::Hybrid),
            )
            .await?;
        timeout(Duration::from_secs(6), torrent.wait_until_initialized()).await??;
        assert!(torrent.stats().finished);
        assert_eq!(cache.len(), 2);
        handles.push(torrent);
    }
    let check = |torrent: Arc<ManagedTorrent>, name: &'static str| async move {
        for i in (0..40).rev() {
            let mut stream = torrent.clone().stream(2 * i).await?;
            let mut value = String::new();
            stream.read_to_string(&mut value).await?;
            assert_eq!(value, format!("{name}-{i}"));
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(
        check(handles[0].clone(), "first"),
        check(handles[1].clone(), "second")
    )?;
    assert_eq!(cache.len(), 2);
    let torrent = &handles[0];
    session
        .rename_file(torrent, 0, "renamed/file".into())
        .await?;
    session
        .move_storage(torrent, moved.path().to_owned())
        .await?;
    // Disposing the old storage also releases any cached source handle.
    assert!((1..=2).contains(&cache.len()));
    check(torrent.clone(), "first").await?;
    assert_eq!(cache.len(), 2);
    assert_eq!(fs::read(moved.path().join("renamed/file"))?, b"first-0");
    torrent.force_recheck().await?;
    timeout(Duration::from_secs(5), torrent.wait_until_initialized()).await??;
    assert!(torrent.stats().finished);
    let id = torrent.id();
    session.stop().await;
    drop((session, handles));
    let session = open().await?;
    let torrent = session.get(id.into()).context("restored moved torrent")?;
    timeout(Duration::from_secs(5), torrent.wait_until_initialized()).await??;
    assert!(torrent.resumed_without_recheck());
    check(torrent.clone(), "first").await?;
    assert_eq!(session.file_cache.as_ref().unwrap().len(), 2);
    session.stop().await;
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_edits_payload_open_refuses_linked_root_parent_leaf_and_special_files()
-> anyhow::Result<()> {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir()?;
    let outside = tempfile::tempdir()?;
    let original = outside.path().join("a");
    fs::write(&original, b"never change this")?;
    let (info, _) = v2_pair_info();
    let data = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let dir = root.path().join("pair");
    let session = Session::new_with_opts(
        root.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let add = |nested: bool| {
        session.add_torrent(
            AddTorrent::from_bytes(data.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                renamed_files: if nested {
                    [(0, "link/a".into())].into_iter().collect()
                } else {
                    Default::default()
                },
                ..Default::default()
            }),
        )
    };
    symlink(outside.path(), &dir)?;
    assert!(add(false).await.is_err());
    assert!(!outside.path().join("b").exists());
    fs::remove_file(&dir)?;
    fs::create_dir(&dir)?;
    symlink(outside.path(), dir.join("link"))?;
    assert!(add(true).await.is_err());
    symlink(&original, dir.join("a"))?;
    assert!(add(false).await.is_err());
    fs::remove_file(dir.join("a"))?;
    let _special = std::os::unix::net::UnixListener::bind(dir.join("a"))?;
    assert!(add(false).await.is_err());
    assert_eq!(fs::read(&original)?, b"never change this");
    session.stop().await;
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_edits_recheck_and_delete_never_follow_substituted_parents() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let outside = tempfile::tempdir()?;
    let (session, t) = pair(root.path(), state.path()).await?;
    session.rename_file(&t, 0, "nested/a".into()).await?;
    session.pause(&t).await?;
    let dir = t.output_folder();
    fs::write(outside.path().join("a"), b"other contents")?;
    fs::rename(dir.join("nested"), dir.join("saved"))?;
    std::os::unix::fs::symlink(outside.path(), dir.join("nested"))?;
    assert!(t.force_recheck().await.is_err());
    // The second name is still a regular file, but not the one we opened.
    fs::rename(dir.join("b"), dir.join("saved-b"))?;
    fs::write(dir.join("b"), b"xx")?;
    session.delete(t.id().into(), true).await?;
    assert_eq!(fs::read(outside.path().join("a"))?, b"other contents");
    assert_eq!(fs::read(dir.join("saved/a"))?, b"abc");
    assert_eq!(fs::read(dir.join("saved-b"))?, b"de");
    assert_eq!(fs::read(dir.join("b"))?, b"xx");
    session.stop().await;
    Ok(())
}

#[cfg(feature = "storage_middleware")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_edits_keep_wrapped_cache_on_staging_rename_and_forced_disk_recheck()
-> anyhow::Result<()> {
    use crate::storage::{
        StorageFactoryExt,
        filesystem::FilesystemStorageFactory,
        middleware::{
            timing::TimingStorageFactory, write_through_cache::WriteThroughCacheStorageFactory,
        },
    };
    let root = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let (info, _) = v2_pair_info();
    let data = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let factory = TimingStorageFactory::new(
        "wrapped".into(),
        WriteThroughCacheStorageFactory::new(128 * 1024, FilesystemStorageFactory::default()),
    );
    let session = Session::new_with_opts(
        root.path().into(),
        SessionOptions {
            default_storage_factory: Some(factory.boxed()),
            fastresume: true,
            disable_trackers: true,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(state.path().into()),
            }),
            ..isolated()
        },
    )
    .await?;
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(data),
            Some(AddTorrentOptions {
                paused: true,
                incomplete_folder: Some("pending".into()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("wrapped handle")?;
    timeout(Duration::from_secs(5), t.wait_until_initialized()).await??;
    t.with_state(|state| -> anyhow::Result<()> {
        let crate::ManagedTorrentState::Paused(p) = state else {
            anyhow::bail!("expected paused")
        };
        p.files.pwrite_all(0, 0, b"abc")?;
        p.files.pwrite_all(2, 0, b"de")
    })?;
    t.force_recheck().await?;
    timeout(Duration::from_secs(6), t.wait_until_completed()).await??;
    assert_eq!(t.output_folder(), root.path().join("pair"));
    assert!(!t.storage_move_failed());
    session.rename_file(&t, 0, "nested/a".into()).await?;
    session.unpause(&t).await?;
    session.pause(&t).await?;
    let path = t.file_path(0).context("path")?;
    assert_eq!(fs::read(&path)?, b"abc");
    t.with_state(|state| -> anyhow::Result<()> {
        let crate::ManagedTorrentState::Paused(p) = state else {
            anyhow::bail!("expected paused")
        };
        // A cached write stays visible until a recheck reopens the path.
        p.files.pwrite_all(0, 0, b"abc")?;
        fs::rename(&path, path.with_extension("old"))?;
        fs::write(&path, b"bad")?;
        let mut read = [0; 3];
        p.files.pread_exact(0, 0, &mut read)?;
        assert_eq!(&read, b"abc");
        Ok(())
    })?;
    t.force_recheck().await?;
    timeout(Duration::from_secs(5), t.wait_until_initialized()).await??;
    assert!(!t.stats().finished);
    assert_eq!(t.stats().progress_bytes, 2);
    assert!(t.is_paused());
    session.delete(t.id().into(), true).await?;
    assert!(!path.exists());
    assert_eq!(fs::read(path.with_extension("old"))?, b"abc");
    session.stop().await;
    Ok(())
}

#[cfg(feature = "storage_middleware")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_edits_share_one_write_budget_across_session_factory_clones() -> anyhow::Result<()>
{
    use crate::storage::{
        StorageFactoryExt, filesystem::FilesystemStorageFactory,
        middleware::write_through_cache::SharedWriteCache,
    };
    let dir = tempfile::tempdir()?;
    let pool = SharedWriteCache::new(3);
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            default_storage_factory: Some(pool.wrap(FilesystemStorageFactory::default()).boxed()),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let mut handles = Vec::new();
    for name in ["aaaa", "bbbb"] {
        let mut meta = super::tracker_lifecycle::metainfo("http://127.0.0.1:1");
        for _ in 0..2 {
            let pos = meta.windows(4).position(|buf| buf == b"test").unwrap();
            meta[pos..pos + 4].copy_from_slice(name.as_bytes());
        }
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(meta),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("cached torrent")?;
        timeout(Duration::from_secs(5), handle.wait_until_initialized()).await??;
        handle.with_state(|state| -> anyhow::Result<()> {
            let crate::ManagedTorrentState::Paused(p) = state else {
                anyhow::bail!("expected paused")
            };
            p.files.pwrite_all(0, 0, b"abc")
        })?;
        assert_eq!(pool.stats().resident_bytes, 3);
        handles.push(handle);
    }
    assert_eq!(pool.stats().evictions, 1);
    assert_eq!(pool.stats().resident_pieces, 1);
    session.delete(handles[1].id().into(), false).await?;
    assert_eq!(pool.stats().resident_bytes, 0);
    assert_eq!(fs::read(dir.path().join("bbbb"))?, b"abc");
    session.stop().await;
    Ok(())
}
