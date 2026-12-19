use std::{sync::Arc, time::Duration};

use anyhow::Context;
use tokio::time::{sleep, timeout};

use super::tracker_lifecycle::{isolated, metainfo};
use crate::{
    ActivityLimits, AddTorrent, AddTorrentOptions, ManagedTorrent, Session, SessionOptions,
};

fn fixture(name: &str) -> Vec<u8> {
    assert_eq!(name.len(), 4);
    let mut bytes = metainfo("http://127.0.0.1:1");
    for _ in 0..2 {
        let pos = bytes.windows(4).position(|w| w == b"test").unwrap();
        bytes[pos..pos + 4].copy_from_slice(name.as_bytes());
    }
    bytes
}

async fn add(session: &Arc<Session>, name: &str) -> anyhow::Result<Arc<ManagedTorrent>> {
    let torrent = session
        .add_torrent(
            AddTorrent::from_bytes(fixture(name)),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("new torrent")?;
    timeout(Duration::from_secs(4), torrent.wait_until_initialized()).await??;
    Ok(torrent)
}

async fn until(condition: impl Fn() -> bool) {
    timeout(Duration::from_secs(4), async {
        while !condition() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("queue did not converge");
}

fn limits(downloads: usize, seeds: usize) -> ActivityLimits {
    ActivityLimits {
        max_downloads: Some(downloads),
        max_seeds: Some(seeds),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_queue_separates_seeds_respects_pause_and_prioritizes_streams()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    for name in ["done", "seed"] {
        std::fs::write(dir.path().join(name), b"abc")?;
    }
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            activity_limits: limits(1, 1),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let a = add(&session, "one1").await?;
    let b = add(&session, "two2").await?;
    let c = add(&session, "done").await?;
    let d = add(&session, "seed").await?;
    until(|| a.live().is_some() && b.is_queued() && c.live().is_some() && d.is_queued()).await;
    assert!(b.stats().queued && d.stats().finished);
    assert!(!b.is_paused());
    timeout(Duration::from_secs(1), d.wait_until_completed()).await??;
    let first = b
        .with_metadata(|m| m.lengths().validate_piece_index(0))?
        .unwrap();
    b.set_piece_request_queue(Some(vec![first]))?;
    until(|| b.live().is_some() && a.is_queued()).await;
    b.set_piece_request_queue(None)?;
    until(|| a.live().is_some() && b.is_queued()).await;
    let stream = b.clone().stream(0).await?;
    until(|| b.live().is_some() && a.is_queued()).await;
    drop(stream);
    until(|| a.live().is_some() && b.is_queued()).await;
    session.pause(&b).await?;
    session.pause(&a).await?;
    session.delete(c.id().into(), false).await?;
    until(|| d.live().is_some()).await;
    assert!(a.is_paused() && b.is_paused() && !b.is_queued());
    session.unpause(&b).await?;
    until(|| b.live().is_some()).await;
    session.set_activity_limits(limits(0, 0));
    until(|| b.is_queued() && d.is_queued()).await;
    session.set_activity_limits(Default::default());
    until(|| b.live().is_some() && d.live().is_some()).await;
    assert!(a.is_paused());
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_waiter_follows_recheck_and_zero_seed_limit() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            activity_limits: limits(1, 0),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let a = add(&session, "wait").await?;
    let b = add(&session, "next").await?;
    until(|| a.live().is_some() && b.is_queued()).await;
    let waiting = a.wait_until_completed();
    tokio::pin!(waiting);
    assert!(
        timeout(Duration::from_millis(100), &mut waiting)
            .await
            .is_err()
    );
    session.set_activity_limits(limits(0, 0));
    until(|| a.is_queued()).await;
    std::fs::write(dir.path().join("wait"), b"abc")?;
    a.force_recheck().await?;
    timeout(Duration::from_secs(4), waiting).await??;
    assert!(a.is_queued() && a.stats().finished && !a.is_paused());
    session.set_activity_limits(limits(1, 0));
    until(|| b.live().is_some()).await;
    assert!(a.is_queued());
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_queue_restart_distinguishes_user_pause_from_admission() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let open = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                activity_limits: limits(0, 0),
                disable_trackers: true,
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let a = add(&session, "auto").await?;
    let b = add(&session, "user").await?;
    assert!(a.is_queued() && b.is_queued());
    session.pause(&b).await?;
    let (first, second) = (a.id(), b.id());
    session.stop().await;
    drop((a, b, session));
    let session = open().await?;
    let a = session.get(first.into()).context("auto")?;
    let b = session.get(second.into()).context("user")?;
    until(|| a.is_queued() && b.is_paused()).await;
    session.set_activity_limits(Default::default());
    until(|| a.live().is_some()).await;
    assert!(b.is_paused() && !b.is_queued() && b.live().is_none());
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seed_limits_pause_idle_torrent_and_persist_only_live_time_across_restart()
-> anyhow::Result<()> {
    use crate::{SeedLimit, SeedLimits};
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    std::fs::write(dir.path().join("idle"), b"abc")?;
    let open = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                activity_limits: limits(1, 0),
                disable_trackers: true,
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let a = add(&session, "idle").await?;
    assert!(a.is_queued());
    assert_eq!(a.seed_stats(), Default::default());
    let idle = SeedLimits {
        max_idle_seconds: std::num::NonZeroU64::new(1),
        ..Default::default()
    };
    session.update_seed_limits(&a, idle).await?;
    session.set_activity_limits(limits(1, 1));
    until(|| a.seed_stats().active).await;
    until(|| a.is_paused()).await;
    let stats = a.seed_stats();
    assert!(!stats.active && stats.elapsed_ms >= 1000);
    assert_eq!(stats.paused_by, Some(SeedLimit::Idle));
    assert!(!a.is_queued());
    let id = a.id();
    session.stop().await;
    drop((a, session));
    let session = open().await?;
    let a = session.get(id.into()).context("restored seed")?;
    a.wait_until_initialized().await?;
    assert_eq!(a.seed_limits(), idle);
    assert_eq!(a.seed_stats().elapsed_ms, stats.elapsed_ms);
    assert!(a.is_paused());
    let time = SeedLimits {
        max_seconds: std::num::NonZeroU64::new(1),
        ..Default::default()
    };
    session.update_seed_limits(&a, time).await?;
    session.set_activity_limits(Default::default());
    session.unpause(&a).await?;
    until(|| a.seed_stats().paused_by == Some(SeedLimit::Time)).await;
    assert!(a.is_paused());
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seed_limits_ratio_never_pauses_a_downloader_and_wakes_on_live_changes()
-> anyhow::Result<()> {
    use crate::{SeedLimit, SeedLimits};
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let torrent = session
        .add_torrent(
            AddTorrent::from_bytes(fixture("demo")),
            Some(AddTorrentOptions {
                initial_transfer_totals: crate::TransferTotals {
                    uploaded_bytes: 6,
                    downloaded_bytes: 3,
                },
                seed_limits: SeedLimits {
                    max_ratio: Some(1.5),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("ratio")?;
    torrent.wait_until_initialized().await?;
    assert!(!torrent.seed_stats().active);
    assert!(torrent.live().is_some());
    let rule = |ratio| SeedLimits {
        max_ratio: Some(ratio),
        ..Default::default()
    };
    assert!(
        session
            .update_seed_limits(&torrent, rule(-1.0))
            .await
            .is_err()
    );
    session.update_seed_limits(&torrent, rule(3.0)).await?;
    std::fs::write(dir.path().join("demo"), b"abc")?;
    torrent.force_recheck().await?;
    torrent.wait_until_initialized().await?;
    assert!(torrent.seed_stats().active);
    session.update_seed_limits(&torrent, rule(2.0)).await?;
    until(|| torrent.is_paused()).await;
    assert_eq!(torrent.stats().seeding.paused_by, Some(SeedLimit::Ratio));
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preallocate_does_not_truncate_an_unexpected_longer_file() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("data");
    std::fs::write(&path, b"untouched")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let torrent = session
        .add_torrent(
            AddTorrent::from_bytes(fixture("data")),
            Some(AddTorrentOptions {
                preallocate: true,
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("torrent")?;
    let error = timeout(Duration::from_secs(4), torrent.wait_until_initialized())
        .await?
        .unwrap_err();
    assert!(format!("{error:#}").contains("reserve space"));
    assert_eq!(std::fs::read(&path)?, b"untouched");
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_transfer_totals_keep_removed_payload_across_restarts() -> anyhow::Result<()> {
    use crate::{ListenerMode, ListenerOptions, SessionPersistenceConfig, TransferTotals};
    use std::net::Ipv4Addr;
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let source = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let db = tempfile::tempdir()?;
    let mut bytes = fixture("data");
    let marker = b"7:privatei1e";
    let pos = bytes
        .windows(marker.len())
        .position(|part| part == marker)
        .unwrap();
    bytes.drain(pos..pos + marker.len());
    let open = |seed: bool| {
        let root = if seed { source.path() } else { dir.path() };
        let folder = if seed { state.path() } else { db.path() };
        Session::new_with_opts(
            root.into(),
            SessionOptions {
                disable_trackers: true,
                listen: seed.then(|| ListenerOptions {
                    mode: ListenerMode::TcpOnly,
                    listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                    ..Default::default()
                }),
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.into()),
                }),
                ..isolated()
            },
        )
    };
    std::fs::write(source.path().join("data"), b"abc")?;
    let seed = open(true).await?;
    let seeder = seed
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seed")?;
    timeout(Duration::from_secs(5), seeder.wait_until_completed()).await??;
    let client = open(false).await?;
    let download = client
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seed.listen_addr().context("port")?]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("client")?;
    timeout(Duration::from_secs(10), download.wait_until_completed()).await??;
    until(|| seed.transfer_totals().uploaded_bytes == 3).await;
    assert_eq!(client.transfer_totals().downloaded_bytes, 3);
    assert_eq!(std::fs::read(dir.path().join("data"))?, b"abc");
    seed.delete(seeder.id().into(), false).await?;
    client.delete(download.id().into(), false).await?;
    tokio::join!(client.stop(), seed.stop());
    drop((client, download, seed, seeder));
    for _ in 0..2 {
        let client = open(false).await?;
        let seed = open(true).await?;
        assert_eq!(
            client.stats_snapshot().all_time,
            TransferTotals {
                uploaded_bytes: 0,
                downloaded_bytes: 3
            }
        );
        assert_eq!(
            seed.stats_snapshot().all_time,
            TransferTotals {
                uploaded_bytes: 3,
                downloaded_bytes: 0
            }
        );
        assert_eq!(client.stats_snapshot().counters.fetched_bytes, 0);
        assert_eq!(seed.stats_snapshot().counters.uploaded_bytes, 0);
        let mut text = String::new();
        client.stats_snapshot().as_prometheus(&mut text);
        assert!(text.contains("rqbit_all_time_downloaded_bytes 3\n"));
        tokio::join!(client.stop(), seed.stop());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seed_rules_persist_labels_but_recompute_inherited_limits() -> anyhow::Result<()> {
    use crate::{SeedLimits, SeedRules, TorrentLabels};
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let ratio = |value| SeedLimits {
        max_ratio: Some(value),
        ..Default::default()
    };
    let rules = |value| SeedRules {
        categories: [("Series".into(), ratio(value))].into(),
        trackers: [("127.0.0.1".into(), ratio(3.0))].into(),
    };
    let open = |value| {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                seed_rules: rules(value),
                disable_trackers: true,
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                ..isolated()
            },
        )
    };
    let session = open(2.0).await?;
    let t = add(&session, "rule").await?;
    assert_eq!(t.seed_limits(), ratio(3.0));
    session
        .update_labels(
            &t,
            TorrentLabels {
                category: Some(" Series ".into()),
                tags: [" Archive".into(), "Archive".into()].into(),
            },
        )
        .await?;
    assert_eq!(t.seed_limits(), ratio(2.0));
    assert_eq!(t.labels().tags.len(), 1);
    assert!(
        session
            .update_labels(
                &t,
                TorrentLabels {
                    category: Some("a\nb".into()),
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    assert!(session.set_seed_rules(rules(f64::NAN)).is_err());
    assert_eq!(t.seed_limits(), ratio(2.0));
    session.update_seed_limits(&t, ratio(4.0)).await?;
    session.set_seed_rules(rules(1.5))?;
    assert_eq!(t.seed_limits(), ratio(4.0));
    session.update_seed_limits(&t, Default::default()).await?;
    assert_eq!(t.seed_limits(), ratio(1.5));
    let id = t.id();
    session.stop().await;
    drop((session, t));
    let session = open(1.2).await?;
    let t = session.get(id.into()).context("labels")?;
    t.wait_until_initialized().await?;
    assert_eq!(t.labels().category.as_deref(), Some("Series"));
    assert!(t.labels().tags.contains("Archive"));
    assert_eq!(t.configured_seed_limits(), SeedLimits::default());
    assert_eq!(t.seed_limits(), ratio(1.2));
    session.set_seed_rules(Default::default())?;
    assert_eq!(t.seed_limits(), SeedLimits::default());
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seed_rules_refresh_live_deadline_and_do_not_unpause() -> anyhow::Result<()> {
    use crate::{SeedLimit, SeedLimits, SeedRules};
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("seed"), b"abc")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let t = add(&session, "seed").await?;
    until(|| t.seed_stats().active).await;
    session.set_seed_rules(SeedRules {
        trackers: [(
            "127.0.0.1".into(),
            SeedLimits {
                max_seconds: std::num::NonZeroU64::new(1),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    })?;
    until(|| t.is_paused()).await;
    assert_eq!(t.seed_stats().paused_by, Some(SeedLimit::Time));
    session.set_seed_rules(Default::default())?;
    assert!(t.is_paused());
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrent_limits_restore_overrides_follow_defaults_and_ignore_deleted_updates()
-> anyhow::Result<()> {
    use crate::limits::{LimitsConfig, TorrentLimits};
    use std::num::NonZeroU32;
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let open = |peer_limit| {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                peer_limit: Some(peer_limit),
                disable_trackers: true,
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                ..isolated()
            },
        )
    };
    let session = open(5).await?;
    let changed = add(&session, "live").await?;
    let inherited = add(&session, "auto").await?;
    let explicit = session
        .add_torrent(
            AddTorrent::from_bytes(fixture("same")),
            Some(AddTorrentOptions {
                disable_trackers: true,
                peer_limit: Some(5),
                ratelimits: LimitsConfig {
                    upload_bps: NonZeroU32::new(2048),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("per-torrent override")?;
    explicit.wait_until_initialized().await?;
    let caps = TorrentLimits {
        peer_limit: 0,
        rates: LimitsConfig {
            upload_bps: NonZeroU32::new(65536),
            download_bps: NonZeroU32::new(512),
        },
    };
    // No pause or metadata edits before shutdown. Persist the live change
    // even when neither traffic counter advanced.
    changed.set_limits(caps);
    let (first, second, third) = (changed.id(), inherited.id(), explicit.id());
    session.stop().await;
    drop((session, changed, inherited, explicit));
    let session = open(12).await?;
    let changed = session.get(first.into()).context("changed")?;
    let inherited = session.get(second.into()).context("inherited")?;
    let explicit = session.get(third.into()).context("explicit")?;
    assert_eq!(changed.limits(), caps);
    assert_eq!(inherited.limits().peer_limit, 12);
    assert_eq!(explicit.limits().peer_limit, 5);
    assert_eq!(explicit.limits().rates.upload_bps, NonZeroU32::new(2048));
    assert!(explicit.shared.options.disable_trackers);
    assert!(!inherited.shared.options.disable_trackers);
    changed.clear_limits();
    assert_eq!(changed.limits(), inherited.limits());
    session.delete(third.into(), false).await?;
    session.try_update_persistence_metadata(&explicit).await;
    session.stop().await;
    drop((session, changed, inherited, explicit));
    let session = open(7).await?;
    assert!(session.get(third.into()).is_none());
    assert_eq!(
        session.get(first.into()).context("cleared")?.limits(),
        TorrentLimits {
            peer_limit: 7,
            rates: LimitsConfig::default()
        }
    );
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_readers_share_one_disk_slot_without_blocking_reads_or_another_torrent()
-> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("read"), b"abc")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            runtime_worker_threads: Some(1),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let seed = add(&session, "read").await?;
    let exercise = async {
        let blocked = add(&session, "miss").await?;
        let mut idle = blocked.clone().stream(0).await?;
        let mut byte = [0; 1];
        assert!(
            timeout(Duration::from_millis(75), idle.read_exact(&mut byte))
                .await
                .is_err()
        );
        let mut readers = Vec::new();
        for _ in 0..12 {
            readers.push(seed.clone().stream(0).await?);
        }
        let other = add(&session, "more").await?;
        assert!(!other.stats().finished);
        let semaphore = seed.shared.spawner.semaphore();
        let held = semaphore.clone().acquire_owned().await?;
        assert!(
            timeout(Duration::from_millis(75), readers[0].read_exact(&mut byte))
                .await
                .is_err()
        );
        let mut two = [0; 2];
        assert!(
            timeout(Duration::from_millis(75), readers[1].read_exact(&mut two))
                .await
                .is_err()
        );
        assert!(
            readers[0]
                .seek(std::io::SeekFrom::End(i64::MAX))
                .await
                .is_err()
        );
        readers[0].seek(std::io::SeekFrom::Start(1)).await?;
        drop(held);
        // Complete a queued read while its consumer is idle. A stale permit
        // must not block another task. Retry the read with a smaller buffer.
        let check = timeout(Duration::from_secs(1), semaphore.clone().acquire_owned()).await??;
        drop(check);
        readers[1].read_exact(&mut byte).await?;
        assert_eq!(byte, [b'a']);
        readers[1].seek(std::io::SeekFrom::Start(0)).await?;

        for (index, reader) in readers.iter_mut().enumerate() {
            let mut bytes = vec![];
            reader.read_to_end(&mut bytes).await?;
            assert_eq!(
                bytes,
                if index == 0 {
                    b"bc".as_slice()
                } else {
                    b"abc".as_slice()
                }
            );
        }
        assert_eq!(semaphore.available_permits(), 1);
        drop((readers, idle));
        Ok::<_, anyhow::Error>(())
    };
    timeout(Duration::from_secs(5), exercise).await??;
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_demand_excludes_missing_playback_bytes_from_seed_time_and_queue()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    std::fs::create_dir(dir.path().join("pair"))?;
    std::fs::write(dir.path().join("pair/a"), b"abc")?;
    let (info, _) = super::tracker_lifecycle::v2_pair_info();
    let bytes = [
        b"d4:info".as_slice(),
        info.as_slice(),
        b"12:piece layersdee",
    ]
    .concat();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                only_files: Some(vec![0]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("partial seed")?;
    t.wait_until_initialized().await?;
    assert!(t.stats().finished && t.seed_stats().active);
    let pending = t
        .with_metadata(|m| m.lengths().validate_piece_index(1))?
        .unwrap();
    t.set_piece_request_queue(Some(vec![pending]))?;
    assert!(!t.seed_stats().active);
    let elapsed = t.seed_stats().elapsed_ms;
    session
        .update_seed_limits(
            &t,
            crate::SeedLimits {
                max_idle_seconds: std::num::NonZeroU64::new(1),
                ..Default::default()
            },
        )
        .await?;
    sleep(Duration::from_millis(1150)).await;
    assert!(!t.is_paused());
    assert_eq!(elapsed, t.seed_stats().elapsed_ms);
    session.update_seed_limits(&t, Default::default()).await?;
    t.set_piece_request_queue(Some(Vec::new()))?;
    assert!(t.seed_stats().active);
    let reader = t.clone().stream(2).await?;
    assert!(
        t.seed_stats().active,
        "an explicit empty queue suppresses automatic lookahead"
    );
    t.set_piece_request_queue(None)?;
    assert!(!t.seed_stats().active);
    drop(reader);
    assert!(t.seed_stats().active);
    session.set_activity_limits(limits(0, 1));
    t.set_piece_request_queue(Some(vec![pending]))?;
    until(|| t.is_queued()).await;
    // Removing the last priority also needs to wake the session balancer.
    t.set_piece_request_queue(Some(Vec::new()))?;
    until(|| t.live().is_some() && t.seed_stats().active).await;
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_store_concurrent_admissions_reserve_distinct_ids_and_resume_in_place()
-> anyhow::Result<()> {
    let state = tempfile::tempdir()?;
    let dir = tempfile::tempdir()?;
    let opts = || SessionOptions {
        persistence: Some(crate::SessionPersistenceConfig::Json {
            folder: Some(state.path().into()),
        }),
        fastresume: true,
        disable_trackers: true,
        ..isolated()
    };
    let session = Session::new_with_opts(dir.path().into(), opts()).await?;
    let mut jobs = Vec::new();
    for n in 0..12 {
        let name = format!("s{n:03}");
        std::fs::write(dir.path().join(&name), b"abc")?;
        let session = session.clone();
        jobs.push(async move { add(&session, &name).await });
    }
    let handles = futures::future::try_join_all(jobs).await?;
    assert_eq!(
        handles
            .iter()
            .map(|h| h.id())
            .collect::<std::collections::HashSet<_>>()
            .len(),
        12
    );
    session.stop().await;
    let saved = handles
        .iter()
        .map(|h| {
            let path = state.path().join(format!("{:?}.torrent", h.info_hash()));
            (
                h.id(),
                h.info_hash(),
                std::fs::metadata(path).unwrap().modified().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let restored = Session::new_with_opts(dir.path().into(), opts()).await?;
    for (id, hash, modified) in saved {
        let h = restored.get(hash.into()).context("missing torrent")?;
        assert_eq!(h.id(), id);
        h.wait_until_initialized().await?;
        assert!(h.resumed_without_recheck());
        let path = state.path().join(format!("{hash:?}.torrent"));
        assert_eq!(std::fs::metadata(path)?.modified()?, modified);
    }
    assert!(add(&restored, "next").await?.id() >= 12);
    restored.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_store_missing_private_metadata_stays_offline_until_repaired() -> anyhow::Result<()> {
    let state = tempfile::tempdir()?;
    let dir = tempfile::tempdir()?;
    let trap = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let data = metainfo(&format!("http://{}", trap.local_addr()?));
    let opts = || SessionOptions {
        persistence: Some(crate::SessionPersistenceConfig::Json {
            folder: Some(state.path().into()),
        }),
        ..isolated()
    };
    let session = Session::new_with_opts(dir.path().into(), opts()).await?;
    let paused = || {
        Some(AddTorrentOptions {
            paused: true,
            overwrite: true,
            ..Default::default()
        })
    };
    let hash = librqbit_core::torrent_metainfo::torrent_from_bytes(&data)
        .unwrap()
        .info_hash;
    let path = state.path().join(format!("{hash:?}.torrent"));
    // A failed atomic replacement cannot admit a record without its metadata.
    std::fs::create_dir(&path)?;
    assert!(
        session
            .add_torrent(AddTorrent::from_bytes(data.clone()), paused())
            .await
            .is_err()
    );
    assert!(session.get(hash.into()).is_none());
    assert_eq!(std::fs::read_dir(state.path())?.count(), 1);
    std::fs::remove_dir(&path)?;
    let first = session
        .add_torrent(AddTorrent::from_bytes(data.clone()), paused())
        .await?
        .into_handle()
        .context("first")?;
    let other = session
        .add_torrent(AddTorrent::from_bytes(fixture("good")), paused())
        .await?
        .into_handle()
        .context("second")?;
    first.wait_until_initialized().await?;
    other.wait_until_initialized().await?;
    session.stop().await;
    for damaged in [None, Some(Vec::new()), Some(fixture("swap"))] {
        if let Some(bytes) = damaged {
            std::fs::write(&path, bytes)?;
        } else {
            std::fs::remove_file(&path)?;
        }
        let recovered = tokio::select! {
            request = trap.accept() => panic!("private magnet fallback: {:?}", request.map(|(_,addr)|addr)),
            session = timeout(Duration::from_secs(5),Session::new_with_opts(dir.path().into(),opts())) => session??
        };
        assert!(recovered.get(hash.into()).is_none());
        assert!(recovered.get(other.info_hash().into()).is_some());
        recovered.stop().await;
    }
    std::fs::write(&path, data)?;
    let repaired = Session::new_with_opts(dir.path().into(), opts()).await?;
    assert_eq!(
        repaired.get(hash.into()).context("repaired")?.id(),
        first.id()
    );
    repaired.stop().await;
    assert!(
        timeout(Duration::from_millis(100), trap.accept())
            .await
            .is_err()
    );
    Ok(())
}
