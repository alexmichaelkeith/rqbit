use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::Duration,
};

use anyhow::{Context, ensure};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};
use url::Url;

use crate::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};

// A single-file BEP 52 hybrid. Both hashes are over the three bytes "abc".
pub(crate) fn metainfo(base: &str) -> Vec<u8> {
    let mut data = b"d8:announce".to_vec();
    let append = |data: &mut Vec<u8>, suffix: &str| {
        let url = format!("{base}/{suffix}");
        data.extend_from_slice(format!("{}:{url}", url.len()).as_bytes());
    };
    append(&mut data, "ignored");
    data.extend_from_slice(b"13:announce-listll");
    append(&mut data, "unavailable");
    data.extend_from_slice(b"el");
    append(&mut data, "backup");
    data.extend_from_slice(b"ee4:infod9:file treed4:testd0:d6:lengthi3e11:pieces root32:");
    data.extend_from_slice(
        &hex::decode("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad").unwrap(),
    );
    data.extend_from_slice(
        b"eee6:lengthi3e12:meta versioni2e4:name4:test12:piece lengthi16384e6:pieces20:",
    );
    data.extend_from_slice(&hex::decode("a9993e364706816aba3e25717850c26c9cd0d89d").unwrap());
    data.extend_from_slice(b"7:privatei1ee12:piece layersdee");
    data
}

pub(crate) fn isolated() -> SessionOptions {
    SessionOptions {
        dht: None,
        listen: None,
        disable_local_service_discovery: true,
        ..Default::default()
    }
}

async fn tracker(
    listener: TcpListener,
    seed_port: u16,
    seen: mpsc::UnboundedSender<Url>,
) -> anyhow::Result<()> {
    loop {
        let (socket, _) = listener.accept().await?;
        // A client may drop a request half way, as an aborted lookup does.
        let served: anyhow::Result<()> = async {
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            let target = line.split_whitespace().nth(1).context("request")?;
            let url = Url::parse(&format!("http://localhost{target}"))?;
            let mut body = b"d8:completei4e10:incompletei2e8:intervali3600e".to_vec();
            match listener.local_addr()?.ip() {
                IpAddr::V4(ip) => {
                    body.extend_from_slice(b"5:peers6:");
                    body.extend_from_slice(&ip.octets());
                }
                IpAddr::V6(ip) => {
                    body.extend_from_slice(b"6:peers618:");
                    body.extend_from_slice(&ip.octets());
                }
            }
            body.extend_from_slice(&seed_port.to_be_bytes());
            body.extend_from_slice(b"15:warning message4:slowe");
            if url.path() != "/backup" {
                body = b"d14:failure reason4:busye".to_vec();
            }
            seen.send(url)?;
            loop {
                line.clear();
                if reader.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let socket = reader.get_mut();
            let _ = socket.write_all(header.as_bytes()).await;
            let _ = socket.write_all(&body).await;
            Ok(())
        }
        .await;
        if let Err(error) = served {
            if seen.is_closed() {
                return Err(error);
            }
            eprintln!("fake tracker dropped a connection: {error:#}");
        }
    }
}

async fn expect(
    seen: &mut mpsc::UnboundedReceiver<Url>,
    path: &str,
    event: &str,
    downloaded: u64,
    left: u64,
) -> anyhow::Result<()> {
    let url = timeout(Duration::from_secs(6), seen.recv())
        .await?
        .context("tracker stopped")?;
    let fields = url
        .query_pairs()
        .collect::<std::collections::HashMap<_, _>>();
    ensure!(
        url.path() == path,
        "expected {event} at {path}, saw {:?} at {}",
        fields.get("event"),
        url.path()
    );
    if event.is_empty() {
        assert!(!fields.contains_key("event"));
    } else {
        assert_eq!(fields["event"], event);
    }
    assert_eq!(fields["downloaded"], downloaded.to_string());
    assert_eq!(fields["left"], left.to_string());
    assert_eq!(fields["uploaded"], "0");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_tracker_tiers_complete_once_and_stop_on_pause_delete_shutdown()
-> anyhow::Result<()> {
    check_private_tracker(Ipv4Addr::LOCALHOST.into()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipv6_loopback_private_tracker_supplies_compact_peers6_and_receives_events()
-> anyhow::Result<()> {
    check_private_tracker(Ipv6Addr::LOCALHOST.into()).await
}

async fn check_private_tracker(ip: IpAddr) -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let listener = TcpListener::bind((ip, 0)).await?;
    let base = format!("http://{}", listener.local_addr()?);
    let torrent = metainfo(&base);
    let source = tempfile::tempdir()?;
    std::fs::write(source.path().join("test"), b"abc")?;
    let seeder = Session::new_with_opts(
        source.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (ip, 0).into(),
                ..Default::default()
            }),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let seed = seeder
        .add_torrent(
            AddTorrent::from_bytes(torrent.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seed")?;
    timeout(Duration::from_secs(5), seed.wait_until_completed()).await??;
    let (tx, mut seen) = mpsc::unbounded_channel();
    let server = tokio::spawn(tracker(listener, seeder.listen_addr().unwrap().port(), tx));
    let destination = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        destination.path().into(),
        SessionOptions {
            trackers: [Url::parse(&format!("{base}/global"))?]
                .into_iter()
                .collect(),
            ..isolated()
        },
    )
    .await?;
    let add = || {
        session.add_torrent(
            AddTorrent::from_bytes(torrent.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                trackers: Some(vec![format!("{base}/custom")]),
                initial_peers: Some(vec![(Ipv4Addr::LOCALHOST, 1).into()]),
                ..Default::default()
            }),
        )
    };
    let handle = add().await?.into_handle().context("client")?;
    assert_eq!(handle.shared().trackers.len(), 2);
    assert!(handle.shared().options.initial_peers.is_empty());
    assert!(
        session
            .make_peer_rx_managed_torrent(&handle, true)
            .is_none()
    );
    expect(&mut seen, "/unavailable", "started", 0, 3).await?;
    expect(&mut seen, "/backup", "started", 0, 3).await?;
    expect(&mut seen, "/backup", "completed", 3, 0).await?;
    assert_eq!(std::fs::read(destination.path().join("test"))?, b"abc");
    let reports = handle.stats().trackers;
    assert_eq!(reports.len(), 2);
    assert_eq!(
        reports
            .iter()
            .map(|r| (r.tier, r.position, r.active))
            .collect::<Vec<_>>(),
        [(0, 0, false), (1, 0, true)]
    );
    let serialized = serde_json::to_string(&reports)?;
    assert!(!serialized.contains("/backup") && !serialized.contains("/unavailable"));
    let good = reports
        .iter()
        .find(|t| t.failure.is_none())
        .context("active tracker")?;
    assert_eq!(good.counts.seeders, Some(4));
    assert_eq!(good.counts.leechers, Some(2));
    assert_eq!(good.warning.as_deref(), Some("slow"));
    assert!(reports.iter().any(|t| t.failure.as_deref() == Some("busy")));
    assert!(reports.iter().all(|t| t.endpoint == base));
    assert_eq!(seed.transfer_totals().uploaded_bytes, 3);
    assert_eq!(handle.transfer_totals().downloaded_bytes, 3);
    session.pause(&handle).await?;
    assert!(handle.stats().trackers.iter().all(|r| !r.active));
    expect(&mut seen, "/backup", "stopped", 3, 0).await?;
    session.unpause(&handle).await?;
    expect(&mut seen, "/unavailable", "started", 3, 0).await?;
    expect(&mut seen, "/backup", "started", 3, 0).await?;
    session.delete(handle.id().into(), false).await?;
    expect(&mut seen, "/backup", "stopped", 3, 0).await?;
    let again = add().await?.into_handle().context("readded")?;
    timeout(Duration::from_secs(5), again.wait_until_completed()).await??;
    expect(&mut seen, "/unavailable", "started", 0, 0).await?;
    expect(&mut seen, "/backup", "started", 0, 0).await?;
    tokio::join!(session.stop(), seeder.stop());
    expect(&mut seen, "/backup", "stopped", 0, 0).await?;
    assert!(seen.is_empty());
    server.abort();
    Ok(())
}

#[tokio::test]
async fn tracker_lifetime_counters_survive_pause_and_json_restart() -> anyhow::Result<()> {
    use crate::{SessionPersistenceConfig, TransferTotals};
    use std::sync::atomic::Ordering;

    super::test_util::setup_test_logging();
    let root = tempfile::tempdir()?;
    let db = tempfile::tempdir()?;
    let open = || {
        Session::new_with_opts(
            root.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(db.path().into()),
                }),
                disable_trackers: true,
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let torrent = session
        .add_torrent(
            AddTorrent::from_bytes(metainfo("http://127.0.0.1:1")),
            Some(AddTorrentOptions {
                initial_transfer_totals: TransferTotals {
                    uploaded_bytes: 17,
                    downloaded_bytes: 42,
                },
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    torrent.wait_until_initialized().await?;
    torrent
        .shared
        .transfers
        .uploaded
        .fetch_add(10, Ordering::Relaxed);
    session.pause(&torrent).await?;
    assert_eq!(torrent.stats().all_time.uploaded_bytes, 27);
    session.unpause(&torrent).await?;
    torrent
        .shared
        .transfers
        .downloaded
        .fetch_add(2, Ordering::Relaxed);
    let hash = torrent.info_hash();
    session.stop().await;
    drop(torrent);
    drop(session);
    let session = open().await?;
    let restored = session.get(hash.into()).context("restore")?;
    restored.wait_until_initialized().await?;
    assert!(!restored.is_paused(), "shutdown changed desired state");
    assert_eq!(
        restored.transfer_totals(),
        TransferTotals {
            uploaded_bytes: 27,
            downloaded_bytes: 44
        }
    );
    let stats = restored.live().context("live")?.tracker_stats().get();
    assert_eq!(stats.uploaded_bytes, 27);
    assert_eq!(stats.downloaded_bytes, 44);
    assert_eq!(stats.get_left_to_download_bytes(), 3);
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn choker_wire_denies_uninterested_and_fifth_peer_until_slot_opens() -> anyhow::Result<()> {
    use peer_binary_protocol::Handshake;
    use tokio::{io::AsyncReadExt, net::TcpStream};

    super::test_util::setup_test_logging();
    let source = tempfile::tempdir()?;
    std::fs::write(source.path().join("test"), b"abc")?;
    let session = Session::new_with_opts(
        source.path().into(),
        SessionOptions {
            disable_trackers: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await?;
    let seed = session
        .add_torrent(
            AddTorrent::from_bytes(metainfo("http://127.0.0.1:1")),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seed")?;
    timeout(Duration::from_secs(5), seed.wait_until_completed()).await??;
    let mut peers = Vec::new();
    let expect = |id: u8| [0, 0, 0, 1, id];
    async fn frame(peer: &mut TcpStream) -> anyhow::Result<[u8; 5]> {
        let mut b = [0; 5];
        timeout(Duration::from_secs(2), peer.read_exact(&mut b)).await??;
        Ok(b)
    }
    for i in 0..5 {
        let mut peer = TcpStream::connect(session.listen_addr().unwrap()).await?;
        let mut buf = [0; 68];
        let handshake_len = Handshake::new(seed.info_hash(), librqbit_core::Id20::new([i; 20]))
            .serialize_unchecked_len(&mut buf);
        assert_eq!(handshake_len, buf.len());
        buf[20..28].fill(0); // no peer extensions
        peer.write_all(&buf).await?;
        timeout(Duration::from_secs(5), peer.read_exact(&mut buf)).await??;
        assert_eq!(frame(&mut peer).await?, [0, 0, 0, 2, 5]);
        assert_eq!(peer.read_u8().await?, 128);
        assert!(
            timeout(Duration::from_millis(80), peer.read_u8())
                .await
                .is_err()
        );
        peer.write_all(&expect(2)).await?;
        if i < 4 {
            assert_eq!(frame(&mut peer).await?, expect(1));
        } else {
            // A request sent while still choked must not trigger a disk read/upload.
            peer.write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3])
                .await?;
            assert!(
                timeout(Duration::from_millis(150), peer.read_u8())
                    .await
                    .is_err()
            );
        }
        peers.push(peer);
    }
    let snapshots = seed
        .live()
        .context("live")?
        .per_peer_stats_snapshot(Default::default());
    let wires = snapshots
        .peers
        .values()
        .map(|p| p.connection.as_ref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(wires.len(), 5);
    assert!(
        wires
            .iter()
            .all(|w| w.incoming && !w.encrypted && w.peer_interested && !w.interested)
    );
    assert_eq!(wires.iter().filter(|w| !w.choking).count(), 4);
    assert_eq!(
        wires.iter().filter(|w| w.optimistic && !w.choking).count(),
        1
    );
    peers[0].write_all(&expect(3)).await?;
    assert_eq!(frame(&mut peers[0]).await?, expect(0));
    assert_eq!(frame(&mut peers[4]).await?, expect(1));
    assert_eq!(seed.transfer_totals().uploaded_bytes, 0);
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mse_preferred_reconnects_to_plain_peer_while_required_never_writes_plaintext()
-> anyhow::Result<()> {
    use crate::EncryptionPolicy;
    use tokio::io::AsyncReadExt;
    super::test_util::setup_test_logging();
    let prefix = b"\x13BitTorrent protocol";
    let mut torrent = metainfo("http://127.0.0.1:1");
    let key = b"7:privatei1e";
    let offset = torrent.windows(key.len()).position(|s| s == key).unwrap();
    torrent.drain(offset..offset + key.len());
    for policy in [
        EncryptionPolicy::Off,
        EncryptionPolicy::Preferred,
        EncryptionPolicy::Required,
    ] {
        let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let dst = tempfile::tempdir()?;
        let session = Session::new_with_opts(
            dst.path().into(),
            SessionOptions {
                disable_trackers: true,
                encryption: policy,
                ..isolated()
            },
        )
        .await?;
        let _h = session
            .add_torrent(
                AddTorrent::from_bytes(torrent.clone()),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![peer.local_addr()?]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("client")?;
        let receive = || async {
            let (mut stream, _) = peer.accept().await?;
            let mut header = [0u8; 20];
            stream.read_exact(&mut header).await?;
            Ok::<_, std::io::Error>(header)
        };
        let first = timeout(Duration::from_secs(6), receive()).await??;
        match policy {
            EncryptionPolicy::Off => assert_eq!(&first, prefix),
            EncryptionPolicy::Preferred => {
                assert_ne!(&first, prefix);
                let next = timeout(Duration::from_secs(6), receive()).await??;
                assert_eq!(&next, prefix);
            }
            EncryptionPolicy::Required => {
                assert_ne!(&first, prefix);
                if let Ok(next) = timeout(Duration::from_millis(300), receive()).await {
                    assert_ne!(&next?, prefix);
                }
            }
        }
        session.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrent_limits_survive_pause_and_default_listener_accepts_encrypted_tcp_and_utp()
-> anyhow::Result<()> {
    check_transport_pair(Ipv4Addr::LOCALHOST.into()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipv6_loopback_encrypted_tcp_and_utp_share_a_port() -> anyhow::Result<()> {
    check_transport_pair(Ipv6Addr::LOCALHOST.into()).await
}

#[tokio::test]
async fn ipv4_only_session_rejects_an_explicit_ipv6_listener() -> anyhow::Result<()> {
    let folder = tempfile::tempdir()?;
    let result = Session::new_with_opts(
        folder.path().into(),
        SessionOptions {
            ipv4_only: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv6Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await;
    let error = result.err().context("IPv6 listener was allowed")?;
    assert!(format!("{error:#}").contains("IPv4-only"));
    Ok(())
}

async fn check_transport_pair(ip: IpAddr) -> anyhow::Result<()> {
    use crate::{
        ConnectionOptions, EncryptionPolicy,
        limits::{LimitsConfig, TorrentLimits},
    };
    super::test_util::setup_test_logging();
    let opts = SessionOptions::default()
        .listen
        .context("no default listener")?;
    assert!(opts.mode.tcp_enabled() && opts.mode.utp_enabled());
    assert!(!opts.enable_upnp_port_forwarding);
    assert!(!opts.ipv4_only);
    assert_eq!(opts.listen_addr.ip(), Ipv6Addr::UNSPECIFIED);
    let loopback = ListenerOptions {
        listen_addr: (ip, 0).into(),
        ..opts
    };
    let mut torrent = metainfo("http://127.0.0.1:1");
    let key = b"7:privatei1e";
    let offset = torrent.windows(key.len()).position(|s| s == key).unwrap();
    torrent.drain(offset..offset + key.len());

    let src = tempfile::tempdir()?;
    std::fs::write(src.path().join("test"), b"abc")?;
    let seed = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            encryption: EncryptionPolicy::Required,
            listen: Some(loopback.clone()),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let handle = seed
        .add_torrent(
            AddTorrent::from_bytes(torrent.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                peer_limit: Some(3),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seed")?;
    timeout(Duration::from_secs(8), handle.wait_until_completed()).await??;
    assert_eq!(handle.limits().peer_limit, 3);
    let caps = TorrentLimits {
        peer_limit: 2,
        rates: LimitsConfig {
            upload_bps: std::num::NonZeroU32::new(8000),
            download_bps: std::num::NonZeroU32::new(3000),
        },
    };
    handle.set_limits(caps);
    seed.pause(&handle).await?;
    assert_eq!(handle.limits(), caps);
    seed.unpause(&handle).await?;
    assert_eq!(handle.limits(), caps);

    for enable_tcp in [true, false] {
        // Permit exactly one transport per client, both on the seed's advertised port.
        let dst = tempfile::tempdir()?;
        let db = tempfile::tempdir()?;
        let resume = || SessionOptions {
            fastresume: true,
            persistence: Some(crate::SessionPersistenceConfig::Json {
                folder: Some(db.path().into()),
            }),
            disable_trackers: true,
            ..isolated()
        };
        let client = Session::new_with_opts(
            dst.path().into(),
            SessionOptions {
                listen: (!enable_tcp).then(|| loopback.clone()),
                connect: Some(ConnectionOptions {
                    enable_tcp,
                    ..Default::default()
                }),
                encryption: EncryptionPolicy::Preferred,
                ..resume()
            },
        )
        .await?;
        let h = client
            .add_torrent(
                AddTorrent::from_bytes(torrent.clone()),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![seed.listen_addr().unwrap()]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("client")?;
        timeout(Duration::from_secs(12), h.wait_until_completed()).await??;
        assert_eq!(std::fs::read(dst.path().join("test"))?, b"abc");
        client.stop().await;
        // A newly completed transfer must flush its last verified piece
        // before publishing a clean record, even with old handles alive.
        let restored = Session::new_with_opts(dst.path().into(), resume()).await?;
        let after = restored.get(h.info_hash().into()).context("restored")?;
        after.wait_until_initialized().await?;
        assert!(after.resumed_without_recheck());
        assert!(after.stats().finished);
        assert_eq!(after.transfer_totals().downloaded_bytes, 3);
        restored.stop().await;
    }
    assert_eq!(handle.transfer_totals().uploaded_bytes, 6);
    seed.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scrape_active_http_tracker_reports_counts_and_hides_passkey() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let mut data = metainfo(&origin);
    let info = data.windows(6).position(|s| s == b"4:info").unwrap();
    let url = format!("{origin}/example-key/announce.php?code=example-query");
    data.splice(..info, format!("d8:announce{}:{url}", url.len()).bytes());
    let meta = librqbit_core::torrent_metainfo::torrent_from_bytes(&data).unwrap();
    let hash = meta.info_hash;
    let server = tokio::spawn(async move {
        for expected in ["announce.php", "scrape.php", "announce.php"] {
            let (socket, _) = listener.accept().await?;
            let mut rx = BufReader::new(socket);
            let mut line = String::new();
            rx.read_line(&mut line).await?;
            let path = line.split_whitespace().nth(1).context("request")?;
            assert!(path.starts_with(&format!("/example-key/{expected}?")));
            assert!(path.contains("code=example-query"));
            assert_eq!(path.matches("info_hash=").count(), 1);
            let body = if expected == "scrape.php" {
                [
                    b"d5:filesd20:".as_slice(),
                    &hash.0,
                    b"d8:completei31e10:downloadedi85e10:incompletei12eeee",
                ]
                .concat()
            } else {
                let warning = "slow example-key example-query";
                format!(
                    "d8:intervali3600e5:peers0:15:warning message{}:{warning}e",
                    warning.len()
                )
                .into_bytes()
            };
            loop {
                line.clear();
                if rx.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            rx.get_mut().write_all(response.as_bytes()).await?;
            rx.get_mut().write_all(&body).await?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let dst = tempfile::tempdir()?;
    let session = Session::new_with_opts(dst.path().into(), isolated()).await?;
    let h = session
        .add_torrent(AddTorrent::from_bytes(data), None)
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(6), async {
        while h.stats().trackers.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let counts = h.scrape_tracker().await?;
    assert_eq!(
        (counts.seeders, counts.completed, counts.leechers),
        (Some(31), Some(85), Some(12))
    );
    let t = &h.stats().trackers[0];
    assert_eq!(t.endpoint, origin);
    assert_eq!(t.counts, counts);
    assert_eq!(t.warning.as_deref(), Some("slow [redacted] [redacted]"));
    session.pause(&h).await?;
    assert!(matches!(
        h.scrape_tracker().await,
        Err(crate::ScrapeError::Inactive)
    ));
    timeout(Duration::from_secs(5), server).await???;
    session.stop().await;
    Ok(())
}

#[cfg(feature = "http-api")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrent_limits_api_round_trips_and_inactive_scrape_returns_conflict() -> anyhow::Result<()>
{
    use crate::{api::Api, http_api::HttpApi};
    use librqbit_dualstack_sockets::{BindOpts, TcpListener as DualListener};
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
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(metainfo("http://127.0.0.1:1")),
            Some(AddTorrentOptions {
                paused: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("torrent")?;
    t.wait_until_initialized().await?;
    let listener = DualListener::bind_tcp(
        (Ipv4Addr::LOCALHOST, 0).into(),
        BindOpts {
            request_dualstack: false,
            reuseport: false,
            device: None,
        },
    )?;
    let url = format!("http://{}/torrents/{}", listener.bind_addr(), t.id());
    let api = Api::new(
        session.clone(),
        None,
        #[cfg(feature = "tracing-subscriber-utils")]
        None,
    );
    let details = api.api_torrent_details(t.id().into())?;
    let full = t
        .with_metadata(|m| m.v2_info_hash())?
        .context("missing v2 hash")?;
    assert_eq!(details.v2_info_hash, Some(full.as_string()));
    let server = tokio::spawn(HttpApi::new(api, None).make_http_api_and_run(listener, None));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(4))
        .no_proxy()
        .build()?;
    let caps = serde_json::json!({"peer_limit":7,"upload_bps":12000,"download_bps":null});
    let set = client
        .post(format!("{url}/limits"))
        .json(&caps)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(set.json::<serde_json::Value>().await?, caps);
    let get = client
        .get(format!("{url}/limits"))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(get.json::<serde_json::Value>().await?, caps);
    assert_eq!(t.limits().peer_limit, 7);
    let seed = format!("{url}/seed_limits");
    let rule = serde_json::json!({"max_ratio":2.0,"max_seconds":60,"max_idle_seconds":null});
    assert_eq!(
        client
            .post(&seed)
            .json(&rule)
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?,
        rule
    );
    assert_eq!(
        client
            .get(&seed)
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?,
        rule
    );
    assert_eq!(
        client
            .post(&seed)
            .json(&serde_json::json!({"max_ratio":0}))
            .send()
            .await?
            .status()
            .as_u16(),
        422
    );
    let rule_url = format!("{}/seed_rules", url.rsplit_once('/').unwrap().0);
    let labels_url = format!("{url}/labels");
    let labels = serde_json::json!({"category":"Series","tags":["HD","TV"]});
    let policy = serde_json::json!({"categories":{"Series":{"max_seconds":120}}});
    for (path, input) in [(&labels_url, labels.clone()), (&rule_url, policy)] {
        let output = client
            .post(path)
            .json(&input)
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?;
        assert_eq!(
            client
                .get(path)
                .send()
                .await?
                .error_for_status()?
                .json::<serde_json::Value>()
                .await?,
            output
        );
    }
    assert_eq!(serde_json::to_value(t.stats().labels)?, labels);
    assert_eq!(t.seed_limits().max_ratio, Some(2.0));
    client
        .post(&seed)
        .json(&serde_json::json!({}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(t.seed_limits().max_seconds.unwrap().get(), 120);
    let invalid = serde_json::json!({"trackers":{"https://127.0.0.1/path":{"max_ratio":1.0}}});
    assert_eq!(
        client
            .post(&rule_url)
            .json(&invalid)
            .send()
            .await?
            .status()
            .as_u16(),
        422
    );
    assert_eq!(t.seed_limits().max_seconds.unwrap().get(), 120);
    let move_url = format!("{url}/move");
    assert_eq!(
        client
            .post(&move_url)
            .json(&serde_json::json!({"sub_folder":"../escape"}))
            .send()
            .await?
            .status()
            .as_u16(),
        422
    );
    client
        .post(&move_url)
        .json(&serde_json::json!({"sub_folder":"video"}))
        .send()
        .await?
        .error_for_status()?;
    client
        .post(format!("{url}/rename"))
        .json(&serde_json::json!({"file_idx":0,"relative_path":"movie"}))
        .send()
        .await?
        .error_for_status()?;
    let storage = client
        .get(format!("{url}/storage"))
        .send()
        .await?
        .error_for_status()?
        .json::<serde_json::Value>()
        .await?;
    assert_eq!(
        storage["files"][0],
        serde_json::json!(dir.path().canonicalize()?.join("video/movie"))
    );
    assert!(t.is_paused());
    assert!(!dir.path().join("test").exists());
    let pri = format!("{url}/file_priorities");
    assert_eq!(
        client
            .post(&pri)
            .json(&vec!["high", "low"])
            .send()
            .await?
            .status()
            .as_u16(),
        422
    );
    assert_eq!(
        client
            .post(&pri)
            .json(&vec!["maximum"])
            .send()
            .await?
            .error_for_status()?
            .json::<Vec<String>>()
            .await?,
        ["maximum"]
    );
    assert_eq!(
        client
            .get(&pri)
            .send()
            .await?
            .error_for_status()?
            .json::<Vec<String>>()
            .await?,
        ["maximum"]
    );
    assert_eq!(
        client
            .post(format!("{url}/scrape"))
            .send()
            .await?
            .status()
            .as_u16(),
        409
    );
    server.abort();
    session.stop().await;
    Ok(())
}

#[tokio::test]
async fn clean_resume_skips_payload_and_rechecks_same_size_replacement() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let data = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let file = data.path().join("test");
    std::fs::write(&file, b"abc")?;
    let open = || {
        Session::new_with_opts(
            data.path().into(),
            SessionOptions {
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                fastresume: true,
                disable_trackers: true,
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let torrent = session
        .add_torrent(
            AddTorrent::from_bytes(metainfo("http://127.0.0.1:1")),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("torrent")?;
    torrent.wait_until_initialized().await?;
    assert!(!torrent.resumed_without_recheck());
    assert!(torrent.stats().finished);
    let hash = torrent.info_hash();
    session.stop().await;
    drop(torrent);
    drop(session);
    let database = state.path().join("session.json");
    let mut unclean = Vec::new();
    for _ in 0..2 {
        let session = open().await?;
        let torrent = session.get(hash.into()).context("restored")?;
        torrent.wait_until_initialized().await?;
        assert!(torrent.resumed_without_recheck());
        assert!(torrent.stats().finished);
        // After restore an interrupted process must leave no clean stamp.
        unclean = std::fs::read(&database)?;
        let saved: serde_json::Value = serde_json::from_slice(&unclean)?;
        assert!(
            saved["torrents"][torrent.id().to_string()]
                .get("clean")
                .is_none()
        );
        session.stop().await;
    }
    std::fs::write(&database, unclean)?;
    let session = open().await?;
    let torrent = session
        .get(hash.into())
        .context("restored after interruption")?;
    torrent.wait_until_initialized().await?;
    assert!(!torrent.resumed_without_recheck());
    assert!(torrent.stats().finished);
    session.stop().await;
    drop(torrent);
    drop(session);

    // Changing just the bitfield must also invalidate the receipt.
    std::fs::write(state.path().join(format!("{hash:?}.bitv")), [0u8])?;
    let session = open().await?;
    let torrent = session
        .get(hash.into())
        .context("restored after bitfield damage")?;
    torrent.wait_until_initialized().await?;
    assert!(!torrent.resumed_without_recheck());
    assert!(torrent.stats().finished);
    session.stop().await;
    drop(torrent);
    drop(session);

    let different = data.path().join("other");
    std::fs::write(&different, b"xyz")?;
    std::fs::rename(different, &file)?;
    let session = open().await?;
    let torrent = session
        .get(hash.into())
        .context("restored after replacement")?;
    torrent.wait_until_initialized().await?;
    assert!(!torrent.resumed_without_recheck());
    assert_eq!(torrent.stats().progress_bytes, 0);
    session.stop().await;
    Ok(())
}
pub(crate) fn v2_pair_info() -> (Vec<u8>, librqbit_core::Id32) {
    use sha1w::{ISha256, Sha256};
    let digest = |data: &[u8]| {
        let mut h = Sha256::new();
        h.update(data);
        h.finish()
    };
    let mut info = b"d9:file treed1:ad0:d6:lengthi3e11:pieces root32:".to_vec();
    info.extend(digest(b"abc"));
    info.extend(b"ee1:bd0:d6:lengthi2e11:pieces root32:");
    info.extend(digest(b"de"));
    info.extend(b"eee12:meta versioni2e4:name4:pair12:piece lengthi65536ee");
    let hash = librqbit_core::Id32::new(digest(&info));
    (info, hash)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_aligned_files_transfer_without_padding() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let (info, hash) = v2_pair_info();
    let torrent = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    std::fs::create_dir(src.path().join("pair"))?;
    std::fs::write(src.path().join("pair/a"), b"abc")?;
    std::fs::write(src.path().join("pair/b"), b"de")?;
    let seed = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let client = Session::new_with_opts(
        dst.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let s = seed
        .add_torrent(
            AddTorrent::from_bytes(torrent.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seeder")?;
    timeout(Duration::from_secs(8), s.wait_until_completed()).await??;
    assert_eq!(s.info_hash(), hash.truncate_for_dht());
    assert_eq!(s.with_metadata(|m| m.v2_info_hash())?, Some(hash));
    let h = client
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seed.listen_addr().unwrap()]),
                incomplete_folder: Some("partial".into()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("leecher")?;
    timeout(Duration::from_secs(12), h.wait_until_completed()).await??;
    assert_eq!(std::fs::read(dst.path().join("pair/a"))?, b"abc");
    assert_eq!(std::fs::read(dst.path().join("pair/b"))?, b"de");
    assert!(!dst.path().join("pair/.pad").exists());
    assert_eq!(h.output_folder(), dst.path().join("pair"));
    assert!(!h.storage_move_failed());
    assert!(h.pending_output_folder().is_none());
    assert_eq!(h.stats().total_bytes, 5);
    assert_eq!(h.stats().progress_bytes, 5);
    assert_eq!(h.transfer_totals().downloaded_bytes, 5);
    tokio::join!(seed.stop(), client.stop());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_magnet_resolves_full_hash_and_fetches_piece_layers() -> anyhow::Result<()> {
    use sha1w::{ISha256, Sha256};
    super::test_util::setup_test_logging();
    let hash = |data: &[u8]| {
        let mut h = Sha256::new();
        h.update(data);
        h.finish()
    };
    let data = [vec![0xa5; 16384], vec![1, 2, 3]].concat();
    let layer = [hash(&data[..16384]), hash(&data[16384..])].concat();
    let root = hash(&layer);
    let mut info = b"d9:file treed4:datad0:d6:lengthi16387e11:pieces root32:".to_vec();
    info.extend(root);
    info.extend(b"eee12:meta versioni2e4:name4:data12:piece lengthi16384ee");
    let full = librqbit_core::Id32::new(hash(&info));
    let magnet = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(full.0));
    let torrent = [
        b"d4:info".as_slice(),
        &info,
        b"12:piece layersd32:",
        &root,
        b"64:",
        &layer,
        b"ee",
    ]
    .concat();
    let source = tempfile::tempdir()?;
    let dest = tempfile::tempdir()?;
    std::fs::write(source.path().join("data"), &data)?;
    let opts = || SessionOptions {
        disable_trackers: true,
        ..isolated()
    };
    let seeder = Session::new_with_opts(
        source.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            ..opts()
        },
    )
    .await?;
    let seed = seeder
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seeder")?;
    timeout(Duration::from_secs(8), seed.wait_until_completed()).await??;
    let client = Session::new_with_opts(dest.path().into(), opts()).await?;
    let h = timeout(
        Duration::from_secs(12),
        client.add_torrent(
            AddTorrent::from_url(magnet),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seeder.listen_addr().unwrap()]),
                ..Default::default()
            }),
        ),
    )
    .await??
    .into_handle()
    .context("magnet")?;
    assert_eq!(h.with_metadata(|m| m.v2_info_hash())?, Some(full));
    let saved = h.with_metadata(|m| m.torrent_bytes.clone())?;
    let envelope: librqbit_core::v2::TorrentMetaV2 = bencode::from_bytes(&saved).unwrap();
    assert_eq!(envelope.validate()?.1.info_hash, full);
    timeout(Duration::from_secs(12), h.wait_until_completed()).await??;
    assert_eq!(std::fs::read(dest.path().join("data"))?, data);
    tokio::join!(seeder.stop(), client.stop());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_hybrid_both_swarm_hashes_resolve_one_handle_after_restart() -> anyhow::Result<()> {
    use crate::SessionPersistenceConfig;
    super::test_util::setup_test_logging();
    let mut bytes = metainfo("http://127.0.0.1:1");
    let key = b"7:privatei1e";
    let at = bytes.windows(key.len()).position(|w| w == key).unwrap();
    bytes.drain(at..at + key.len());
    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    std::fs::write(src.path().join("test"), b"abc")?;
    let seed = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let s = seed
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seeder")?;
    timeout(Duration::from_secs(8), s.wait_until_completed()).await??;
    let primary = s.info_hash();
    let (parsed, metadata) = crate::TorrentMetadata::parse(bytes.clone())?;
    assert_eq!(parsed, primary);
    assert_eq!(metadata.payload_length(), 3);
    let full = s
        .with_metadata(|m| m.v2_info_hash())?
        .context("missing v2")?;
    let alternate = full.truncate_for_dht();
    assert_ne!(primary, alternate);
    assert_eq!(seed.get(alternate.into()).context("lookup")?.id(), s.id());
    let open = || {
        Session::new_with_opts(
            dst.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                disable_trackers: true,
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let magnet = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(full.0));
    let t = timeout(
        Duration::from_secs(12),
        session.add_torrent(
            AddTorrent::from_url(magnet),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seed.listen_addr().unwrap()]),
                ..Default::default()
            }),
        ),
    )
    .await??
    .into_handle()
    .context("hybrid via v2")?;
    timeout(Duration::from_secs(12), t.wait_until_completed()).await??;
    assert_eq!(t.info_hash(), alternate);
    assert_eq!(std::fs::read(dst.path().join("test"))?, b"abc");
    assert!(
        matches!(session.add_torrent(AddTorrent::from_bytes(bytes),None).await?,crate::AddTorrentResponse::AlreadyManaged(id,_) if id==t.id())
    );
    tokio::join!(session.stop(), seed.stop());
    drop(t);
    drop(session);
    let restored = open().await?;
    let t = restored
        .get(primary.into())
        .context("restored by compatibility hash")?;
    t.wait_until_initialized().await?;
    assert_eq!(t.info_hash(), alternate);
    assert!(t.stats().finished);
    restored.delete(primary.into(), false).await?;
    assert!(restored.get(alternate.into()).is_none());
    restored.stop().await;
    Ok(())
}

#[tokio::test]
async fn v2_hybrid_requires_both_content_hashes() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let src = tempfile::tempdir()?;
    std::fs::write(src.path().join("test"), b"abc")?;
    let session = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    for marker in [b"11:pieces root32:".as_slice(), b"6:pieces20:"] {
        let mut bytes = metainfo("http://127.0.0.1:1");
        let start = bytes
            .windows(marker.len())
            .position(|w| w == marker)
            .unwrap()
            + marker.len();
        bytes[start] ^= 0x01;
        let t = session
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    overwrite: true,
                    paused: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("hybrid")?;
        t.wait_until_initialized().await?;
        assert!(!t.stats().finished);
        assert_eq!(t.stats().progress_bytes, 0);
        session.delete(t.id().into(), false).await?;
    }
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn holepunch_wire_negotiates_per_peer_ids_and_excludes_private_torrents() -> anyhow::Result<()>
{
    use peer_binary_protocol::Handshake;
    use std::net::SocketAddr;
    use tokio::{io::AsyncReadExt, net::TcpStream};
    super::test_util::setup_test_logging();
    async fn frame(peer: &mut TcpStream) -> anyhow::Result<Vec<u8>> {
        timeout(Duration::from_secs(4), async {
            let len = peer.read_u32().await? as usize;
            ensure!(len <= 65536, "frame too long");
            let mut b = vec![0; len];
            peer.read_exact(&mut b).await?;
            Ok(b)
        })
        .await?
    }
    async fn connect(
        addr: SocketAddr,
        hash: librqbit_core::Id20,
        id: u8,
        private: bool,
    ) -> anyhow::Result<TcpStream> {
        let mut peer = TcpStream::connect(addr).await?;
        let mut buf = [0; 68];
        assert_eq!(
            Handshake::new(hash, librqbit_core::Id20::new([id; 20]))
                .serialize_unchecked_len(&mut buf),
            68
        );
        peer.write_all(&buf).await?;
        timeout(Duration::from_secs(4), peer.read_exact(&mut buf)).await??;
        let mut got_extension = false;
        for _ in 0..2 {
            let data = frame(&mut peer).await?;
            if data.starts_with(&[20, 0]) {
                got_extension = true;
                let needle = b"12:ut_holepunchi2e";
                assert_eq!(data.windows(needle.len()).any(|w| w == needle), !private);
            } else {
                ensure!(data[0] == 5, "expected bitfield");
            }
        }
        assert!(got_extension);
        let extension = [
            &[20u8, 0][..],
            format!("d1:md12:ut_holepunchi{id}eee").as_bytes(),
        ]
        .concat();
        peer.write_u32(u32::try_from(extension.len())?).await?;
        peer.write_all(&extension).await?;
        // The unchoke is also a barrier after processing the extension handshake.
        peer.write_all(&[0, 0, 0, 1, 2]).await?;
        assert_eq!(frame(&mut peer).await?, vec![1]);
        Ok(peer)
    }
    fn message(id: u8, kind: u8, addr: SocketAddr) -> Vec<u8> {
        [
            &[20, id, kind, 0, 127, 0, 0, 1][..],
            &addr.port().to_be_bytes(),
            &[0, 0, 0, 0],
        ]
        .concat()
    }
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("test"), b"abc")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let addr = session.listen_addr().unwrap();
    for private in [false, true] {
        let mut torrent = metainfo("http://127.0.0.1:1");
        if !private {
            let key = b"7:privatei1e";
            let offset = torrent.windows(key.len()).position(|s| s == key).unwrap();
            torrent.drain(offset..offset + key.len());
        }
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
            .context("seeder")?;
        timeout(Duration::from_secs(5), t.wait_until_completed()).await??;
        let mut a = connect(addr, t.info_hash(), 7, private).await?;
        let mut b = connect(addr, t.info_hash(), 9, private).await?;
        let request = message(2, 0, b.local_addr()?);
        a.write_u32(u32::try_from(request.len())?).await?;
        a.write_all(&request).await?;
        if private {
            assert!(
                timeout(Duration::from_millis(150), b.read_u8())
                    .await
                    .is_err()
            );
        } else {
            assert_eq!(frame(&mut a).await?, message(7, 1, b.local_addr()?));
            assert_eq!(frame(&mut b).await?, message(9, 1, a.local_addr()?));
        }
        session.delete(t.id().into(), false).await?;
    }
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_seed_announces_paused_with_nonzero_left_even_on_refresh() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let (info, _) = v2_pair_info();
    let mut torrent = metainfo(&format!("http://{}", listener.local_addr()?));
    let start = torrent.windows(6).position(|w| w == b"4:info").unwrap() + 6;
    torrent.truncate(start);
    torrent.extend(info);
    torrent.extend(b"12:piece layersdee");
    let (tx, mut seen) = mpsc::unbounded_channel();
    let server = tokio::spawn(tracker(listener, 0, tx));
    let destination = tempfile::tempdir()?;
    std::fs::create_dir(destination.path().join("pair"))?;
    std::fs::write(destination.path().join("pair/a"), b"abc")?;
    let session = Session::new_with_opts(destination.path().into(), isolated()).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                overwrite: true,
                only_files: Some(vec![0]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("partial seed")?;
    expect(&mut seen, "/unavailable", "paused", 0, 2).await?;
    expect(&mut seen, "/backup", "paused", 0, 2).await?;
    assert_eq!(handle.stats().progress_bytes, 3);
    assert_eq!(handle.stats().total_bytes, 3);
    assert!(handle.reannounce());
    // A public announce list retries its first tier on each refresh.
    expect(&mut seen, "/unavailable", "paused", 0, 2).await?;
    expect(&mut seen, "/backup", "paused", 0, 2).await?;
    // File 1 is the implicit alignment gap between the two payload files.
    session
        .update_only_files(&handle, &[0, 2].into_iter().collect())
        .await?;
    expect(&mut seen, "/unavailable", "started", 0, 2).await?;
    expect(&mut seen, "/backup", "", 0, 2).await?;
    session
        .update_only_files(&handle, &[0].into_iter().collect())
        .await?;
    expect(&mut seen, "/unavailable", "paused", 0, 2).await?;
    expect(&mut seen, "/backup", "paused", 0, 2).await?;
    session.pause(&handle).await?;
    expect(&mut seen, "/backup", "stopped", 0, 2).await?;
    assert!(!handle.reannounce());
    session.stop().await;
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_recheck_reopens_replaced_paths_and_preserves_pause_and_traffic() -> anyhow::Result<()>
{
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("test");
    std::fs::write(&file, b"abc")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let totals = crate::TransferTotals {
        uploaded_bytes: 71,
        downloaded_bytes: 24,
    };
    let h = session
        .add_torrent(
            AddTorrent::from_bytes(metainfo("http://127.0.0.1:1")),
            Some(AddTorrentOptions {
                overwrite: true,
                initial_transfer_totals: totals,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("live")?;
    timeout(Duration::from_secs(5), h.wait_until_completed()).await??;
    let piece = h
        .with_metadata(|m| m.lengths().validate_piece_index(0))?
        .unwrap();
    h.set_piece_request_queue(Some(vec![piece]))?;
    h.set_background_completion(false)?;
    let wrong = dir.path().join("wrong");
    std::fs::write(&wrong, b"bad")?;
    std::fs::rename(wrong, &file)?;
    h.force_recheck().await?;
    timeout(Duration::from_secs(5), h.wait_until_initialized()).await??;
    assert_eq!(h.stats().progress_bytes, 0);
    assert!(!h.is_paused());
    let live = h.live().context("live after verification")?;
    assert!(!live.streams.background_completion_enabled());
    let lengths = h.with_metadata(|m| *m.lengths())?;
    assert_eq!(live.streams.iter_next_pieces(&lengths).next(), Some(piece));
    drop(live);
    session.pause(&h).await?;
    std::fs::write(&file, b"abc")?;
    h.force_recheck().await?;
    timeout(Duration::from_secs(5), h.wait_until_initialized()).await??;
    assert!(h.is_paused());
    assert!(h.stats().finished);
    assert_eq!(h.transfer_totals(), totals);
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_seed_origin_allowlist_failover_and_exact_ranges() -> anyhow::Result<()> {
    use sha1w::{ISha256, Sha256};
    super::test_util::setup_test_logging();
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let origin = format!("http://{}", server.local_addr()?);
    let bad = format!("{origin}/bad/");
    let good = format!("{origin}/good/");
    let bytes = [vec![b'x'; 16384], b"abc".to_vec()].concat();
    let hash = |buf: &[u8]| {
        let mut hash = Sha256::new();
        hash.update(buf);
        hash.finish()
    };
    let layer = [hash(&bytes[..16384]), hash(&bytes[16384..])].concat();
    let root = hash(&layer);
    let torrent = [
        b"d4:infod9:file treed5:a b.cd0:d6:lengthi16387e11:pieces root32:".as_slice(),
        &root,
        b"eee12:meta versioni2e4:name5:a b.c12:piece lengthi16384ee12:piece layersd32:",
        &root,
        b"64:",
        &layer,
        format!("e8:url-listl{}:{}{}:{}ee", bad.len(), bad, good.len(), good).as_bytes(),
    ]
    .concat();
    let dir = tempfile::tempdir()?;
    let off = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let disabled = off
        .add_torrent(AddTorrent::from_bytes(torrent.clone()), None)
        .await?
        .into_handle()
        .context("web seeds off")?;
    disabled.wait_until_initialized().await?;
    assert_eq!(disabled.web_seed_count(), 0);
    assert!(
        timeout(Duration::from_millis(120), server.accept())
            .await
            .is_err()
    );
    off.stop().await;
    let data = bytes.clone();
    let mock = tokio::spawn(async move {
        let mut seen = vec![];
        for _ in 0..3 {
            let (stream, _) = server.accept().await?;
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            let path = line.split_whitespace().nth(1).context("path")?.to_owned();
            let mut range = None;
            loop {
                line.clear();
                if reader.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
                if let Some(r) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
                    range = Some(r.trim().to_owned());
                }
            }
            let range = range.context("range")?;
            let (a, b) = range.split_once('-').context("bounds")?;
            let (first, last) = (a.parse::<usize>()?, b.parse::<usize>()?);
            let body = &data[first..=last];
            let advertised = if path == "/bad/a%20b.c" {
                "1-2"
            } else {
                ensure!(path == "/good/a%20b.c", "invalid path {path:?}");
                seen.push((first, last));
                &range
            };
            reader.get_mut().write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {advertised}/16387\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await?;
            let _ = reader.get_mut().write_all(body).await;
        }
        seen.sort();
        Ok::<_, anyhow::Error>(seen)
    });
    let dest = tempfile::tempdir()?;
    let active = Session::new_with_opts(
        dest.path().into(),
        SessionOptions {
            web_seed_origins: vec![Url::parse(&origin)?],
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let handle = active
        .add_torrent(AddTorrent::from_bytes(torrent), None)
        .await?
        .into_handle()
        .context("web seeds on")?;
    assert_eq!(handle.web_seed_count(), 2);
    timeout(Duration::from_secs(10), handle.wait_until_completed()).await??;
    assert_eq!(
        timeout(Duration::from_secs(3), mock).await???,
        vec![(0, 16383), (16384, 16386)]
    );
    assert_eq!(std::fs::read(dest.path().join("a b.c"))?, bytes);
    assert_eq!(handle.transfer_totals().downloaded_bytes, 16387);
    active.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_seed_rejects_private_or_unapproved_origins_and_respects_required_encryption()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let origin = "http://127.0.0.1:1";
    for (private, encryption, allowed, expected) in [
        (true, crate::EncryptionPolicy::Preferred, origin, 0),
        (false, crate::EncryptionPolicy::Required, origin, 0),
        (
            false,
            crate::EncryptionPolicy::Preferred,
            "http://127.0.0.1:2",
            0,
        ),
        (false, crate::EncryptionPolicy::Preferred, origin, 1),
    ] {
        let dir = tempfile::tempdir()?;
        let mut torrent = metainfo(origin);
        if !private {
            let pos = torrent
                .windows(11)
                .position(|b| b == b"7:privatei1")
                .unwrap();
            torrent[pos + 10] = b'0';
        }
        torrent.pop();
        torrent.extend(format!("8:url-list{}:{origin}e", origin.len()).as_bytes());
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                web_seed_origins: vec![Url::parse(allowed)?],
                encryption,
                disable_trackers: true,
                ..isolated()
            },
        )
        .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("mirror")?;
        handle.wait_until_initialized().await?;
        assert_eq!(handle.web_seed_count(), expected);
        session.stop().await;
    }
    Ok(())
}

#[tokio::test]
async fn file_priorities_survive_pause_and_json_restart() -> anyhow::Result<()> {
    use crate::FilePriority::*;
    super::test_util::setup_test_logging();
    let dir = tempfile::tempdir()?;
    let db = tempfile::tempdir()?;
    let open = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(db.path().into()),
                }),
                disable_trackers: true,
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let t = session
        .add_torrent(AddTorrent::from_bytes(metainfo("http://127.0.0.1:1")), None)
        .await?
        .into_handle()
        .context("handle")?;
    t.wait_until_initialized().await?;
    assert_eq!(t.file_priorities(), [Normal]);
    assert!(
        session
            .update_file_priorities(&t, vec![Low, Low])
            .await
            .is_err()
    );
    session.update_file_priorities(&t, vec![High]).await?;
    session.pause(&t).await?;
    assert_eq!(t.file_priorities(), [High]);
    session.update_file_priorities(&t, vec![Maximum]).await?;
    session.unpause(&t).await?;
    let hash = t.info_hash();
    session.stop().await;
    drop(t);
    drop(session);
    let session = open().await?;
    let t = session.get(hash.into()).context("after restart")?;
    t.wait_until_initialized().await?;
    assert_eq!(t.file_priorities(), [Maximum]);
    session.stop().await;
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replace_tracker_tiers_keeps_live_peer_state_and_restores_public_override()
-> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let first = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let second = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = Url::parse(&format!("http://{}/backup", second.local_addr()?))?;
    let mut bytes = metainfo(&format!("http://{}", first.local_addr()?));
    let private = bytes.clone();
    let key = b"7:privatei1e";
    let start = bytes.windows(key.len()).position(|w| w == key).unwrap();
    bytes.drain(start..start + key.len());
    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    let a = tokio::spawn(tracker(first, 0, tx1));
    let b = tokio::spawn(tracker(second, 0, tx2));
    let folder = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let open = || {
        Session::new_with_opts(
            folder.path().into(),
            SessionOptions {
                persistence: Some(crate::SessionPersistenceConfig::Json {
                    folder: Some(state.path().into()),
                }),
                ..isolated()
            },
        )
    };
    let session = open().await?;
    let t = session
        .add_torrent(AddTorrent::from_bytes(bytes), None)
        .await?
        .into_handle()
        .context("public")?;
    expect(&mut rx1, "/unavailable", "started", 0, 3).await?;
    expect(&mut rx1, "/backup", "started", 0, 3).await?;
    let before = t.live().context("not live")?;
    assert!(matches!(
        session
            .replace_tracker_tiers(&t, Some(vec![vec![url.clone(), url.clone()]]))
            .await,
        Err(crate::TrackerEditError::Duplicate)
    ));
    let replacement = vec![vec![url]];
    session
        .replace_tracker_tiers(&t, Some(replacement.clone()))
        .await?;
    expect(&mut rx1, "/backup", "stopped", 0, 3).await?;
    expect(&mut rx2, "/backup", "started", 0, 3).await?;
    assert!(std::sync::Arc::ptr_eq(&before, &t.live().unwrap()));
    let id = t.id();
    session.stop().await;
    expect(&mut rx2, "/backup", "stopped", 0, 3).await?;
    drop(before);
    drop(t);
    drop(session);
    let session = open().await?;
    let t = session.get(id.into()).context("restored")?;
    expect(&mut rx2, "/backup", "started", 0, 3).await?;
    assert_eq!(t.tracker_tiers(), replacement);
    assert!(rx1.is_empty());
    session.replace_tracker_tiers(&t, Some(vec![])).await?;
    expect(&mut rx2, "/backup", "stopped", 0, 3).await?;
    assert!(!t.reannounce());
    session.delete(id.into(), false).await?;
    let private = session
        .add_torrent(
            AddTorrent::from_bytes(private),
            Some(AddTorrentOptions {
                overwrite: true,
                paused: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("private")?;
    assert!(matches!(
        session
            .replace_tracker_tiers(&private, Some(replacement))
            .await,
        Err(crate::TrackerEditError::Private)
    ));
    session.stop().await;
    a.abort();
    b.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_hybrid_upgrades_only_with_consent_and_matching_identity() -> anyhow::Result<()> {
    use librqbit_core::Id20;
    use peer_binary_protocol::Handshake;
    use tokio::{io::AsyncReadExt, net::TcpStream};
    super::test_util::setup_test_logging();
    let mut bytes = metainfo("http://127.0.0.1:1");
    let key = b"7:privatei1e";
    let pos = bytes.windows(key.len()).position(|v| v == key).unwrap();
    bytes.drain(pos..pos + key.len());
    let dir = tempfile::tempdir()?;
    let mock = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            encryption: crate::EncryptionPolicy::Off,
            listen: Some(ListenerOptions {
                mode: crate::ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await?;
    let t = session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![mock.local_addr()?]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("hybrid")?;
    t.wait_until_initialized().await?;
    let legacy = t.info_hash();
    let v2 = t
        .with_metadata(|m| m.v2_info_hash())?
        .context("v2")?
        .truncate_for_dht();
    assert_ne!(v2, legacy);
    let mut data = [0; 68];
    let (mut conn, _) = timeout(Duration::from_secs(5), mock.accept()).await??;
    timeout(Duration::from_secs(4), conn.read_exact(&mut data)).await??;
    let (offer, _) = Handshake::deserialize(&data)?;
    assert_eq!(offer.info_hash, legacy);
    assert_eq!(data[27] & 0x10, 0x10);
    assert!(offer.supports_v2_upgrade());
    assert_eq!(
        Handshake::new(v2, Id20::new([42; 20])).serialize_unchecked_len(&mut data),
        68
    );
    conn.write_all(&data).await?;
    // A valid upgrade reaches the peer-message phase.
    let mut header = [0; 6];
    timeout(Duration::from_secs(4), conn.read_exact(&mut header)).await??;
    assert_eq!(header[4..], [20, 0]);

    for (idx, (request, offer, expected)) in
        [(legacy, false, legacy), (legacy, true, v2), (v2, false, v2)]
            .into_iter()
            .enumerate()
    {
        let mut socket = TcpStream::connect(session.listen_addr().unwrap()).await?;
        let mut handshake = Handshake::new(request, Id20::new([u8::try_from(idx)? + 11; 20]));
        if offer {
            handshake.offer_v2_upgrade();
        }
        assert_eq!(handshake.serialize_unchecked_len(&mut data), 68);
        socket.write_all(&data).await?;
        timeout(Duration::from_secs(4), socket.read_exact(&mut data)).await??;
        let (response, _) = Handshake::deserialize(&data)?;
        assert_eq!(response.info_hash, expected);
    }
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_tracker_redirect_cannot_leave_the_announced_origin() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let redirect = format!("http://{}/unexpected", other.local_addr()?);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let data = metainfo(&format!("http://{}", listener.local_addr()?));
    let server = tokio::spawn(async move {
        for expected in ["/unavailable", "/backup", "/backup"] {
            let (socket, _) = listener.accept().await?;
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            assert!(line.starts_with(&format!("GET {expected}?")));
            loop {
                line.clear();
                if reader.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
            }
            let body = "d8:intervali3600e5:peers0:e";
            let response = if expected == "/unavailable" {
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: {redirect}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                )
            } else {
                format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
            };
            reader.get_mut().write_all(response.as_bytes()).await?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(dir.path().into(), isolated()).await?;
    let t = session
        .add_torrent(AddTorrent::from_bytes(data), None)
        .await?
        .into_handle()
        .context("torrent")?;
    timeout(Duration::from_secs(4), async {
        while t.stats().trackers.len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(
        t.stats()
            .trackers
            .iter()
            .filter(|s| s.failure.is_some())
            .count(),
        1
    );
    session.stop().await;
    timeout(Duration::from_secs(3), server).await???;
    assert!(
        timeout(Duration::from_millis(100), other.accept())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn socks_proxy_routes_tracker_and_peer_tcp_without_direct_udp_fallback() -> anyhow::Result<()>
{
    use tokio::io::AsyncReadExt;
    use tokio::net::UdpSocket;
    super::test_util::setup_test_logging();

    // Every target is a local trap. The proxy emulates both the tracker and
    // peer, without opening any connection to either destination.
    let proxy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let target = tcp.local_addr()?;
    let proxy_url = format!("socks5h://{}", proxy.local_addr()?);
    let server = tokio::spawn(async move {
        for event in [None, Some("started"), Some("stopped")] {
            let (mut socket, _) = proxy.accept().await?;
            let mut head = [0; 2];
            socket.read_exact(&mut head).await?;
            assert_eq!(head[0], 5);
            let mut methods = vec![0; usize::from(head[1])];
            socket.read_exact(&mut methods).await?;
            assert!(methods.contains(&0));
            socket.write_all(&[5, 0]).await?;
            let mut request = [0; 4];
            socket.read_exact(&mut request).await?;
            assert_eq!(&request[..3], &[5, 1, 0]);
            match request[3] {
                1 => {
                    let mut ip = [0; 4];
                    socket.read_exact(&mut ip).await?;
                    assert_eq!(ip, Ipv4Addr::LOCALHOST.octets());
                }
                3 => {
                    let mut name = vec![0; socket.read_u8().await? as usize];
                    socket.read_exact(&mut name).await?;
                    assert_eq!(&name, b"127.0.0.1");
                }
                _ => anyhow::bail!("wrong SOCKS address type"),
            }
            assert_eq!(socket.read_u16().await?, target.port());
            socket.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 1]).await?;
            let Some(event) = event else { continue };
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            assert!(line.starts_with("GET /announce?"));
            assert!(line.contains(&format!("event={event}")));
            loop {
                line.clear();
                if reader.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
            }
            let body = "d8:intervali3600e5:peers0:e";
            let response = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            reader.get_mut().write_all(response.as_bytes()).await?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            connect: Some(crate::ConnectionOptions {
                proxy_url: Some(proxy_url),
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await?;
    assert!(!session.connector.supports_holepunch());
    let (kind, _, _) = timeout(
        Duration::from_secs(3),
        session.connector.connect(target, false),
    )
    .await??;
    assert!(matches!(kind, crate::stream_connect::ConnectionKind::Socks));
    let mut data = metainfo(&format!("http://{target}"));
    let info = data.windows(6).position(|s| s == b"4:info").unwrap();
    let h = format!("http://{target}/announce");
    let u = format!("udp://{}/announce", udp.local_addr()?);
    let list = format!("d13:announce-listll{}:{u}el{}:{h}ee", u.len(), h.len());
    data.splice(..info, list.bytes());
    let t = session
        .add_torrent(AddTorrent::from_bytes(data), None)
        .await?
        .into_handle()
        .context("torrent")?;
    timeout(Duration::from_secs(4), async {
        while t.stats().trackers.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(t.stats().trackers[0].endpoint, format!("http://{target}"));
    session.stop().await;
    timeout(Duration::from_secs(3), server).await???;
    assert!(
        timeout(Duration::from_millis(100), tcp.accept())
            .await
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(100), udp.recv_from(&mut [0; 128]))
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_requester_wakes_on_partial_seed_demand_file_selection_and_late_have()
-> anyhow::Result<()> {
    use peer_binary_protocol::Handshake;
    use tokio::{io::AsyncReadExt, net::TcpStream};
    super::test_util::setup_test_logging();
    let (info, _) = v2_pair_info();
    let torrent = [
        b"d4:info".as_slice(),
        info.as_slice(),
        b"12:piece layersdee",
    ]
    .concat();
    for mode in ["priority", "selection", "have"] {
        let dir = tempfile::tempdir()?;
        std::fs::create_dir(dir.path().join("pair"))?;
        std::fs::write(dir.path().join("pair/a"), b"abc")?;
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                disable_trackers: true,
                listen: Some(ListenerOptions {
                    listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                    mode: crate::ListenerMode::TcpOnly,
                    ..Default::default()
                }),
                ..isolated()
            },
        )
        .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    only_files: (mode != "have").then_some(vec![0]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("handle")?;
        handle.wait_until_initialized().await?;
        assert_eq!(handle.stats().finished, mode != "have");
        let mut peer = TcpStream::connect(session.listen_addr().unwrap()).await?;
        let mut buf = [0; 68];
        let n = Handshake::new(handle.info_hash(), librqbit_core::Id20::new([6; 20]))
            .serialize_unchecked_len(&mut buf);
        assert_eq!(n, buf.len());
        buf[20..28].fill(0);
        peer.write_all(&buf).await?;
        timeout(Duration::from_secs(3), peer.read_exact(&mut buf)).await??;
        let mut bitfield = [0; 6];
        timeout(Duration::from_secs(3), peer.read_exact(&mut bitfield)).await??;
        assert_eq!(bitfield, [0, 0, 0, 2, 5, 128]);
        bitfield[5] = if mode == "have" { 0 } else { 64 };
        peer.write_all(&bitfield).await?;
        let mut interested = [0; 5];
        if mode == "have" {
            timeout(Duration::from_secs(2), peer.read_exact(&mut interested)).await??;
            assert_eq!(interested, [0, 0, 0, 1, 2]);
            peer.write_all(&[0, 0, 0, 1, 1]).await?;
        }
        // Make sure the requester is already idle before the state change.
        assert!(
            timeout(Duration::from_millis(150), peer.read_u8())
                .await
                .is_err()
        );
        match mode {
            "priority" => {
                let index = handle
                    .with_metadata(|m| m.lengths().validate_piece_index(1))?
                    .unwrap();
                handle.set_piece_request_queue(Some(vec![index]))?;
            }
            "selection" => session.update_only_files(&handle, &[0, 2].into()).await?,
            _ => peer.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1]).await?,
        }
        if mode != "have" {
            timeout(Duration::from_secs(2), peer.read_exact(&mut interested))
                .await
                .with_context(|| format!("delayed interest for {mode}"))??;
            assert_eq!(interested, [0, 0, 0, 1, 2]);
            peer.write_all(&[0, 0, 0, 1, 1]).await?;
        }
        let mut request = [0; 17];
        timeout(Duration::from_secs(2), peer.read_exact(&mut request))
            .await
            .with_context(|| format!("delayed request for {mode}"))??;
        assert_eq!(
            request,
            [0, 0, 0, 13, 6, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2]
        );
        peer.write_all(&[0, 0, 0, 11, 7, 0, 0, 0, 1, 0, 0, 0, 0, b'd', b'e'])
            .await?;
        timeout(Duration::from_secs(2), async {
            while handle.transfer_totals().downloaded_bytes != 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        session.stop().await;
        assert_eq!(std::fs::read(dir.path().join("pair/b"))?, b"de");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_snapshot_reports_encrypted_partial_seed_and_download_directions() -> anyhow::Result<()>
{
    let (info, _) = v2_pair_info();
    let data = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    std::fs::create_dir(src.path().join("pair"))?;
    std::fs::write(src.path().join("pair/a"), b"abc")?;
    let options = || SessionOptions {
        encryption: crate::EncryptionPolicy::Required,
        disable_trackers: true,
        ..isolated()
    };
    let server = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                mode: crate::ListenerMode::TcpOnly,
                ..Default::default()
            }),
            ..options()
        },
    )
    .await?;
    let seed = server
        .add_torrent(
            AddTorrent::from_bytes(data.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                only_files: Some(vec![0]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seed")?;
    timeout(Duration::from_secs(6), seed.wait_until_completed()).await??;
    let client = Session::new_with_opts(dst.path().into(), options()).await?;
    let download = client
        .add_torrent(
            AddTorrent::from_bytes(data),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![server.listen_addr().unwrap()]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("client")?;
    download.wait_until_initialized().await?;
    timeout(Duration::from_secs(8), async {
        loop {
            let read = |h: &crate::ManagedTorrent| {
                h.live()?
                    .per_peer_stats_snapshot(Default::default())
                    .peers
                    .into_values()
                    .next()?
                    .connection
            };
            if let (Some(incoming), Some(outgoing)) = (read(&seed), read(&download))
                && incoming.upload_bps > 0
                && outgoing.download_bps > 0
            {
                assert!(incoming.incoming && !outgoing.incoming);
                assert!(incoming.encrypted && outgoing.encrypted);
                assert_eq!(outgoing.total_pieces, 2);
                assert_eq!(outgoing.available_pieces, 1);
                assert_eq!(incoming.download_bps, 0);
                assert_eq!(outgoing.upload_bps, 0);
                assert!(!outgoing.peer_choking && !incoming.choking);
                assert!(incoming.peer_interested && outgoing.interested);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    client.stop().await;
    server.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn magnet_duplicate_private_hybrid_never_rediscovers_or_exports_saved_trackers()
-> anyhow::Result<()> {
    let trap = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let root = tempfile::tempdir()?;
    let session = Session::new_with_opts(root.path().into(), isolated()).await?;
    let data = metainfo(&format!("http://{}/private-original", trap.local_addr()?));
    let h = session
        .add_torrent(
            AddTorrent::from_bytes(data),
            Some(AddTorrentOptions {
                paused: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("managed")?;
    h.wait_until_initialized().await?;
    let id = h.with_metadata(|m| m.v2_info_hash())?.context("v2")?;
    for xt in [
        format!("urn:btih:{}", h.info_hash().as_string()),
        format!("urn:btmh:1220{}", hex::encode(id.0)),
    ] {
        let uri = format!(
            "magnet:?xt={xt}&tr=http://{}/unexpected",
            trap.local_addr()?
        );
        let response = timeout(
            Duration::from_secs(2),
            session.add_torrent(AddTorrent::from_url(uri.clone()), None),
        )
        .await??;
        assert!(matches!(response,crate::AddTorrentResponse::AlreadyManaged(n,_) if n==h.id()));
        let result = timeout(
            Duration::from_secs(2),
            session.add_torrent(
                AddTorrent::from_url(uri),
                Some(AddTorrentOptions {
                    list_only: true,
                    ..Default::default()
                }),
            ),
        )
        .await??;
        let crate::AddTorrentResponse::ListOnly(listed) = result else {
            anyhow::bail!("list only")
        };
        assert!(listed.info.info().private);
        assert!(listed.seen_peers.is_empty());
        assert_eq!(listed.info.v2.as_ref().unwrap().info_hash, id);
        assert!(!String::from_utf8_lossy(&listed.torrent_bytes).contains("private-original"));
    }
    let mut invalid = id.0;
    invalid[31] ^= 1;
    let uri = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(invalid));
    assert!(
        session
            .add_torrent(AddTorrent::from_url(uri), None)
            .await
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(120), trap.accept())
            .await
            .is_err()
    );
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn magnet_tracker_only_respects_tiers_and_retires_lookup_before_live_announce()
-> anyhow::Result<()> {
    let (info, hash) = v2_pair_info();
    let data = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    std::fs::create_dir(src.path().join("pair"))?;
    std::fs::write(src.path().join("pair/a"), b"abc")?;
    std::fs::write(src.path().join("pair/b"), b"de")?;
    let seed = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            disable_trackers: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                mode: crate::ListenerMode::TcpOnly,
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await?;
    let s = seed
        .add_torrent(
            AddTorrent::from_bytes(data),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seeder")?;
    timeout(Duration::from_secs(6), s.wait_until_completed()).await??;
    let fake = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let base = format!("http://{}", fake.local_addr()?);
    let trap = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let (tx, mut seen) = mpsc::unbounded_channel();
    let server = tokio::spawn(tracker(fake, seed.listen_addr().unwrap().port(), tx));
    let client = Session::new_with_opts(
        dst.path().into(),
        SessionOptions {
            trackers: [Url::parse(&format!("{base}/global"))?]
                .into_iter()
                .collect(),
            ..isolated()
        },
    )
    .await?;
    let uri = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash.0));
    let options = || {
        Some(AddTorrentOptions {
            paused: true,
            tracker_only_metadata: true,
            initial_peers: Some(vec![trap.local_addr().unwrap()]),
            ..Default::default()
        })
    };
    // Session defaults and explicit peers cannot substitute for missing tr.
    assert!(
        timeout(
            Duration::from_secs(2),
            client.add_torrent(AddTorrent::from_url(uri.clone()), options())
        )
        .await?
        .is_err()
    );
    let uri = format!("{uri}&tr={base}/unavailable&tr={base}/backup");
    let h = timeout(
        Duration::from_secs(10),
        client.add_torrent(AddTorrent::from_url(uri), options()),
    )
    .await??
    .into_handle()
    .context("client")?;
    expect(&mut seen, "/unavailable", "started", 0, 1).await?;
    expect(&mut seen, "/backup", "started", 0, 1).await?;
    let stopped = seen
        .try_recv()
        .context("lookup stop must be acknowledged before returning")?;
    assert_eq!(stopped.path(), "/backup");
    assert!(
        stopped
            .query_pairs()
            .any(|(key, value)| key == "event" && value == "stopped")
    );
    h.wait_until_initialized().await?;
    let tiers = h.with_metadata(|meta| {
        bencode::from_bytes::<librqbit_core::v2::TorrentMetaV2>(&meta.torrent_bytes)
            .unwrap()
            .announce_list
    })?;
    assert_eq!(tiers.len(), 2);
    assert!(tiers.iter().all(|tier| tier.len() == 1));
    assert!(
        timeout(Duration::from_millis(100), trap.accept())
            .await
            .is_err()
    );
    client.unpause(&h).await?;
    expect(&mut seen, "/unavailable", "started", 0, 5).await?;
    expect(&mut seen, "/backup", "started", 0, 5).await?;
    // A public torrent starts a new announce at tier one. A private
    // torrent would instead keep using the last working tier.
    expect(&mut seen, "/unavailable", "started", 5, 0).await?;
    expect(&mut seen, "/backup", "completed", 5, 0).await?;
    client.stop().await;
    expect(&mut seen, "/backup", "stopped", 5, 0).await?;
    seed.stop().await;
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpaused_magnet_hands_its_lookup_registration_to_the_live_announce() -> anyhow::Result<()>
{
    let (info, hash) = v2_pair_info();
    let data = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    std::fs::create_dir(src.path().join("pair"))?;
    std::fs::write(src.path().join("pair/a"), b"abc")?;
    std::fs::write(src.path().join("pair/b"), b"de")?;
    let seed = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            disable_trackers: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                mode: crate::ListenerMode::TcpOnly,
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await?;
    let s = seed
        .add_torrent(
            AddTorrent::from_bytes(data),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seeder")?;
    timeout(Duration::from_secs(6), s.wait_until_completed()).await??;
    let fake = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let base = format!("http://{}", fake.local_addr()?);
    let (tx, mut seen) = mpsc::unbounded_channel();
    let server = tokio::spawn(tracker(fake, seed.listen_addr().unwrap().port(), tx));
    let client = Session::new_with_opts(dst.path().into(), isolated()).await?;
    let uri = format!(
        "magnet:?xt=urn:btmh:1220{}&tr={base}/unavailable&tr={base}/backup",
        hex::encode(hash.0)
    );
    let started = std::time::Instant::now();
    let h = timeout(
        Duration::from_secs(10),
        client.add_torrent(
            AddTorrent::from_url(uri),
            Some(AddTorrentOptions {
                tracker_only_metadata: true,
                ..Default::default()
            }),
        ),
    )
    .await??
    .into_handle()
    .context("client")?;
    // The lookup returns without waiting on a goodbye to either tracker.
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "{:?}",
        started.elapsed()
    );
    expect(&mut seen, "/unavailable", "started", 0, 1).await?;
    expect(&mut seen, "/backup", "started", 0, 1).await?;
    // The next request is the live handle's own announce, never a stop.
    expect(&mut seen, "/unavailable", "started", 0, 5).await?;
    expect(&mut seen, "/backup", "started", 0, 5).await?;
    timeout(Duration::from_secs(6), h.wait_until_completed()).await??;
    client.stop().await;
    seed.stop().await;
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn magnet_metadata_honors_address_rules_before_connecting() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir()?;
    let trap = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let (_, hash) = v2_pair_info();
    let uri = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash.0));
    for block in [true, false] {
        let list = dir.path().join("addresses");
        std::fs::write(
            &list,
            if block {
                "blocked:127.0.0.1-127.0.0.1\n"
            } else {
                "only:127.0.0.2-127.0.0.2\n"
            },
        )?;
        let url = Url::from_file_path(&list).unwrap().to_string();
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                disable_trackers: true,
                blocklist_url: block.then_some(url.clone()),
                allowlist_url: (!block).then_some(url),
                listen: Some(ListenerOptions {
                    listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                    mode: crate::ListenerMode::TcpOnly,
                    ..Default::default()
                }),
                ..isolated()
            },
        )
        .await?;
        let plain = trap.local_addr()?;
        let mapped =
            std::net::SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), plain.port());
        let result = timeout(
            Duration::from_secs(2),
            session.add_torrent(
                AddTorrent::from_url(uri.clone()),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![plain, mapped]),
                    ..Default::default()
                }),
            ),
        )
        .await?;
        assert!(result.is_err());
        assert_eq!(
            session
                .stats
                .counters
                .blocked_outgoing
                .load(Ordering::Relaxed),
            2
        );
        assert!(
            timeout(Duration::from_millis(100), trap.accept())
                .await
                .is_err()
        );

        let _incoming = tokio::net::TcpStream::connect(session.listen_addr().unwrap()).await?;
        timeout(Duration::from_secs(2), async {
            while session
                .stats
                .counters
                .blocked_incoming
                .load(Ordering::Relaxed)
                == 0
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        session.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn magnet_metadata_obeys_peer_cap_and_stops_with_session() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let first = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let next = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let (_, hash) = v2_pair_info();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            encryption: crate::EncryptionPolicy::Off,
            disable_trackers: true,
            ..isolated()
        },
    )
    .await?;
    let lookup = |cap| {
        session.add_torrent(
            AddTorrent::from_url(format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash.0))),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![
                    first.local_addr().unwrap(),
                    next.local_addr().unwrap(),
                ]),
                peer_limit: Some(cap),
                ..Default::default()
            }),
        )
    };
    assert!(timeout(Duration::from_secs(1), lookup(0)).await?.is_err());
    let mut job = lookup(1);
    let socket = tokio::select! {
        res=timeout(Duration::from_secs(3),first.accept()) => res??.0,
        _=&mut job => anyhow::bail!("lookup ended before first peer"),
    };
    tokio::select! {
        res=timeout(Duration::from_millis(200),next.accept()) => assert!(res.is_err()),
        _=&mut job => anyhow::bail!("lookup ended while first peer active"),
    }
    drop(socket);
    let _next_socket = tokio::select! {
        res=timeout(Duration::from_secs(3),next.accept()) => res??.0,
        _=&mut job => anyhow::bail!("lookup ended before second peer"),
    };
    session.stop().await;
    assert!(timeout(Duration::from_secs(1), job).await?.is_err());
    Ok(())
}
