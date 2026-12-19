//! Reproducible loopback comparison. Copy this integration test unchanged to
//! a baseline checkout. Run with cargo test -p librqbit --test loopback_swarm
//! -- --ignored --nocapture. No discovery, internet or wall-clock assertions.
use std::{
    net::Ipv4Addr,
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use librqbit::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions,
};
use sha1w::{ISha1, ISha256, Sha1, Sha256};
use tokio::time::timeout;

const PIECES: usize = 512;
const BLOCK: usize = 16 * 1024;
const CLIENTS: usize = 2;
const SEEDS: usize = 3;

fn fixture() -> (Vec<u8>, Vec<u8>) {
    // BEP 52 hybrid with a complete binary tree. Each piece is exactly one block.
    let data: Vec<u8> = (0..PIECES * BLOCK)
        .map(|i| ((i * 31 + i / BLOCK) % 251) as u8)
        .collect();
    let mut compatibility = Vec::new();
    let mut layer = Vec::new();
    for block in data.chunks_exact(BLOCK) {
        let mut digest = Sha1::new();
        digest.update(block);
        compatibility.extend(digest.finish());
        let mut digest = Sha256::new();
        digest.update(block);
        layer.extend(digest.finish());
    }
    let mut level = layer.clone();
    while level.len() > 32 {
        level = level
            .chunks_exact(64)
            .flat_map(|pair| {
                let mut hash = Sha256::new();
                hash.update(pair);
                hash.finish()
            })
            .collect();
    }
    let len = data.len();
    let mut torrent =
        format!("d4:infod9:file treed5:swarmd0:d6:lengthi{len}e11:pieces root32:").into_bytes();
    torrent.extend(&level);
    torrent.extend(
        format!(
            "eee6:lengthi{len}e12:meta versioni2e4:name5:swarm12:piece lengthi{BLOCK}e6:pieces{}:",
            compatibility.len()
        )
        .as_bytes(),
    );
    torrent.extend(compatibility);
    torrent.extend(b"e12:piece layersd32:");
    torrent.extend(level);
    torrent.extend(format!("{}:", layer.len()).as_bytes());
    torrent.extend(layer);
    torrent.extend(b"ee");
    (data, torrent)
}

fn options(listen: bool) -> SessionOptions {
    #[cfg(feature = "rust-tls-no-provider")]
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    SessionOptions {
        dht: None,
        disable_trackers: true,
        disable_local_service_discovery: true,
        listen: listen.then(|| ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual loopback timing comparison"]
async fn loopback_swarm_completion() -> anyhow::Result<()> {
    timeout(Duration::from_secs(120), async {
        eprintln!(
            "loopback swarm listener default {:?}",
            ListenerOptions::default().mode
        );
        let (data, torrent) = fixture();
        let root = tempfile::tempdir()?;
        let mut seeds = Vec::new();
        for i in 0..SEEDS {
            let dir = root.path().join(format!("seed-{i}"));
            std::fs::create_dir(&dir)?;
            std::fs::write(dir.join("swarm"), &data)?;
            let seed = Session::new_with_opts(dir, options(true)).await?;
            let handle = seed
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
            handle.wait_until_initialized().await?;
            ensure!(handle.stats().finished, "bad seed");
            seeds.push(seed);
        }
        let mut durations = vec![];
        let mut sessions = Vec::new();
        for round in 0..3 {
            let mut clients = Vec::new();
            for i in 0..CLIENTS {
                let dir = root.path().join(format!("download-{round}-{i}"));
                std::fs::create_dir(&dir)?;
                let session = Session::new_with_opts(dir.clone(), options(false)).await?;
                let handle = session
                    .add_torrent(
                        AddTorrent::from_bytes(torrent.clone()),
                        Some(AddTorrentOptions {
                            paused: true,
                            initial_peers: Some(
                                seeds.iter().map(|s| s.listen_addr().unwrap()).collect(),
                            ),
                            ..Default::default()
                        }),
                    )
                    .await?
                    .into_handle()
                    .context("client")?;
                handle.wait_until_initialized().await?;
                ensure!(!handle.stats().finished);
                clients.push((session, handle, dir));
            }
            let started = Instant::now();
            for (session, handle, _) in &clients {
                session.unpause(handle).await?;
            }
            for (_, handle, _) in &clients {
                handle.wait_until_completed().await?;
            }
            let elapsed = started.elapsed();
            durations.push(elapsed);
            for (session, handle, dir) in clients {
                ensure!(
                    std::fs::read(dir.join("swarm"))? == data,
                    "download differed from source"
                );
                session.pause(&handle).await?;
                sessions.push(session);
            }
            eprintln!(
                "loopback swarm round {} took {} ms",
                round + 1,
                elapsed.as_millis()
            );
        }
        durations.sort_unstable();
        eprintln!(
            "loopback swarm median {} ms for {} bytes, {SEEDS} seeds and {CLIENTS} clients",
            durations[1].as_millis(),
            data.len() * CLIENTS
        );
        sessions.extend(seeds);
        futures::future::join_all(sessions.iter().map(|s| s.stop())).await;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
