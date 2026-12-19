//! Exercise the real CLI, its runtime and signal handler. Nothing leaves loopback.
use std::{net::Ipv4Addr, process::Stdio, time::Duration};

use anyhow::{Context, ensure};
use librqbit::{
    CreateTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions, TorrentFormat,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::Command,
    time::timeout,
};

async fn announce(
    listener: &TcpListener,
    event: &str,
    downloaded: u8,
    seed: Option<u16>,
) -> anyhow::Result<()> {
    let (stream, _) = timeout(Duration::from_secs(12), listener.accept()).await??;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let target = line.split_whitespace().nth(1).context("tracker request")?;
    let url = url::Url::parse(&format!("http://localhost{target}"))?;
    let fields = url
        .query_pairs()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(fields["event"], event);
    assert_eq!(fields["downloaded"], downloaded.to_string());
    assert_eq!(fields["left"], (3 - downloaded).to_string());
    loop {
        line.clear();
        ensure!(reader.read_line(&mut line).await? != 0, "early disconnect");
        if line == "\r\n" {
            break;
        }
    }
    let mut body = b"d8:intervali3600e5:peers".to_vec();
    if let Some(port) = seed {
        body.extend(b"6:");
        body.extend(Ipv4Addr::LOCALHOST.octets());
        body.extend(port.to_be_bytes());
    } else {
        body.extend(b"0:");
    }
    body.push(b'e');
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    reader.get_mut().write_all(header.as_bytes()).await?;
    reader.get_mut().write_all(&body).await?;
    Ok(())
}

async fn exercise_cli(finish: bool) -> anyhow::Result<()> {
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let source = tempfile::tempdir()?;
    let dest = tempfile::tempdir()?;
    let path = source.path().join("sample");
    std::fs::write(&path, b"abc")?;
    let session = Session::new_with_opts(
        source.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                mode: ListenerMode::TcpOnly,
                ..Default::default()
            }),
            disable_trackers: true,
            dht: None,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let (meta, seed) = session
        .create_and_serve_torrent_with_format(
            &path,
            CreateTorrentOptions {
                trackers: vec![format!("http://{}/announce", tracker.local_addr()?)],
                ..Default::default()
            },
            Some(TorrentFormat::V2),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    timeout(Duration::from_secs(5), seed.wait_until_completed()).await??;
    let file = source.path().join("sample.torrent");
    std::fs::write(&file, meta.as_bytes()?)?;
    let mut cli = Command::new(env!("CARGO_BIN_EXE_rqbit"));
    cli.env_clear()
        .current_dir(dest.path())
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .args([
            "--disable-dht",
            "--disable-lsd",
            "--disable-upnp-port-forward",
            "--listen-ip",
            "127.0.0.1",
            "download",
            "--disable-http-api",
            "--output-folder",
        ])
        .arg(dest.path());
    if finish {
        cli.arg("--exit-on-finish");
    }
    let mut child = cli.arg(file).spawn()?;
    announce(
        &tracker,
        "started",
        0,
        finish.then(|| session.listen_addr().unwrap().port()),
    )
    .await?;
    if finish {
        announce(&tracker, "completed", 3, None).await?;
    } else {
        #[cfg(unix)]
        {
            let pid = child.id().context("CLI exited before signal")?.try_into()?;
            // SAFETY: The child is still owned here and has not been reaped.
            ensure!(
                unsafe { libc::kill(pid, libc::SIGTERM) } == 0,
                "failed to signal test child"
            );
        }
    }
    announce(&tracker, "stopped", if finish { 3 } else { 0 }, None).await?;
    assert!(
        timeout(Duration::from_secs(6), child.wait())
            .await??
            .success()
    );
    if finish {
        assert_eq!(std::fs::read(dest.path().join("sample"))?, b"abc");
    }
    session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_exit_on_finish_sends_completed_then_stopped() -> anyhow::Result<()> {
    exercise_cli(true).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_sigterm_sends_stopped_before_tearing_down_runtime() -> anyhow::Result<()> {
    exercise_cli(false).await
}
