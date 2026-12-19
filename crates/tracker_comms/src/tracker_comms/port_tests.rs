use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
    sync::mpsc,
    time::{advance, timeout},
};
use tokio_util::sync::CancellationToken;

#[tokio::test(start_paused = true)]
async fn changed_ports_obey_minimum_and_coalesce_to_latest_value() {
    let (tx, mut rx) = watch::channel(Some(41000));
    let last = Instant::now();
    tx.send_replace(Some(41001));
    {
        let wait = TrackerComms::sleep_until_interval_or_port_change(
            &mut rx,
            Duration::from_secs(3600),
            Some(last),
            Duration::from_secs(12),
        );
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
        advance(Duration::from_secs(5)).await;
        tx.send_replace(Some(41002));
        assert!(futures::poll!(wait.as_mut()).is_pending());
        advance(Duration::from_secs(7)).await;
        wait.await;
    }
    assert_eq!(TrackerComms::announce_port_from(&mut rx), 41002);
    assert!(
        !rx.has_changed().unwrap(),
        "the announced update must be consumed"
    );

    drop(tx);
    let wait = TrackerComms::sleep_until_interval_or_port_change(
        &mut rx,
        Duration::from_secs(60),
        Some(Instant::now()),
        Duration::ZERO,
    );
    tokio::pin!(wait);
    assert!(futures::poll!(wait.as_mut()).is_pending());
    advance(Duration::from_secs(59)).await;
    assert!(futures::poll!(wait.as_mut()).is_pending());
    advance(Duration::from_secs(1)).await;
    wait.await;
}

async fn drive_tracker(
    url: Url,
    port_rx: watch::Receiver<Option<u16>>,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    // The test binary must also work when a parent selects provider-free TLS.
    // This does not choose a provider for users of tracker-comms.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let udp = UdpTrackerClient::new(cancel, None).await.unwrap();
    let mut peers = TrackerComms::start_with_options(
        "0000000000000000000000000000000000000000".parse().unwrap(),
        "1111111111111111111111111111111111111111".parse().unwrap(),
        [url].into_iter().collect(),
        Box::new(()),
        None,
        port_rx,
        reqwest::Client::builder().no_proxy().build().unwrap(),
        udp,
        None,
    )
    .unwrap();
    tokio::spawn(async move { while peers.next().await.is_some() {} })
}

#[tokio::test]
async fn http_monitor_reannounces_latest_port_and_honors_tracker_minimum() {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let url = Url::parse(&format!(
        "http://{}/announce",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 1024];
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let n = socket.read(&mut buffer).await.unwrap();
                if n == 0 {
                    return;
                }
                request.extend_from_slice(&buffer[..n]);
            }
            let request = std::str::from_utf8(&request).unwrap();
            let target = request.split_whitespace().nth(1).unwrap();
            let parsed = Url::parse(&format!("http://localhost{target}")).unwrap();
            let port: u16 = parsed
                .query_pairs()
                .find(|(key, _)| key == "port")
                .unwrap()
                .1
                .parse()
                .unwrap();
            seen_tx.send((port, Instant::now())).unwrap();
            let body = b"d8:intervali3600e12:min intervali6e5:peers0:e";
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(body).await.unwrap();
        }
    });
    let cancel = CancellationToken::new();
    let (tx, rx) = watch::channel(Some(41000));
    let monitor = drive_tracker(url, rx, cancel.clone()).await;
    let first = timeout(Duration::from_secs(5), seen_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.0, 41000);
    tx.send_replace(Some(41001));
    tx.send_replace(Some(41002));
    assert!(
        timeout(Duration::from_secs(5), seen_rx.recv())
            .await
            .is_err()
    );
    let second = timeout(Duration::from_secs(4), seen_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.0, 41002);
    assert!(second.1.duration_since(first.1) >= Duration::from_millis(5800));
    assert!(
        timeout(Duration::from_millis(150), seen_rx.recv())
            .await
            .is_err()
    );
    cancel.cancel();
    monitor.abort();
    server.abort();
    let _ = monitor.await;
    let _ = server.await;
}

#[tokio::test]
async fn udp_monitor_reannounces_latest_port_on_the_wire() {
    let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let url = Url::parse(&format!("udp://{}/announce", socket.local_addr().unwrap())).unwrap();
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let mut buffer = [0u8; 1024];
        loop {
            let (n, addr) = socket.recv_from(&mut buffer).await.unwrap();
            let action = u32::from_be_bytes(buffer[8..12].try_into().unwrap());
            let mut response = Vec::new();
            response.extend_from_slice(&buffer[8..16]); // action and transaction ID
            match action {
                0 => response.extend_from_slice(&42u64.to_be_bytes()),
                1 => {
                    assert_eq!(&buffer[98..n], b"\x02\x09/announce");
                    seen_tx
                        .send(u16::from_be_bytes(buffer[96..98].try_into().unwrap()))
                        .unwrap();
                    response.extend_from_slice(&3600u32.to_be_bytes());
                    response.extend_from_slice(&[0; 8]);
                }
                _ => panic!("unexpected tracker action"),
            }
            socket.send_to(&response, addr).await.unwrap();
        }
    });
    let cancel = CancellationToken::new();
    let (tx, rx) = watch::channel(Some(41000));
    let monitor = drive_tracker(url, rx, cancel.clone()).await;
    assert_eq!(
        timeout(Duration::from_secs(5), seen_rx.recv())
            .await
            .unwrap(),
        Some(41000)
    );
    tx.send_replace(Some(41001));
    tx.send_replace(Some(41002));
    assert_eq!(
        timeout(Duration::from_secs(8), seen_rx.recv())
            .await
            .unwrap(),
        Some(41002)
    );
    assert!(
        timeout(Duration::from_millis(150), seen_rx.recv())
            .await
            .is_err()
    );
    cancel.cancel();
    monitor.abort();
    server.abort();
    let _ = monitor.await;
    let _ = server.await;
}

#[tokio::test]
async fn udp_lifecycle_reports_real_traffic_and_verified_left_only_once() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use tracker_comms_udp::{EVENT_COMPLETED, EVENT_NONE, EVENT_STARTED, EVENT_STOPPED};

    struct Stats(Arc<AtomicU64>);
    impl TorrentStatsProvider for Stats {
        fn get(&self) -> TrackerCommsStats {
            TrackerCommsStats {
                uploaded_bytes: 712,
                downloaded_bytes: 451,
                total_bytes: 400,
                have_bytes: Some(self.0.load(Ordering::Relaxed)),
                torrent_state: TrackerCommsStatsState::Live,
            }
        }
    }
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let target = format!(
        "/path%2Fpart/announce?group=a+b&padding={}",
        "x".repeat(500)
    );
    let url = Url::parse(&format!(
        "udp://{}{target}#unused",
        socket.local_addr().unwrap()
    ))
    .unwrap();
    let (seen, mut rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let mut bytes = [0; 1024];
        loop {
            let (n, addr) = socket.recv_from(&mut bytes).await.unwrap();
            let mut response = bytes[8..16].to_vec();
            match u32::from_be_bytes(bytes[8..12].try_into().unwrap()) {
                0 => {
                    assert_eq!(n, 16);
                    response.extend_from_slice(&42u64.to_be_bytes());
                }
                1 => {
                    let mut tail = &bytes[98..n];
                    for chunk in target.as_bytes().chunks(255) {
                        assert_eq!(tail[..2], [2, chunk.len() as u8]);
                        assert_eq!(&tail[2..chunk.len() + 2], chunk);
                        tail = &tail[chunk.len() + 2..];
                    }
                    assert!(tail.is_empty());
                    let value = |i| u64::from_be_bytes(bytes[i..i + 8].try_into().unwrap());
                    let event = u32::from_be_bytes(bytes[80..84].try_into().unwrap());
                    seen.send((event, value(56), value(64), value(72))).unwrap();
                    response.extend_from_slice(&5u32.to_be_bytes());
                    response.extend_from_slice(&[0; 8]);
                }
                2 => {
                    assert_eq!(n, 36);
                    assert_eq!(bytes[16..36], [0; 20]);
                    for count in [13u32, 151, 23] {
                        response.extend_from_slice(&count.to_be_bytes());
                    }
                }
                _ => panic!("unexpected tracker action"),
            }
            socket.send_to(&response, addr).await.unwrap();
        }
    });
    let cancel = CancellationToken::new();
    let have = Arc::new(AtomicU64::new(340));
    let comms = Arc::new(TrackerComms::new(
        Id20::new([0; 20]),
        Id20::new([1; 20]),
        Box::new(Stats(have.clone())),
        Some(Duration::from_millis(100)),
        watch::channel(Some(41000)).1,
        reqwest::Client::builder().no_proxy().build().unwrap(),
        UdpTrackerClient::new(cancel.clone(), None).await.unwrap(),
        None,
    ));
    let (_peers, handle) = comms
        .start_tiers(vec![vec![url]], true, cancel.child_token())
        .unwrap();
    timeout(Duration::from_secs(5), async {
        assert_eq!(rx.recv().await, Some((EVENT_STARTED, 451, 60, 712)));
        have.store(400, Ordering::Relaxed);
        handle.completed();
        assert_eq!(rx.recv().await, Some((EVENT_COMPLETED, 451, 0, 712)));
        handle.completed();
        assert_eq!(rx.recv().await, Some((EVENT_NONE, 451, 0, 712)));
        let counts = handle.scrape.scrape().await.unwrap();
        assert_eq!(
            (counts.seeders, counts.completed, counts.leechers),
            (Some(13), Some(151), Some(23))
        );
        handle.stop().await;
        assert_eq!(rx.recv().await, Some((EVENT_STOPPED, 451, 0, 712)));
    })
    .await
    .unwrap();
    cancel.cancel();
    server.abort();
}

#[tokio::test]
async fn stop_during_unresponsive_announce_has_a_deadline() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let url = Url::parse(&format!(
        "http://{}/announce",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let cancel = CancellationToken::new();
    let comms = Arc::new(TrackerComms::new(
        Id20::new([0; 20]),
        Id20::new([1; 20]),
        Box::new(()),
        None,
        watch::channel(Some(41000)).1,
        reqwest::Client::builder().no_proxy().build().unwrap(),
        UdpTrackerClient::new(cancel.clone(), None).await.unwrap(),
        None,
    ));
    let (_peers, handle) = comms
        .start_tiers(vec![vec![url]], true, cancel.child_token())
        .unwrap();
    let listener = &listener;
    let read_event = |expected: &'static str| async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buf = [0; 1024];
        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
            let n = socket.read(&mut buf).await.unwrap();
            assert_ne!(n, 0);
            request.extend_from_slice(&buf[..n]);
        }
        assert!(std::str::from_utf8(&request).unwrap().contains(expected));
        socket
    };
    let _started = timeout(Duration::from_secs(3), read_event("event=started"))
        .await
        .unwrap();
    let _stopped = timeout(Duration::from_secs(3), async {
        let (_, socket) = tokio::join!(handle.stop(), read_event("event=stopped"));
        socket
    })
    .await
    .unwrap();
    cancel.cancel();
}

#[test]
fn tracker_messages_redact_overlapping_encoded_fields_before_truncation() {
    let url = Url::parse(
        "http://user:example%2Bvalue@localhost/path%2Bkey/announce?x=foo&y=foobar&z=one%26two",
    )
    .unwrap();
    let message_text =
        "user example+value example%2Bvalue path+key path%2Bkey foobar one%26two one&two";
    assert_eq!(message(&url, message_text), ["[redacted]"; 8].join(" "));
    let long = format!("{}foobar", "X".repeat(510));
    assert!(!message(&url, &long).contains("fo"));
}

#[tokio::test]
async fn tracker_switch_scopes_opaque_id_and_retires_previous_registration() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let base = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let (seen, mut rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let first = b"d8:intervali3600e5:peers0:10:tracker id3:a&+e";
        let refused = b"d14:failure reason4:busye";
        let backup = b"d8:intervali3600e5:peers0:10:tracker id2:bBe";
        let regular = b"d8:intervali3600e5:peers0:e";
        for body in [first.as_slice(), refused, backup, regular, regular, regular] {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buffer).await?;
                anyhow::ensure!(n > 0);
                request.extend_from_slice(&buffer[..n]);
            }
            let target = std::str::from_utf8(&request)?
                .split_whitespace()
                .nth(1)
                .unwrap();
            let url = Url::parse(&format!("http://localhost{target}"))?;
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(header.as_bytes()).await?;
            socket.write_all(body).await?;
            seen.send(url)?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let cancel = CancellationToken::new();
    let comms = Arc::new(TrackerComms::new(
        Id20::new([0; 20]),
        Id20::new([1; 20]),
        Box::new(()),
        None,
        watch::channel(Some(41000)).1,
        reqwest::Client::builder().no_proxy().build()?,
        UdpTrackerClient::new(cancel.clone(), None).await?,
        None,
    ));
    let (_peers, handle) = comms
        .start_tiers(
            vec![vec![base.join("primary")?], vec![base.join("backup")?]],
            true,
            cancel.child_token(),
        )
        .unwrap();
    let mut handle = Some(handle);
    for (index, (path, event, id)) in [
        ("/primary", Some("started"), None),
        ("/primary", None, Some("a&+")),
        ("/backup", Some("started"), None),
        ("/primary", Some("stopped"), Some("a&+")),
        ("/backup", None, Some("bB")),
        ("/backup", Some("stopped"), Some("bB")),
    ]
    .into_iter()
    .enumerate()
    {
        let url = timeout(Duration::from_secs(4), rx.recv())
            .await?
            .context("fake tracker ended")?;
        let fields = url
            .query_pairs()
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(url.path(), path);
        assert_eq!(fields.get("event").map(|s| s.as_ref()), event);
        assert_eq!(fields.get("trackerid").map(|s| s.as_ref()), id);
        match index {
            0 | 3 => handle.as_ref().unwrap().reannounce(),
            4 => handle.take().unwrap().stop().await,
            _ => {}
        }
    }
    server.await??;
    cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn tracker_response_limit_applies_to_fixed_and_chunked_bodies() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        for chunked in [false, true] {
            let (mut socket, _) = listener.accept().await?;
            let mut buf = [0; 1024];
            let _ = socket.read(&mut buf).await?;
            let len = MAX_TRACKER_BYTES + 1;
            let header = if chunked {
                format!("Transfer-Encoding: chunked\r\n\r\n{len:x}\r\n")
            } else {
                format!("Content-Length: {len}\r\n\r\n")
            };
            socket
                .write_all(format!("HTTP/1.1 200 OK\r\nConnection: close\r\n{header}").as_bytes())
                .await?;
            if chunked {
                socket.write_all(&vec![0; len]).await?;
                let _ = socket.write_all(b"\r\n0\r\n\r\n").await;
            }
        }
        Ok::<_, anyhow::Error>(())
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(4))
        .build()?;
    for _ in 0..2 {
        let response = client.get(format!("http://{addr}/announce")).send().await?;
        assert_eq!(
            read_body(response).await.unwrap_err().to_string(),
            "tracker response is too large"
        );
    }
    server.await??;
    Ok(())
}

#[tokio::test]
async fn dual_stack_udp_announce_and_scrape_tolerate_a_silent_ipv4_route() -> anyhow::Result<()> {
    use librqbit_core::dns::ResolveFuture;
    use std::net::{Ipv4Addr, Ipv6Addr};

    struct Loopback([SocketAddr; 2]);
    impl HostResolver for Loopback {
        fn resolve<'a>(&'a self, host: &'a str, _port: u16) -> ResolveFuture<'a> {
            assert_eq!(host, "tracker.invalid");
            Box::pin(async { Ok(self.0.to_vec()) })
        }
    }
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await?;
    let resolver = Arc::new(Loopback([silent.local_addr()?, tracker.local_addr()?]));
    let cancel = CancellationToken::new();
    let comms = Arc::new(TrackerComms::new(
        Id20::new([1; 20]),
        Id20::new([2; 20]),
        Box::new(()),
        None,
        watch::channel(Some(41000)).1,
        reqwest::Client::builder().no_proxy().build()?,
        UdpTrackerClient::new(cancel.clone(), None).await?,
        Some(resolver),
    ));
    let url = Url::parse("udp://tracker.invalid:6969/announce")?;
    let (mut peers, handle) = comms
        .start_tiers(vec![vec![url]], true, cancel.child_token())
        .unwrap();
    let server = async {
        let mut buf = [0; 1024];
        for action in [0u32, 1, 2, 1] {
            let (_, client) = tracker.recv_from(&mut buf).await?;
            assert_eq!(buf[8..12], action.to_be_bytes());
            let mut reply = buf[8..16].to_vec();
            match action {
                0 => reply.extend(99u64.to_be_bytes()),
                1 => {
                    reply.extend(600u32.to_be_bytes());
                    reply.extend([0; 8]);
                    reply.extend(Ipv6Addr::LOCALHOST.octets());
                    reply.extend(6200u16.to_be_bytes());
                }
                2 => {
                    for count in [7u32, 9, 3] {
                        reply.extend(count.to_be_bytes());
                    }
                }
                _ => unreachable!(),
            }
            tracker.send_to(&reply, client).await?;
        }
        assert_eq!(buf[80..84], tracker_comms_udp::EVENT_STOPPED.to_be_bytes());
        Ok::<_, anyhow::Error>(())
    };
    let client = async {
        assert_eq!(peers.next().await, Some((Ipv6Addr::LOCALHOST, 6200).into()));
        let counts = handle.scrape.scrape().await?;
        assert_eq!(counts.seeders, Some(7));
        assert_eq!(counts.completed, Some(9));
        assert_eq!(counts.leechers, Some(3));
        handle.stop().await;
        Ok::<_, anyhow::Error>(())
    };
    timeout(Duration::from_secs(4), async {
        tokio::try_join!(server, client)
    })
    .await??;
    cancel.cancel();
    Ok(())
}
