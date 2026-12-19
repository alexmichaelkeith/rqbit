use std::{net::Ipv4Addr, time::Duration};

use anyhow::{Context, ensure};
use librqbit_core::constants::CHUNK_SIZE;
use sha1w::{ISha256, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{sleep, timeout},
};

use super::tracker_lifecycle::{isolated, v2_pair_info};
use crate::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, EncryptionPolicy, ListenerMode,
    ListenerOptions, PeerConnectionOptions, Session, SessionOptions,
};

async fn start_lookup_peer(listener: TcpListener) -> anyhow::Result<tokio::net::TcpStream> {
    let (mut socket, _) = listener.accept().await?;
    let mut handshake = [0; 68];
    socket.read_exact(&mut handshake).await?;
    handshake[48..].fill(42);
    socket.write_all(&handshake).await?;
    let size = socket.read_u32().await?;
    ensure!(size < 4096, "unexpected frame");
    let mut body = vec![0; size as usize];
    socket.read_exact(&mut body).await?;
    assert!(body.starts_with(&[20, 0]));
    let extension = b"\x14\x00d1:md11:ut_metadatai9ee13:metadata_sizei1ee";
    socket.write_u32(u32::try_from(extension.len())?).await?;
    socket.write_all(extension).await?;
    let size = socket.read_u32().await?;
    ensure!(size < 4096, "unexpected request");
    body.resize(size as usize, 0);
    socket.read_exact(&mut body).await?;
    assert!(body.starts_with(&[20, 9]));
    Ok(socket)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn magnet_metadata_reject_and_keepalives_release_only_slot_for_large_v2_peer()
-> anyhow::Result<()> {
    let (mut info, _) = v2_pair_info();
    let cut = info
        .windows(15)
        .position(|a| a == b"12:piece length")
        .context("piece length")?;
    let extra = 18 * CHUNK_SIZE as usize;
    let mut padding = format!("7:padding{extra}:").into_bytes();
    padding.resize(padding.len() + extra, b'x');
    info.splice(cut..cut, padding);
    let mut digest = Sha256::new();
    digest.update(&info);
    let hash = digest.finish();
    let torrent = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    std::fs::create_dir(src.path().join("pair"))?;
    std::fs::write(src.path().join("pair/a"), b"abc")?;
    std::fs::write(src.path().join("pair/b"), b"de")?;
    let options = || SessionOptions {
        disable_trackers: true,
        encryption: EncryptionPolicy::Off,
        ..isolated()
    };
    let seed = Session::new_with_opts(
        src.path().into(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                mode: ListenerMode::TcpOnly,
                ..Default::default()
            }),
            ..options()
        },
    )
    .await?;
    let handle = seed
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seed")?;
    timeout(Duration::from_secs(5), handle.wait_until_completed()).await??;
    let client = Session::new_with_opts(dst.path().into(), options()).await?;
    let first = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let second = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let job = client.add_torrent(
        AddTorrent::from_url(format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash))),
        Some(AddTorrentOptions {
            peer_limit: Some(1),
            list_only: true,
            initial_peers: Some(vec![
                first.local_addr()?,
                second.local_addr()?,
                seed.listen_addr().unwrap(),
            ]),
            peer_opts: Some(PeerConnectionOptions {
                read_write_timeout: Some(Duration::from_secs(2)),
                ..Default::default()
            }),
            ..Default::default()
        }),
    );
    let peers = async {
        let mut reject = start_lookup_peer(first).await?;
        let mut body = b"\x14\x00d8:msg_typei2e5:piecei0ee".to_vec();
        body[1] = peer_binary_protocol::MY_EXTENDED_UT_METADATA;
        reject.write_u32(u32::try_from(body.len())?).await?;
        reject.write_all(&body).await?;
        // The next connection needs the slot before the first read timeout.
        let mut idle = timeout(Duration::from_secs(1), start_lookup_peer(second)).await??;
        loop {
            sleep(Duration::from_millis(100)).await;
            if idle.write_u32(0).await.is_err() {
                break;
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let (result, ()) = timeout(Duration::from_secs(8), async {
        tokio::try_join!(job, peers)
    })
    .await??;
    let AddTorrentResponse::ListOnly(listed) = result else {
        anyhow::bail!("expected list only")
    };
    assert_eq!(listed.info.v2.as_ref().unwrap().info_hash.0, hash);
    let (_, parsed) = crate::TorrentMetadata::parse(listed.torrent_bytes)?;
    assert_eq!(parsed.info_bytes.as_ref(), info);
    tokio::join!(client.stop(), seed.stop());
    Ok(())
}
