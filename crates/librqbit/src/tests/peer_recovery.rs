//! Peer-wire regressions using one two-block BEP 52 piece. The scripted
//! peers control which blocks are discarded, raced, or delivered late.
use anyhow::Context;
use librqbit_core::{Id20, v2::FileHasher};
use peer_binary_protocol::Handshake;
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

use super::tracker_lifecycle::isolated;
use crate::{AddTorrent, ListenerMode, ListenerOptions, ManagedTorrent, Session, SessionOptions};

const BLOCK: usize = 16384;
const HEAD: [u8; BLOCK] = [9; BLOCK];
const TAIL: &[u8] = b"end";
const WAIT: Duration = Duration::from_secs(4);

struct Download {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    dir: tempfile::TempDir,
}

impl Download {
    async fn start() -> anyhow::Result<Self> {
        let mut hasher = FileHasher::new(32768)?;
        hasher.push_block(&HEAD)?;
        hasher.push_block(TAIL)?;
        let (hash, layer) = hasher.finish().unwrap();
        assert!(layer.is_empty());
        let data = [
            b"d4:infod9:file treed4:datad0:d6:lengthi16387e11:pieces root32:".as_slice(),
            &hash,
            b"eee12:meta versioni2e4:name4:data12:piece lengthi32768ee12:piece layersdee",
        ]
        .concat();
        let dir = tempfile::tempdir()?;
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                disable_trackers: true,
                listen: Some(ListenerOptions {
                    listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                    mode: ListenerMode::TcpOnly,
                    ..Default::default()
                }),
                ..isolated()
            },
        )
        .await?;
        let handle = session
            .add_torrent(AddTorrent::from_bytes(data), None)
            .await?
            .into_handle()
            .context("downloader")?;
        timeout(WAIT, handle.wait_until_initialized()).await??;
        Ok(Self {
            session,
            handle,
            dir,
        })
    }

    async fn peer(&self, id: u8) -> anyhow::Result<TcpStream> {
        let mut socket = TcpStream::connect(self.session.listen_addr().unwrap()).await?;
        socket.set_nodelay(true)?;
        let mut handshake = [0; 68];
        let size = Handshake::new(self.handle.info_hash(), Id20::new([id; 20]))
            .serialize_unchecked_len(&mut handshake);
        assert_eq!(size, handshake.len());
        handshake[20..28].fill(0);
        socket.write_all(&handshake).await?;
        timeout(WAIT, socket.read_exact(&mut handshake)).await??;
        socket.write_all(&[0, 0, 0, 2, 5, 128]).await?;
        let mut interested = [0; 5];
        timeout(WAIT, socket.read_exact(&mut interested)).await??;
        assert_eq!(interested, [0, 0, 0, 1, 2]);
        socket.write_all(&[0, 0, 0, 1, 1]).await?;
        Ok(socket)
    }

    async fn finish(self, extra: usize) -> anyhow::Result<()> {
        timeout(WAIT, self.handle.wait_until_completed()).await??;
        assert_eq!(
            std::fs::read(self.dir.path().join("data"))?,
            [HEAD.as_slice(), TAIL].concat()
        );
        let expected = (BLOCK + TAIL.len() + extra) as u64;
        assert_eq!(self.handle.transfer_totals().downloaded_bytes, expected);
        assert_eq!(self.session.transfer_totals().downloaded_bytes, expected);
        assert_eq!(
            self.handle.stats().progress_bytes,
            (BLOCK + TAIL.len()) as u64
        );
        self.session.stop().await;
        Ok(())
    }
}

async fn expect(socket: &mut TcpStream, id: u8, offset: usize) -> anyhow::Result<()> {
    let mut frame = [0; 17];
    timeout(WAIT, socket.read_exact(&mut frame))
        .await
        .context("request or cancellation missing")??;
    assert_eq!(&frame[..9], &[0, 0, 0, 13, id, 0, 0, 0, 0]);
    assert_eq!(frame[9..13], (offset as u32).to_be_bytes());
    let len = if offset == 0 { BLOCK } else { TAIL.len() };
    assert_eq!(frame[13..], (len as u32).to_be_bytes());
    Ok(())
}

async fn send(socket: &mut TcpStream, offset: usize, bytes: &[u8]) -> anyhow::Result<()> {
    let mut frame = Vec::with_capacity(bytes.len() + 13);
    frame.extend((bytes.len() as u32 + 9).to_be_bytes());
    frame.extend([7, 0, 0, 0, 0]);
    frame.extend((offset as u32).to_be_bytes());
    frame.extend(bytes);
    socket.write_all(&frame).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn choke_releases_window_and_retries_only_missing_blocks() -> anyhow::Result<()> {
    let download = Download::start().await?;
    let mut peer = download.peer(1).await?;
    expect(&mut peer, 6, 0).await?;
    expect(&mut peer, 6, BLOCK).await?;
    send(&mut peer, 0, &HEAD).await?;
    peer.write_all(&[0, 0, 0, 1, 0]).await?;
    // In-flight data following a choke cannot be trusted to fulfill a new request.
    send(&mut peer, BLOCK, b"bad").await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    expect(&mut peer, 6, BLOCK).await?;
    send(&mut peer, BLOCK, TAIL).await?;
    download.finish(TAIL.len()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn endgame_races_blocks_cancels_loser_and_ignores_late_reply() -> anyhow::Result<()> {
    let download = Download::start().await?;
    let mut a = download.peer(2).await?;
    expect(&mut a, 6, 0).await?;
    expect(&mut a, 6, BLOCK).await?;
    let mut b = download.peer(3).await?;
    expect(&mut b, 6, 0).await?;
    expect(&mut b, 6, BLOCK).await?;
    send(&mut a, 0, &HEAD).await?;
    expect(&mut b, 8, 0).await?;
    send(&mut b, 0, &[8; BLOCK]).await?;
    send(&mut b, BLOCK, TAIL).await?;
    expect(&mut a, 8, BLOCK).await?;
    download.finish(BLOCK).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_transfers_partial_piece_to_a_new_peer() -> anyhow::Result<()> {
    let download = Download::start().await?;
    let mut a = download.peer(4).await?;
    expect(&mut a, 6, 0).await?;
    expect(&mut a, 6, BLOCK).await?;
    send(&mut a, 0, &HEAD).await?;
    a.shutdown().await?;
    timeout(WAIT, async {
        while !download
            .handle
            .live()
            .unwrap()
            .per_peer_stats_snapshot(Default::default())
            .peers
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let mut b = download.peer(5).await?;
    expect(&mut b, 6, BLOCK).await?;
    send(&mut b, BLOCK, TAIL).await?;
    download.finish(0).await
}
