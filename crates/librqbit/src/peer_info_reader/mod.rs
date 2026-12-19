use std::{net::SocketAddr, sync::Arc, time::Duration};

mod layers;
use bencode::from_bytes;
use buffers::{ByteBuf, ByteBufOwned};
use bytes::Bytes;
use librqbit_core::Id32;
use librqbit_core::{
    constants::CHUNK_SIZE,
    hash_id::Id20,
    lengths::{ChunkInfo, last_element_size},
    torrent_metainfo::TorrentMetaV1Info,
};
use parking_lot::{Mutex, RwLock};
use peer_binary_protocol::hashes::HashMessage;
use peer_binary_protocol::{
    Handshake, Message,
    extended::{
        ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
    },
};
use sha1w::{ISha1, Sha1};
use tokio::sync::{Notify, mpsc::UnboundedSender};
use tracing::trace;

use crate::{
    peer_connection::{
        PeerConnection, PeerConnectionHandler, PeerConnectionOptions, WriterRequest,
    },
    spawn_utils::BlockingSpawner,
    stream_connect::{ConnectionKind, StreamConnector},
};

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_metainfo_from_peer(
    addr: SocketAddr,
    peer_id: Id20,
    info_hash: Id20,
    expected_v2: Option<Id32>,
    peer_connection_options: Option<PeerConnectionOptions>,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
) -> anyhow::Result<TorrentAndInfoBytes> {
    let (result_tx, result_rx) = tokio::sync::oneshot::channel::<TorrentAndInfoBytes>();
    let (writer_tx, writer_rx) = tokio::sync::mpsc::unbounded_channel::<WriterRequest>();
    let progress = Arc::new(Notify::new());
    let idle = peer_connection_options
        .and_then(|opts| opts.read_write_timeout)
        .unwrap_or(Duration::from_secs(10));
    let handler = Handler {
        progress: progress.clone(),
        addr,
        info_hash,
        writer_tx,
        layers: Mutex::new(None),
        expected_v2,
        result_tx: Mutex::new(Some(result_tx)),
        locked: RwLock::new(None),
        client_name_and_version,
    };
    let connection = PeerConnection::new(
        addr,
        info_hash,
        peer_id,
        handler,
        peer_connection_options,
        spawner,
        connector,
    );

    // Connection establishment and negotiation have their own deadlines.
    // Once the handshake succeeds, keepalives must not monopolize a slot.
    let stalled = async {
        progress.notified().await;
        while tokio::time::timeout(idle, progress.notified())
            .await
            .is_ok()
        {}
    };
    let result_reader = result_rx;
    let (_, brx) = tokio::sync::broadcast::channel(1);
    let connection_runner = async move { connection.manage_peer_outgoing(writer_rx, brx).await };

    tokio::select! {
        result = result_reader => Ok(result?),
        _ = stalled => anyhow::bail!("metadata transfer made no progress"),
        whatever = connection_runner => match whatever {
            Ok(_) => anyhow::bail!("connection runner completed first"),
            Err(e) => Err(e.into())
        }
    }
}

const REQUEST_WINDOW: usize = 8;

struct HandlerLocked {
    first_missing: usize,
    requested_end: usize,
    metadata_size: u32,
    total_pieces: usize,
    buffer: Vec<u8>,
    received_pieces: Vec<bool>,
}

impl HandlerLocked {
    fn new(metadata_size: u32) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=32 * 1024 * 1024).contains(&metadata_size),
            "invalid metadata size {metadata_size}"
        );
        let total_pieces = metadata_size.div_ceil(CHUNK_SIZE) as usize;
        Ok(Self {
            metadata_size,
            first_missing: 0,
            requested_end: 0,
            received_pieces: vec![false; total_pieces],
            // A handshake by itself should never reserve 32 MiB.
            buffer: Vec::new(),
            total_pieces,
        })
    }

    fn fill_window(&mut self, tx: &UnboundedSender<WriterRequest>) -> anyhow::Result<()> {
        let end = self.total_pieces.min(self.first_missing + REQUEST_WINDOW);
        while self.requested_end < end {
            tx.send(WriterRequest::Message(Message::Extended(
                ExtendedMessage::UtMetadata(UtMetadata::Request(self.requested_end.try_into()?)),
            )))?;
            self.requested_end += 1;
        }
        Ok(())
    }

    fn piece_size(&self, index: u32) -> usize {
        if index as usize == self.total_pieces - 1 {
            last_element_size(self.metadata_size as u64, CHUNK_SIZE as u64)
                .try_into()
                .unwrap()
        } else {
            CHUNK_SIZE as usize
        }
    }
    fn record_piece(
        &mut self,
        d: &UtMetadataData<ByteBuf>,
        info_hash: &Id20,
        expected_v2: Option<Id32>,
    ) -> anyhow::Result<bool> {
        let piece = d.piece();
        anyhow::ensure!(
            d.total_size() == self.metadata_size,
            "metadata size changed"
        );
        anyhow::ensure!(
            (piece as usize) < self.requested_end,
            "unrequested metadata piece"
        );
        let offset = (piece * CHUNK_SIZE) as usize;
        let size = self.piece_size(piece);
        if d.len() != size {
            anyhow::bail!(
                "expected length of piece {} to be {}, but got {}",
                piece,
                size,
                d.len()
            );
        }
        if self.received_pieces[piece as usize] {
            anyhow::bail!("already received piece {}", piece);
        }
        let end = offset + size;
        if end > self.buffer.len() {
            self.buffer.resize(end, 0);
        }
        d.copy_to_slice(&mut self.buffer[offset..end]);
        self.received_pieces[piece as usize] = true;

        while self.received_pieces.get(self.first_missing) == Some(&true) {
            self.first_missing += 1;
        }
        if self.first_missing == self.total_pieces {
            if let Some(id) = expected_v2 {
                use sha1w::{ISha256, Sha256};
                let mut hash = Sha256::new();
                hash.update(&self.buffer);
                anyhow::ensure!(hash.finish() == id.0, "v2 info checksum invalid");
                if id.truncate_for_dht() == *info_hash {
                    return Ok(true);
                }
            }
            // Check the compatibility hash too for a dual-hash magnet.
            let mut hash = Sha1::new();
            hash.update(&self.buffer);
            if hash.finish() != info_hash.0 {
                anyhow::bail!("info checksum invalid");
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

pub(crate) type V2Data = (
    librqbit_core::v2::V2Layout,
    std::collections::BTreeMap<ByteBufOwned, ByteBufOwned>,
);
pub(crate) type TorrentAndInfoBytes = (
    TorrentMetaV1Info<ByteBufOwned>,
    ByteBufOwned,
    Option<V2Data>,
);

struct Handler {
    progress: Arc<Notify>,
    addr: SocketAddr,
    info_hash: Id20,
    writer_tx: UnboundedSender<WriterRequest>,
    expected_v2: Option<Id32>,
    layers: Mutex<Option<layers::LayerReader>>,
    result_tx: Mutex<Option<tokio::sync::oneshot::Sender<TorrentAndInfoBytes>>>,
    locked: RwLock<Option<HandlerLocked>>,
    client_name_and_version: String,
}

impl Handler {
    fn finish(&self, metadata: TorrentAndInfoBytes) -> anyhow::Result<()> {
        self.result_tx
            .lock()
            .take()
            .ok_or_else(|| anyhow::anyhow!("duplicate metadata"))?
            .send(metadata)
            .map_err(|_| anyhow::anyhow!("consumer closed"))
    }

    fn request_next_layer(&self, reader: layers::LayerReader) -> anyhow::Result<()> {
        if let Some(req) = reader.next() {
            *self.layers.lock() = Some(reader);
            self.writer_tx
                .send(WriterRequest::Message(Message::Hashes(
                    HashMessage::Request(req),
                )))
                .map_err(|_| anyhow::anyhow!("peer disconnected"))
        } else {
            self.finish(reader.finish()?)
        }
    }
}

impl PeerConnectionHandler for Handler {
    fn should_send_bitfield(&self) -> bool {
        false
    }

    fn serialize_bitfield_message_to_buf(&self, _buf: &mut [u8]) -> anyhow::Result<usize> {
        Ok(0)
    }

    fn on_handshake(
        &self,
        handshake: Handshake,
        _kind: ConnectionKind,
        _encrypted: bool,
    ) -> anyhow::Result<()> {
        if !handshake.supports_extended() {
            anyhow::bail!(
                "this peer does not support extended handshaking, which is a prerequisite to download metadata"
            )
        }
        self.progress.notify_one();
        Ok(())
    }

    async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
        trace!("{}: received message: {:?}", self.addr, msg);

        match msg {
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(data))) => {
                let mut locked = self.locked.write();
                let state = locked
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("unsolicited metadata"))?;
                if !state.record_piece(&data, &self.info_hash, self.expected_v2)? {
                    self.progress.notify_one();
                    return state.fill_window(&self.writer_tx);
                }
                self.progress.notify_one();
                let buf = Bytes::from(locked.take().unwrap().buffer);
                drop(locked);
                // A btih-only magnet may still describe a hybrid. Obtain
                // and verify the piece layers before storing its metadata.
                if self.expected_v2.is_some() || buf.windows(15).any(|s| s == b"12:meta version") {
                    return self.request_next_layer(layers::LayerReader::new(ByteBufOwned(buf))?);
                }
                use clone_to_owned::CloneToOwned;
                let info = from_bytes::<TorrentMetaV1Info<ByteBuf>>(&buf)
                    .map_err(|e| e.into_kind())?
                    .clone_to_owned(Some(&buf));
                self.finish((info, ByteBufOwned(buf), None))
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Reject(_))) => {
                anyhow::bail!("peer rejected metadata request");
            }
            Message::Hashes(HashMessage::Hashes(request, hashes)) => {
                let mut reader = self
                    .layers
                    .lock()
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("unsolicited hashes"))?;
                reader.receive(request, hashes)?;
                self.progress.notify_one();
                self.request_next_layer(reader)
            }
            Message::Hashes(HashMessage::Reject(_)) => {
                anyhow::bail!("peer rejected piece layer request")
            }
            Message::Hashes(HashMessage::Request(req)) => self
                .writer_tx
                .send(WriterRequest::Message(Message::Hashes(
                    HashMessage::Reject(req),
                )))
                .map_err(|_| anyhow::anyhow!("peer disconnected")),
            _ => Ok(()),
        }
    }

    fn on_uploaded_bytes(&self, _bytes: u32) {}

    fn read_chunk(&self, _chunk: &ChunkInfo, _buf: &mut [u8]) -> anyhow::Result<()> {
        anyhow::bail!("the peer is not supposed to be requesting chunks")
    }

    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        // Metadata connections end as soon as the info dictionary is
        // available. Its private flag is unknown throughout this handshake.
        handshake.m.ut_pex = None;
        handshake.m.ut_holepunch = None;
        Ok(())
    }

    fn on_extended_handshake(
        &self,
        extended_handshake: &ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        // Later BEP 10 handshakes can update unrelated extensions.
        if self.locked.read().is_some() || self.layers.lock().is_some() {
            return Ok(());
        }
        let size = extended_handshake
            .metadata_size
            .ok_or_else(|| anyhow::anyhow!("peer does not have metadata_size"))?;
        if extended_handshake.m.ut_metadata.unwrap_or(0) == 0 {
            anyhow::bail!("peer does not support ut_metadata");
        }
        let mut inner = HandlerLocked::new(size)?;
        inner.fill_window(&self.writer_tx)?;
        self.locked.write().replace(inner);
        self.progress.notify_one();
        Ok(())
    }

    fn should_transmit_have(&self, _id: librqbit_core::lengths::ValidPieceIndex) -> bool {
        false
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn magnet_metadata_window_is_lazy_bounded_and_handles_out_of_order_data() -> anyhow::Result<()>
    {
        assert!(HandlerLocked::new(0).is_err());
        assert!(HandlerLocked::new((32 << 20) + 1).is_err());
        let mut state = HandlerLocked::new(32 << 20)?;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        state.fill_window(&tx)?;
        assert_eq!(state.buffer.capacity(), 0);
        for expected in 0..REQUEST_WINDOW {
            let WriterRequest::Message(Message::Extended(ExtendedMessage::UtMetadata(
                UtMetadata::Request(id),
            ))) = rx.try_recv()?
            else {
                panic!("expected metadata request")
            };
            assert_eq!(id, u32::try_from(expected)?);
        }
        assert!(rx.is_empty());
        let hash = Id20::new([0; 20]);
        let body = vec![1u8; CHUNK_SIZE as usize];
        let data = |piece, total| UtMetadataData::from_bytes(piece, total, ByteBuf(&body));
        assert!(state.record_piece(&data(8, 32 << 20), &hash, None).is_err());
        assert!(state.record_piece(&data(0, 31 << 20), &hash, None).is_err());
        assert!(!state.record_piece(&data(1, 32 << 20), &hash, None)?);
        assert!(state.record_piece(&data(1, 32 << 20), &hash, None).is_err());
        state.fill_window(&tx)?;
        assert!(rx.is_empty());
        assert!(!state.record_piece(&data(0, 32 << 20), &hash, None)?);
        state.fill_window(&tx)?;
        assert_eq!(rx.len(), 2);
        assert_eq!(state.buffer.len(), 2 * CHUNK_SIZE as usize);
        Ok(())
    }
}
