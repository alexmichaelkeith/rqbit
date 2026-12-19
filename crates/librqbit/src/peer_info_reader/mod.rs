use std::{net::SocketAddr, sync::Arc};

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
use tokio::sync::mpsc::UnboundedSender;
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
    let handler = Handler {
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

    let result_reader = result_rx;
    let (_, brx) = tokio::sync::broadcast::channel(1);
    let connection_runner = async move { connection.manage_peer_outgoing(writer_rx, brx).await };

    tokio::select! {
        result = result_reader => Ok(result?),
        whatever = connection_runner => match whatever {
            Ok(_) => anyhow::bail!("connection runner completed first"),
            Err(e) => Err(e.into())
        }
    }
}

#[derive(Default)]
struct HandlerLocked {
    metadata_size: u32,
    total_pieces: usize,
    buffer: Vec<u8>,
    received_pieces: Vec<bool>,
}

impl HandlerLocked {
    fn new(metadata_size: u32) -> anyhow::Result<Self> {
        if metadata_size > 32 * 1024 * 1024 {
            anyhow::bail!("metadata size {} is too big", metadata_size);
        }
        let buffer = vec![0u8; metadata_size as usize];
        let total_pieces: usize = (metadata_size as u64)
            .div_ceil(CHUNK_SIZE as u64)
            .try_into()?;
        let received_pieces = vec![false; total_pieces];
        Ok(Self {
            metadata_size,
            received_pieces,
            buffer,
            total_pieces,
        })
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
        if piece as usize >= self.total_pieces {
            anyhow::bail!("wrong index");
        }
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
        d.copy_to_slice(&mut self.buffer[offset..offset + d.len()]);
        self.received_pieces[piece as usize] = true;

        if self.received_pieces.iter().all(|p| *p) {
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
                    return Ok(());
                }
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
            Message::Hashes(HashMessage::Hashes(request, hashes)) => {
                let mut reader = self
                    .layers
                    .lock()
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("unsolicited hashes"))?;
                reader.receive(request, hashes)?;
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
        let metadata_size = match extended_handshake.metadata_size {
            Some(metadata_size) => metadata_size,
            None => anyhow::bail!("peer does not have metadata_size"),
        };

        if extended_handshake.m.ut_metadata.is_none() {
            anyhow::bail!("peer does not support ut_metadata");
        }

        if self.locked.read().is_some() || self.layers.lock().is_some() {
            return Ok(());
        }

        let inner = HandlerLocked::new(metadata_size)?;
        let total_pieces = inner.total_pieces;

        self.locked.write().replace(inner);

        for i in 0..total_pieces {
            self.writer_tx
                .send(WriterRequest::Message(Message::Extended(
                    ExtendedMessage::UtMetadata(UtMetadata::Request(i.try_into()?)),
                )))?;
        }
        Ok(())
    }

    fn should_transmit_have(&self, _id: librqbit_core::lengths::ValidPieceIndex) -> bool {
        false
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}
