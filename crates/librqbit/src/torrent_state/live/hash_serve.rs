//! Answer BEP 52 hash requests for validated piece layers and for leaf blocks
//! that are already present. Never supply a proof based on unfinished data.
use super::{PeerHandler, WriterRequest};
use librqbit_core::constants::CHUNK_SIZE;
use peer_binary_protocol::{
    Message,
    hashes::{HashMessage, HashRequest},
};
use sha1w::{ISha256, Sha256};
use std::num::NonZeroU32;

impl PeerHandler {
    fn read_hashes(&self, req: HashRequest) -> Option<Vec<[u8; 32]>> {
        let state = &self.state;
        let layout = state.metadata.info.v2.as_ref()?;
        let file = layout.trees.get(&req.root)?;
        let mut buffer = Vec::new();
        file.reply(
            req.base_layer,
            req.index,
            req.length,
            req.proof_layers,
            |block| {
                let piece = state.lengths.validate_piece_index(
                    file.first_piece.checked_add(block / file.piece_blocks)?,
                )?;
                if !state
                    .lock_read("hash request")
                    .get_chunks()
                    .ok()?
                    .is_piece_have(piece)
                {
                    return None;
                }
                let offset = (block % file.piece_blocks) * CHUNK_SIZE;
                let remaining = file
                    .length
                    .checked_sub(u64::from(block) * u64::from(CHUNK_SIZE))?;
                let len = usize::try_from(remaining.min(u64::from(CHUNK_SIZE))).ok()?;
                let size = state
                    .metadata
                    .wire_length(piece)
                    .checked_sub(offset)?
                    .min(CHUNK_SIZE);
                let chunk = state.metadata.received_chunk(piece, offset, size)?;
                buffer.resize(size as usize, 0);
                state
                    .file_ops()
                    .read_chunk(self.addr, &chunk, &mut buffer)
                    .ok()?;
                let mut hash = Sha256::new();
                hash.update(buffer.get(..len)?);
                Some(hash.finish())
            },
        )
    }

    pub(super) async fn handle_hash_request(&self, req: HashRequest) -> anyhow::Result<()> {
        let reply = if req.valid() && !self.state.shared.options.disable_upload() {
            self.state
                .shared
                .spawner
                .block_in_place_with_semaphore(|| self.read_hashes(req))
                .await
        } else {
            None
        };
        let msg = if let Some(hashes) = reply {
            let mut remaining = u32::try_from(std::mem::size_of_val(hashes.as_slice()))?;
            while remaining != 0 {
                let batch = NonZeroU32::new(remaining.min(CHUNK_SIZE)).unwrap();
                self.state
                    .shared
                    .ratelimits
                    .prepare_for_upload(batch)
                    .await?;
                if let Some(session) = self.state.shared.session.upgrade() {
                    session.ratelimits.prepare_for_upload(batch).await?;
                }
                remaining -= batch.get();
            }
            HashMessage::Hashes(req, hashes)
        } else {
            HashMessage::Reject(req)
        };
        self.tx
            .send(WriterRequest::Message(Message::Hashes(msg)))
            .map_err(|_| anyhow::anyhow!("peer disconnected"))
    }
}
