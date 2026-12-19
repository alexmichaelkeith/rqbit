//! Collect BEP 52 piece layers from the same peer that supplied the verified
//! metadata. Issue one bounded request at a time and correlate every reply.
use std::collections::BTreeMap;

use anyhow::{Context, ensure};
use bencode::WithRawBytes;
use buffers::ByteBufOwned;
use librqbit_core::v2::{TorrentMetaV2, TorrentMetaV2Info};
use peer_binary_protocol::hashes::HashRequest;

use super::TorrentAndInfoBytes;

pub(super) struct LayerReader {
    info: WithRawBytes<TorrentMetaV2Info, ByteBufOwned>,
    pending: BTreeMap<[u8; 32], u32>,
    complete: BTreeMap<ByteBufOwned, ByteBufOwned>,
    partial: Vec<u8>,
}

impl LayerReader {
    pub(super) fn new(raw_bytes: ByteBufOwned) -> anyhow::Result<Self> {
        let data: TorrentMetaV2Info =
            bencode::from_bytes(raw_bytes.as_ref()).map_err(|e| e.into_kind())?;
        let pending = data.required_layers()?;
        ensure!(
            pending.values().map(|n| u64::from(*n) * 32).sum::<u64>() <= 32 * 1024 * 1024,
            "v2 piece layers too large"
        );
        Ok(Self {
            info: WithRawBytes { data, raw_bytes },
            pending,
            complete: BTreeMap::new(),
            partial: Vec::new(),
        })
    }

    pub(super) fn next(&self) -> Option<HashRequest> {
        let (&root, &count) = self.pending.first_key_value()?;
        let index = u32::try_from(self.partial.len() / 32).ok()?;
        Some(HashRequest {
            root,
            base_layer: (self.info.data.piece_length / librqbit_core::constants::CHUNK_SIZE)
                .ilog2(),
            index,
            length: (count - index).clamp(2, 512).next_power_of_two(),
            // We have the root and acquire the complete layer. The full
            // layer is authenticated before any payload is requested.
            proof_layers: 0,
        })
    }

    pub(super) fn receive(
        &mut self,
        req: HashRequest,
        hashes: Vec<[u8; 32]>,
    ) -> anyhow::Result<()> {
        ensure!(
            self.next() == Some(req) && hashes.len() == req.length as usize,
            "unexpected hash reply"
        );
        let count = self.pending[&req.root];
        for hash in hashes.into_iter().take((count - req.index) as usize) {
            self.partial.extend_from_slice(&hash);
        }
        if self.partial.len() == count as usize * 32 {
            self.pending.pop_first();
            self.complete.insert(
                req.root.as_slice().into(),
                std::mem::take(&mut self.partial).into(),
            );
        }
        Ok(())
    }

    pub(super) fn finish(self) -> anyhow::Result<TorrentAndInfoBytes> {
        ensure!(self.pending.is_empty(), "missing piece layer");
        let raw = self.info.raw_bytes.clone();
        let torrent = TorrentMetaV2 {
            info: self.info,
            announce: None,
            announce_list: Vec::new(),
            piece_layers: Some(
                self.complete
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
        };
        let (info, layout) = torrent.validate().context("invalid v2 metadata")?;
        Ok((info, raw, Some((layout, self.complete))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn v2_magnet_requires_correlated_replies_and_verified_layers() {
        let raw=b"d9:file treed1:ad0:d6:lengthi8388609e11:pieces root32:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaeee12:meta versioni2e4:name1:a12:piece lengthi16384ee";
        let mut layers = LayerReader::new(raw.as_slice().into()).unwrap();
        let r = layers.next().unwrap();
        assert_eq!(r.length, 512);
        assert!(
            layers
                .receive(HashRequest { index: 512, ..r }, vec![[0; 32]; 512])
                .is_err()
        );
        layers.receive(r, vec![[0; 32]; 512]).unwrap();
        let r = layers.next().unwrap();
        assert_eq!((r.index, r.length), (512, 2));
        layers.receive(r, vec![[0; 32]; 2]).unwrap();
        assert!(layers.next().is_none());
        assert!(layers.finish().is_err());
    }
}
