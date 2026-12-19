//! BEP 52 metadata and streaming verification. The raw info dictionary is
//! authoritative. Virtual padding is only used by the storage layout.
use std::collections::{HashMap, HashSet};

use crate::{
    Error, Result,
    hash_id::Id32,
    torrent_metainfo::{TorrentMetaV1File, TorrentMetaV1Info},
};
use bencode::{BencodeValue, WithRawBytes};
use buffers::ByteBufOwned as Buf;
use serde_derive::Deserialize;
use sha1w::{ISha256, Sha256};

pub const BLOCK_SIZE: u32 = 16 * 1024;
type Hash = [u8; 32];
type Tree = BencodeValue<Buf>;

#[derive(Deserialize)]
pub struct TorrentMetaV2 {
    pub announce: Option<Buf>,
    #[serde(rename = "announce-list", default)]
    pub announce_list: Vec<Vec<Buf>>,
    pub info: WithRawBytes<TorrentMetaV2Info, Buf>,
    #[serde(rename = "piece layers")]
    pub piece_layers: Option<HashMap<Buf, Buf>>,
}

#[derive(Deserialize)]
pub struct TorrentMetaV2Info {
    #[serde(rename = "meta version")]
    pub meta_version: Option<u32>,
    #[serde(rename = "file tree")]
    pub file_tree: Option<Tree>,
    #[serde(rename = "piece length")]
    pub piece_length: u32,
    pub name: Option<Buf>,
    #[serde(default)]
    pub private: bool,
    pub pieces: Option<Buf>,
    pub files: Option<Vec<TorrentMetaV1File<Buf>>>,
    pub length: Option<u64>,
    pub attr: Option<Buf>,
}

#[derive(Debug, Clone, Copy)]
pub struct Piece {
    pub bytes: u32,
    hash: Hash,
    blocks: usize,
}

#[derive(Debug, Clone)]
pub struct V2Layout {
    pub info_hash: Id32,
    pub hybrid: bool,
    pub pieces: Vec<Piece>,
    pub trees: HashMap<Hash, FileTree>,
    pub payload_length: u64,
}

#[derive(Debug)]
struct File {
    path: Vec<Buf>,
    length: u64,
    root: Option<Hash>,
    attr: Option<Buf>,
}

fn walk(node: &Tree, path: &mut Vec<Buf>, files: &mut Vec<File>) -> Result<()> {
    let Tree::Dict(children) = node else {
        return Err(Error::V2InvalidTorrent);
    };
    if path.len() > 128 || children.is_empty() {
        return Err(Error::V2InvalidTorrent);
    }
    if let Some(leaf) = children.get(b"".as_slice()) {
        if path.is_empty() {
            return Err(Error::V2FileTreeRootIsFile);
        }
        if children.len() != 1 {
            return Err(Error::V2InvalidTorrent);
        }
        let Tree::Dict(attrs) = leaf else {
            return Err(Error::V2InvalidTorrent);
        };
        let Some(&Tree::Integer(length)) = attrs.get(b"length".as_slice()) else {
            return Err(Error::V2InvalidTorrent);
        };
        let length = u64::try_from(length).map_err(|_| Error::V2InvalidTorrent)?;
        let root = match (length, attrs.get(b"pieces root".as_slice())) {
            (0, None) => None,
            (0, Some(_)) => return Err(Error::V2ZeroLengthFileHasPiecesRoot),
            (_, Some(Tree::Bytes(digest))) => Some(
                digest
                    .as_ref()
                    .try_into()
                    .map_err(|_| Error::V2InvalidTorrent)?,
            ),
            _ => return Err(Error::V2SmallFileMissingPiecesRoot),
        };
        let attr = match attrs.get(b"attr".as_slice()) {
            None => None,
            Some(Tree::Bytes(value)) if !value.0.iter().any(|c| matches!(c, b'p' | b'l')) => {
                Some(value.clone())
            }
            _ => return Err(Error::V2InvalidTorrent),
        };
        files.push(File {
            path: path.clone(),
            length,
            root,
            attr,
        });
    } else {
        // Bencoded dictionary keys are ordered by their raw bytes.
        let mut entries: Vec<_> = children.iter().collect();
        entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (component, child) in entries {
            match component.as_ref() {
                b"." => return Err(Error::V2FileTreeDotComponent),
                b".." => return Err(Error::BadTorrentPathTraversal),
                value if value.iter().any(|c| matches!(c, 0 | b'/' | b'\\')) => {
                    return Err(Error::BadTorrentSeparatorInName);
                }
                _ => {}
            }
            path.push(component.clone());
            walk(child, path, files)?;
            path.pop();
        }
    }
    Ok(())
}

fn parent(a: &Hash, b: &Hash) -> Hash {
    let mut h = Sha256::new();
    h.update(a);
    h.update(b);
    h.finish()
}

fn root(mut level: Vec<Hash>, width: usize, mut pad: Hash) -> Hash {
    let mut width = width;
    while width > 1 {
        if level.len() % 2 == 1 {
            level.push(pad)
        }
        for i in 0..level.len() / 2 {
            level[i] = parent(&level[2 * i], &level[2 * i + 1]);
        }
        level.truncate(level.len() / 2);
        pad = parent(&pad, &pad);
        width /= 2;
    }
    level[0]
}

impl TorrentMetaV2 {
    /// Build a piece-aligned file iterator for the existing storage API.
    /// A hybrid keeps the compatibility file list, after checking every offset.
    pub fn validate(self) -> Result<(TorrentMetaV1Info<Buf>, V2Layout)> {
        bencode::BencodeDeserializer::validate_canonical(self.info.raw_bytes.as_ref())
            .map_err(|_| Error::V2InvalidTorrent)?;
        let mut digest = Sha256::new();
        digest.update(self.info.raw_bytes.as_ref());
        let info_hash = Id32::new(digest.finish());
        let info = self.info.data;
        match info.meta_version {
            Some(2) => {}
            Some(version) => return Err(Error::V2UnsupportedMetaVersion(version)),
            None => return Err(Error::V2MissingMetaVersion),
        }
        let size = info.piece_length;
        if !size.is_power_of_two() || size < BLOCK_SIZE {
            return Err(Error::V2InvalidPieceLength(size));
        }
        let blocks = (size / BLOCK_SIZE) as usize;
        let mut pad = [0; 32];
        for _ in 0..blocks.trailing_zeros() {
            pad = parent(&pad, &pad);
        }
        let mut files = vec![];
        walk(
            &info.file_tree.ok_or(Error::V2MissingFileTree)?,
            &mut vec![],
            &mut files,
        )?;
        let layers = self.piece_layers.ok_or(Error::V2MissingPieceLayers)?;
        let mut used = HashSet::new();
        // Repeated files may share one piece layer on disk. Bound the
        // expansion of that compact representation into a piece index.
        let mut duplicated_pieces = 0usize;
        let mut pieces = vec![];
        let mut trees = HashMap::new();
        let mut layout = vec![];
        let mut offset = 0u64;
        let width = u64::from(size);
        let mismatch =
            || Error::V2HybridFileListMismatch("file names, lengths or alignment differ".into());
        let hybrid = info.pieces.is_some();
        let mut expected_files = vec![];
        for file in files {
            if file.length != 0 {
                let padding = (width - offset % width) % width;
                if padding != 0 {
                    layout.push(TorrentMetaV1File {
                        length: padding,
                        path: vec![
                            Buf::from(b".pad".as_slice()),
                            Buf::from(padding.to_string().into_bytes()),
                        ],
                        attr: Some(Buf::from(b"p".as_slice())),
                        sha1: None,
                        symlink_path: None,
                    });
                    offset = offset.checked_add(padding).ok_or(Error::V2InvalidTorrent)?;
                }
            }
            expected_files.push((file.path.clone(), file.length, offset));
            layout.push(TorrentMetaV1File {
                length: file.length,
                path: file.path,
                attr: file.attr,
                sha1: None,
                symlink_path: None,
            });
            offset = offset
                .checked_add(file.length)
                .ok_or(Error::V2InvalidTorrent)?;
            let Some(hash) = file.root else { continue };
            let first = pieces.len();
            if file.length <= width {
                if layers.contains_key(hash.as_slice()) {
                    return Err(Error::V2SmallFileShouldNotHavePieceLayers);
                }
                let bytes = file.length as u32;
                pieces.push(Piece {
                    bytes,
                    hash,
                    blocks: (bytes.div_ceil(BLOCK_SIZE) as usize).next_power_of_two(),
                });
                trees.entry(hash).or_insert_with(|| {
                    FileTree::new(
                        first as u32,
                        file.length,
                        blocks as u32,
                        &pieces[first..],
                        pad,
                    )
                });
                continue;
            }
            let count = usize::try_from(file.length.div_ceil(width))
                .map_err(|_| Error::V2InvalidTorrent)?;
            let layer = layers
                .get(hash.as_slice())
                .ok_or_else(|| Error::V2MissingPieceLayersEntry(hex::encode(hash)))?;
            let expected = count.checked_mul(32).ok_or(Error::V2InvalidTorrent)?;
            if layer.0.len() != expected {
                return Err(Error::V2PieceLayersWrongSize {
                    expected,
                    actual: layer.0.len(),
                });
            }
            if !used.insert(hash) {
                duplicated_pieces = duplicated_pieces
                    .checked_add(count)
                    .ok_or(Error::V2InvalidTorrent)?;
                if duplicated_pieces > (1 << 20) {
                    return Err(Error::V2InvalidTorrent);
                }
            }
            let mut hashes = Vec::with_capacity(count);
            for (idx, digest) in layer.0.chunks_exact(32).enumerate() {
                let hash: Hash = digest.try_into().expect("exact chunk");
                let bytes = (file.length - idx as u64 * width).min(width) as u32;
                pieces.push(Piece {
                    bytes,
                    hash,
                    blocks,
                });
                hashes.push(hash);
            }
            trees.entry(hash).or_insert_with(|| {
                FileTree::new(
                    first as u32,
                    file.length,
                    blocks as u32,
                    &pieces[first..],
                    pad,
                )
            });
            if root(hashes, count.next_power_of_two(), pad) != hash {
                return Err(Error::V2PieceLayersRootMismatch);
            }
        }
        if used.len() != layers.len() {
            return Err(Error::V2PieceLayerCountMismatch {
                expected: used.len(),
                actual: layers.len(),
            });
        }
        // Absolute chunk indices in the transfer engine are u32.
        if offset.div_ceil(u64::from(BLOCK_SIZE)) > u64::from(u32::MAX) || pieces.is_empty() {
            return Err(Error::V2InvalidTorrent);
        }
        let (length, files) = if hybrid {
            if info.pieces.as_ref().unwrap().0.len() != pieces.len() * 20 {
                return Err(mismatch());
            }
            if let Some(list) = info.files {
                if info.length.is_some() {
                    return Err(mismatch());
                }
                let mut offset = 0u64;
                let mut expected = expected_files.into_iter();
                for file in &list {
                    if !file.attr.as_ref().is_some_and(|a| a.0.contains(&b'p')) {
                        let (path, len, start) = expected.next().ok_or_else(mismatch)?;
                        if file.path != path || file.length != len || (len != 0 && offset != start)
                        {
                            return Err(mismatch());
                        }
                    }
                    offset = offset.checked_add(file.length).ok_or_else(mismatch)?;
                }
                if expected.next().is_some() || offset.div_ceil(width) != pieces.len() as u64 {
                    return Err(mismatch());
                }
                (None, Some(list))
            } else {
                if layout.len() != 1
                    || Some(layout[0].length) != info.length
                    || layout[0].path.as_slice() != info.name.as_slice()
                {
                    return Err(mismatch());
                }
                (info.length, None)
            }
        } else if info.files.is_some() || info.length.is_some() {
            return Err(Error::V2InvalidTorrent);
        } else if layout.len() == 1 && layout[0].path.as_slice() == info.name.as_slice() {
            (Some(layout[0].length), None)
        } else {
            (None, Some(layout))
        };
        Ok((
            TorrentMetaV1Info {
                name: info.name,
                private: info.private,
                piece_length: size,
                pieces: info.pieces.unwrap_or_default(),
                length,
                files,
                attr: info.attr,
                ..Default::default()
            },
            V2Layout {
                info_hash,
                hybrid,
                trees,
                payload_length: pieces.iter().map(|p| u64::from(p.bytes)).sum(),
                pieces,
            },
        ))
    }
}

/// Compute BEP 52 file roots in one pass. Only the current piece's leaves
/// and the piece layer grow in memory, never the entire file contents.
pub struct FileHasher {
    blocks: usize,
    leaves: Vec<Hash>,
    pieces: Vec<Hash>,
    short: bool,
}

impl FileHasher {
    pub fn new(piece_length: u32) -> Result<Self> {
        if piece_length < BLOCK_SIZE || !piece_length.is_power_of_two() {
            return Err(Error::V2InvalidPieceLength(piece_length));
        }
        Ok(Self {
            blocks: (piece_length / BLOCK_SIZE) as usize,
            leaves: Vec::new(),
            pieces: Vec::new(),
            short: false,
        })
    }

    /// Supply 16 KiB blocks in order. Only the final block can be short.
    pub fn push_block(&mut self, bytes: &[u8]) -> Result<()> {
        if self.short || bytes.is_empty() || bytes.len() > BLOCK_SIZE as usize {
            return Err(Error::V2InvalidTorrent);
        }
        self.short = bytes.len() < BLOCK_SIZE as usize;
        let mut sha = Sha256::new();
        sha.update(bytes);
        self.leaves.push(sha.finish());
        if self.leaves.len() == self.blocks {
            self.pieces
                .push(root(std::mem::take(&mut self.leaves), self.blocks, [0; 32]));
        }
        Ok(())
    }

    /// Empty files have no root. Files fitting one piece have no piece layer.
    pub fn finish(mut self) -> Option<(Hash, Vec<u8>)> {
        if !self.leaves.is_empty() {
            let width = if self.pieces.is_empty() {
                self.leaves.len().next_power_of_two()
            } else {
                self.blocks
            };
            self.pieces.push(root(self.leaves, width, [0; 32]));
        }
        match self.pieces.len() {
            0 => None,
            1 => Some((self.pieces[0], Vec::new())),
            count => {
                let mut pad = [0; 32];
                for _ in 0..self.blocks.trailing_zeros() {
                    pad = parent(&pad, &pad);
                }
                let layer = self.pieces.concat();
                Some((root(self.pieces, count.next_power_of_two(), pad), layer))
            }
        }
    }
}

/// Stream a piece without buffering its contents or hashing implicit gaps.
pub struct PieceVerifier {
    expected: Piece,
    remaining: u32,
    leaves: Vec<Hash>,
    block: Sha256,
    pending: u32,
}

impl Piece {
    pub fn verifier(self) -> PieceVerifier {
        PieceVerifier {
            expected: self,
            remaining: self.bytes,
            leaves: vec![],
            block: Sha256::new(),
            pending: 0,
        }
    }
}

impl PieceVerifier {
    pub fn update(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() && self.remaining > 0 {
            let n = bytes
                .len()
                .min((BLOCK_SIZE - self.pending).min(self.remaining) as usize);
            self.block.update(&bytes[..n]);
            bytes = &bytes[n..];
            self.pending += n as u32;
            self.remaining -= n as u32;
            if self.pending == BLOCK_SIZE || self.remaining == 0 {
                self.leaves
                    .push(std::mem::replace(&mut self.block, Sha256::new()).finish());
                self.pending = 0;
            }
        }
    }

    pub fn finish(self) -> bool {
        self.remaining == 0
            && root(self.leaves, self.expected.blocks, [0; 32]) == self.expected.hash
    }
}

/// The layer validated against a file root and the layers above it. Requests
/// for lower layers use the caller's verified payload, never untrusted hashes.
#[derive(Debug, Clone)]
pub struct FileTree {
    pub first_piece: u32,
    pub piece_blocks: u32,
    pub length: u64,
    layer: u32,
    nodes: Vec<Vec<Hash>>,
}

impl FileTree {
    fn new(first_piece: u32, length: u64, piece_blocks: u32, pieces: &[Piece], pad: Hash) -> Self {
        let layer = pieces[0].blocks.ilog2();
        let mut nodes = vec![pieces.iter().map(|p| p.hash).collect::<Vec<_>>()];
        let width = nodes[0].len().next_power_of_two();
        nodes[0].resize(width, pad);
        while nodes.last().unwrap().len() > 1 {
            nodes.push(
                nodes
                    .last()
                    .unwrap()
                    .chunks_exact(2)
                    .map(|pair| parent(&pair[0], &pair[1]))
                    .collect(),
            );
        }
        Self {
            first_piece,
            piece_blocks,
            length,
            layer,
            nodes,
        }
    }

    /// Return ordered base hashes followed by the uncached siblings toward
    /// the root. Only the piece layer and leaf layer can be requested.
    pub fn reply(
        &self,
        base: u32,
        index: u32,
        count: u32,
        proof: u32,
        mut leaf: impl FnMut(u32) -> Option<Hash>,
    ) -> Option<Vec<Hash>> {
        if !(2..=512).contains(&count)
            || !count.is_power_of_two()
            || !index.is_multiple_of(count)
            || (base != 0 && base != self.layer)
        {
            return None;
        }
        let height = self.layer + (self.nodes.len() as u32 - 1);
        let levels = height.checked_sub(base)?;
        let end = index.checked_add(count)?;
        if proof >= levels || u64::from(end) > 1u64.checked_shl(levels)? {
            return None;
        }
        let mut hashes = Vec::with_capacity((count + proof) as usize);
        let mut budget = 2048usize;
        let mut get = |level: u32, idx: u32| -> Option<Hash> {
            if level >= self.layer {
                return self
                    .nodes
                    .get((level - self.layer) as usize)?
                    .get(idx as usize)
                    .copied();
            }
            let len = 1usize.checked_shl(level)?;
            budget = budget.checked_sub(len)?;
            let mut leaves = Vec::with_capacity(len);
            for i in idx as u64 * len as u64..(idx as u64 + 1) * len as u64 {
                leaves.push(if i >= self.length.div_ceil(BLOCK_SIZE as u64) {
                    [0; 32]
                } else {
                    leaf(u32::try_from(i).ok()?)?
                });
            }
            Some(root(leaves, len, [0; 32]))
        };
        for i in index..end {
            hashes.push(get(base, i)?);
        }
        for layer in count.ilog2()..=proof {
            hashes.push(get(base + layer, (index >> layer) ^ 1)?);
        }
        Some(hashes)
    }
}

impl TorrentMetaV2Info {
    /// The authenticated info dictionary is available before its piece layers
    /// when resolving a magnet. Sizes are in hashes, excluding balancing nodes.
    pub fn required_layers(&self) -> Result<std::collections::BTreeMap<Hash, u32>> {
        if self.meta_version != Some(2) {
            return Err(Error::V2InvalidTorrent);
        }
        if self.piece_length < BLOCK_SIZE || !self.piece_length.is_power_of_two() {
            return Err(Error::V2InvalidPieceLength(self.piece_length));
        }
        let mut files = vec![];
        walk(
            self.file_tree.as_ref().ok_or(Error::V2MissingFileTree)?,
            &mut vec![],
            &mut files,
        )?;
        let mut layers = std::collections::BTreeMap::new();
        for file in files {
            if file.length > u64::from(self.piece_length) {
                let hashes = u32::try_from(file.length.div_ceil(u64::from(self.piece_length)))
                    .map_err(|_| Error::V2InvalidTorrent)?;
                layers.insert(
                    file.root.ok_or(Error::V2SmallFileMissingPiecesRoot)?,
                    hashes,
                );
            }
        }
        Ok(layers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn hash(bytes: &[u8]) -> Hash {
        let mut h = Sha256::new();
        h.update(bytes);
        h.finish()
    }

    // Five leaf blocks, the last incomplete. Three 32KiB pieces need
    // padding at two different tree levels.
    #[test]
    fn v2_creator_handles_short_last_block_and_unbalanced_piece_layer() {
        let mut h = FileHasher::new(2 * BLOCK_SIZE).unwrap();
        let data = [1; BLOCK_SIZE as usize];
        let a = hash(&data);
        let b = hash(b"z");
        for _ in 0..4 {
            h.push_block(&data).unwrap();
        }
        h.push_block(b"z").unwrap();
        assert!(h.push_block(b"bad").is_err());
        let (file_root, layer) = h.finish().unwrap();
        let full = parent(&a, &a);
        let tail = parent(&b, &[0; 32]);
        let pad = parent(&[0; 32], &[0; 32]);
        assert_eq!(layer, [full, full, tail].concat());
        assert_eq!(
            file_root,
            parent(&parent(&full, &full), &parent(&tail, &pad))
        );
        let mut empty = FileHasher::new(4 * BLOCK_SIZE).unwrap();
        assert!(empty.push_block(&[]).is_err());
        assert_eq!(empty.finish(), None);
        let mut one = FileHasher::new(4 * BLOCK_SIZE).unwrap();
        one.push_block(b"z").unwrap();
        assert_eq!(one.finish(), Some((b, Vec::new())));
        assert!(FileHasher::new(3 * BLOCK_SIZE).is_err());
    }

    fn layered() -> (Vec<u8>, Vec<u8>) {
        let data: Vec<_> = (0..65541usize).map(|i| (i % 253) as u8).collect();
        let mut leaves: Vec<_> = data.chunks(16384).map(hash).collect();
        leaves.resize(8, [0; 32]);
        let layer: Vec<_> = leaves.chunks_exact(2).map(|c| hash(&c.concat())).collect();
        let root = hash(&[hash(&layer[..2].concat()), hash(&layer[2..].concat())].concat());
        let mut torrent =
            b"d4:infod9:file treed4:datad0:d6:lengthi65541e11:pieces root32:".to_vec();
        torrent.extend(root);
        torrent
            .extend(b"eee12:meta versioni2e4:name4:data12:piece lengthi32768ee12:piece layersd32:");
        torrent.extend(root);
        torrent.extend(b"96:");
        torrent.extend(layer[..3].concat());
        torrent.extend(b"ee");
        (torrent, data)
    }

    #[test]
    fn v2_cached_piece_layer_and_leaf_proofs_match_verified_root() {
        let (torrent, data) = layered();
        let v2: TorrentMetaV2 = bencode::from_bytes(&torrent).unwrap();
        let specs = v2.info.data.required_layers().unwrap();
        let (_, layout) = v2.validate().unwrap();
        let (root, tree) = layout.trees.iter().next().unwrap();
        assert_eq!(specs[root], 3);
        let layer = tree
            .reply(1, 0, 4, 0, |_| panic!("unnecessary read"))
            .unwrap();
        assert_eq!(
            hash(&[hash(&layer[..2].concat()), hash(&layer[2..].concat())].concat()),
            *root
        );
        let leaves: Vec<_> = data.chunks(16384).map(hash).collect();
        let proof = tree
            .reply(0, 0, 2, 2, |block| leaves.get(block as usize).copied())
            .unwrap();
        assert_eq!(proof.len(), 4);
        assert_eq!(
            hash(
                &[
                    hash(&[hash(&proof[..2].concat()), proof[2]].concat()),
                    proof[3]
                ]
                .concat()
            ),
            *root
        );
        assert!(tree.reply(0, 0, 2, 2, |_| None).is_none());
        assert!(tree.reply(1, 4, 2, 0, |_| None).is_none());
    }
    #[test]
    fn v2_piece_layers_multiple_levels_and_short_last_block() {
        let (torrent, data) = layered();
        let v2: TorrentMetaV2 = bencode::from_bytes(&torrent).unwrap();
        let (info, layout) = v2.validate().unwrap();
        assert_eq!(info.length, Some(65541));
        assert!(!layout.hybrid);
        assert_eq!(layout.pieces.len(), 3);
        for (piece, actual) in layout.pieces.iter().zip(data.chunks(32768)) {
            let mut v = piece.verifier();
            for buf in actual.chunks(97) {
                v.update(buf)
            }
            assert!(v.finish());
            let mut damaged = piece.verifier();
            damaged.update(&vec![0; actual.len()]);
            assert!(!damaged.finish());
        }
    }

    #[test]
    fn v2_rejects_wrong_or_missing_piece_layer() {
        let (mut torrent, _) = layered();
        let i = torrent.len() - 3;
        torrent[i] ^= 1;
        let mut v2: TorrentMetaV2 = bencode::from_bytes(&torrent).unwrap();
        v2.piece_layers = None;
        assert!(matches!(v2.validate(), Err(Error::V2MissingPieceLayers)));
        let v2: TorrentMetaV2 = bencode::from_bytes(&torrent).unwrap();
        assert!(matches!(
            v2.validate(),
            Err(Error::V2PieceLayersRootMismatch)
        ));
    }

    #[test]
    fn v2_rejects_unsafe_or_inconsistent_file_tree() {
        let torrent = b"d4:infod9:file treed2:..d0:d6:lengthi0eeee12:meta versioni2e4:name1:a12:piece lengthi16384ee12:piece layersdee";
        let v2: TorrentMetaV2 = bencode::from_bytes(torrent).unwrap();
        assert!(matches!(v2.validate(), Err(Error::BadTorrentPathTraversal)));
        let torrent = b"d4:infod9:file treed1:ad0:d6:lengthi1e11:pieces root32:xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxeee6:lengthi2e12:meta versioni2e4:name1:a12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste12:piece layersdee";
        let v2: TorrentMetaV2 = bencode::from_bytes(torrent).unwrap();
        assert!(matches!(
            v2.validate(),
            Err(Error::V2HybridFileListMismatch(_))
        ));
    }
}
