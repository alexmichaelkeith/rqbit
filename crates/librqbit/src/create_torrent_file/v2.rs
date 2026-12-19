//! Canonical BEP 52 creation. Walk and hash once for both identities.
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use anyhow::{Context, ensure};
use bencode::BencodeValue;
use buffers::ByteBufOwned as Buf;
use librqbit_core::{
    torrent_metainfo::TorrentMetaV1File,
    v2::{BLOCK_SIZE, FileHasher},
};
use serde::{Deserialize, Serialize};
use sha1w::{ISha1, Sha1};

use super::{BlockingSpawner, CreateTorrentOptions, CreateTorrentResult};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TorrentFormat {
    V2,
    Hybrid,
}

#[derive(Serialize)]
struct Metainfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    announce: Option<Buf>,
    #[serde(rename = "announce-list", skip_serializing_if = "Vec::is_empty")]
    announce_list: Vec<Vec<Buf>>,
    info: Info,
    #[serde(rename = "piece layers")]
    layers: HashMap<Buf, Buf>,
}

type Tree = BencodeValue<Buf>;

#[derive(Serialize)]
struct Info {
    name: Buf,
    #[serde(rename = "file tree")]
    tree: Tree,
    #[serde(rename = "meta version")]
    version: u8,
    #[serde(rename = "piece length")]
    piece_length: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    files: Option<Vec<TorrentMetaV1File<Buf>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pieces: Option<Buf>,
}

fn component(text: &str) -> anyhow::Result<Buf> {
    ensure!(
        !matches!(text, "" | "." | "..") && !text.contains(['/', '\\', '\0']),
        "invalid torrent path component"
    );
    Ok(Buf::from(text.as_bytes()))
}

fn add_leaf(
    tree: &mut Tree,
    path: &[Buf],
    length: u64,
    root: Option<[u8; 32]>,
) -> anyhow::Result<()> {
    ensure!(
        !path.is_empty() && path.len() <= 128,
        "invalid file tree depth"
    );
    let mut node = tree;
    for part in path {
        let Tree::Dict(next) = node else {
            anyhow::bail!("conflicting path")
        };
        node = next
            .entry(part.clone())
            .or_insert_with(|| Tree::Dict(HashMap::new()));
    }
    let mut attrs = HashMap::new();
    attrs.insert(
        Buf::from(b"length".as_slice()),
        Tree::Integer(length.try_into()?),
    );
    if let Some(hash) = root {
        attrs.insert(
            Buf::from(b"pieces root".as_slice()),
            Tree::Bytes(Buf::from(hash.as_slice())),
        );
    }
    *node = Tree::Dict([(Buf::default(), Tree::Dict(attrs))].into());
    Ok(())
}

struct Input {
    path: Vec<Buf>,
    source: PathBuf,
    len: u64,
}

fn collect(path: &Path, name: &Buf, single: bool) -> anyhow::Result<Vec<Input>> {
    let mut inputs = Vec::new();
    for entry in walkdir::WalkDir::new(path).follow_root_links(false) {
        let entry = entry?;
        if entry.file_type().is_dir() {
            continue;
        }
        ensure!(
            entry.file_type().is_file(),
            "cannot share links or special files"
        );
        let parts = if single {
            vec![name.clone()]
        } else {
            entry
                .path()
                .strip_prefix(path)?
                .components()
                .map(|p| component(p.as_os_str().to_str().context("non-UTF-8 filename")?))
                .collect::<anyhow::Result<Vec<_>>>()?
        };
        let len = entry.metadata()?.len();
        inputs.push(Input {
            path: parts,
            source: entry.into_path(),
            len,
        });
    }
    // Compare components, not paths joined with a platform separator.
    inputs.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    Ok(inputs)
}

fn compatibility_entry(path: Vec<Buf>, length: u64, padding: bool) -> TorrentMetaV1File<Buf> {
    TorrentMetaV1File {
        length,
        path,
        attr: padding.then(|| Buf::from(b"p".as_slice())),
        sha1: None,
        symlink_path: None,
    }
}

fn encode(
    path: &Path,
    name: Option<&str>,
    trackers: Vec<String>,
    size: u32,
    format: TorrentFormat,
) -> anyhow::Result<CreateTorrentResult> {
    let hybrid = format == TorrentFormat::Hybrid;
    let name = component(
        name.or_else(|| path.file_name()?.to_str())
            .context("missing torrent name")?,
    )?;
    let single = path.is_file();
    let inputs = collect(path, &name, single)?;
    let last = inputs
        .iter()
        .rposition(|i| i.len > 0)
        .context("no nonempty files to share")?;
    let mut info = Info {
        version: 2,
        name,
        piece_length: size,
        tree: Tree::Dict(HashMap::new()),
        length: (hybrid && single).then_some(inputs[0].len),
        files: (hybrid && !single).then(Vec::new),
        pieces: None,
    };
    let mut layers = HashMap::new();
    let mut pieces = Vec::new();
    let mut block = vec![0u8; BLOCK_SIZE as usize];
    for (index, input) in inputs.into_iter().enumerate() {
        let mut hasher = FileHasher::new(size)?;
        let mut file = File::open(&input.source)?;
        let before = file.metadata()?;
        ensure!(
            before.is_file() && before.len() == input.len,
            "source changed before hashing"
        );
        let mut remaining = input.len;
        let mut padding = 0;
        while remaining > 0 {
            let mut digest = hybrid.then(Sha1::new);
            let mut piece = u32::try_from(u64::from(size).min(remaining))?;
            if index < last && hybrid {
                padding = size - piece;
            }
            remaining -= u64::from(piece);
            while piece > 0 {
                let count = piece.min(BLOCK_SIZE);
                let data = &mut block[..count as usize];
                file.read_exact(data)?;
                hasher.push_block(data)?;
                if let Some(digest) = digest.as_mut() {
                    digest.update(data);
                }
                piece -= count;
            }
            if let Some(mut digest) = digest {
                if padding > 0 {
                    block.fill(0);
                    let mut gap = padding;
                    while gap > 0 {
                        let n = gap.min(BLOCK_SIZE);
                        digest.update(&block[..n as usize]);
                        gap -= n;
                    }
                }
                pieces.extend_from_slice(&digest.finish());
            }
        }
        let after = file.metadata()?;
        ensure!(
            after.len() == before.len() && after.modified().ok() == before.modified().ok(),
            "source changed while hashing"
        );
        let root = hasher.finish().map(|(hash, layer)| {
            if !layer.is_empty() {
                layers
                    .entry(Buf::from(hash.as_slice()))
                    .or_insert_with(|| Buf::from(layer));
            }
            hash
        });
        add_leaf(&mut info.tree, &input.path, input.len, root)?;
        if let Some(files) = info.files.as_mut() {
            files.push(compatibility_entry(input.path, input.len, false));
            if padding != 0 {
                files.push(compatibility_entry(
                    vec![
                        Buf::from(b".pad".as_slice()),
                        Buf::from(padding.to_string().into_bytes()),
                    ],
                    u64::from(padding),
                    true,
                ));
            }
        }
    }
    info.pieces = hybrid.then(|| Buf::from(pieces));
    let trackers: Vec<_> = trackers
        .into_iter()
        .map(|s| Buf::from(s.into_bytes()))
        .collect();
    let meta = Metainfo {
        announce: trackers.first().cloned(),
        announce_list: trackers.into_iter().map(|url| vec![url]).collect(),
        info,
        layers,
    };
    let mut bytes = Vec::new();
    bencode::bencode_serialize_to_writer(&meta, &mut bytes)?;
    let output = if single {
        path.parent().context("missing parent")?
    } else {
        path
    };
    CreateTorrentResult::from_v2(bytes.into(), output.to_path_buf())
}

/// Produce a pure v2 or dual-identity torrent. Hashing runs in a bounded
/// blocking task, including on a single-threaded async runtime.
pub async fn create_torrent_v2(
    path: &Path,
    options: CreateTorrentOptions<'_>,
    format: TorrentFormat,
    spawner: &BlockingSpawner,
) -> anyhow::Result<CreateTorrentResult> {
    let piece_length = options
        .piece_length
        .unwrap_or_else(|| super::choose_piece_length(&[]));
    let path = path.to_owned();
    let name = options.name.map(str::to_owned);
    let trackers = options.trackers;
    let permit = spawner.semaphore().acquire_owned().await?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        ensure!(
            !path.symlink_metadata()?.is_symlink(),
            "cannot share a symlink"
        );
        encode(
            &path.canonicalize()?,
            name.as_deref(),
            trackers,
            piece_length,
            format,
        )
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Session, SessionOptions, TorrentMetadata, tests::tracker_lifecycle::isolated};
    use librqbit_core::magnet::Magnet;
    use std::{fs, time::Duration};
    use tokio::time::timeout;

    #[tokio::test]
    async fn v2_creation_round_trips_piece_layers_padding_and_trackers() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        fs::create_dir(tmp.path().join("a"))?;
        let data = vec![5; BLOCK_SIZE as usize * 4 + 7];
        // File-tree traversal orders the directory "a" before "a.txt".
        fs::write(tmp.path().join("a.txt"), b"abc")?;
        fs::write(tmp.path().join("a/b"), &data)?;
        fs::write(tmp.path().join("empty"), [])?;
        fs::write(tmp.path().join("repeat"), &data)?;
        let tracker = "http://127.0.0.1:1/announce?a=1&b=2%20words";
        let spawner = BlockingSpawner::new(1);
        for format in [TorrentFormat::Hybrid, TorrentFormat::V2] {
            let opts = CreateTorrentOptions {
                name: Some("collection"),
                trackers: vec![tracker.into()],
                piece_length: Some(2 * BLOCK_SIZE),
            };
            let result = create_torrent_v2(tmp.path(), opts.clone(), format, &spawner).await?;
            let bytes = result.as_bytes()?;
            assert_eq!(
                create_torrent_v2(tmp.path(), opts, format, &spawner)
                    .await?
                    .as_bytes()?,
                bytes
            );
            let (primary, meta) = TorrentMetadata::parse(bytes.clone())?;
            assert_eq!(primary, result.info_hash());
            assert_eq!(meta.v2_info_hash(), result.v2_info_hash());
            assert_eq!(meta.payload_length(), data.len() as u64 * 2 + 3);
            assert_eq!(meta.lengths().total_pieces(), 7);
            let parsed: librqbit_core::v2::TorrentMetaV2 =
                bencode::from_bytes(&bytes).map_err(|e| e.into_kind())?;
            assert_eq!(parsed.piece_layers.unwrap().len(), 1);
            let mag = Magnet::parse(&result.as_magnet().to_string())?;
            assert_eq!(mag.as_id32(), result.v2_info_hash());
            assert_eq!(
                mag.as_id20(),
                (format == TorrentFormat::Hybrid).then_some(primary)
            );
            assert_eq!(mag.trackers, vec![tracker.to_owned()]);
            if format == TorrentFormat::Hybrid {
                assert_eq!(result.meta.info.data.pieces.0.len(), 140);
            } else {
                assert!(result.meta.info.data.pieces.0.is_empty());
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn v2_creation_seeds_original_paths_and_verifies_both_hashes() -> anyhow::Result<()> {
        crate::tests::test_util::setup_test_logging();
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("collection");
        fs::create_dir(&root)?;
        fs::write(root.join("a"), vec![3; BLOCK_SIZE as usize * 3 + 123])?;
        fs::write(root.join("b"), b"hello")?;
        fs::write(root.join("c"), [])?;
        let original = dir.path().join("original");
        fs::write(&original, vec![7; 2 * BLOCK_SIZE as usize])?;
        for format in [TorrentFormat::V2, TorrentFormat::Hybrid] {
            let session = Session::new_with_opts(
                dir.path().into(),
                SessionOptions {
                    disable_trackers: true,
                    ..isolated()
                },
            )
            .await?;
            for path in [&root, &original] {
                let (created, handle) = session
                    .create_and_serve_torrent_with_format(
                        path,
                        CreateTorrentOptions {
                            name: Some("public_name"),
                            piece_length: Some(BLOCK_SIZE),
                            ..Default::default()
                        },
                        Some(format),
                    )
                    .await?;
                timeout(Duration::from_secs(4), handle.wait_until_initialized()).await??;
                assert!(
                    handle.stats().finished,
                    "source failed verification: {:?}",
                    handle.stats()
                );
                assert_eq!(created.info_hash(), handle.info_hash());
                assert_eq!(handle.transfer_totals().downloaded_bytes, 0);
                assert!(!dir.path().join("public_name").exists());
            }
            session.stop().await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn v2_creation_rejects_bad_lengths_names_and_empty_sources() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("empty");
        fs::write(&path, [])?;
        let spawner = BlockingSpawner::new(1);
        let create = |name, length| {
            create_torrent_v2(
                &path,
                CreateTorrentOptions {
                    name,
                    piece_length: Some(length),
                    ..Default::default()
                },
                TorrentFormat::V2,
                &spawner,
            )
        };
        assert!(create(None, BLOCK_SIZE).await.is_err());
        fs::write(&path, b"a")?;
        assert!(create(None, 3 * BLOCK_SIZE).await.is_err());
        assert!(create(Some("../test"), BLOCK_SIZE).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn create_torrent_compatibility_exact_piece_has_no_empty_tail() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("aligned");
        fs::write(&path, vec![1; BLOCK_SIZE as usize])?;
        let result = crate::create_torrent(
            &path,
            CreateTorrentOptions {
                piece_length: Some(BLOCK_SIZE),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        assert_eq!(result.meta.info.data.pieces.0.len(), 20);
        TorrentMetadata::parse(result.as_bytes()?)?;
        Ok(())
    }
}
