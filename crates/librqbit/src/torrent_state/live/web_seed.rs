//! BEP 19 HTTP mirrors. One virtual seed feeds the normal request window,
//! picker, limits, disk writer and piece verification. The sentinel address
//! is never dialled or advertised to another peer.
use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};

use anyhow::{Context, ensure};
use bencode::BencodeValue;
use buffers::ByteBufOwned;
use peer_binary_protocol::{Message, Piece, Request};
use reqwest::{
    Client, StatusCode,
    header::{ACCEPT_ENCODING, CONTENT_RANGE, RANGE},
};
use serde::Deserialize;
use url::Url;

use super::{PeerHandler, PeerRx, WriterRequest};
use crate::{TorrentMetadata, file_info::FileInfo};

pub(super) const SEED: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

#[derive(Deserialize)]
struct Meta {
    #[serde(rename = "url-list")]
    list: Option<BencodeValue<ByteBufOwned>>,
}

pub(crate) fn approved(bytes: &[u8], origins: &[Url]) -> Vec<Url> {
    if origins.is_empty() {
        return vec![];
    }
    let Ok(Meta { list: Some(list) }) = bencode::from_bytes(bytes) else {
        return vec![];
    };
    let candidates = if let BencodeValue::List(values) = list {
        values
    } else {
        vec![list]
    };
    candidates
        .into_iter()
        .filter_map(|value| {
            let BencodeValue::Bytes(raw) = value else {
                return None;
            };
            let mut url = Url::parse(std::str::from_utf8(raw.as_ref()).ok()?).ok()?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
                || !origins
                    .iter()
                    .any(|trusted| trusted.origin() == url.origin())
            {
                return None;
            }
            url.set_fragment(None);
            Some(url)
        })
        .take(16)
        .collect()
}

fn file_url(base: &Url, name: &str, multi: bool, file: &FileInfo) -> Option<Url> {
    let mut url = base.clone();
    if multi || base.path().ends_with('/') {
        if name.is_empty() || matches!(name, "." | "..") || name.contains(['/', '\\']) {
            return None;
        }
        let mut path = url.path_segments_mut().ok()?;
        path.pop_if_empty().push(name);
        if multi {
            for part in file.relative_filename.components() {
                let std::path::Component::Normal(part) = part else {
                    return None;
                };
                path.push(part.to_str()?);
            }
        }
    }
    Some(url)
}

async fn read_range(
    client: &Client,
    url: Url,
    offset: u64,
    length: u64,
    file_size: u64,
    buf: &mut Vec<u8>,
) -> anyhow::Result<()> {
    let end = offset + length - 1;
    let mut response = client
        .get(url)
        .header(RANGE, format!("bytes={offset}-{end}"))
        .header(ACCEPT_ENCODING, "identity")
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    let full = offset == 0 && length == file_size;
    if response.status() == StatusCode::PARTIAL_CONTENT {
        let expected = format!("bytes {offset}-{end}/{file_size}");
        ensure!(
            response
                .headers()
                .get(CONTENT_RANGE)
                .is_some_and(|h| h.as_bytes() == expected.as_bytes()),
            "inconsistent mirror range"
        );
    } else {
        ensure!(
            full && response.status() == StatusCode::OK,
            "HTTP seed did not honor the range"
        );
    }
    ensure!(
        response.content_length().is_none_or(|n| n == length),
        "inconsistent mirror length"
    );
    let limit = buf.len() + usize::try_from(length)?;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        ensure!(
            chunk.len() <= limit - buf.len(),
            "oversized mirror response"
        );
        buf.extend_from_slice(&chunk);
    }
    ensure!(buf.len() == limit, "truncated mirror response");
    Ok(())
}

async fn block(
    client: &Client,
    base: &Url,
    metadata: &TorrentMetadata,
    r: &Request,
) -> anyhow::Result<Vec<u8>> {
    let piece = metadata
        .lengths()
        .validate_piece_index(r.index)
        .context("invalid web seed piece")?;
    let mut at = metadata.lengths().piece_offset(piece) + u64::from(r.begin);
    let mut left = u64::from(r.length);
    let mut buf = Vec::with_capacity(r.length as usize);
    let name = metadata.info.name().context("missing torrent name")?;
    let multi = metadata.info.info().files.is_some();
    let start = metadata
        .file_infos
        .partition_point(|fi| fi.offset_in_torrent + fi.len <= at);
    for file in &metadata.file_infos[start..] {
        if left == 0 {
            break;
        }
        let offset = at - file.offset_in_torrent;
        let len = left.min(file.len - offset);
        if len == 0 {
            continue;
        }
        if file.attrs.padding {
            buf.resize(buf.len() + usize::try_from(len)?, 0);
        } else {
            let url = file_url(base, &name, multi, file).context("invalid web seed path")?;
            read_range(client, url, offset, len, file.len, &mut buf).await?;
        }
        at += len;
        left -= len;
    }
    ensure!(left == 0, "invalid web seed block");
    Ok(buf)
}

impl PeerHandler {
    pub(super) async fn task_web_seed(
        &self,
        mut rx: PeerRx,
        client: &Client,
    ) -> anyhow::Result<()> {
        let state = &self.state;
        let urls = &state.shared.web_seeds;
        let mut mirror = 0usize;
        let mut bits = vec![0xff; state.lengths.piece_bitfield_bytes()];
        let spare = bits.len() * 8 - state.lengths.total_pieces() as usize;
        if spare > 0 {
            *bits.last_mut().context("missing web seed bitfield")? <<= spare;
        }
        self.on_bitfield(bits.into())?;
        self.on_i_am_unchoked();

        while let Some(msg) = rx.recv().await {
            match msg {
                WriterRequest::Message(Message::Request(request)) => {
                    let mut bytes = None;
                    for _ in 0..urls.len() {
                        let result = block(client, &urls[mirror], &state.metadata, &request).await;
                        match result {
                            Ok(data) => {
                                bytes = Some(data);
                                break;
                            }
                            Err(_) => mirror = (mirror + 1) % urls.len(),
                        }
                    }
                    let data = bytes.context("all approved HTTP seeds failed")?;
                    self.on_received_piece(Piece::from_data(request.index, request.begin, &data))
                        .await?;
                }
                WriterRequest::Disconnect(result) => return result,
                _ => {}
            }
        }
        Ok(())
    }
}
