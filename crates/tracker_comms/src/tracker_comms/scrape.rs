//! An explicit, single-hash scrape targets only the current announce endpoint.
//! Never expose the tracker's passkey-bearing URL in API statistics.
use std::{collections::HashMap, sync::Arc, time::Duration};

use buffers::ByteBuf;
use librqbit_core::Id20;
use parking_lot::Mutex;
use serde_derive::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use url::Url;

use super::{TrackerComms, UdpTrackerResolveResult, udp_tracker_to_socket_addrs};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TrackerCounts {
    #[serde(alias = "complete")]
    pub seeders: Option<u64>,
    #[serde(alias = "incomplete")]
    pub leechers: Option<u64>,
    #[serde(alias = "downloaded")]
    pub completed: Option<u64>,
    pub downloaders: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct TrackerStatus {
    /// Zero-based coordinates before shuffling or promoting a successful URL.
    pub tier: usize,
    pub position: usize,
    /// The current announce registration, also used for on-demand scrapes.
    pub active: bool,
    /// Scheme, host and port only.
    pub endpoint: String,
    pub counts: TrackerCounts,
    pub warning: Option<String>,
    pub failure: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ScrapeError {
    #[error("no active tracker")]
    Inactive,
    #[error("tracker does not support scrape")]
    Unsupported,
    #[error("tracker scrape timed out")]
    Timeout,
    #[error("tracker scrape failed")]
    Transport,
    #[error("invalid tracker scrape response")]
    Response,
}

#[derive(Clone)]
pub struct TrackerScrape {
    pub(super) comms: Arc<TrackerComms>,
    pub(super) active: Arc<Mutex<Option<super::TrackerTarget>>>,
    pub(super) stop: CancellationToken,
}

fn scrape_url(announce: &Url, info_hash: Id20) -> Result<Url, ScrapeError> {
    let (base, last) = announce
        .path()
        .rsplit_once('/')
        .ok_or(ScrapeError::Unsupported)?;
    let suffix = last
        .strip_prefix("announce")
        .ok_or(ScrapeError::Unsupported)?;
    let mut url = announce.clone();
    url.set_path(&format!("{base}/scrape{suffix}"));
    let mut query = format!("info_hash={}", urlencoding::encode_binary(&info_hash.0));
    if let Some(original) = announce.query() {
        query.push('&');
        query.push_str(original);
    }
    url.set_query(Some(&query));
    Ok(url)
}

fn parse(bytes: &[u8], hash: Id20) -> Result<TrackerCounts, ScrapeError> {
    #[derive(Deserialize)]
    struct Response<'a> {
        #[serde(borrow)]
        files: HashMap<ByteBuf<'a>, TrackerCounts>,
    }
    let response: Response = bencode::from_bytes(bytes).map_err(|_| ScrapeError::Response)?;
    response
        .files
        .get(&ByteBuf(&hash.0))
        .copied()
        .filter(|c| c.seeders.is_some() || c.leechers.is_some())
        .ok_or(ScrapeError::Response)
}

impl TrackerScrape {
    /// Return the active registration without revealing its URL.
    pub fn active_position(&self) -> Option<(usize, usize)> {
        if self.stop.is_cancelled() {
            return None;
        }
        self.active.lock().as_ref().map(|t| (t.tier, t.position))
    }

    pub async fn scrape(&self) -> Result<TrackerCounts, ScrapeError> {
        let target = self.active.lock().clone().ok_or(ScrapeError::Inactive)?;
        let url = &target.url;
        let result = tokio::select! {
            biased;
            _ = self.stop.cancelled() => return Err(ScrapeError::Inactive),
            response = tokio::time::timeout(Duration::from_secs(10), self.request(url)) => {
                response.map_err(|_| ScrapeError::Timeout)??
            }
        };
        if self.active.lock().as_ref() != Some(&target) {
            return Err(ScrapeError::Inactive);
        }
        self.comms.stats.on_scrape(url, result);
        Ok(result)
    }

    async fn request(&self, url: &Url) -> Result<TrackerCounts, ScrapeError> {
        let hash = self.comms.info_hash;
        if url.scheme() == "udp" {
            let addresses = udp_tracker_to_socket_addrs(
                url.host().ok_or(ScrapeError::Unsupported)?,
                url.port().ok_or(ScrapeError::Unsupported)?,
                self.comms.resolver.as_deref(),
            )
            .await
            .map_err(|_| ScrapeError::Transport)?;
            let request = |addr| self.comms.udp.scrape(addr, hash);
            return match addresses {
                UdpTrackerResolveResult::One(addr) => request(addr).await,
                UdpTrackerResolveResult::Two(v4, v6) => {
                    // Scrape counts refer to the same swarm. Use one answer.
                    futures::future::select_ok([
                        Box::pin(request(v4.into())),
                        Box::pin(request(v6.into())),
                    ])
                    .await
                    .map(|(counts, _)| counts)
                }
            }
            .map_err(|_| ScrapeError::Transport);
        }
        let response = self
            .comms
            .reqwest_client
            .get(scrape_url(url, hash)?)
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|_| ScrapeError::Transport)?;
        let bytes = super::read_body(response)
            .await
            .map_err(|_| ScrapeError::Transport)?;
        parse(&bytes, hash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrape_preserves_passkey_and_selects_only_our_info_hash() {
        let announce = Url::parse("http://localhost:8000/test/announce.php?key=fixture").unwrap();
        let hash = Id20::new([1; 20]);
        let url = scrape_url(&announce, hash).unwrap();
        assert_eq!(url.path(), "/test/scrape.php");
        assert!(url.query().unwrap().ends_with("&key=fixture"));
        assert!(scrape_url(&url, hash).is_err());
        let mut body = b"d5:filesd20:".to_vec();
        body.extend(hash.0);
        body.extend_from_slice(
            b"d8:completei15e10:downloadedi21e11:downloadersi1e10:incompletei3eeee",
        );
        assert_eq!(
            parse(&body, hash).unwrap(),
            TrackerCounts {
                seeders: Some(15),
                leechers: Some(3),
                completed: Some(21),
                downloaders: Some(1)
            }
        );
        assert!(parse(&body, Id20::new([2; 20])).is_err());
    }
}

#[cfg(test)]
mod wire {
    use super::*;
    use crate::UdpTrackerClient;
    use futures::StreamExt;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::watch,
    };

    #[tokio::test]
    async fn scrape_uses_active_endpoint_and_binary_hash() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (path, body) in [
                ("/announce?", b"d8:intervali3600e5:peers6:\x7f\x00\x00\x01\x10\x11e".as_slice()),
                ("/scrape?", b"d5:filesd20:aaaaaaaaaaaaaaaaaaaad8:completei5e10:downloadedi88e10:incompletei6eeee".as_slice())
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buf = [0u8;1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = stream.read(&mut buf).await.unwrap();
                    assert_ne!(n,0);
                    request.extend_from_slice(&buf[..n]);
                }
                let request = std::str::from_utf8(&request).unwrap();
                assert!(request.starts_with(&format!("GET {path}info_hash=aaaaaaaaaaaaaaaaaaaa")));
                assert!(request.contains("&key=test-key"));
                let header = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
                stream.write_all(header.as_bytes()).await.unwrap();
                stream.write_all(body).await.unwrap();
            }
        });
        let cancel = CancellationToken::new();
        let comms = Arc::new(TrackerComms::new(
            Id20::new([b'a'; 20]),
            Id20::new([0; 20]),
            Box::new(()),
            None,
            watch::channel(Some(41000)).1,
            reqwest::Client::builder().no_proxy().build().unwrap(),
            UdpTrackerClient::new(cancel.clone(), None).await.unwrap(),
            None,
        ));
        let url = Url::parse(&format!("{base}/announce?key=test-key")).unwrap();
        let (mut stream, handle) = comms
            .start_tiers(vec![vec![url]], true, cancel.child_token())
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            assert_eq!(stream.next().await.unwrap().port(), 4113);
            let counts = handle.scrape.scrape().await.unwrap();
            assert_eq!(counts.seeders, Some(5));
            assert_eq!(counts.leechers, Some(6));
            assert_eq!(counts.completed, Some(88));
            server.await.unwrap();
            handle.stop().await;
        })
        .await
        .unwrap();
        cancel.cancel();
    }
}
