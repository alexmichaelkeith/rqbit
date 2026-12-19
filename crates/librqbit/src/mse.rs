//! BitTorrent Message Stream Encryption (MSE/PE) interoperability.
//! This legacy protocol obfuscates the wire format. It does not authenticate
//! peers or replace transport security, network binding or piece verification.
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use librqbit_core::Id20;
use peer_binary_protocol::mse::{Cipher, Exchange, SendBuffer};
use rand::{Rng, RngExt};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::{
    spawn_utils::BlockingSpawner,
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
    vectored_traits::AsyncReadVectoredIntoCompat,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EncryptionPolicy {
    /// Only use plain BitTorrent connections.
    Off,
    /// Try MSE first and reconnect in plain mode if negotiation fails.
    #[default]
    Preferred,
    /// Only accept MSE with encrypted payloads, in both directions.
    Required,
}

#[derive(Debug, thiserror::Error)]
pub enum MseError {
    #[error("MSE handshake I/O failed")]
    Io(#[from] io::Error),
    #[error("plaintext peer rejected by encryption policy")]
    Plaintext,
    #[error("invalid MSE public key")]
    PublicKey,
    #[error("MSE synchronization failed")]
    Sync,
    #[error("unknown MSE torrent")]
    UnknownTorrent,
    #[error("invalid MSE verification constant")]
    Verification,
    #[error("no allowed MSE payload method")]
    Method,
    #[error("MSE padding exceeds limit")]
    Padding,
    #[error("MSE initial payload too long")]
    InitialPayload,
}

type Result<T> = std::result::Result<T, MseError>;
type Transport = (BoxAsyncReadVectored, BoxAsyncWrite);

const MAX_PAD: usize = 512;
const PLAIN: u32 = 1;
const ENCRYPTED: u32 = 2;
const PREFIX: &[u8; 20] = b"\x13BitTorrent protocol";

fn digest(parts: &[&[u8]]) -> [u8; 20] {
    let mut sha = Sha1::new();
    for part in parts {
        sha.update(part);
    }
    sha.finalize().into()
}

pub(crate) fn lookup_key(hash: Id20) -> [u8; 20] {
    digest(&[b"req2", &hash.0])
}

fn stream(label: &[u8], secret: &[u8], hash: Id20) -> Cipher {
    let key = digest(&[label, secret, &hash.0]);
    Cipher::new(key)
}

fn xor(a: [u8; 20], b: [u8; 20]) -> [u8; 20] {
    std::array::from_fn(|i| a[i] ^ b[i])
}

fn padding() -> Vec<u8> {
    let mut rng = rand::rng();
    let mut pad = vec![0; rng.random_range(0..=MAX_PAD)];
    rng.fill_bytes(&mut pad);
    pad
}

async fn exchange(
    read: &mut BoxAsyncReadVectored,
    write: &mut BoxAsyncWrite,
    incoming_prefix: Option<[u8; 20]>,
    spawner: &BlockingSpawner,
) -> Result<[u8; 96]> {
    let mut remote = [0; 96];
    if let Some(prefix) = incoming_prefix {
        remote[..20].copy_from_slice(&prefix);
        read.read_exact(&mut remote[20..]).await?;
    }
    let (exchange, public) = spawner.block_in_place_with_semaphore(Exchange::start).await;
    let mut packet = public.to_vec();
    packet.extend(padding());
    write.write_all(&packet).await?;
    if incoming_prefix.is_none() {
        read.read_exact(&mut remote).await?;
    }
    spawner
        .block_in_place_with_semaphore(|| exchange.finish(remote))
        .await
        .ok_or(MseError::PublicKey)
}

// Bounded sliding window. Read exactly through the marker, leaving the
// following encrypted bytes in the transport even for coalesced TCP reads.
async fn synchronize<const N: usize>(
    read: &mut BoxAsyncReadVectored,
    marker: [u8; N],
) -> Result<()> {
    let mut window = [0; N];
    read.read_exact(&mut window).await?;
    for _ in 0..MAX_PAD {
        if window == marker {
            return Ok(());
        }
        window.rotate_left(1);
        window[N - 1] = read.read_u8().await?;
    }
    if window != marker {
        return Err(MseError::Sync);
    }
    Ok(())
}

async fn decrypted<const N: usize>(
    read: &mut BoxAsyncReadVectored,
    cipher: &mut Cipher,
) -> Result<[u8; N]> {
    let mut buf = [0; N];
    read.read_exact(&mut buf).await?;
    cipher.apply_keystream(&mut buf);
    Ok(buf)
}

async fn skip_padding(read: &mut BoxAsyncReadVectored, cipher: &mut Cipher) -> Result<()> {
    let len = u16::from_be_bytes(decrypted(read, cipher).await?) as usize;
    if len > MAX_PAD {
        return Err(MseError::Padding);
    }
    let mut buf = [0; MAX_PAD];
    read.read_exact(&mut buf[..len]).await?;
    cipher.apply_keystream(&mut buf[..len]);
    Ok(())
}

pub(crate) async fn initiate(
    mut read: BoxAsyncReadVectored,
    mut write: BoxAsyncWrite,
    hash: Id20,
    initial: &[u8],
    spawner: &BlockingSpawner,
) -> Result<Transport> {
    let len = u16::try_from(initial.len()).map_err(|_| MseError::InitialPayload)?;
    let secret = exchange(&mut read, &mut write, None, spawner).await?;
    let mut outgoing = stream(b"keyA", &secret, hash);
    let mut incoming = stream(b"keyB", &secret, hash);
    let mut request = digest(&[b"req1", &secret]).to_vec();
    request.extend(xor(lookup_key(hash), digest(&[b"req3", &secret])));
    request.extend([0; 8]);
    request.extend(ENCRYPTED.to_be_bytes());
    request.extend([0; 2]); // empty PadC
    request.extend(len.to_be_bytes());
    request.extend(initial);
    outgoing.apply_keystream(&mut request[40..]);
    write.write_all(&request).await?;

    let mut marker = [0; 8];
    incoming.apply_keystream(&mut marker);
    synchronize(&mut read, marker).await?;
    if u32::from_be_bytes(decrypted(&mut read, &mut incoming).await?) != ENCRYPTED {
        return Err(MseError::Method);
    }
    skip_padding(&mut read, &mut incoming).await?;
    Ok(encrypted(read, write, incoming, outgoing))
}

pub(crate) async fn accept(
    mut read: BoxAsyncReadVectored,
    mut write: BoxAsyncWrite,
    policy: EncryptionPolicy,
    lookup: impl FnOnce([u8; 20]) -> Option<Id20>,
    spawner: &BlockingSpawner,
) -> Result<(Transport, Option<Id20>, bool)> {
    if policy == EncryptionPolicy::Off {
        return Ok(((read, write), None, false));
    }
    let mut prefix = [0; 20];
    read.read_exact(&mut prefix).await?;
    if &prefix == PREFIX {
        if policy == EncryptionPolicy::Required {
            return Err(MseError::Plaintext);
        }
        return Ok(((prepend(prefix.to_vec(), read), write), None, false));
    }

    let secret = exchange(&mut read, &mut write, Some(prefix), spawner).await?;
    synchronize(&mut read, digest(&[b"req1", &secret])).await?;
    let mut masked = [0; 20];
    read.read_exact(&mut masked).await?;
    let hash = lookup(xor(masked, digest(&[b"req3", &secret]))).ok_or(MseError::UnknownTorrent)?;
    let mut incoming = stream(b"keyA", &secret, hash);
    let mut outgoing = stream(b"keyB", &secret, hash);
    if decrypted::<8>(&mut read, &mut incoming).await? != [0; 8] {
        return Err(MseError::Verification);
    }
    let offered = u32::from_be_bytes(decrypted(&mut read, &mut incoming).await?);
    let method = if offered & ENCRYPTED != 0 {
        ENCRYPTED
    } else if policy == EncryptionPolicy::Preferred && offered & PLAIN != 0 {
        PLAIN
    } else {
        return Err(MseError::Method);
    };
    skip_padding(&mut read, &mut incoming).await?;
    let len = u16::from_be_bytes(decrypted(&mut read, &mut incoming).await?);
    let mut initial = vec![0; len as usize];
    read.read_exact(&mut initial).await?;
    incoming.apply_keystream(&mut initial);

    let mut response = [0; 14]; // zero VC and empty PadD
    response[8..12].copy_from_slice(&method.to_be_bytes());
    outgoing.apply_keystream(&mut response);
    write.write_all(&response).await?;
    let (read, write) = if method == ENCRYPTED {
        encrypted(read, write, incoming, outgoing)
    } else {
        (read, write)
    };
    Ok((
        (prepend(initial, read), write),
        Some(hash),
        method == ENCRYPTED,
    ))
}

fn prepend(bytes: Vec<u8>, read: BoxAsyncReadVectored) -> BoxAsyncReadVectored {
    Box::new(io::Cursor::new(bytes).chain(read).into_vectored_compat())
}

fn encrypted(
    read: BoxAsyncReadVectored,
    write: BoxAsyncWrite,
    rx: Cipher,
    tx: Cipher,
) -> Transport {
    (
        Box::new(Decrypt { read, rx }.into_vectored_compat()),
        Box::new(Encrypt {
            write,
            tx: SendBuffer::new(tx),
        }),
    )
}

struct Decrypt {
    read: BoxAsyncReadVectored,
    rx: Cipher,
}

impl AsyncRead for Decrypt {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let start = buf.filled().len();
        ready!(Pin::new(&mut this.read).poll_read(cx, buf))?;
        this.rx.apply_keystream(&mut buf.filled_mut()[start..]);
        Poll::Ready(Ok(()))
    }
}

struct Encrypt {
    write: BoxAsyncWrite,
    tx: SendBuffer,
}

impl AsyncWrite for Encrypt {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let encrypted = this.tx.prepare(buf);
        let n = ready!(Pin::new(&mut this.write).poll_write(cx, encrypted))?;
        this.tx.advance(n);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().write).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().write).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::DuplexStream,
        time::{Duration, timeout},
    };

    fn split(stream: DuplexStream) -> Transport {
        let (r, w) = tokio::io::split(stream);
        (Box::new(r.into_vectored_compat()), Box::new(w))
    }

    #[tokio::test]
    async fn mse_required_preserves_initial_data_and_partial_writes() {
        let (a, b) = tokio::io::duplex(1024);
        let (ar, aw) = split(a);
        let (br, bw) = split(b);
        let spawner = BlockingSpawner::new(1);
        let hash = Id20::new([17; 20]);
        let initial = [10; 68];
        let payload = vec![25; 65_551];
        let client = async {
            let (mut reader, mut writer) =
                initiate(ar, aw, hash, &initial, &spawner).await.unwrap();
            writer.write_all(&payload).await.unwrap();
            let mut response = vec![0; payload.len()];
            reader.read_exact(&mut response).await.unwrap();
            assert_eq!(response, payload);
        };
        let server = async {
            let ((mut reader, mut writer), negotiated, encrypted) = accept(
                br,
                bw,
                EncryptionPolicy::Required,
                |key| (key == lookup_key(hash)).then_some(hash),
                &spawner,
            )
            .await
            .unwrap();
            assert_eq!(negotiated, Some(hash));
            assert!(encrypted);
            let mut received = [0; 68];
            reader.read_exact(&mut received).await.unwrap();
            assert_eq!(received, initial);
            let mut received = vec![0; payload.len()];
            reader.read_exact(&mut received).await.unwrap();
            assert_eq!(received, payload);
            writer.write_all(&received).await.unwrap();
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(client, server)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn mse_plaintext_only_allowed_when_configured() {
        for policy in [
            EncryptionPolicy::Off,
            EncryptionPolicy::Preferred,
            EncryptionPolicy::Required,
        ] {
            let spawner = BlockingSpawner::new(1);
            let (mut a, b) = tokio::io::duplex(128);
            let (r, w) = split(b);
            a.write_all(PREFIX).await.unwrap();
            let result = accept(r, w, policy, |_| None, &spawner).await;
            if policy == EncryptionPolicy::Required {
                assert!(matches!(result, Err(MseError::Plaintext)));
            } else {
                let ((mut r, _), hash, encrypted) = result.unwrap();
                assert!(!encrypted);
                assert!(hash.is_none());
                let mut prefix = [0; 20];
                r.read_exact(&mut prefix).await.unwrap();
                assert_eq!(&prefix, PREFIX);
            }
        }
    }

    #[tokio::test]
    async fn mse_rejects_unknown_torrent_and_excess_padding() {
        let spawner = BlockingSpawner::new(1);
        let (a, b) = tokio::io::duplex(1024);
        let (ar, aw) = split(a);
        let (br, bw) = split(b);
        let (client, server) = tokio::join!(
            initiate(ar, aw, Id20::new([3; 20]), &[], &spawner),
            accept(br, bw, EncryptionPolicy::Required, |_| None, &spawner)
        );
        assert!(matches!(server, Err(MseError::UnknownTorrent)));
        assert!(client.is_err());
        let (mut a, b) = tokio::io::duplex(1024);
        let (mut br, _) = split(b);
        a.write_all(&[0; MAX_PAD + 1]).await.unwrap();
        a.write_all(&[1; 20]).await.unwrap();
        assert!(matches!(
            synchronize(&mut br, [1; 20]).await,
            Err(MseError::Sync)
        ));
    }
}
