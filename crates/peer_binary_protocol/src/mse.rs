//! CPU-bound operations specific to BitTorrent Message Stream Encryption.
//! This legacy protocol provides wire obfuscation, without authentication.
//! The session owns the blocking pool, handshake deadlines and policy.
use crypto_bigint::{Encoding, U256, U768, impl_modulus, modular::ConstMontyForm};
use rc4::{KeyInit, Rc4, StreamCipher, consts::U20};

const PRIME: &str = concat!(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74",
    "020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F1437",
    "4FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563",
);
impl_modulus!(Modulus, U768, PRIME);
type Group = ConstMontyForm<Modulus, { U768::LIMBS }>;

/// One fresh ephemeral exchange per connection.
pub struct Exchange(U256);
impl Exchange {
    pub fn start() -> (Self, [u8; 96]) {
        let private = U256::from_be_bytes(rand::random());
        let public = Group::new(&U768::from(2u8))
            .pow(&private)
            .retrieve()
            .to_be_bytes();
        (Self(private), public)
    }

    pub fn finish(self, remote: [u8; 96]) -> Option<[u8; 96]> {
        let remote = U768::from_be_bytes(remote);
        if remote <= U768::ONE || remote >= U768::from_be_hex(PRIME).wrapping_sub(&U768::ONE) {
            return None;
        }
        Some(Group::new(&remote).pow(&self.0).retrieve().to_be_bytes())
    }
}

/// MSE's RC4 stream with the initial 1024 bytes discarded.
pub struct Cipher(Rc4<U20>);

impl Cipher {
    pub fn new(key: [u8; 20]) -> Self {
        let mut cipher = Self(Rc4::new((&key).into()));
        cipher.apply_keystream(&mut [0; 1024]);
        cipher
    }

    pub fn apply_keystream(&mut self, bytes: &mut [u8]) {
        self.0.apply_keystream(bytes);
    }
}

/// A socket can accept a prefix, return Pending, or be given different bytes
/// on retry. Consume only the key bytes corresponding to accepted ciphertext.
pub struct SendBuffer {
    cipher: Cipher,
    stream: Vec<u8>,
    output: Vec<u8>,
    pos: usize,
}

impl SendBuffer {
    pub fn new(cipher: Cipher) -> Self {
        Self {
            cipher,
            stream: Vec::new(),
            output: Vec::new(),
            pos: 0,
        }
    }

    pub fn prepare(&mut self, bytes: &[u8]) -> &[u8] {
        if bytes.is_empty() {
            return &[];
        }
        if self.pos == self.stream.len() {
            // Control messages dominate idle connections. Grow to a full
            // block only when the peer actually requests upload data.
            let n = bytes.len().clamp(512, 16 * 1024);
            self.stream.clear();
            self.stream.resize(n, 0);
            self.cipher.apply_keystream(&mut self.stream);
            self.pos = 0;
        }
        let n = bytes.len().min(self.stream.len() - self.pos);
        self.output.resize(n, 0);
        for ((out, b), key) in self
            .output
            .iter_mut()
            .zip(bytes)
            .zip(&self.stream[self.pos..])
        {
            *out = b ^ key;
        }
        &self.output
    }

    /// Commit exactly the number of bytes written from the last prepared slice.
    pub fn advance(&mut self, n: usize) {
        assert!(n <= self.stream.len() - self.pos);
        self.pos += n;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mse_send_buffer_handles_pending_replacement_short_and_large_writes() {
        let mut tx = SendBuffer::new(Cipher::new([12; 20]));
        assert!(tx.prepare(&[]).is_empty());
        let _ = tx.prepare(b"discarded");
        assert_eq!(tx.stream.len(), 512);
        let data: Vec<_> = (0..65537usize).map(|i| (i % 233) as u8).collect();
        let mut encrypted = Vec::new();
        while encrypted.len() < data.len() {
            let part = tx.prepare(&data[encrypted.len()..]);
            let n = part.len().min(1003);
            encrypted.extend_from_slice(&part[..n]);
            tx.advance(n);
        }
        // Compare against RustCrypto directly across all window boundaries.
        let mut reference = Rc4::<U20>::new((&[12u8; 20]).into());
        reference.apply_keystream(&mut [0; 1024]);
        reference.apply_keystream(&mut encrypted);
        assert_eq!(encrypted, data);
    }
}
