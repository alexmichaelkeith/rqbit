//! BEP 52 uses ordinary binary peer messages 21, 22 and 23, independent
//! of BEP 10 extension negotiation. Each carries the same 48-byte header.
use crate::{DoubleBufHelper, MessageDeserializeError, SerializeError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HashRequest {
    pub root: [u8; 32],
    pub base_layer: u32,
    pub index: u32,
    pub length: u32,
    pub proof_layers: u32,
}

impl HashRequest {
    pub fn valid(&self) -> bool {
        (2..=512).contains(&self.length)
            && self.length.is_power_of_two()
            && self.index.is_multiple_of(self.length)
            && self.index.checked_add(self.length).is_some()
            && self.base_layer <= 32
            && self.proof_layers <= 32
    }

    pub fn expected_hashes(&self) -> Option<usize> {
        if !self.valid() {
            return None;
        }
        let omitted = self.length.ilog2() - 1;
        Some((self.length + self.proof_layers.saturating_sub(omitted)) as usize)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HashMessage {
    Request(HashRequest),
    Hashes(HashRequest, Vec<[u8; 32]>),
    Reject(HashRequest),
}

impl HashMessage {
    pub(crate) fn encode(&self, buf: &mut [u8]) -> Result<(u8, usize), SerializeError> {
        let (kind, request, hashes): (u8, &HashRequest, &[[u8; 32]]) = match self {
            Self::Request(r) => (21, r, &[]),
            Self::Hashes(r, hashes) if r.expected_hashes() == Some(hashes.len()) => (22, r, hashes),
            Self::Hashes(..) => return Err(SerializeError::InvalidHashes),
            Self::Reject(r) => (23, r, &[]),
        };
        let len = 48 + 32 * hashes.len();
        let bytes = buf.get_mut(..len).ok_or(SerializeError::NoSpaceInBuffer)?;
        bytes[..32].copy_from_slice(&request.root);
        for (dst, n) in bytes[32..48].chunks_exact_mut(4).zip([
            request.base_layer,
            request.index,
            request.length,
            request.proof_layers,
        ]) {
            dst.copy_from_slice(&n.to_be_bytes());
        }
        for (dst, h) in bytes[48..].chunks_exact_mut(32).zip(hashes) {
            dst.copy_from_slice(h);
        }
        Ok((kind, len))
    }

    pub(crate) fn decode(
        kind: u8,
        mut buf: DoubleBufHelper<'_>,
    ) -> Result<Self, MessageDeserializeError> {
        let err = MessageDeserializeError::InvalidHashes;
        if buf.len() < 48 {
            return Err(err);
        }
        let read_hash = |b: &mut DoubleBufHelper<'_>| {
            let mut hash = [0; 32];
            for v in &mut hash {
                *v = b.read_u8().expect("length checked");
            }
            hash
        };
        let r = HashRequest {
            root: read_hash(&mut buf),
            base_layer: buf.read_u32_be().unwrap(),
            index: buf.read_u32_be().unwrap(),
            length: buf.read_u32_be().unwrap(),
            proof_layers: buf.read_u32_be().unwrap(),
        };
        match kind {
            21 if buf.len() == 0 => Ok(Self::Request(r)),
            23 if buf.len() == 0 => Ok(Self::Reject(r)),
            22 if r.expected_hashes().is_some_and(|n| buf.len() == n * 32) => {
                let hashes = (0..buf.len() / 32).map(|_| read_hash(&mut buf)).collect();
                Ok(Self::Hashes(r, hashes))
            }
            _ => Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MAX_MSG_LEN, Message};
    #[test]
    fn v2_hash_messages_round_trip_across_split_headers_and_payload() {
        let r = HashRequest {
            root: [15; 32],
            base_layer: 1,
            index: 4,
            length: 4,
            proof_layers: 3,
        };
        assert_eq!(r.expected_hashes(), Some(6));
        for msg in [
            HashMessage::Request(r),
            HashMessage::Hashes(r, vec![[3; 32]; 6]),
            HashMessage::Reject(r),
        ] {
            let mut buf = [0; MAX_MSG_LEN];
            let n = Message::Hashes(msg.clone())
                .serialize(&mut buf, &Default::default)
                .unwrap();
            for offset in 0..=n {
                let (Message::Hashes(actual), len) =
                    Message::deserialize(&buf[..offset], &buf[offset..n]).unwrap()
                else {
                    panic!()
                };
                assert_eq!(actual, msg);
                assert_eq!(n, len);
            }
        }
    }

    #[test]
    fn v2_hashes_enforce_alignment_and_limits_before_allocation() {
        let r = HashRequest {
            root: [1; 32],
            base_layer: 0,
            index: 0,
            length: 512,
            proof_layers: 31,
        };
        assert!(r.valid());
        assert!(r.expected_hashes().unwrap() * 32 + 53 < crate::MAX_MSG_LEN);
        for length in [0, 1, 3, 1024, u32::MAX] {
            assert_eq!(HashRequest { length, ..r }.expected_hashes(), None);
        }
        assert!(!HashRequest { index: 1, ..r }.valid());
        assert!(
            !HashRequest {
                proof_layers: 80,
                ..r
            }
            .valid()
        );
        assert!(HashMessage::Hashes(r, vec![]).encode(&mut [0; 48]).is_err());
    }
}
