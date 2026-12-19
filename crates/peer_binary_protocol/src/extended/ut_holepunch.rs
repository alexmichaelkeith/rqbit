//! BEP 55 binary payloads. Addresses and error codes use network byte order.
use std::{
    io::Write,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use crate::{DoubleBufHelper, MessageDeserializeError, SerializeError};

pub const EXTENSION_ID: u8 = 2;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Holepunch {
    Rendezvous(SocketAddr),
    Connect(SocketAddr),
    Error(SocketAddr, u32),
}

pub const NO_SUCH_PEER: u32 = 1;
pub const NOT_CONNECTED: u32 = 2;
pub const NO_SUPPORT: u32 = 3;
pub const NO_SELF: u32 = 4;

impl Holepunch {
    pub(super) fn write(&self, out: &mut impl Write) -> Result<(), SerializeError> {
        let (kind, addr, code) = match *self {
            Self::Rendezvous(addr) => (0, addr, 0),
            Self::Connect(addr) => (1, addr, 0),
            Self::Error(addr, code) => (2, addr, code),
        };
        out.write_all(&[kind, u8::from(addr.is_ipv6())])?;
        match addr.ip() {
            IpAddr::V4(ip) => out.write_all(&ip.octets())?,
            IpAddr::V6(ip) => out.write_all(&ip.octets())?,
        }
        out.write_all(&addr.port().to_be_bytes())?;
        out.write_all(&code.to_be_bytes())?;
        Ok(())
    }

    pub(super) fn read(mut buf: DoubleBufHelper<'_>) -> Result<Self, MessageDeserializeError> {
        let invalid = MessageDeserializeError::InvalidHolepunch;
        if !matches!(buf.len(), 12 | 24) {
            return Err(invalid);
        }
        let kind = buf
            .read_u8()
            .ok_or(MessageDeserializeError::InvalidHolepunch)?;
        let family = buf
            .read_u8()
            .ok_or(MessageDeserializeError::InvalidHolepunch)?;
        fn array<const N: usize>(
            buf: &mut DoubleBufHelper<'_>,
        ) -> Result<[u8; N], MessageDeserializeError> {
            let mut out = [0; N];
            for v in &mut out {
                *v = buf
                    .read_u8()
                    .ok_or(MessageDeserializeError::InvalidHolepunch)?;
            }
            Ok(out)
        }
        let ip = match (family, buf.len()) {
            (0, 10) => IpAddr::V4(Ipv4Addr::from(array::<4>(&mut buf)?)),
            (1, 22) => IpAddr::V6(Ipv6Addr::from(array::<16>(&mut buf)?)),
            _ => return Err(invalid),
        };
        let addr = SocketAddr::new(ip, u16::from_be_bytes(array(&mut buf)?));
        let code = u32::from_be_bytes(array(&mut buf)?);
        match (kind, code) {
            (0, 0) => Ok(Self::Rendezvous(addr)),
            (1, 0) => Ok(Self::Connect(addr)),
            (2, 1..) => Ok(Self::Error(addr, code)),
            _ => Err(invalid),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extended::{ExtendedMessage, PeerExtendedMessageIds};
    #[test]
    fn holepunch_supports_split_ipv4_and_ipv6_frames() {
        for addr in [
            "127.0.0.1:1234".parse().unwrap(),
            "[::1]:4567".parse().unwrap(),
        ] {
            for value in [
                Holepunch::Rendezvous(addr),
                Holepunch::Connect(addr),
                Holepunch::Error(addr, NO_SUPPORT),
            ] {
                let mut data = [0u8; 26];
                let msg = ExtendedMessage::Holepunch(value);
                let n = msg
                    .serialize(&mut data, &|| PeerExtendedMessageIds {
                        ut_holepunch: Some(79),
                        ..Default::default()
                    })
                    .unwrap();
                assert_eq!(data[0], 79);
                data[0] = EXTENSION_ID;
                assert_eq!(n, if addr.is_ipv4() { 13 } else { 25 });
                for split in 0..=n {
                    assert_eq!(
                        ExtendedMessage::deserialize(DoubleBufHelper::new(
                            &data[..split],
                            &data[split..n]
                        ))
                        .unwrap(),
                        msg
                    );
                }
                for size in [n - 1, n + 1] {
                    assert!(
                        ExtendedMessage::deserialize(DoubleBufHelper::new(&data[..size], &[]))
                            .is_err()
                    );
                }
            }
        }
    }

    #[test]
    fn holepunch_rejects_bad_type_address_family_and_status() {
        let mut bytes = [0u8; 12];
        for i in [0, 1, 11] {
            bytes[i] = 9;
            assert!(Holepunch::read(DoubleBufHelper::new(&bytes, &[])).is_err());
            bytes[i] = 0;
        }
    }
}
