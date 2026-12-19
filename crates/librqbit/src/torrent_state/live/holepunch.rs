//! BEP 55. Only a negotiated, connected peer in this swarm can be a relay.
//! Send simultaneous connects through the usual admission and encryption path.
use super::{PeerHandler, PeerState, PeerTx, TorrentStateLive, WriterRequest};
use peer_binary_protocol::{
    Message,
    extended::{
        ExtendedMessage,
        ut_holepunch::{Holepunch, NO_SELF, NO_SUCH_PEER, NO_SUPPORT, NOT_CONNECTED},
    },
};
use std::{
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

fn send(tx: &PeerTx, message: Holepunch) {
    let _ = tx.send(WriterRequest::Message(Message::Extended(
        ExtendedMessage::Holepunch(message),
    )));
}

// Do not let an untrusted relay induce connections to the local network or
// privileged ports. Use the same checks on IPv4-mapped IPv6 endpoints.
fn routable(addr: SocketAddr) -> bool {
    if addr.port() < 1024 {
        return false;
    }
    match addr.ip().to_canonical() {
        IpAddr::V4(ip) => {
            let [a, b, ..] = ip.octets();
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_documentation()
                && a != 0
                && a < 224
                && !(a == 100 && (64..128).contains(&b))
                && !(a == 198 && matches!(b, 18 | 19))
        }
        IpAddr::V6(ip) => ip.segments()[0] >> 13 == 1 && ip.segments()[..2] != [0x2001, 0xdb8],
    }
}

fn relay(
    target: SocketAddr,
    origin: SocketAddr,
    own: Option<SocketAddr>,
    other: Option<(bool, PeerTx)>,
    tx: &PeerTx,
) {
    let err = if Some(target) == own {
        NO_SELF
    } else if target == origin || target.is_ipv4() != origin.is_ipv4() || target.port() == 0 {
        NO_SUCH_PEER
    } else {
        match other {
            Some((true, peer)) => {
                send(&peer, Holepunch::Connect(origin));
                send(tx, Holepunch::Connect(target));
                return;
            }
            Some((false, _)) => NO_SUPPORT,
            None => NOT_CONNECTED,
        }
    };
    send(tx, Holepunch::Error(target, err));
}

impl TorrentStateLive {
    pub(super) fn can_punch(&self) -> bool {
        !self.metadata.info.info().private && self.shared.connector.supports_holepunch()
    }

    pub(super) fn try_rendezvous(&self, addr: SocketAddr) {
        if !self.can_punch() || !routable(addr) {
            return;
        }
        // Consume the referral, so a failed attempt does not loop.
        let Some(relay) = self
            .peers
            .with_peer_mut(addr, "take relay", |p| p.holepunch_relay.take())
            .flatten()
        else {
            return;
        };
        self.peers.with_live(relay, |p| {
            if p.holepunch {
                send(&p.tx, Holepunch::Rendezvous(addr));
            }
        });
    }

    fn punch(&self, target: SocketAddr) {
        if !routable(target) {
            return;
        }
        let fresh = self.peers.add_if_not_seen(target).is_some();
        let enqueue = self.peers.with_peer_mut(target, "queue holepunch", |peer| {
            let mut enqueue = fresh;
            match peer.get_state() {
                PeerState::Dead | PeerState::NotNeeded => {
                    peer.set_state(PeerState::Queued, &self.peers);
                    enqueue = true;
                }
                PeerState::Queued => {}
                PeerState::Live(_) | PeerState::Connecting(_) => return false,
            }
            peer.punch_next = true;
            enqueue
        });
        if enqueue == Some(true) {
            let _ = self.peer_queue_tx.send(target);
        }
    }
}

impl PeerHandler {
    pub(super) fn handle_holepunch(&self, msg: Holepunch) {
        if !self.state.can_punch() || matches!(msg, Holepunch::Error(..)) {
            return;
        }
        let negotiated = self
            .state
            .peers
            .with_live_mut(self.addr, "holepunch", |live| {
                if !live.holepunch
                    || live
                        .last_punch
                        .is_some_and(|last| last.elapsed() < Duration::from_secs(1))
                {
                    return false;
                }
                live.last_punch = Some(Instant::now());
                true
            });
        if negotiated != Some(true) {
            return;
        }
        let own = self
            .state
            .shared
            .session
            .upgrade()
            .and_then(|s| s.listen_addr());
        match msg {
            Holepunch::Rendezvous(target) => {
                let peer = self
                    .state
                    .peers
                    .with_live(target, |p| (p.holepunch, p.tx.clone()));
                relay(target, self.addr, own, peer, &self.tx);
            }
            Holepunch::Connect(target) if target != self.addr && Some(target) != own => {
                self.state.punch(target)
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc::unbounded_channel;
    #[test]
    fn holepunch_relay_swaps_connected_endpoints_and_returns_specific_errors() {
        let a = ([127, 0, 0, 1], 2000).into();
        let b = ([127, 0, 0, 1], 3000).into();
        let (tx, mut rx) = unbounded_channel();
        let (other, mut remote) = unbounded_channel();
        let value = |msg| match msg {
            WriterRequest::Message(Message::Extended(ExtendedMessage::Holepunch(m))) => m,
            _ => panic!("expected a holepunch message"),
        };
        relay(b, a, None, Some((true, other.clone())), &tx);
        assert_eq!(value(remote.try_recv().unwrap()), Holepunch::Connect(a));
        assert_eq!(value(rx.try_recv().unwrap()), Holepunch::Connect(b));
        relay(b, a, None, None, &tx);
        relay(b, a, None, Some((false, other)), &tx);
        relay(b, a, Some(b), None, &tx);
        for code in [NOT_CONNECTED, NO_SUPPORT, NO_SELF] {
            assert_eq!(value(rx.try_recv().unwrap()), Holepunch::Error(b, code));
        }
        assert!(remote.is_empty());
    }
    #[test]
    fn holepunch_rejects_local_and_reserved_destinations() {
        for addr in [
            "127.0.0.1:8181",
            "[::1]:1234",
            "[::ffff:127.0.0.1]:8181",
            "10.0.0.1:8888",
            "[fe80::1]:8888",
            "100.64.0.1:6881",
            "224.0.0.1:6881",
            "0.0.0.0:1234",
        ] {
            assert!(!routable(addr.parse().unwrap()));
        }
    }
}
