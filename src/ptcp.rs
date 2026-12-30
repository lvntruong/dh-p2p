use async_trait::async_trait;
use std::{
    cmp,
    collections::VecDeque,
    io,
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;

/// How long to wait for a missing packet before carrying on without it.
const GAP_TIMEOUT: Duration = Duration::from_secs(1);
/// How many out-of-order packets to hold while waiting for a missing one.
const MAX_PENDING: usize = 512;
/// An offset further away than this is a renumbered stream, not a lost or late
/// packet.
const MAX_GAP: i32 = 1 << 20;
/// How many sent packets may wait for an acknowledgment.
const MAX_UNACKED: usize = 256;
/// Delay before the first retransmission, doubled up to 3 times.
const RETRANSMIT_DELAY: Duration = Duration::from_millis(500);
/// The peer is considered gone after this many, which takes about a minute.
const MAX_RETRANSMITS: u32 = 16;

pub fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn be_u32(data: &[u8], offset: usize) -> io::Result<u32> {
    data.get(offset..offset + 4)
        .map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
        .ok_or_else(|| invalid_data("Truncated PTCP packet"))
}

/// Signed distance between two wrapping stream offsets.
fn distance(to: u32, from: u32) -> i32 {
    to.wrapping_sub(from) as i32
}

pub enum PTCPEvent {
    Connect(u32),
    Disconnect(u32),
    Data(u32, Vec<u8>),
}

#[derive(Clone, PartialEq)]
pub struct PTCPPayload {
    pub realm: u32,
    pub data: Vec<u8>,
}

#[derive(Clone, PartialEq)]
pub enum PTCPBody {
    Sync,
    Command(Vec<u8>),
    Payload(PTCPPayload),
    Bind(u32, u32),
    Status(u32, String),
    Heartbeat,
    Empty,
}

#[derive(Clone)]
pub struct PTCPPacket {
    sent: u32,
    recv: u32,
    pid: u32,
    lmid: u32,
    rmid: u32,
    /// Size of the body on the wire
    len: u32,
    pub body: PTCPBody,
}

impl PTCPPayload {
    fn parse(data: &[u8]) -> io::Result<PTCPPayload> {
        // the first 4 bytes are the header
        let length = be_u32(data, 0)? & 0xFFFF;
        let realm = be_u32(data, 4)?;
        let padding = be_u32(data, 8)?;
        let data = data[12..].to_vec();

        if padding != 0 {
            return Err(invalid_data("Invalid PTCP payload padding"));
        }

        if length as usize != data.len() {
            return Err(invalid_data("Invalid PTCP payload length"));
        }

        Ok(PTCPPayload { realm, data })
    }

    fn serialize(&self) -> Vec<u8> {
        let length = self.data.len() as u32;
        let header = 0x10000000 | length;
        let header = header.to_be_bytes();
        let realm = self.realm.to_be_bytes();
        let padding = 0u32.to_be_bytes();

        [
            header.to_vec(),
            realm.to_vec(),
            padding.to_vec(),
            self.data.clone(),
        ]
        .concat()
    }
}

impl std::fmt::Debug for PTCPPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "length: {}, realm: 0x{:08x}, data: [{}{}]",
            self.data.len(),
            self.realm,
            self.data[0..cmp::min(self.data.len(), 16)]
                .iter()
                .map(|b| format!("{:02x}", b))
                .collect::<Vec<_>>()
                .join(" "),
            if self.data.len() > 16 { " ..." } else { "" },
        )
    }
}

impl std::fmt::Debug for PTCPBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PTCPBody::Sync => write!(f, "Sync"),
            PTCPBody::Command(data) => write!(
                f,
                "Command([{}])",
                data.iter()
                    .map(|b| format!("{:02x}", b))
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
            PTCPBody::Payload(payload) => write!(f, "{:?}", payload),
            PTCPBody::Bind(realm, port) => {
                write!(f, "Bind {{ realm: 0x{:08x}, port: {} }}", realm, port)
            }
            PTCPBody::Status(realm, status) => {
                write!(f, "Status {{ realm: 0x{:08x}, status: {} }}", realm, status)
            }
            PTCPBody::Heartbeat => write!(f, "Heartbeat"),
            PTCPBody::Empty => write!(f, "Empty"),
        }
    }
}

impl std::fmt::Debug for PTCPPacket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PTCPPacket {{ sent: {}, recv: {}, pid: 0x{:08x}, lmid: 0x{:08x}, rmid: 0x{:08x}, body: {:?} }}",
            self.sent, self.recv, self.pid, self.lmid, self.rmid, self.body
        )
    }
}

impl PTCPBody {
    fn parse(data: &[u8]) -> io::Result<PTCPBody> {
        if data.is_empty() {
            return Ok(PTCPBody::Empty);
        }

        if data.len() < 4 {
            return Err(invalid_data("Truncated PTCP body"));
        }

        Ok(match data[0] {
            0x00 => PTCPBody::Sync,
            0x10 => PTCPBody::Payload(PTCPPayload::parse(data)?),
            0x11 => PTCPBody::Bind(be_u32(data, 4)?, be_u32(data, 12)?),
            0x12 => {
                let realm = be_u32(data, 4)?;
                let status = data
                    .get(12..)
                    .ok_or_else(|| invalid_data("Truncated PTCP status"))?;
                PTCPBody::Status(realm, String::from_utf8_lossy(status).to_string())
            }
            0x13 => PTCPBody::Heartbeat,
            _ => PTCPBody::Command(data.to_vec()),
        })
    }

    fn serialize(&self) -> Vec<u8> {
        match self {
            PTCPBody::Sync => b"\x00\x03\x01\x00".to_vec(),
            PTCPBody::Command(data) => data.to_vec(),
            PTCPBody::Payload(payload) => payload.serialize(),
            PTCPBody::Bind(realm, port) => [
                b"\x11\x00\x00\x00".to_vec(),
                realm.to_be_bytes().to_vec(),
                b"\x00\x00\x00\x00".to_vec(),
                port.to_be_bytes().to_vec(),
                b"\x7f\x00\x00\x01".to_vec(),
            ]
            .concat(),
            PTCPBody::Status(realm, status) => [
                b"\x12\x00\x00\x00".to_vec(),
                realm.to_be_bytes().to_vec(),
                b"\x00\x00\x00\x00".to_vec(),
                status.as_bytes().to_vec(),
            ]
            .concat(),
            PTCPBody::Heartbeat => b"\x13\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00".to_vec(),
            PTCPBody::Empty => Vec::new(),
        }
    }

    fn len(&self) -> usize {
        match self {
            PTCPBody::Sync => 4,
            PTCPBody::Command(data) => data.len(),
            PTCPBody::Payload(payload) => payload.data.len() + 12,
            PTCPBody::Bind(_, _) => 20,
            PTCPBody::Status(_, status) => status.len() + 12,
            PTCPBody::Heartbeat => 12,
            PTCPBody::Empty => 0,
        }
    }
}

impl PTCPPacket {
    pub fn parse(data: &[u8]) -> io::Result<PTCPPacket> {
        if !data.starts_with(b"PTCP") {
            return Err(invalid_data("Not a PTCP packet"));
        }

        let body = data
            .get(24..)
            .ok_or_else(|| invalid_data("Truncated PTCP header"))?;

        Ok(PTCPPacket {
            sent: be_u32(data, 4)?,
            recv: be_u32(data, 8)?,
            pid: be_u32(data, 12)?,
            lmid: be_u32(data, 16)?,
            rmid: be_u32(data, 20)?,
            len: body.len() as u32,
            body: PTCPBody::parse(body)?,
        })
    }

    pub fn serialize(&self) -> Vec<u8> {
        [
            b"PTCP".to_vec(),
            self.sent.to_be_bytes().to_vec(),
            self.recv.to_be_bytes().to_vec(),
            self.pid.to_be_bytes().to_vec(),
            self.lmid.to_be_bytes().to_vec(),
            self.rmid.to_be_bytes().to_vec(),
            self.body.serialize(),
        ]
        .concat()
    }

    fn try_print_data(&self) {
        if let PTCPBody::Payload(p) = &self.body {
            if p.data.len() > 4 && p.data.iter().all(|b| *b < 0x80) {
                println!("{}", String::from_utf8_lossy(&p.data));
            }
        }
    }
}

struct Unacked {
    packet: PTCPPacket,
    sent_at: Instant,
    attempts: u32,
}

impl Unacked {
    fn is_due(&self, now: Instant) -> bool {
        let delay = RETRANSMIT_DELAY * 2u32.pow(self.attempts.min(3));
        now.saturating_duration_since(self.sent_at) >= delay
    }
}

/**
 * One end of a PTCP stream.
 *
 * `sent` and `recv` in the packet header are read as TCP-like stream offsets.
 * This comes from reverse engineering, so nothing is resent to a peer whose
 * acknowledgments contradict it.
 */
pub struct PTCPSession {
    sent: u32,
    recv: u32,
    count: u32,
    id: u32,
    rmid: u32,

    /// Offset of the next packet from the peer, once the first one is known
    expected: Option<u32>,
    /// Packets that arrived ahead of a missing one
    pending: Vec<PTCPPacket>,
    gap_since: Option<Instant>,

    unacked: VecDeque<Unacked>,
    /// Whether the peer acknowledges offsets the way we expect. None until it
    /// has acknowledged something; nothing is resent unless this is Some(true).
    reliable: Option<bool>,
}

impl PTCPSession {
    pub fn new() -> PTCPSession {
        PTCPSession {
            sent: 0,
            recv: 0,
            count: 0,
            id: 0,
            rmid: 0,
            expected: None,
            pending: Vec::new(),
            gap_since: None,
            unacked: VecDeque::new(),
            reliable: None,
        }
    }

    pub fn send(&mut self, body: PTCPBody) -> PTCPPacket {
        let packet = PTCPPacket {
            sent: self.sent,
            recv: self.recv,
            pid: match body {
                PTCPBody::Sync => 0x0002FFFF,
                // the counter only has the lower 16 bits to itself
                _ => 0x0000FFFF - (self.count & 0xFFFF),
            },
            lmid: self.id,
            rmid: self.rmid,
            len: body.len() as u32,
            body,
        };

        /*
         * Update counters
         */
        self.sent = self.sent.wrapping_add(packet.len);
        self.id = self.id.wrapping_add(1);

        if !matches!(packet.body, PTCPBody::Sync | PTCPBody::Empty) {
            self.count = self.count.wrapping_add(1);
        }

        if packet.len > 0 && self.reliable != Some(false) {
            if self.reliable.is_none() && self.unacked.len() >= MAX_UNACKED {
                self.unacked.pop_front();
            }

            self.unacked.push_back(Unacked {
                packet: packet.clone(),
                sent_at: Instant::now(),
                attempts: 0,
            });
        }

        packet
    }

    /// Whether there is room for more data on its way to the peer.
    pub fn can_send(&self) -> bool {
        self.reliable != Some(true) || self.unacked.len() < MAX_UNACKED / 2
    }

    /// Take in a packet, returning the bodies that are now ready, in order.
    pub fn recv(&mut self, packet: PTCPPacket) -> Vec<PTCPBody> {
        self.rmid = packet.lmid;
        self.acknowledge(packet.recv);

        if packet.len == 0 {
            return Vec::new();
        }

        let ahead = self.expected.map_or(0, |e| distance(packet.sent, e));

        // a duplicate, or too late as the stream has already moved past it
        if (-MAX_GAP..0).contains(&ahead) {
            return Vec::new();
        }

        if (1..=MAX_GAP).contains(&ahead) {
            if !self.pending.iter().any(|p| p.sent == packet.sent) {
                self.pending.push(packet);
            }
            self.gap_since.get_or_insert_with(Instant::now);

            return if self.pending.len() > MAX_PENDING {
                self.skip_gap()
            } else {
                Vec::new()
            };
        }

        let mut ready = vec![self.deliver(packet)];
        self.drain_pending(&mut ready);
        ready
    }

    /// Give up on a packet that has been missing for too long.
    pub fn flush_gap(&mut self, now: Instant) -> Vec<PTCPBody> {
        match self.gap_since {
            Some(since) if now.saturating_duration_since(since) >= GAP_TIMEOUT => self.skip_gap(),
            _ => Vec::new(),
        }
    }

    /// The oldest unacknowledged packet, if it is due to be sent again.
    pub fn retransmit(&mut self, now: Instant) -> Option<PTCPPacket> {
        if self.reliable != Some(true) {
            return None;
        }

        let (recv, rmid) = (self.recv, self.rmid);
        let oldest = self.unacked.front_mut()?;

        if !oldest.is_due(now) {
            return None;
        }

        oldest.attempts += 1;
        oldest.sent_at = now;
        oldest.packet.recv = recv;
        oldest.packet.rmid = rmid;

        Some(oldest.packet.clone())
    }

    /// Whether the peer has not acknowledged a packet despite all attempts. As
    /// the stream cannot go on without it, the session is lost.
    pub fn is_stalled(&self) -> bool {
        self.unacked
            .front()
            .is_some_and(|oldest| oldest.attempts >= MAX_RETRANSMITS)
    }

    fn stop_retransmitting(&mut self) {
        self.reliable = Some(false);
        self.unacked.clear();
    }

    fn acknowledge(&mut self, offset: u32) {
        let Some(oldest) = self.unacked.front() else {
            return;
        };

        if distance(offset, oldest.packet.sent) <= 0 {
            return;
        }

        let end = |u: &Unacked| u.packet.sent.wrapping_add(u.packet.len);

        match self.unacked.iter().position(|u| end(u) == offset) {
            Some(index) => {
                let resent = self.unacked[index].attempts > 0;
                self.unacked.drain(..=index);
                self.reliable = Some(true);

                // The next packet has only now become the one to wait for. If
                // the last one was lost, this one likely was too: resend it
                // without another delay.
                if let Some(next) = self.unacked.front_mut() {
                    let now = Instant::now();
                    next.attempts = 0;
                    next.sent_at = match now.checked_sub(RETRANSMIT_DELAY) {
                        Some(due) if resent => due,
                        _ => now,
                    };
                }
            }
            // not an offset we ever sent up to: it must mean something else
            None => self.stop_retransmitting(),
        }
    }

    fn deliver(&mut self, packet: PTCPPacket) -> PTCPBody {
        self.recv = self.recv.wrapping_add(packet.len);
        self.expected = Some(packet.sent.wrapping_add(packet.len));

        packet.body
    }

    fn drain_pending(&mut self, ready: &mut Vec<PTCPBody>) {
        while let Some(index) = self
            .pending
            .iter()
            .position(|p| Some(p.sent) == self.expected)
        {
            let packet = self.pending.swap_remove(index);
            ready.push(self.deliver(packet));

            // another packet may still be missing further ahead
            self.gap_since = Some(Instant::now());
        }

        if let Some(expected) = self.expected {
            self.pending.retain(|p| distance(p.sent, expected) > 0);
        }

        if self.pending.is_empty() {
            self.gap_since = None;
        }
    }

    fn skip_gap(&mut self) -> Vec<PTCPBody> {
        let mut ready = Vec::new();

        if let Some(expected) = self.expected {
            if let Some(gap) = self
                .pending
                .iter()
                .map(|p| distance(p.sent, expected))
                .min()
            {
                println!("Lost {} bytes from the device, carrying on.", gap);

                let next = expected.wrapping_add(gap as u32);
                self.expected = Some(next);
                self.recv = self.recv.wrapping_add(gap as u32);
            }
        }

        self.drain_pending(&mut ready);
        ready
    }
}

#[async_trait]
pub trait PTCP {
    async fn ptcp_request(&self, packet: PTCPPacket) -> io::Result<()>;
    async fn ptcp_read(&self) -> io::Result<PTCPPacket>;
}

#[async_trait]
impl PTCP for UdpSocket {
    async fn ptcp_request(&self, packet: PTCPPacket) -> io::Result<()> {
        println!(">>> {}", self.peer_addr()?);
        println!("{:?}", packet);
        packet.try_print_data();
        println!("---");

        self.send(&packet.serialize()).await?;
        Ok(())
    }

    /// Cancel safe: the only await point is the read itself.
    async fn ptcp_read(&self) -> io::Result<PTCPPacket> {
        let mut buf = vec![0u8; 65536];
        let n = self.recv(&mut buf).await?;

        println!("<<< {}", self.peer_addr()?);
        let packet = PTCPPacket::parse(&buf[0..n])?;
        println!("{:?}", packet);
        packet.try_print_data();
        println!("---");

        Ok(packet)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(byte: u8) -> PTCPBody {
        PTCPBody::Payload(PTCPPayload {
            realm: 1,
            data: vec![byte; 8],
        })
    }

    /// Everything the peer would send for the given bodies.
    fn packets(bodies: Vec<PTCPBody>) -> Vec<PTCPPacket> {
        let mut peer = PTCPSession::new();
        bodies.into_iter().map(|b| peer.send(b)).collect()
    }

    fn later(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    #[test]
    fn packets_survive_a_round_trip() {
        for body in [
            PTCPBody::Sync,
            PTCPBody::Command(vec![0x17, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9]),
            data(1),
            PTCPBody::Bind(7, 554),
            PTCPBody::Status(7, "CONN".to_string()),
            PTCPBody::Heartbeat,
            PTCPBody::Empty,
        ] {
            let packet = PTCPSession::new().send(body.clone());
            let parsed = PTCPPacket::parse(&packet.serialize()).unwrap();
            assert_eq!(parsed.body, body);
            assert_eq!(parsed.len, packet.len);
        }
    }

    #[test]
    fn malformed_packets_are_errors() {
        assert!(PTCPPacket::parse(b"").is_err());
        assert!(PTCPPacket::parse(b"\xfe\xfe\xff\xe7").is_err());
        assert!(PTCPPacket::parse(b"PTCP\0\0").is_err());

        for kind in [0x10, 0x11, 0x12] {
            let mut packet = PTCPSession::new().send(PTCPBody::Empty).serialize();
            packet.extend_from_slice(&[kind, 0, 0, 0]);
            assert!(PTCPPacket::parse(&packet).is_err());
        }
    }

    #[test]
    fn packet_id_wraps_within_16_bits() {
        let mut session = PTCPSession::new();
        session.count = 0xFFFF;
        assert_eq!(session.send(PTCPBody::Heartbeat).pid, 0);
        assert_eq!(session.send(PTCPBody::Heartbeat).pid, 0xFFFF);
    }

    #[test]
    fn offsets_wrap_after_4_gib() {
        let mut peer = PTCPSession::new();
        peer.sent = u32::MAX - 3;
        let mut session = PTCPSession::new();
        session.recv = u32::MAX - 3;

        assert_eq!(session.recv(peer.send(data(1))).len(), 1);
        assert_eq!(session.recv(peer.send(data(2))).len(), 1);
        assert_eq!(session.recv, 36);
        assert_eq!(peer.sent, 36);
    }

    #[test]
    fn duplicates_are_dropped() {
        let p = packets(vec![data(1), data(2)]);
        let mut session = PTCPSession::new();
        session.recv(p[0].clone());
        session.recv(p[1].clone());
        assert!(session.recv(p[0].clone()).is_empty());
        assert_eq!(session.recv, 40);
    }

    #[test]
    fn reordered_packets_are_put_back_in_order() {
        let p = packets(vec![data(1), data(2), data(3)]);
        let mut session = PTCPSession::new();
        assert!(session.recv(p[0].clone()) == [data(1)]);
        assert!(session.recv(p[2].clone()).is_empty());
        assert_eq!(session.recv, 20, "must not acknowledge past the gap");
        assert!(session.recv(p[1].clone()) == [data(2), data(3)]);
        assert_eq!(session.recv, 60);
        assert!(session.flush_gap(later(5000)).is_empty());
    }

    #[test]
    fn a_lost_packet_does_not_stall_the_stream() {
        let p = packets(vec![data(1), data(2), data(3), data(4)]);
        let mut session = PTCPSession::new();
        session.recv(p[0].clone());
        session.recv(p[2].clone());
        assert!(session.flush_gap(Instant::now()).is_empty());
        assert!(session.flush_gap(later(1500)) == [data(3)]);
        assert!(session.recv(p[1].clone()).is_empty(), "arrived too late");
        assert!(session.recv(p[3].clone()) == [data(4)]);
        assert_eq!(session.recv, 80);
    }

    #[test]
    fn late_packets_do_not_rewind_the_stream() {
        let p = packets((0..10).map(data).collect());
        let mut session = PTCPSession::new();
        // two separate losses, both given up on
        for i in [0, 2, 4, 5] {
            session.recv(p[i].clone());
            session.flush_gap(later(5000));
        }
        assert!(session.recv(p[1].clone()).is_empty());
        assert!(session.recv(p[6].clone()) == [data(6)]);
        assert_eq!(session.recv, 140);
    }

    #[test]
    fn very_old_duplicates_are_dropped() {
        let p = packets((0..3000).map(|i| data(i as u8)).collect());
        let mut session = PTCPSession::new();
        for packet in &p {
            session.recv(packet.clone());
        }
        assert!(session.recv(p[0].clone()).is_empty());
        assert_eq!(session.recv, 60_000);
    }

    #[test]
    fn a_renumbered_stream_is_still_delivered() {
        let mut session = PTCPSession::new();
        session.recv(packets(vec![data(1)]).remove(0));

        let mut peer = PTCPSession::new();
        peer.sent = 1 << 30;
        assert!(session.recv(peer.send(data(2))) == [data(2)]);
        assert!(session.recv(peer.send(data(3))) == [data(3)]);
        assert_eq!(session.recv, 60);
    }

    #[test]
    fn unacknowledged_packets_are_resent_unchanged() {
        let mut session = PTCPSession::new();
        let mut peer = PTCPSession::new();
        peer.recv(session.send(PTCPBody::Sync));
        session.recv(peer.send(PTCPBody::Sync));

        let lost = session.send(data(1));
        assert!(session.retransmit(Instant::now()).is_none());
        let again = session.retransmit(later(600)).unwrap();
        assert_eq!(again.serialize(), lost.serialize());

        assert!(peer.recv(again) == [data(1)]);
        session.recv(peer.send(PTCPBody::Empty));
        assert!(session.retransmit(later(60_000)).is_none());
    }

    #[test]
    fn nothing_is_resent_to_a_peer_that_never_acknowledges() {
        let mut session = PTCPSession::new();
        session.send(data(1));
        assert!(session.retransmit(later(60_000)).is_none());
    }

    #[test]
    fn unknown_acknowledgments_disable_resending() {
        let mut session = PTCPSession::new();
        let mut peer = PTCPSession::new();
        session.send(PTCPBody::Sync);
        session.send(data(1));
        peer.recv = 11;
        session.recv(peer.send(PTCPBody::Empty));
        session.send(data(2));
        assert!(session.retransmit(later(60_000)).is_none());
        assert!(session.can_send());
    }

    #[test]
    fn a_long_outage_loses_nothing() {
        let mut session = PTCPSession::new();
        let mut peer = PTCPSession::new();
        peer.recv(session.send(PTCPBody::Sync));
        session.recv(peer.send(PTCPBody::Empty));

        for i in 0..5 {
            session.send(data(i));
        }
        for i in 1..10 {
            assert!(session.retransmit(later(i * 4000)).is_some());
        }
        assert!(!session.is_stalled());

        // back online: the rest follows without another long wait each
        for i in 0..5 {
            let packet = session.retransmit(later(60_000)).unwrap();
            assert!(peer.recv(packet) == [data(i)]);
            session.recv(peer.send(PTCPBody::Empty));
            if i < 4 {
                assert!(session.unacked[0].is_due(Instant::now()));
            }
        }
        assert!(session.unacked.is_empty());
    }

    #[test]
    fn a_peer_that_stops_acknowledging_is_noticed() {
        let mut session = PTCPSession::new();
        let mut peer = PTCPSession::new();
        peer.recv(session.send(PTCPBody::Sync));
        session.recv(peer.send(PTCPBody::Empty));
        session.send(data(1));

        for i in 1..=MAX_RETRANSMITS as u64 {
            assert!(!session.is_stalled());
            session.retransmit(later(i * 60_000));
        }
        assert!(session.is_stalled());
    }
}
