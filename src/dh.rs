use async_trait::async_trait;
use base64::Engine;
use sha1::Digest;
use std::{collections::HashMap, io, net::SocketAddrV4, time::{Duration, Instant}};
use tokio::{net::UdpSocket, time};
use xml::reader::{EventReader, XmlEvent};

use crate::ptcp::{invalid_data, PTCPBody, PTCPSession, PTCP};

pub static MAIN_SERVER: &str = "www.easy4ipcloud.com:8800";

static USERNAME: &str = "cba1b29e32cb17aa46b8ff9e73c7f40b";
static USERKEY: &str = "996103384cdf19179e19243e959bbf8b";

/// How long to wait for any single answer during the handshake.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
const PTCP_TICK: Duration = Duration::from_millis(100);
/// Hole punching: how often to knock, and how long to wait in between.
const PUNCH_ATTEMPTS: u32 = 5;
const PUNCH_TIMEOUT: Duration = Duration::from_secs(1);

fn ip_to_bytes(ip: &str) -> io::Result<Vec<u8>> {
    let addr: SocketAddrV4 = ip
        .parse()
        .map_err(|_| invalid_data(format!("Invalid address: {:?}", ip)))?;

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&addr.port().to_be_bytes());
    bytes.extend_from_slice(&addr.ip().octets());

    Ok(bytes.iter().map(|b| !b).collect())
}

fn hex(data: &[u8], separator: &str) -> String {
    data.iter()
        .map(|b| format!("{:02x}", b))
        .collect::<Vec<_>>()
        .join(separator)
}

async fn send_raw(socket: &UdpSocket, data: &[u8]) -> io::Result<()> {
    println!(">>> {}", socket.peer_addr()?);
    println!("Raw [{}]", hex(data, " "));
    println!("---");

    socket.send(data).await?;
    Ok(())
}

/// Read a datagram, or None if nothing arrives in time.
async fn read_raw(socket: &UdpSocket, timeout: Duration) -> io::Result<Option<Vec<u8>>> {
    let mut buf = [0u8; 4096];

    let Ok(result) = time::timeout(timeout, socket.recv(&mut buf)).await else {
        return Ok(None);
    };
    let data = buf[0..result?].to_vec();

    println!("<<< {}", socket.peer_addr()?);
    println!("Raw [{}]", hex(&data, " "));
    println!("---");

    Ok(Some(data))
}

/// Knock on the device's public address until it answers, as either the request
/// or the answer may get lost.
async fn punch(socket: &UdpSocket, request: &[u8]) -> io::Result<Vec<u8>> {
    for _ in 0..PUNCH_ATTEMPTS {
        send_raw(socket, request).await?;

        match read_raw(socket, PUNCH_TIMEOUT).await {
            Ok(Some(data)) if data.len() >= 20 => return Ok(data),
            Ok(_) => {}
            // e.g. port unreachable, while the device is not ready yet
            Err(e) => {
                println!("Device: {}", e);
                time::sleep(PUNCH_TIMEOUT).await;
            }
        }
    }

    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "Timeout occurred while waiting for a response from the device.\n\
         If the issue persists, you may need to use relay mode (--relay) with this device.",
    ))
}

/**
 * Read from the PTCP session until the wanted body arrives. Anything else, such
 * as a heartbeat, is acknowledged and skipped.
 */
async fn ptcp_wait(
    socket: &UdpSocket,
    session: &mut PTCPSession,
    what: &str,
    wanted: impl Fn(&PTCPBody) -> bool,
) -> io::Result<PTCPBody> {
    let wait = async {
        loop {
            let read = time::timeout(PTCP_TICK, socket.ptcp_read());
            let packet = match read.await {
                Ok(packet) => packet,
                Err(_) => {
                    if let Some(packet) = session.retransmit(Instant::now()) {
                        socket.ptcp_request(packet).await?;
                    }
                    continue;
                }
            };
            let packet = match packet {
                Ok(packet) => packet,
                // leftovers of the hole punching
                Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                    println!("Device: {}", e);
                    continue;
                }
                Err(e) => return Err(e),
            };

            if packet.body == PTCPBody::Empty {
                session.recv(packet);
                if wanted(&PTCPBody::Empty) {
                    return Ok(PTCPBody::Empty);
                }
                continue;
            }

            let mut found = None;
            for body in session.recv(packet) {
                if found.is_none() && wanted(&body) {
                    found = Some(body);
                }
            }

            match found {
                // acknowledged by whatever is sent next
                Some(body) => return Ok(body),
                None => socket.ptcp_request(session.send(PTCPBody::Empty)).await?,
            }
        }
    };

    time::timeout(RESPONSE_TIMEOUT, wait)
        .await
        .unwrap_or_else(|_| Err(timed_out(what)))
}

fn timed_out(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("Timeout occurred while waiting for {}.", what),
    )
}

/// A 12-byte command header, followed by its data.
fn command(kind: u8, data: &[u8]) -> PTCPBody {
    let mut command = vec![0; 12];
    command[0] = kind;
    command.extend_from_slice(data);
    PTCPBody::Command(command)
}

pub async fn p2p_handshake(
    socket: UdpSocket,
    main_server: &str,
    serial: String,
    relay_mode: bool,
) -> io::Result<(UdpSocket, PTCPSession)> {
    let mut cseq = 0;

    socket.connect(main_server).await?;

    socket.dh_request("/probe/p2psrv", None, &mut cseq).await?;
    socket.dh_read().await?;

    socket
        .dh_request(&format!("/online/p2psrv/{}", serial), None, &mut cseq)
        .await?;
    let res = socket.dh_read().await?;
    let p2psrv = res.field("body/US")?;

    socket.dh_request("/online/relay", None, &mut cseq).await?;
    let res = socket.dh_read().await?;
    let relay = res.field("body/Address")?;

    let socket2 = UdpSocket::bind("0.0.0.0:0").await?;
    socket2.connect(p2psrv).await?;

    socket2
        .dh_request(&format!("/probe/device/{}", serial), None, &mut cseq)
        .await?;
    socket2.dh_read().await?;

    /*
    TODO add support for device info request
    socket2
        .dh_request(&format!("/info/device/{}", serial), None, &mut cseq)
        .await?;
    socket2.dh_read().await?;
    */

    let cid: [u8; 8] = rand::random();

    socket
        .dh_request(
            &format!("/device/{}/p2p-channel", serial),
            Some(&format!(
                "<body><Identify>{}</Identify><IpEncrpt>true</IpEncrpt><LocalAddr>127.0.0.1:{}</LocalAddr><version>5.0.0</version></body>",
                cid.iter().map(|b| format!("{:x}", b)).collect::<Vec<_>>().join(" "),
                socket.local_addr()?.port(),
            )),
            &mut cseq,
        )
        .await?;

    socket2.connect(relay).await?;

    socket2.dh_request("/relay/agent", None, &mut cseq).await?;
    let res = socket2.dh_read().await?;
    let token = res.field("body/Token")?;
    let agent = res.field("body/Agent")?;

    socket2.connect(agent).await?;

    socket2
        .dh_request(
            &format!("/relay/start/{}", token),
            Some("<body><Client>:0</Client></body>"),
            &mut cseq,
        )
        .await?;
    socket2.dh_read().await?;

    let mut res = socket.dh_read_raw().await?;

    while res.code < 200 {
        res = socket.dh_read_raw().await?;
    }

    if res.code == 403 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Device requires authentication when creating P2P channel.\n\
             Authentication is not supported at this time.",
        ));
    }

    let res = res.ok()?;
    let device_laddr = res.field("body/LocalAddr")?;
    let device = res.field("body/PubAddr")?;

    // not necessary when relay_mode is true, but UDP is connectionless
    socket.connect(device).await?;

    socket2.connect(main_server).await?;

    socket2
        .dh_request(
            &format!("/device/{}/relay-channel", serial),
            Some(&format!("<body><agentAddr>{}</agentAddr></body>", agent)),
            &mut cseq,
        )
        .await?;

    socket2.connect(agent).await?;
    socket2.dh_read().await?;

    let mut session = PTCPSession::new();

    socket2
        .ptcp_request(session.send(PTCPBody::Sync))
        .await?;
    ptcp_wait(&socket2, &mut session, "the relay server", |b| {
        *b == PTCPBody::Sync
    })
    .await?;

    if relay_mode {
        // the device repeats its Sync until it is acknowledged
        socket2
            .ptcp_request(session.send(PTCPBody::Empty))
            .await?;
        return Ok((socket2, session));
    }

    socket2
        .ptcp_request(session.send(command(0x17, b"")))
        .await?;
    let sign = match ptcp_wait(&socket2, &mut session, "the sign", |b| {
        matches!(b, PTCPBody::Command(c) if c.len() > 12)
    })
    .await?
    {
        PTCPBody::Command(c) => c[12..].to_vec(),
        _ => return Err(invalid_data("Invalid sign response")),
    };

    println!("Sign: {}", hex(&sign, ""));

    let cookie: [u8; 4] = rand::random();
    let trans_id: [u8; 12] = rand::random();
    let cid: Vec<u8> = cid.iter().map(|b| !b).collect();

    let data = [
        b"\xff\xfe\xff\xe7".as_slice(),
        &cookie,
        &trans_id,
        b"\x7f\xd5\xff\xf7",
        &cid,
        b"\xff\xfb\xff\xf7\xff\xfe",
        &ip_to_bytes(device)?,
    ]
    .concat();
    let response = punch(&socket, &data).await?;

    let data = [
        b"\xfe\xfe\xff\xe7".as_slice(),
        &cookie,
        &response[8..20],
        b"\x7f\xd6\xff\xf7",
        &cid,
        b"\xff\xfb\xff\xf7\xff\xfe",
        &ip_to_bytes(device_laddr)?,
    ]
    .concat();
    send_raw(&socket, &data).await?;

    // The device answers 5 times, but some of them may get lost
    for _ in 0..5 {
        if read_raw(&socket, Duration::from_secs(2)).await?.is_none() {
            break;
        }
    }

    let mut session = PTCPSession::new();

    socket.ptcp_request(session.send(PTCPBody::Sync)).await?;
    ptcp_wait(&socket, &mut session, "the device to connect", |b| {
        *b == PTCPBody::Sync
    })
    .await?;

    socket
        .ptcp_request(session.send(command(0x19, &sign)))
        .await?;
    ptcp_wait(
        &socket,
        &mut session,
        "the device to authenticate",
        |b| matches!(b, PTCPBody::Command(c) if c[0] == 0x1A),
    )
    .await?;

    socket
        .ptcp_request(session.send(command(0x1B, b"")))
        .await?;
    ptcp_wait(&socket, &mut session, "the device to get ready", |b| {
        *b == PTCPBody::Empty
    })
    .await?;

    Ok((socket, session))
}

#[derive(Debug)]
#[allow(dead_code)]
struct DHResponse {
    version: String,
    code: u16,
    status: String,
    headers: HashMap<String, String>,
    body: Option<HashMap<String, String>>,
}

impl DHResponse {
    /// Turn an error status into an error.
    fn ok(self) -> io::Result<DHResponse> {
        if self.code >= 300 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Error response: {} {}", self.code, self.status),
            ));
        }

        Ok(self)
    }

    /// Look up a value in the body by its path, e.g. "body/Token"
    fn field(&self, path: &str) -> io::Result<&str> {
        self.body
            .as_ref()
            .and_then(|body| body.get(path))
            .map(|value| value.as_str())
            .ok_or_else(|| invalid_data(format!("Missing {} in the response", path)))
    }

    fn parse_body(body: &str) -> io::Result<HashMap<String, String>> {
        let mut parser = EventReader::from_str(body);
        let mut stack = Vec::new();
        let mut tree = HashMap::new();

        loop {
            match parser.next() {
                Ok(XmlEvent::StartElement { name, .. }) => {
                    stack.push(name.local_name);
                }
                Ok(XmlEvent::EndElement { .. }) => {
                    stack.pop();
                }
                Ok(XmlEvent::Characters(s)) => {
                    tree.insert(stack.join("/"), s);
                }
                Ok(XmlEvent::EndDocument) => {
                    return Ok(tree);
                }
                Err(e) => return Err(invalid_data(format!("Invalid response body: {}", e))),
                _ => {}
            }
        }
    }

    fn parse_response(res: &str) -> io::Result<DHResponse> {
        let (head, body) = res
            .split_once("\r\n\r\n")
            .ok_or_else(|| invalid_data("Incomplete response"))?;

        let mut lines = head.split("\r\n");
        let mut status_line = lines.next().unwrap_or_default().splitn(3, ' ');
        let version = status_line.next().unwrap_or_default().to_string();
        let code = status_line
            .next()
            .and_then(|code| code.parse().ok())
            .ok_or_else(|| invalid_data("Invalid status line"))?;
        let status = status_line.next().unwrap_or_default().to_string();

        let headers = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(key, value)| (key.to_string(), value.trim().to_string()))
            .collect();

        let body = match body.trim() {
            "" => None,
            body => Some(DHResponse::parse_body(body)?),
        };

        Ok(DHResponse {
            version,
            code,
            status,
            headers,
            body,
        })
    }
}

#[async_trait]
trait DHP2P {
    async fn dh_request(&self, path: &str, body: Option<&str>, seq: &mut u32) -> io::Result<()>;
    async fn dh_read_raw(&self) -> io::Result<DHResponse>;

    async fn dh_read(&self) -> io::Result<DHResponse> {
        self.dh_read_raw().await?.ok()
    }
}

#[async_trait]
impl DHP2P for UdpSocket {
    async fn dh_request(&self, path: &str, body: Option<&str>, seq: &mut u32) -> io::Result<()> {
        let method = match body {
            Some(_) => "DHPOST",
            None => "DHGET",
        };

        let body = body.unwrap_or("");

        // random a 32-bit number
        let nonce = rand::random::<u32>();
        // iso8601 time string
        let currdate = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let pwd = format!("{}{}DHP2P:{}:{}", nonce, currdate, USERNAME, USERKEY);

        // sha1 then base64
        let mut hasher = sha1::Sha1::new();
        hasher.update(pwd);
        let hash_digest = hasher.finalize();
        let digest = base64::engine::general_purpose::STANDARD.encode(hash_digest);

        *seq += 1;

        let req = format!("\
            {} {} HTTP/1.1\r\n\
            CSeq: {}\r\n\
            Authorization: WSSE profile=\"UsernameToken\"\r\n\
            X-WSSE: UsernameToken Username=\"{}\", PasswordDigest=\"{}\", Nonce=\"{}\", Created=\"{}\"\r\n\r\n{}",
            method, path, seq, USERNAME, digest, nonce, currdate, body,
        );

        println!(">>> {}", self.peer_addr()?);
        println!("{}", req);
        println!("---");

        self.send(req.as_bytes()).await?;
        Ok(())
    }

    async fn dh_read_raw(&self) -> io::Result<DHResponse> {
        let peer = self.peer_addr()?;
        println!("### {}", peer);

        let mut buf = [0u8; 4096];
        let n = time::timeout(RESPONSE_TIMEOUT, self.recv(&mut buf))
            .await
            .map_err(|_| timed_out(&format!("a response from {}", peer)))??;
        let res = String::from_utf8_lossy(&buf[0..n]);

        println!("<<< {}", peer);
        println!("{}", res);
        println!("---");

        DHResponse::parse_response(&res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_is_parsed() {
        let res = DHResponse::parse_response(
            "HTTP/1.1 200 OK\r\nCSeq: 1\r\nContent-Type:\r\n\r\n\
             <body><Token>abc</Token><Agent>1.2.3.4:5</Agent></body>",
        )
        .unwrap();
        assert_eq!(res.code, 200);
        assert_eq!(res.headers["CSeq"], "1");
        assert_eq!(res.headers["Content-Type"], "");
        assert_eq!(res.field("body/Token").unwrap(), "abc");
        assert!(res.field("body/Missing").is_err());
    }

    #[test]
    fn error_status_is_reported_in_full() {
        let res = DHResponse::parse_response("HTTP/1.1 404 Not Found\r\n\r\n").unwrap();
        let error = res.ok().unwrap_err().to_string();
        assert_eq!(error, "Error response: 404 Not Found");
    }

    #[test]
    fn malformed_responses_are_errors() {
        for res in ["", "garbage", "HTTP/1.1\r\n\r\n", "HTTP/1.1 200 OK\r\n\r\n<body>"] {
            assert!(DHResponse::parse_response(res).is_err(), "{:?}", res);
        }
    }

    #[test]
    fn addresses_are_inverted() {
        assert_eq!(
            ip_to_bytes("127.0.0.1:554").unwrap(),
            [0xfd, 0xd5, 0x80, 0xff, 0xff, 0xfe]
        );
        assert!(ip_to_bytes("not an address").is_err());
    }

    /// Plays the cloud, the relay and the device on a single socket.
    struct FakeCloud {
        socket: UdpSocket,
        /// Answer to the p2p-channel request
        channel_status: &'static str,
        /// How many hole punching requests to ignore
        lost_punches: u32,
    }

    impl FakeCloud {
        async fn start(channel_status: &'static str, lost_punches: u32) -> String {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let address = socket.local_addr().unwrap().to_string();
            let cloud = FakeCloud {
                socket,
                channel_status,
                lost_punches,
            };
            tokio::spawn(cloud.run());
            address
        }

        async fn run(mut self) {
            let address = self.socket.local_addr().unwrap();
            let mut sessions = HashMap::new();
            let mut buf = [0u8; 4096];

            loop {
                let (n, peer) = self.socket.recv_from(&mut buf).await.unwrap();
                let data = &buf[0..n];
                let mut replies: Vec<Vec<u8>> = Vec::new();

                if data.starts_with(b"DH") {
                    let request = String::from_utf8_lossy(data).to_string();
                    let path = request.split(' ').nth(1).unwrap();
                    let mut status = "200 OK";
                    let body = if path.starts_with("/online/p2psrv/") {
                        format!("<body><US>{address}</US></body>")
                    } else if path == "/online/relay" {
                        format!("<body><Address>{address}</Address></body>")
                    } else if path == "/relay/agent" {
                        format!("<body><Token>t</Token><Agent>{address}</Agent></body>")
                    } else if path.ends_with("/p2p-channel") {
                        replies.push(b"HTTP/1.1 100 Trying\r\n\r\n".to_vec());
                        status = self.channel_status;
                        format!("<body><LocalAddr>{address}</LocalAddr><PubAddr>{address}</PubAddr></body>")
                    } else {
                        String::new()
                    };
                    replies.push(format!("HTTP/1.1 {status}\r\n\r\n{body}").into_bytes());
                } else if data.starts_with(b"\xff\xfe\xff\xe7") {
                    if self.lost_punches > 0 {
                        self.lost_punches -= 1;
                    } else {
                        replies.push(vec![0xfe; 32]);
                    }
                } else if data.starts_with(b"\xfe\xfe\xff\xe7") {
                    // one of the five gets lost, one arrives late
                    replies.extend(vec![vec![0xfe; 32]; 4]);
                } else {
                    let packet = crate::ptcp::PTCPPacket::parse(data).unwrap();
                    let session = sessions.entry(peer).or_insert_with(PTCPSession::new);
                    for body in session.recv(packet) {
                        let answers = match body {
                            PTCPBody::Sync => vec![PTCPBody::Sync],
                            PTCPBody::Command(c) => match c[0] {
                                0x17 => vec![
                                    PTCPBody::Empty,
                                    PTCPBody::Heartbeat,
                                    command(0x18, b"signature"),
                                ],
                                0x19 => {
                                    assert_eq!(&c[12..], b"signature");
                                    vec![PTCPBody::Empty, command(0x1A, b"")]
                                }
                                _ => vec![PTCPBody::Empty],
                            },
                            _ => vec![PTCPBody::Empty],
                        };
                        replies.extend(answers.into_iter().map(|b| session.send(b).serialize()));
                    }
                }

                for reply in replies {
                    self.socket.send_to(&reply, peer).await.unwrap();
                }
            }
        }
    }

    async fn handshake(server: &str, relay: bool) -> io::Result<(UdpSocket, PTCPSession)> {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        p2p_handshake(socket, server, "SERIAL".to_string(), relay).await
    }

    #[tokio::test]
    async fn relay_handshake_succeeds() {
        let server = FakeCloud::start("200 OK", 0).await;
        assert!(handshake(&server, true).await.is_ok());
    }

    #[tokio::test]
    async fn direct_handshake_survives_packet_loss() {
        let server = FakeCloud::start("200 OK", 1).await;
        if let Err(e) = handshake(&server, false).await {
            panic!("{}", e);
        }
    }

    #[tokio::test]
    async fn device_requiring_authentication_is_reported() {
        let server = FakeCloud::start("403 Forbidden", 0).await;
        let error = handshake(&server, false).await.err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }

    #[tokio::test]
    async fn silent_server_times_out() {
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = silent.local_addr().unwrap().to_string();
        let error = handshake(&address, true).await.err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }
}
