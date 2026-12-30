use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpStream, UdpSocket,
    },
    sync::{mpsc, oneshot, Notify},
    time,
};

use crate::ptcp::{PTCPBody, PTCPEvent, PTCPPayload, PTCPSession, PTCP};

/// How long the device may take to accept a connection.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// The device is considered gone after this long without a single packet.
const DEVICE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long to wait for more data for a client that has stopped sending.
const HALF_CLOSE_TIMEOUT: Duration = Duration::from_secs(3);
const TICK: Duration = Duration::from_millis(100);
/// How many packets a client may lag behind before it is disconnected.
const CLIENT_BACKLOG: usize = 4096;

struct Client {
    data: mpsc::Sender<Vec<u8>>,
    /// Taken once the device has accepted the connection
    connected: Option<oneshot::Sender<()>>,
}

/**
 * The connected clients, by realm. Removing a client drops its channels, which
 * in turn closes its connection.
 */
#[derive(Clone, Default)]
pub struct Clients(Arc<Mutex<HashMap<u32, Client>>>);

impl Clients {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u32, Client>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn register(&self) -> (u32, mpsc::Receiver<Vec<u8>>, oneshot::Receiver<()>) {
        let (data, data_rx) = mpsc::channel(CLIENT_BACKLOG);
        let (connected, connected_rx) = oneshot::channel();
        let mut clients = self.lock();

        // realm 0 is reserved for packets that belong to no connection
        let realm = loop {
            let realm = rand::random::<u32>();
            if realm != 0 && !clients.contains_key(&realm) {
                break realm;
            }
        };

        clients.insert(
            realm,
            Client {
                data,
                connected: Some(connected),
            },
        );

        (realm, data_rx, connected_rx)
    }

    /// Returns false if the client was already gone.
    fn remove(&self, realm: u32) -> bool {
        self.lock().remove(&realm).is_some()
    }
}

/**
 * Serve one client until either side closes the connection
 */
pub async fn handle_client(
    client: TcpStream,
    clients: Clients,
    dh_tx: mpsc::Sender<PTCPEvent>,
    connect_timeout: Duration,
) {
    let (realm, rx, connected) = clients.register();

    if dh_tx.send(PTCPEvent::Connect(realm)).await.is_ok() {
        match time::timeout(connect_timeout, connected).await {
            Ok(Ok(())) => {
                let (reader, writer) = client.into_split();

                let half_closed = Notify::new();

                tokio::select! {
                    _ = process_reader(reader, realm, &dh_tx, &half_closed) => {}
                    _ = process_writer(writer, rx, &half_closed) => {}
                }
            }
            Ok(Err(_)) => println!("Realm {:08x}: Refused by the device.", realm),
            Err(_) => println!("Realm {:08x}: The device did not answer.", realm),
        }
    }

    // the device only needs to be told if it was not the one to disconnect
    if clients.remove(realm) {
        let _ = dh_tx.send(PTCPEvent::Disconnect(realm)).await;
    }
}

/**
 * Read data from the channel and write it back to the client
 */
async fn process_writer(
    mut writer: OwnedWriteHalf,
    mut rx: mpsc::Receiver<Vec<u8>>,
    half_closed: &Notify,
) {
    let mut timeout = None;

    loop {
        let data = match timeout {
            None => tokio::select! {
                data = rx.recv() => data,
                _ = half_closed.notified() => {
                    timeout = Some(HALF_CLOSE_TIMEOUT);
                    continue;
                }
            },
            Some(timeout) => time::timeout(timeout, rx.recv()).await.unwrap_or(None),
        };

        let Some(data) = data else {
            println!("Writer: Connection finished.");
            let _ = writer.shutdown().await;
            return;
        };

        if writer.write_all(&data).await.is_err() {
            println!("Writer: Socket closed by peer.");
            return;
        }
    }
}

/**
 * Read data from the client and send it to the channel. Only returns on errors:
 * a client that has finished sending may still be waiting for the answer.
 */
async fn process_reader(
    mut reader: OwnedReadHalf,
    realm: u32,
    dh_tx: &mpsc::Sender<PTCPEvent>,
    half_closed: &Notify,
) {
    let mut buf = [0u8; 4096];

    loop {
        let n = match reader.read(&mut buf).await {
            Ok(0) => {
                println!("Reader: Socket closed by peer.");
                half_closed.notify_one();
                return std::future::pending().await;
            }
            Ok(n) => n,
            Err(e) => {
                println!("Reader: {}", e);
                return;
            }
        };

        let event = PTCPEvent::Data(realm, buf[0..n].to_vec());
        if dh_tx.send(event).await.is_err() {
            return;
        }
    }
}

/**
 * Carry data between the clients and the device. Only returns once the device
 * can no longer be reached.
 *
 * A single task owns the session, so packets leave in the order they were
 * numbered.
 */
pub async fn run_tunnel(
    mut session: PTCPSession,
    socket: UdpSocket,
    mut dh_rx: mpsc::Receiver<PTCPEvent>,
    clients: Clients,
    remote_port: u32,
) -> io::Error {
    let mut tick = time::interval(TICK);
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);

    let mut last_heartbeat = Instant::now();
    let mut last_received = Instant::now();

    loop {
        tokio::select! {
            packet = socket.ptcp_read() => {
                let packet = match packet {
                    Ok(packet) => packet,
                    Err(e) => {
                        // Stray datagrams and ICMP errors are not fatal. If the
                        // device is really gone, DEVICE_TIMEOUT will tell.
                        println!("Device: {}", e);
                        if e.kind() != io::ErrorKind::InvalidData {
                            time::sleep(TICK).await;
                        }
                        continue;
                    }
                };

                last_received = Instant::now();

                let needs_ack = packet.body != PTCPBody::Empty;
                let ready = session.recv(packet);

                if needs_ack {
                    transmit(&socket, &mut session, PTCPBody::Empty).await;
                }

                for body in ready {
                    dispatch(&clients, &socket, &mut session, body).await;
                }
            }
            Some(event) = dh_rx.recv(), if session.can_send() => {
                let body = match event {
                    PTCPEvent::Connect(realm) => PTCPBody::Bind(realm, remote_port),
                    PTCPEvent::Disconnect(realm) => PTCPBody::Status(realm, "DISC".to_string()),
                    PTCPEvent::Data(realm, data) => {
                        PTCPBody::Payload(PTCPPayload { realm, data })
                    }
                };
                transmit(&socket, &mut session, body).await;
            }
            _ = tick.tick() => {
                let now = Instant::now();

                if now.duration_since(last_received) >= DEVICE_TIMEOUT {
                    return io::Error::new(
                        io::ErrorKind::TimedOut,
                        "The device stopped responding.",
                    );
                }

                if session.is_stalled() {
                    return io::Error::new(
                        io::ErrorKind::TimedOut,
                        "The device stopped acknowledging packets.",
                    );
                }

                if now.duration_since(last_heartbeat) >= HEARTBEAT_INTERVAL {
                    last_heartbeat = now;
                    transmit(&socket, &mut session, PTCPBody::Heartbeat).await;
                }

                if let Some(packet) = session.retransmit(now) {
                    if let Err(e) = socket.ptcp_request(packet).await {
                        println!("Device: {}", e);
                    }
                }

                let ready = session.flush_gap(now);
                if !ready.is_empty() {
                    transmit(&socket, &mut session, PTCPBody::Empty).await;
                }
                for body in ready {
                    dispatch(&clients, &socket, &mut session, body).await;
                }
            }
        }
    }
}

/// A packet that cannot be sent is treated like one that got lost on the way.
async fn transmit(socket: &UdpSocket, session: &mut PTCPSession, body: PTCPBody) {
    let packet = session.send(body);

    if let Err(e) = socket.ptcp_request(packet).await {
        println!("Device: {}", e);
    }
}

/**
 * Hand a packet from the device over to the client it belongs to
 */
async fn dispatch(
    clients: &Clients,
    socket: &UdpSocket,
    session: &mut PTCPSession,
    body: PTCPBody,
) {
    match body {
        PTCPBody::Status(realm, status) if status == "CONN" => {
            if let Some(client) = clients.lock().get_mut(&realm) {
                if let Some(connected) = client.connected.take() {
                    let _ = connected.send(());
                }
            }
        }
        PTCPBody::Status(realm, status) if status == "DISC" => {
            clients.remove(realm);
        }
        PTCPBody::Payload(PTCPPayload { realm, data }) => {
            // Never wait for a client here: that would hold up all the others,
            // as well as the heartbeat.
            let sent = clients.lock().get(&realm).map(|c| c.data.try_send(data));

            match sent {
                Some(Ok(())) => {}
                Some(Err(_)) => {
                    println!("Realm {:08x}: Client is too slow, disconnecting.", realm);
                    if clients.remove(realm) {
                        let disconnect = PTCPBody::Status(realm, "DISC".to_string());
                        transmit(socket, session, disconnect).await;
                    }
                }
                None => println!("Realm {:08x} unavailable", realm),
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    const WAIT: Duration = Duration::from_secs(5);

    /// The device's end of the tunnel.
    struct Device {
        socket: UdpSocket,
        session: PTCPSession,
    }

    impl Device {
        async fn send(&mut self, body: PTCPBody) {
            let packet = self.session.send(body);
            self.socket.ptcp_request(packet).await.unwrap();
        }

        /// The next body other than a heartbeat, acknowledged.
        async fn next(&mut self) -> PTCPBody {
            time::timeout(WAIT, async {
                loop {
                    let packet = self.socket.ptcp_read().await.unwrap();
                    let is_empty = packet.body == PTCPBody::Empty;
                    let ready = self.session.recv(packet);
                    if !is_empty {
                        self.send(PTCPBody::Empty).await;
                    }
                    for body in ready {
                        if body != PTCPBody::Heartbeat {
                            return body;
                        }
                    }
                }
            })
            .await
            .expect("nothing arrived at the device")
        }

        async fn accept(&mut self) -> u32 {
            let PTCPBody::Bind(realm, 554) = self.next().await else {
                panic!("expected a bind request");
            };
            self.send(PTCPBody::Status(realm, "CONN".into())).await;
            realm
        }
    }

    struct Tunnel {
        device: Device,
        clients: Clients,
        listener: TcpListener,
        dh_tx: mpsc::Sender<PTCPEvent>,
        task: tokio::task::JoinHandle<io::Error>,
    }

    impl Tunnel {
        async fn start() -> Tunnel {
            let ours = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let theirs = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            ours.connect(theirs.local_addr().unwrap()).await.unwrap();
            theirs.connect(ours.local_addr().unwrap()).await.unwrap();

            let clients = Clients::default();
            let (dh_tx, dh_rx) = mpsc::channel(128);
            let task = tokio::spawn(run_tunnel(
                PTCPSession::new(),
                ours,
                dh_rx,
                clients.clone(),
                554,
            ));

            Tunnel {
                device: Device {
                    socket: theirs,
                    session: PTCPSession::new(),
                },
                clients,
                listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
                dh_tx,
                task,
            }
        }

        async fn connect(&self, timeout: Duration) -> TcpStream {
            let address = self.listener.local_addr().unwrap();
            let client = TcpStream::connect(address).await.unwrap();
            let (server, _) = self.listener.accept().await.unwrap();
            tokio::spawn(handle_client(
                server,
                self.clients.clone(),
                self.dh_tx.clone(),
                timeout,
            ));
            client
        }
    }

    fn payload(realm: u32, data: &[u8]) -> PTCPBody {
        PTCPBody::Payload(PTCPPayload {
            realm,
            data: data.to_vec(),
        })
    }

    async fn read(client: &mut TcpStream, n: usize) -> Vec<u8> {
        let mut buf = vec![0; n];
        time::timeout(WAIT, client.read_exact(&mut buf))
            .await
            .expect("nothing arrived at the client")
            .unwrap();
        buf
    }

    async fn assert_closed(client: &mut TcpStream) {
        let n = time::timeout(WAIT, client.read(&mut [0; 16]))
            .await
            .expect("connection was left open")
            .unwrap_or(0);
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn two_clients_exchange_data() {
        let mut t = Tunnel::start().await;
        let mut a = t.connect(WAIT).await;
        let realm_a = t.device.accept().await;
        let mut b = t.connect(WAIT).await;
        let realm_b = t.device.accept().await;

        a.write_all(b"from a").await.unwrap();
        assert!(t.device.next().await == payload(realm_a, b"from a"));

        t.device.send(payload(realm_b, b"to b")).await;
        t.device.send(payload(realm_a, b"to a")).await;
        assert_eq!(read(&mut a, 4).await, b"to a");
        assert_eq!(read(&mut b, 4).await, b"to b");
    }

    #[tokio::test]
    async fn refused_client_is_closed() {
        let mut t = Tunnel::start().await;
        let mut client = t.connect(WAIT * 10).await;
        let PTCPBody::Bind(realm, _) = t.device.next().await else {
            panic!("expected a bind request");
        };
        t.device
            .send(PTCPBody::Status(realm, "DISC".to_string()))
            .await;
        assert_closed(&mut client).await;
    }

    #[tokio::test]
    async fn unanswered_client_does_not_block_the_next() {
        let mut t = Tunnel::start().await;
        let mut ignored = t.connect(Duration::from_millis(300)).await;
        let PTCPBody::Bind(realm, _) = t.device.next().await else {
            panic!("expected a bind request");
        };

        let _second = t.connect(WAIT).await;
        t.device.accept().await;

        assert_closed(&mut ignored).await;
        assert!(t.device.next().await == PTCPBody::Status(realm, "DISC".to_string()));
        assert_eq!(t.clients.lock().len(), 1);
    }

    #[tokio::test]
    async fn device_disconnect_flushes_then_closes_the_client() {
        let mut t = Tunnel::start().await;
        let mut client = t.connect(WAIT).await;
        let realm = t.device.accept().await;
        t.device.send(payload(realm, b"bye")).await;
        t.device
            .send(PTCPBody::Status(realm, "DISC".to_string()))
            .await;
        assert_eq!(read(&mut client, 3).await, b"bye");
        assert_closed(&mut client).await;
        assert!(t.clients.lock().is_empty());
    }

    #[tokio::test]
    async fn client_disconnect_is_reported_to_the_device() {
        let mut t = Tunnel::start().await;
        let client = t.connect(WAIT).await;
        let realm = t.device.accept().await;
        drop(client);
        assert!(t.device.next().await == PTCPBody::Status(realm, "DISC".to_string()));
        assert!(t.clients.lock().is_empty());
    }

    #[tokio::test]
    async fn half_closed_client_still_gets_the_reply() {
        let mut t = Tunnel::start().await;
        let mut client = t.connect(WAIT).await;
        let realm = t.device.accept().await;

        client.write_all(b"request").await.unwrap();
        client.shutdown().await.unwrap();
        assert!(t.device.next().await == payload(realm, b"request"));

        for _ in 0..2000 {
            t.device.send(payload(realm, &[7; 1000])).await;
            // leave room in the socket buffers
            tokio::time::sleep(Duration::from_micros(100)).await;
        }
        assert_eq!(read(&mut client, 2_000_000).await.len(), 2_000_000);
    }

    #[tokio::test]
    async fn stray_packets_do_not_end_the_tunnel() {
        let mut t = Tunnel::start().await;
        t.device.socket.send(b"\xfe\xfe\xff\xe7").await.unwrap();
        t.device.send(payload(99, b"nobody")).await;
        t.device
            .send(PTCPBody::Status(99, "CONN".to_string()))
            .await;

        let _client = t.connect(WAIT).await;
        t.device.accept().await;
        assert!(!t.task.is_finished());
    }

    #[tokio::test]
    async fn slow_client_does_not_hold_up_the_others() {
        let mut t = Tunnel::start().await;
        let _slow = t.connect(WAIT).await;
        let slow_realm = t.device.accept().await;
        let mut other = t.connect(WAIT).await;
        let other_realm = t.device.accept().await;

        // a client that has fallen behind completely
        let (data, _full) = mpsc::channel(1);
        data.try_send(Vec::new()).unwrap();
        t.clients.lock().get_mut(&slow_realm).unwrap().data = data;

        t.device.send(payload(slow_realm, b"x")).await;
        t.device.send(payload(other_realm, b"fast")).await;
        assert_eq!(read(&mut other, 4).await, b"fast");
        assert!(!t.clients.lock().contains_key(&slow_realm));
    }

    #[tokio::test]
    async fn lossy_network_delivers_everything_in_order() {
        let mut t = Tunnel::start().await;
        let mut client = t.connect(WAIT).await;
        let realm = t.device.accept().await;

        // device to client: swapped and duplicated
        let first = t.device.session.send(payload(realm, b"first "));
        let second = t.device.session.send(payload(realm, b"second"));
        for packet in [&second, &first, &first, &second] {
            t.device.socket.ptcp_request(packet.clone()).await.unwrap();
        }
        assert_eq!(read(&mut client, 12).await, b"first second");

        // client to device: lost once
        client.write_all(b"request").await.unwrap();
        loop {
            let packet = t.device.socket.ptcp_read().await.unwrap();
            if matches!(packet.body, PTCPBody::Payload(_)) {
                break;
            }
            t.device.session.recv(packet);
        }
        assert!(t.device.next().await == payload(realm, b"request"));
    }
}
