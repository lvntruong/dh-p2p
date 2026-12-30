//! Keeps one `dh-p2p` process per device running, and looks for its channels.

use std::{
    collections::HashMap,
    io,
    process::Stdio,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use serde::Serialize;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::Command,
    task::{JoinHandle, JoinSet},
    time,
};

use crate::{
    db::{Db, Device},
    rtsp::{self, Probe},
};

const MAX_CHANNELS: u16 = 32;
/// No recorder has this channel. A camera that plays it anyway ignores the
/// channel number, and would otherwise seem to have all of them.
const IMPOSSIBLE_CHANNEL: u16 = 250;
const PARALLEL_PROBES: usize = 4;
const READY_TIMEOUT: Duration = Duration::from_secs(60);
const MIN_RETRY: Duration = Duration::from_secs(5);
const MAX_RETRY: Duration = Duration::from_secs(60);

#[derive(Clone, Serialize, Default, PartialEq, Debug)]
pub struct Status {
    pub ready: bool,
    pub error: Option<String>,
    /// How many of `scan_total` channels were checked, while a scan is running
    pub scanned: Option<u16>,
    pub scan_total: u16,
    pub scan_error: Option<String>,
    /// The device rejected the login. Nothing may try again before it is
    /// changed, as devices lock the account after a few attempts.
    pub unauthorized: bool,
}

#[derive(Clone)]
struct Tunnel {
    port: u16,
    status: Arc<Mutex<Status>>,
}

impl Tunnel {
    fn status(&self) -> MutexGuard<'_, Status> {
        self.status.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct Running {
    tunnel: Tunnel,
    process: JoinHandle<()>,
    scan: Option<JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        // also kills the process, see kill_on_drop
        self.process.abort();
        if let Some(scan) = &self.scan {
            scan.abort();
        }
    }
}

pub struct Tunnels {
    program: String,
    db: Arc<Db>,
    running: Mutex<HashMap<i64, Running>>,
}

impl Tunnels {
    pub fn new(program: String, db: Arc<Db>) -> Tunnels {
        Tunnels {
            program,
            db,
            running: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<i64, Running>> {
        self.running.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Start the tunnel of a device, replacing the one it may already have.
    pub fn start(&self, device: &Device) -> io::Result<()> {
        self.stop(device.id);

        let tunnel = Tunnel {
            port: free_port()?,
            status: Arc::default(),
        };
        let process = tokio::spawn(keep_running(
            self.program.clone(),
            device.clone(),
            tunnel.clone(),
        ));

        self.lock().insert(
            device.id,
            Running {
                tunnel,
                process,
                scan: None,
            },
        );
        Ok(())
    }

    pub fn stop(&self, id: i64) {
        self.lock().remove(&id);
    }

    pub fn status(&self, id: i64) -> Status {
        self.lock()
            .get(&id)
            .map(|r| r.tunnel.status().clone())
            .unwrap_or_default()
    }

    /// The local port of a device, if it can be used right now.
    pub fn port(&self, id: i64) -> Option<u16> {
        let running = self.lock();
        let tunnel = &running.get(&id)?.tunnel;
        let status = tunnel.status();
        (status.ready && !status.unauthorized).then_some(tunnel.port)
    }

    /// Look for channels in the background, unless that is already going on.
    pub fn scan(&self, device: &Device) {
        let mut running = self.lock();
        let Some(running) = running.get_mut(&device.id) else {
            return;
        };

        {
            let mut status = running.tunnel.status();
            if status.scanned.is_some() || status.unauthorized {
                return;
            }
            status.scanned = Some(0);
            status.scan_total = MAX_CHANNELS;
            status.scan_error = None;
        }

        let (tunnel, db, device) = (running.tunnel.clone(), self.db.clone(), device.clone());
        running.scan = Some(tokio::spawn(async move {
            let result = scan(&tunnel, &db, &device).await;
            let mut status = tunnel.status();
            status.scanned = None;
            status.scan_error = result.err();
        }));
    }
}

fn free_port() -> io::Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

async fn keep_running(program: String, device: Device, tunnel: Tunnel) {
    let mut retry = MIN_RETRY;

    loop {
        let started = Instant::now();
        let error = match run(&program, &device, &tunnel).await {
            Ok(error) => error,
            Err(e) => format!("Cannot run {program}: {e}"),
        };
        println!("{}: {}", device.serial, error);

        {
            let mut status = tunnel.status();
            status.ready = false;
            status.error = Some(error);
        }

        if started.elapsed() > MAX_RETRY {
            retry = MIN_RETRY;
        }
        time::sleep(retry).await;
        retry = (retry * 2).min(MAX_RETRY);
    }
}

/// Run the process until it exits, returning its error message.
async fn run(program: &str, device: &Device, tunnel: &Tunnel) -> io::Result<String> {
    let mut command = Command::new(program);
    command
        .arg(&device.serial)
        .args(["--port", &format!("127.0.0.1:{}:554", tunnel.port)])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if device.relay {
        command.arg("--relay");
    }

    let mut child = command.spawn()?;
    let stdout = child.stdout.take().ok_or(io::ErrorKind::BrokenPipe)?;
    let mut stderr = child.stderr.take().ok_or(io::ErrorKind::BrokenPipe)?;

    // It logs every packet, so this has to keep reading until the end
    let read_output = async {
        let mut stdout = BufReader::new(stdout);
        let mut line = Vec::new();
        while stdout.read_until(b'\n', &mut line).await? > 0 {
            if line == b"Ready to connect!\n" {
                let mut status = tunnel.status();
                status.ready = true;
                status.error = None;
            }
            line.clear();
        }
        io::Result::Ok(())
    };
    let mut error = Vec::new();
    let (output, errors) = tokio::join!(read_output, stderr.read_to_end(&mut error));
    output?;
    errors?;
    child.wait().await?;

    let error = String::from_utf8_lossy(&error);
    let error = error.trim().trim_start_matches("Error: ");
    Ok(if error.is_empty() {
        "The tunnel stopped unexpectedly.".to_string()
    } else {
        error.to_string()
    })
}

async fn scan(tunnel: &Tunnel, db: &Db, device: &Device) -> Result<(), String> {
    let started = Instant::now();
    while !tunnel.status().ready {
        if started.elapsed() > READY_TIMEOUT {
            return Err("The device could not be reached.".to_string());
        }
        time::sleep(Duration::from_millis(200)).await;
    }

    let port = tunnel.port;
    let probe = move |device: Device, channel| async move {
        let result = rtsp::probe(port, &device.username, &device.password, channel).await;
        (channel, result)
    };
    let save = |(channel, result): (u16, io::Result<Probe>)| match result {
        Ok(Probe::Video(codec)) => db
            .add_channel(device.id, channel, &format!("Kênh {channel}"), &codec)
            .map_err(|e| e.to_string()),
        Ok(_) => Ok(()),
        Err(e) => Err(e.to_string()),
    };

    // On its own first, so a wrong password is only tried once
    let first = probe(device.clone(), 1).await;
    if matches!(first.1, Ok(Probe::Unauthorized)) {
        tunnel.status().unauthorized = true;
        return Err("Wrong username or password.".to_string());
    }
    save(first)?;
    tunnel.status().scanned = Some(1);

    let (_, impossible) = probe(device.clone(), IMPOSSIBLE_CHANNEL).await;
    if matches!(impossible, Ok(Probe::Video(_))) {
        return Ok(());
    }

    let mut channels = 2..=MAX_CHANNELS;
    let mut probes = JoinSet::new();
    for channel in channels.by_ref().take(PARALLEL_PROBES) {
        probes.spawn(probe(device.clone(), channel));
    }
    while let Some(result) = probes.join_next().await {
        save(result.map_err(|e| e.to_string())?)?;
        if let Some(scanned) = &mut tunnel.status().scanned {
            *scanned += 1;
        }
        if let Some(channel) = channels.next() {
            probes.spawn(probe(device.clone(), channel));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtsp::tests::fake_recorder;

    fn setup(password: &str) -> (Db, Device) {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        let db = Db::open(connection, &[1; 32]).unwrap();
        let mut device = Device {
            id: 0,
            name: "Home".into(),
            serial: "SERIAL123".into(),
            username: "admin".into(),
            password: password.into(),
            relay: true,
        };
        device.id = db.save_device(&device).unwrap();
        (db, device)
    }

    fn ready(port: u16) -> Tunnel {
        Tunnel {
            port,
            status: Arc::new(Mutex::new(Status {
                ready: true,
                scanned: Some(0),
                ..Default::default()
            })),
        }
    }

    fn numbers(db: &Db) -> Vec<u16> {
        db.channels().unwrap().iter().map(|c| c.number).collect()
    }

    #[tokio::test]
    async fn scan_finds_the_channels_with_video() {
        let (db, device) = setup("secret");
        let tunnel = ready(fake_recorder(&[1, 3, 32]).await);
        scan(&tunnel, &db, &device).await.unwrap();
        assert_eq!(numbers(&db), [1, 3, 32]);
        assert_eq!(tunnel.status().scanned, Some(MAX_CHANNELS));
    }

    #[tokio::test]
    async fn camera_ignoring_the_channel_has_only_one() {
        let (db, device) = setup("secret");
        let tunnel = ready(fake_recorder(&[1, 2, 3, IMPOSSIBLE_CHANNEL]).await);
        scan(&tunnel, &db, &device).await.unwrap();
        assert_eq!(numbers(&db), [1]);
    }

    #[tokio::test]
    async fn wrong_password_blocks_further_attempts() {
        let (db, device) = setup("wrong");
        let tunnel = ready(fake_recorder(&[1]).await);
        assert!(scan(&tunnel, &db, &device).await.is_err());
        assert!(tunnel.status().unauthorized);
        assert!(numbers(&db).is_empty());
    }

    #[tokio::test]
    async fn failing_process_reports_its_error() {
        let (_, mut device) = setup("");
        // `sh SERIAL --port ...` fails to open the script
        device.serial = "/nonexistent".into();
        let error = run("sh", &device, &ready(1)).await.unwrap();
        assert!(error.contains("/nonexistent"), "{error}");
        assert!(run("/no/such/program", &device, &ready(1)).await.is_err());
    }
}
