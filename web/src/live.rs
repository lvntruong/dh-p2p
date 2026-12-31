//! Video for the browser. go2rtc converts the RTSP streams; it only listens on
//! the loopback interface, and this module is the only way to reach it.

use std::{io, process::Stdio, time::Duration};

use axum::{
    body::Body,
    http::{header, HeaderName, Method, Request, Response, StatusCode},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::{
    net::{TcpListener, TcpStream},
    process::Command,
    task::JoinHandle,
    time,
};

use crate::{
    db::{Channel, Device},
    rtsp,
};

const API: &str = "127.0.0.1:1984";
const CONFIG: &str = "\
api:
  listen: 127.0.0.1:1984
  allow_paths: [/api/ws, /api/streams]
rtsp:
  listen: 127.0.0.1:8554
exec:
  allow_paths: [ffmpeg]
app:
  modules: [api, ws, rtsp, mp4, exec, ffmpeg]
";

/// How long go2rtc may take to open a recording after it was requested.
const OPEN_TIMEOUT: Duration = Duration::from_secs(15);

type Error = Box<dyn std::error::Error + Send + Sync>;

pub async fn keep_running(program: String) {
    let config = std::env::temp_dir().join("go2rtc.yaml");

    loop {
        let result = async {
            // always from scratch: streams are registered when they are needed
            std::fs::write(&config, CONFIG)?;
            Command::new(&program)
                .arg("-config")
                .arg(&config)
                .stdin(Stdio::null())
                .kill_on_drop(true)
                .status()
                .await
        };
        let result: io::Result<_> = result.await;
        println!("{program} stopped: {result:?}");
        time::sleep(Duration::from_secs(2)).await;
    }
}

fn encode(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

async fn send(request: Request<Body>) -> Result<Response<hyper::body::Incoming>, Error> {
    let stream = TcpStream::connect(API).await?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(connection.with_upgrades());
    Ok(sender.send_request(request).await?)
}

async fn streams_api(method: Method, query: &str) -> Result<(), Error> {
    let request = Request::builder()
        .method(method)
        .uri(format!("/api/streams?{query}"))
        .header(header::HOST, API)
        .body(Body::empty())?;
    let status = send(request).await?.status();

    if !status.is_success() {
        return Err(format!("go2rtc rejected the stream: {status}").into());
    }
    Ok(())
}

async fn register(name: &str, source: &str) -> Result<(), Error> {
    let query = format!("name={name}&src={}", encode(source));
    streams_api(Method::PATCH, &query).await
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Forward a single connection to the port, and refuse any other. go2rtc always
/// reconnects, which would play a recording from its start again and again.
async fn forward_once(port: u16) -> io::Result<(u16, AbortOnDrop)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let local_port = listener.local_addr()?.port();

    let task = tokio::spawn(async move {
        let Ok(Ok((mut client, _))) = time::timeout(OPEN_TIMEOUT, listener.accept()).await else {
            return;
        };
        drop(listener);
        if let Ok(mut device) = TcpStream::connect(("127.0.0.1", port)).await {
            let _ = tokio::io::copy_bidirectional(&mut client, &mut device).await;
        }
    });
    Ok((local_port, AbortOnDrop(task)))
}

pub struct Stream<'a> {
    pub device: &'a Device,
    pub channel: &'a Channel,
    pub port: u16,
    pub main: bool,
    /// Convert to H.264 for browsers that cannot play what the camera sends
    pub transcode: bool,
    /// Play the recording between these times, instead of the live picture
    pub recording: Option<(String, String)>,
}

impl Stream<'_> {
    fn name(&self) -> String {
        let kind = match (&self.recording, self.main) {
            // every viewer has a position of their own
            (Some(_), _) => format!("rec{:016x}", rand::random::<u64>()),
            (None, true) => "main".to_string(),
            (None, false) => "sub".to_string(),
        };
        // the port changes whenever the device is edited, so nothing stale is used
        format!("c{}_{}_{kind}", self.channel.id, self.port)
    }

    fn source(&self, port: u16) -> String {
        let path = match &self.recording {
            // go2rtc first asks for two-way audio, and connects a second time if
            // the device refuses. forward_once only accepts one connection.
            Some((start, end)) => {
                rtsp::playback_path(self.channel.number, start, end) + "#backchannel=0"
            }
            None => rtsp::path(self.channel.number, if self.main { 0 } else { 1 }),
        };
        format!(
            "rtsp://{}:{}@127.0.0.1:{port}/{path}",
            encode(&self.device.username),
            encode(&self.device.password),
        )
    }

    /// Hand the browser's WebSocket over to go2rtc.
    pub async fn proxy(&self, mut request: Request<Body>) -> Result<Response<Body>, Error> {
        let (port, mut recording) = match self.recording {
            Some(_) => {
                let (port, task) = forward_once(self.port).await?;
                (port, Some(task))
            }
            None => (self.port, None),
        };

        let mut name = self.name();
        let mut names = vec![name.clone()];
        register(&name, &self.source(port)).await?;
        if self.transcode {
            let source = format!("ffmpeg:{name}#video=h264#audio=aac");
            name += "_h264";
            names.push(name.clone());
            register(&name, &source).await?;
        }

        let mut upstream = Request::builder()
            .uri(format!("/api/ws?src={name}"))
            .header(header::HOST, API);
        for key in [
            header::CONNECTION,
            header::UPGRADE,
            header::SEC_WEBSOCKET_KEY,
            header::SEC_WEBSOCKET_VERSION,
        ] {
            if let Some(value) = request.headers().get(&key) {
                upstream = upstream.header(key, value);
            }
        }
        let mut answer = send(upstream.body(Body::empty())?).await?;

        if answer.status() != StatusCode::SWITCHING_PROTOCOLS {
            return Err(format!("go2rtc answered {}", answer.status()).into());
        }

        let browser = hyper::upgrade::on(&mut request);
        let server = hyper::upgrade::on(&mut answer);
        tokio::spawn(async move {
            if let (Ok(browser), Ok(server)) = tokio::join!(browser, server) {
                let (mut browser, mut server) = (TokioIo::new(browser), TokioIo::new(server));
                let copy = tokio::io::copy_bidirectional(&mut browser, &mut server);

                match &mut recording {
                    // the browser is disconnected at the end of the recording
                    Some(recording) => tokio::select! {
                        _ = copy => {}
                        _ = &mut recording.0 => {}
                    },
                    None => {
                        let _ = copy.await;
                    }
                }
            }

            if recording.is_some() {
                for name in names {
                    let _ = streams_api(Method::DELETE, &format!("src={name}")).await;
                }
            }
        });

        let mut response = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
        let keys: [HeaderName; 3] = [
            header::CONNECTION,
            header::UPGRADE,
            header::SEC_WEBSOCKET_ACCEPT,
        ];
        for key in keys {
            if let Some(value) = answer.headers().get(&key) {
                response = response.header(key, value);
            }
        }
        Ok(response.body(Body::empty())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(recording: Option<(String, String)>) -> String {
        let device = Device {
            id: 1,
            name: String::new(),
            serial: String::new(),
            username: "admin".into(),
            password: "a@b:c/#?".into(),
            relay: true,
        };
        let channel = Channel {
            id: 5,
            device_id: 1,
            number: 3,
            name: String::new(),
            codec: String::new(),
        };
        let stream = Stream {
            device: &device,
            channel: &channel,
            port: 1554,
            main: false,
            transcode: false,
            recording,
        };
        stream.source(1554)
    }

    #[test]
    fn credentials_are_escaped_in_the_source() {
        assert_eq!(
            source(None),
            "rtsp://admin:a%40b%3Ac%2F%23%3F@127.0.0.1:1554/cam/realmonitor?channel=3&subtype=1"
        );
    }

    #[test]
    fn recording_is_requested_by_time() {
        let times = ("2026_12_30_20_00_00".into(), "2026_12_30_23_59_59".into());
        assert!(source(Some(times)).ends_with(
            "/cam/playback?channel=3&starttime=2026_12_30_20_00_00&endtime=2026_12_30_23_59_59#backchannel=0"
        ));
    }

    #[tokio::test]
    async fn recording_is_only_opened_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let device = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (port, mut task) = forward_once(device.local_addr().unwrap().port())
            .await
            .unwrap();

        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (mut socket, _) = device.accept().await.unwrap();
        socket.write_all(b"video").await.unwrap();
        drop(socket);

        let mut received = String::new();
        client.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, "video");
        assert!(TcpStream::connect(("127.0.0.1", port)).await.is_err());

        drop(client);
        time::timeout(Duration::from_secs(5), &mut task.0)
            .await
            .expect("still running after the recording ended")
            .unwrap();
    }
}
