//! Video for the browser. go2rtc converts the RTSP streams; it only listens on
//! the loopback interface, and this module is the only way to reach it.

use std::{io, process::Stdio, time::Duration};

use axum::{
    body::Body,
    http::{header, HeaderName, Method, Request, Response, StatusCode},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::{net::TcpStream, process::Command, time};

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

async fn register(name: &str, source: &str) -> Result<(), Error> {
    let request = Request::builder()
        .method(Method::PATCH)
        .uri(format!("/api/streams?name={name}&src={}", encode(source)))
        .header(header::HOST, API)
        .body(Body::empty())?;
    let status = send(request).await?.status();

    if !status.is_success() {
        return Err(format!("go2rtc rejected the stream: {status}").into());
    }
    Ok(())
}

pub struct Stream<'a> {
    pub device: &'a Device,
    pub channel: &'a Channel,
    pub port: u16,
    pub main: bool,
    /// Convert to H.264 for browsers that cannot play what the camera sends
    pub transcode: bool,
}

impl Stream<'_> {
    fn name(&self) -> String {
        let quality = if self.main { "main" } else { "sub" };
        // the port changes whenever the device is edited, so nothing stale is used
        format!("c{}_{}_{quality}", self.channel.id, self.port)
    }

    fn source(&self) -> String {
        format!(
            "rtsp://{}:{}@127.0.0.1:{}/{}",
            encode(&self.device.username),
            encode(&self.device.password),
            self.port,
            rtsp::path(self.channel.number, if self.main { 0 } else { 1 })
        )
    }

    /// Hand the browser's WebSocket over to go2rtc.
    pub async fn proxy(&self, mut request: Request<Body>) -> Result<Response<Body>, Error> {
        let mut name = self.name();
        register(&name, &self.source()).await?;
        if self.transcode {
            let source = format!("ffmpeg:{name}#video=h264#audio=aac");
            name += "_h264";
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
                let _ = tokio::io::copy_bidirectional(&mut browser, &mut server).await;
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

    #[test]
    fn credentials_are_escaped_in_the_source() {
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
        };
        assert_eq!(
            stream.source(),
            "rtsp://admin:a%40b%3Ac%2F%23%3F@127.0.0.1:1554/cam/realmonitor?channel=3&subtype=1"
        );
    }
}
