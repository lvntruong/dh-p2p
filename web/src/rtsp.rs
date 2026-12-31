//! Just enough RTSP to find out whether a channel really delivers video.

use std::{io, time::Duration};

use md5::{Digest, Md5};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time,
};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 64 * 1024;

#[derive(Debug, PartialEq)]
pub enum Probe {
    /// The channel delivers video in this codec, e.g. "H265"
    Video(String),
    NoVideo,
    Unauthorized,
}

struct Client<'a> {
    stream: BufReader<TcpStream>,
    username: &'a str,
    password: &'a str,
    /// Realm and nonce
    challenge: Option<(String, String)>,
    session: Option<String>,
    cseq: u32,
}

struct Response {
    code: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

fn md5(data: String) -> String {
    Md5::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}

fn quoted(header: &str, name: &str) -> Option<String> {
    let start = header.find(&format!("{name}=\""))? + name.len() + 2;
    let end = header[start..].find('"')? + start;
    Some(header[start..end].to_string())
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl Client<'_> {
    async fn send(&mut self, method: &str, url: &str, extra: &str) -> io::Result<Response> {
        self.cseq += 1;
        let mut request = format!("{method} {url} RTSP/1.0\r\nCSeq: {}\r\n{extra}", self.cseq);

        if let Some((realm, nonce)) = &self.challenge {
            let ha1 = md5(format!("{}:{realm}:{}", self.username, self.password));
            let ha2 = md5(format!("{method}:{url}"));
            let response = md5(format!("{ha1}:{nonce}:{ha2}"));
            request += &format!(
                "Authorization: Digest username=\"{}\", realm=\"{realm}\", nonce=\"{nonce}\", \
                 uri=\"{url}\", response=\"{response}\"\r\n",
                self.username
            );
        }
        if let Some(session) = &self.session {
            request += &format!("Session: {session}\r\n");
        }

        self.stream
            .get_mut()
            .write_all(format!("{request}\r\n").as_bytes())
            .await?;
        self.read().await
    }

    async fn line(&mut self) -> io::Result<String> {
        let mut line = Vec::new();
        (&mut self.stream)
            .take(8192)
            .read_until(b'\n', &mut line)
            .await?;
        if line.last() != Some(&b'\n') {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(String::from_utf8_lossy(&line).trim_end().to_string())
    }

    async fn read(&mut self) -> io::Result<Response> {
        let status = self.line().await?;
        let code = status
            .strip_prefix("RTSP/1.0 ")
            .and_then(|s| s.get(..3))
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| invalid("Invalid RTSP response"))?;

        let mut headers = Vec::new();
        loop {
            let line = self.line().await?;
            if line.is_empty() {
                break;
            }
            if let Some((key, value)) = line.split_once(':') {
                headers.push((key.to_string(), value.trim().to_string()));
            }
        }

        let mut response = Response {
            code,
            headers,
            body: String::new(),
        };
        let length = response
            .header("Content-Length")
            .and_then(|l| l.parse().ok())
            .unwrap_or(0);
        if length > MAX_BODY {
            return Err(invalid("RTSP response too large"));
        }
        let mut body = vec![0; length];
        self.stream.read_exact(&mut body).await?;
        response.body = String::from_utf8_lossy(&body).to_string();

        Ok(response)
    }

    async fn probe(&mut self, url: &str) -> io::Result<Probe> {
        let accept = "Accept: application/sdp\r\n";
        let mut res = self.send("DESCRIBE", url, accept).await?;

        if res.code == 401 {
            let header = res.header("WWW-Authenticate").unwrap_or_default();
            self.challenge = Some((
                quoted(header, "realm").ok_or_else(|| invalid("Unsupported authentication"))?,
                quoted(header, "nonce").ok_or_else(|| invalid("Unsupported authentication"))?,
            ));
            res = self.send("DESCRIBE", url, accept).await?;
        }
        if res.code == 401 {
            return Ok(Probe::Unauthorized);
        }

        let Some((codec, control)) = video_track(&res.body) else {
            return Ok(Probe::NoVideo);
        };
        let track = if control.starts_with("rtsp://") {
            control
        } else {
            format!("{url}/{control}")
        };

        let transport = "Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n";
        let res = self.send("SETUP", &track, transport).await?;
        self.session = res
            .header("Session")
            .and_then(|s| s.split(';').next())
            .map(str::to_string);
        if res.code != 200 || self.send("PLAY", url, "").await?.code != 200 {
            return Ok(Probe::NoVideo);
        }

        // An empty channel may accept all of the above, but never sends a frame.
        // Channel 1 carries RTCP, which does not count.
        loop {
            let mut header = [0; 4];
            self.stream.read_exact(&mut header).await?;
            if header[0] != b'$' {
                return Err(invalid("Unexpected data in the RTSP stream"));
            }
            if header[1] == 0 {
                return Ok(Probe::Video(codec));
            }
            let length = u16::from_be_bytes([header[2], header[3]]);
            let mut packet = vec![0; length.into()];
            self.stream.read_exact(&mut packet).await?;
        }
    }
}

/// The codec and control path of the video track in an SDP
fn video_track(sdp: &str) -> Option<(String, String)> {
    let video = &sdp[sdp.find("m=video")?..];
    let end = video[1..].find("m=").map_or(video.len(), |i| i + 1);
    let lines = || video[..end].lines().map(str::trim);

    let codec = lines()
        .find_map(|l| l.strip_prefix("a=rtpmap:"))
        .and_then(|l| l.split([' ', '/']).nth(1))
        .unwrap_or_default();
    let control = lines().find_map(|l| l.strip_prefix("a=control:"))?;

    Some((codec.to_uppercase(), control.to_string()))
}

pub fn path(channel: u16, subtype: u8) -> String {
    format!("cam/realmonitor?channel={channel}&subtype={subtype}")
}

/// The recording between two times on the device's own clock
pub fn playback_path(channel: u16, start: &str, end: &str) -> String {
    format!("cam/playback?channel={channel}&starttime={start}&endtime={end}")
}

/// Turn "2026-12-30T20:00:00" into the "2026_12_30_20_00_00" devices expect.
pub fn device_time(time: &str) -> Option<String> {
    let valid = time.len() == 19
        && time.bytes().enumerate().all(|(i, b)| match i {
            4 | 7 => b == b'-',
            10 => b == b'T',
            13 | 16 => b == b':',
            _ => b.is_ascii_digit(),
        });
    valid.then(|| time.replace(['-', 'T', ':'], "_"))
}

/// Check whether a channel has video, preferably on its light sub stream.
pub async fn probe(port: u16, username: &str, password: &str, channel: u16) -> io::Result<Probe> {
    for subtype in [1, 0] {
        let attempt = async {
            let stream = TcpStream::connect(("127.0.0.1", port)).await?;
            let mut client = Client {
                stream: BufReader::new(stream),
                username,
                password,
                challenge: None,
                session: None,
                cseq: 0,
            };
            let url = format!("rtsp://127.0.0.1:{port}/{}", path(channel, subtype));
            client.probe(&url).await
        };

        match time::timeout(TIMEOUT, attempt).await {
            Ok(Ok(Probe::NoVideo)) => {}
            // devices also hang up on channels they do not have
            Ok(Err(e)) if e.kind() != io::ErrorKind::ConnectionRefused => {}
            Ok(result) => return result,
            Err(_) => break,
        }
    }

    Ok(Probe::NoVideo)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use tokio::net::TcpListener;

    /// A recorder with video on the given channels only, password "secret".
    pub async fn fake_recorder(channels: &'static [u16]) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                tokio::spawn(serve(socket, channels));
            }
        });
        port
    }

    async fn serve(socket: TcpStream, channels: &[u16]) {
        let mut stream = BufReader::new(socket);
        loop {
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                if stream.read_line(&mut request).await.unwrap_or(0) == 0 {
                    return;
                }
            }
            let mut words = request.split(' ');
            let (method, url) = (words.next().unwrap(), words.next().unwrap());
            let ha1 = md5("admin:Login to X:secret".into());
            let expected = md5(format!("{ha1}:N:{}", md5(format!("{method}:{url}"))));
            let known = channels
                .iter()
                .any(|c| url.contains(&format!("channel={c}&")));

            let reply = if !request.contains(&expected) {
                "RTSP/1.0 401 Unauthorized\r\nWWW-Authenticate: Digest realm=\"Login to X\", nonce=\"N\"\r\n\r\n".to_string()
            } else if method == "DESCRIBE" {
                let sdp = "v=0\r\na=control:*\r\nm=audio 0 RTP/AVP 8\r\na=control:trackID=1\r\n\
                           m=video 0 RTP/AVP 98\r\na=control:trackID=0\r\na=rtpmap:98 H265/90000\r\n";
                if known {
                    format!("RTSP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n{sdp}", sdp.len())
                } else {
                    "RTSP/1.0 404 Not Found\r\n\r\n".to_string()
                }
            } else {
                assert!(method != "SETUP" || url.ends_with("/trackID=0"));
                assert!(method != "PLAY" || request.contains("Session: 42\r\n"));
                "RTSP/1.0 200 OK\r\nSession: 42;timeout=60\r\n\r\n".to_string()
            };
            let _ = stream.get_mut().write_all(reply.as_bytes()).await;
            if method == "PLAY" {
                let _ = stream
                    .get_mut()
                    .write_all(b"$\x01\x00\x02xx$\x00\x00\x01x")
                    .await;
            }
        }
    }

    #[test]
    fn times_are_converted_for_the_device() {
        let time = device_time("2026-12-30T20:05:09").unwrap();
        assert_eq!(time, "2026_12_30_20_05_09");
        for bad in ["", "2026-12-30", "2026-12-30T20:05:0&", "2026-12-30 20:05:09"] {
            assert_eq!(device_time(bad), None, "{bad}");
        }
    }

    #[tokio::test]
    async fn channel_with_video_is_found() {
        let port = fake_recorder(&[2]).await;
        let result = probe(port, "admin", "secret", 2).await.unwrap();
        assert_eq!(result, Probe::Video("H265".into()));
    }

    #[tokio::test]
    async fn missing_channel_has_no_video() {
        let port = fake_recorder(&[2]).await;
        let result = probe(port, "admin", "secret", 1).await.unwrap();
        assert_eq!(result, Probe::NoVideo);
    }

    #[tokio::test]
    async fn wrong_password_is_reported() {
        let port = fake_recorder(&[1]).await;
        let result = probe(port, "admin", "wrong", 1).await.unwrap();
        assert_eq!(result, Probe::Unauthorized);
    }
}
