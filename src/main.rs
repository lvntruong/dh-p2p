use clap::Parser;
use std::{io, process::ExitCode, time::Duration};
use tokio::{
    net::{TcpListener, UdpSocket},
    sync::mpsc,
};

use crate::{
    dh::{p2p_handshake, MAIN_SERVER},
    process::{handle_client, run_tunnel, Clients, CONNECT_TIMEOUT},
    ptcp::PTCPEvent,
};

mod dh;
mod process;
mod ptcp;

#[derive(Parser)]
#[command(about = "A PoC implementation of TCP tunneling over Dahua P2P protocol.", long_about = None)]
struct Cli {
    /// Bind address, port and remote port. Default: 127.0.0.1:1554:554
    #[arg(
        short,
        long,
        value_name = "[bind_address:]port:remote_port",
        value_parser = parse_forward,
        default_value = "127.0.0.1:1554:554",
        hide_default_value = true
    )]
    port: Forward,
    /// Relay mode (experimental)
    #[arg(short, long)]
    relay: bool,
    /// Serial number of the camera
    serial: String,
}

#[derive(Clone, Debug, PartialEq)]
struct Forward {
    bind_address: String,
    bind_port: u16,
    remote_port: u16,
}

fn parse_forward(spec: &str) -> Result<Forward, String> {
    let port = |s: Option<&str>| {
        s.and_then(|s| s.parse::<u16>().ok())
            .ok_or("expected [bind_address:]port:remote_port")
    };

    // from the right, as an IPv6 bind address has colons of its own
    let mut parts = spec.rsplitn(3, ':');
    let remote_port = port(parts.next())?;
    let bind_port = port(parts.next())?;

    Ok(Forward {
        bind_address: parts.next().unwrap_or("127.0.0.1").to_string(),
        bind_port,
        remote_port,
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Cli::parse();

    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {}", e);
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Cli) -> io::Result<()> {
    let Forward {
        bind_address,
        bind_port,
        remote_port,
    } = args.port;

    // Bind the listener to the address
    let address = format!("{}:{}", bind_address, bind_port);
    let listener = TcpListener::bind(&address)
        .await
        .map_err(|e| io::Error::new(e.kind(), format!("Cannot listen on {}: {}", address, e)))?;

    let socket = UdpSocket::bind("0.0.0.0:0").await?;

    let (socket, session) = p2p_handshake(socket, MAIN_SERVER, args.serial, args.relay).await?;

    println!("PTCP session established");

    let (dh_tx, dh_rx) = mpsc::channel::<PTCPEvent>(128);
    let clients = Clients::default();

    let tunnel = run_tunnel(session, socket, dh_rx, clients.clone(), remote_port.into());
    tokio::pin!(tunnel);

    println!("Ready to connect!");
    if remote_port == 554 {
        println!(
            "RTSP URL: rtsp://127.0.0.1{}/cam/realmonitor?channel=1&subtype=0",
            if bind_port != 554 {
                format!(":{}", bind_port)
            } else {
                String::new()
            }
        );
    }

    loop {
        tokio::select! {
            error = &mut tunnel => return Err(error),
            client = listener.accept() => match client {
                Ok((client, addr)) => {
                    println!("Accepted connection from {}", addr);
                    tokio::spawn(handle_client(
                        client,
                        clients.clone(),
                        dh_tx.clone(),
                        CONNECT_TIMEOUT,
                    ));
                }
                Err(e) => {
                    // e.g. too many open files, which may well pass
                    println!("Cannot accept connection: {}", e);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_specification_is_parsed() {
        let forward = |a: &str, b, r| {
            Ok(Forward {
                bind_address: a.to_string(),
                bind_port: b,
                remote_port: r,
            })
        };
        assert_eq!(parse_forward("8554:554"), forward("127.0.0.1", 8554, 554));
        assert_eq!(parse_forward("0.0.0.0:80:81"), forward("0.0.0.0", 80, 81));
        assert_eq!(parse_forward("[::1]:80:81"), forward("[::1]", 80, 81));
    }

    #[test]
    fn invalid_port_specification_is_an_error() {
        for spec in ["", "554", "a:b", "1:99999"] {
            assert!(parse_forward(spec).is_err(), "{:?}", spec);
        }
    }
}
