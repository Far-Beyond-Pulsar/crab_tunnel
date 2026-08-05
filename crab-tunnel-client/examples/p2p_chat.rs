use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncBufReadExt;
use tokio::net::UdpSocket;
use tracing::{error, info, warn};

use crab_tunnel_client::HolePunchClient;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Usage: {} <server_addr> <my_id> [connect_to_id]", args[0]);
        std::process::exit(1);
    }

    let server_addr: SocketAddr = args[1].parse().expect("valid server address");
    let my_id = &args[2];
    let target_id = args.get(3).map(String::as_str);

    let client = HolePunchClient::connect(server_addr, Some("0.0.0.0:0".parse().unwrap())).await?;
    client.register(my_id).await?;

    let (peer_id, peer_addr) = match target_id {
        Some(target) => {
            info!("Connecting to \"{target}\"...");
            let addr = client.connect_to_peer(target).await?;
            let punched = client.punch_to(addr).await?;
            info!("Direct connection to \"{target}\" at {punched}");
            (target.to_string(), punched)
        }
        None => {
            info!("Waiting for incoming connection...");
            let incoming = client.accept_incoming().await?;
            let punched = client.punch_to(incoming.peer_addr).await?;
            info!("Connected to \"{}\" at {punched}", incoming.peer_id);
            (incoming.peer_id, punched)
        }
    };

    let socket = client.socket();
    println!("--- Chat with {peer_id} at {peer_addr} (type and press Enter) ---");

    let recv_handle = tokio::spawn(recv_loop(socket.clone()));
    let send_handle = tokio::spawn(send_loop(socket, peer_addr));

    let (r1, r2) = tokio::try_join!(recv_handle, send_handle)?;
    r1?;
    r2?;
    Ok(())
}

async fn recv_loop(socket: Arc<UdpSocket>) -> anyhow::Result<()> {
    let mut buf = vec![0u8; 4096];
    loop {
        let (len, from) = socket.recv_from(&mut buf).await?;
        let text = String::from_utf8_lossy(&buf[..len]);
        println!("\r[{}]: {}", from, text);
    }
}

async fn send_loop(
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
) -> anyhow::Result<()> {
    let stdin = tokio::io::stdin();
    let mut reader = tokio::io::BufReader::new(stdin).lines();
    loop {
        match reader.next_line().await {
            Ok(Some(line)) => {
                let trimmed = line.trim().to_string();
                if trimmed.is_empty() {
                    continue;
                }
                if trimmed == "/quit" {
                    info!("Quitting.");
                    std::process::exit(0);
                }
                socket.send_to(trimmed.as_bytes(), peer_addr).await?;
            }
            Ok(None) => {
                warn!("stdin closed");
                break;
            }
            Err(e) => {
                error!("stdin error: {e}");
                break;
            }
        }
    }
    Ok(())
}
