use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncBufReadExt;
use tokio::net::UdpSocket;
use tracing::{error, info};

use crab_tunnel_core::protocol::Message;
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

    match target_id {
        Some(target) => {
            info!("Connecting to \"{target}\"...");
            let addr = client.connect_to_peer(target).await?;
            let peer_id = target.to_string();
            try_direct_or_relay(client, &peer_id, addr).await?;
        }
        None => {
            info!("Waiting for incoming connection...");
            let incoming = client.accept_incoming().await?;
            try_direct_or_relay(client, &incoming.peer_id, incoming.peer_addr).await?;
        }
    }

    info!("Chat ended");
    Ok(())
}

async fn try_direct_or_relay(
    client: HolePunchClient,
    peer_id: &str,
    peer_addr: SocketAddr,
) -> anyhow::Result<()> {
    match client.punch_to(peer_addr).await {
        Ok(punched) => {
            info!("Direct P2P connection to \"{peer_id}\" at {punched}");
            let socket = client.socket();
            println!("--- Direct P2P chat with {peer_id} at {punched} ---");

            let recv = tokio::spawn(direct_recv_loop(socket.clone()));
            let send = tokio::spawn(direct_send_loop(socket, punched));
            let (r1, r2) = tokio::try_join!(recv, send)?;
            r1?;
            r2?;
        }
        Err(e) => {
            info!("Hole punch failed ({e}), falling back to relay via server");
            println!("--- Relay chat with {peer_id} (via server) ---");

            let recv = tokio::spawn(relay_recv_loop(client.clone()));
            let send = tokio::spawn(relay_send_loop(client, peer_id.to_owned()));
            let (r1, r2) = tokio::try_join!(recv, send)?;
            r1?;
            r2?;
        }
    }
    Ok(())
}

// -- Direct P2P mode (after successful hole punch) --

async fn direct_recv_loop(socket: Arc<UdpSocket>) -> anyhow::Result<()> {
    let mut buf = vec![0u8; 4096];
    loop {
        let (len, from) = socket.recv_from(&mut buf).await?;
        let text = String::from_utf8_lossy(&buf[..len]);
        println!("\r[{}]: {}", from, text);
    }
}

async fn direct_send_loop(
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
) -> anyhow::Result<()> {
    let mut reader = tokio::io::BufReader::new(tokio::io::stdin()).lines();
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
            Ok(None) => break,
            Err(e) => {
                error!("stdin error: {e}");
                break;
            }
        }
    }
    Ok(())
}

// -- Relay mode (fallback when hole punch fails) --

async fn relay_recv_loop(client: HolePunchClient) -> anyhow::Result<()> {
    loop {
        let (msg, from) = client.recv_any().await?;
        if let Message::RelayData { data, .. } = msg {
            let text = String::from_utf8_lossy(&data);
            println!("\r[relay {}]: {}", from, text);
        }
    }
}

async fn relay_send_loop(client: HolePunchClient, peer_id: String) -> anyhow::Result<()> {
    let mut reader = tokio::io::BufReader::new(tokio::io::stdin()).lines();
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
                client.relay_to(&peer_id, trimmed.into_bytes()).await?;
            }
            Ok(None) => break,
            Err(e) => {
                error!("stdin error: {e}");
                break;
            }
        }
    }
    Ok(())
}
