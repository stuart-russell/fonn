use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde_json::{json, Value};

use fonn_client::{default_endpoint, Client, Endpoint};

#[derive(Parser, Debug)]
struct Cli {
    /// Unix socket path (defaults to $XDG_RUNTIME_DIR/fonn/engine.sock).
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    /// TCP address, e.g. 127.0.0.1:8765.
    #[arg(long, global = true)]
    tcp: Option<String>,
    /// Engine token, if the engine requires one.
    #[arg(long, global = true)]
    token: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Check that the engine is reachable and compatible.
    Doctor,
    /// Stream engine events as NDJSON.
    Watch,
    /// Show whether a Discord session is active.
    Status,
    /// Start QR login and poll until it completes.
    Qr,
    /// Send a message.
    Send { channel_id: String, content: String },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let endpoint = endpoint_for(&cli);
    let client = Client::connect(&endpoint).await?;
    let hello = client.hello("fonn-cli", cli.token.clone()).await?;
    println!(
        "fonn-engine {} (protocol {}, session {})",
        hello.server,
        hello.protocol,
        if hello.session_active {
            "active"
        } else {
            "inactive"
        }
    );

    match cli.command {
        Command::Doctor => {
            let pong = client.request("ping", json!({})).await?;
            println!("ping: {}", pong);
            let status = client.request("session.status", json!({})).await?;
            println!("session: {}", status);
        }
        Command::Watch => {
            client.subscribe(&["*"]).await?;
            let mut events = client.events();
            loop {
                match events.recv().await {
                    Ok(event) => {
                        println!("{}", serde_json::to_string(&event)?);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
        }
        Command::Status => {
            let status = client.request("session.status", json!({})).await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Command::Qr => {
            let started = client.request("auth.qr.start", json!({})).await?;
            let session_id = started
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let url = started
                .get("qr_payload")
                .and_then(Value::as_str)
                .unwrap_or_default();
            println!("Scan this URL with the Discord mobile app:\n{url}\n");
            loop {
                let result = client
                    .request("auth.qr.poll", json!({ "session_id": session_id }))
                    .await?;
                if result.get("Success").is_some() {
                    println!("login complete");
                    break;
                }
                if result == Value::String("Expired".into()) {
                    println!("QR code expired; run `fonn qr` again");
                    break;
                }
                if result == Value::String("Cancelled".into()) {
                    println!("login cancelled");
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
        Command::Send {
            channel_id,
            content,
        } => {
            let message = client
                .request(
                    "message.send",
                    json!({ "channel_id": channel_id, "content": content }),
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&message)?);
        }
    }

    Ok(())
}

fn endpoint_for(cli: &Cli) -> Endpoint {
    if let Some(tcp) = &cli.tcp {
        return Endpoint::Tcp(tcp.clone());
    }
    if let Some(socket) = &cli.socket {
        #[cfg(unix)]
        {
            return Endpoint::Unix(socket.clone());
        }
        #[cfg(not(unix))]
        {
            return Endpoint::Tcp(socket.display().to_string());
        }
    }
    default_endpoint()
}
