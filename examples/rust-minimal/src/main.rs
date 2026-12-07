use std::env;

use fonn_client::{default_endpoint, Client, Endpoint};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = match env::args().nth(1) {
        Some(value) if value.starts_with("tcp://") => {
            Endpoint::Tcp(value.trim_start_matches("tcp://").to_string())
        }
        Some(value) => {
            #[cfg(unix)]
            {
                Endpoint::Unix(value.into())
            }
            #[cfg(not(unix))]
            {
                Endpoint::Tcp(value)
            }
        }
        None => default_endpoint(),
    };

    let client = Client::connect(&endpoint).await?;
    let hello = client.hello("rust-minimal", None).await?;
    println!(
        "connected to {} (protocol {})",
        hello.server, hello.protocol
    );

    if !hello.session_active {
        let started = client
            .request("auth.qr.start", serde_json::json!({}))
            .await?;
        println!(
            "Scan this URL with the Discord mobile app:\n{}",
            started
                .get("qr_payload")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
        );
        let session_id = started
            .get("session_id")
            .and_then(|value| value.as_str())
            .unwrap_or_default()
            .to_string();
        loop {
            let result = client
                .request(
                    "auth.qr.poll",
                    serde_json::json!({ "session_id": session_id }),
                )
                .await?;
            if result.get("Success").is_some() {
                break;
            }
            if result == serde_json::Value::String("Expired".to_string())
                || result == serde_json::Value::String("Cancelled".to_string())
            {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    client
        .subscribe(&["message.create", "presence.update"])
        .await?;
    let mut events = client.events();
    loop {
        match events.recv().await {
            Ok(event) => {
                if event.event == "message.create" {
                    if let Some(content) = event.data.get("message").and_then(|m| m.get("content"))
                    {
                        println!("{content}");
                    }
                }
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
            Err(_) => break,
        }
    }
    Ok(())
}
