use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{
    split, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf, ReadHalf,
    WriteHalf,
};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::{broadcast, oneshot, Mutex};

use fonn_protocol::{
    Event, HelloParams, HelloResult, ProtocolError, Request, Response, PROTOCOL_VERSION,
};

#[derive(Debug, Clone)]
pub enum Endpoint {
    Tcp(String),
    #[cfg(unix)]
    Unix(PathBuf),
}

#[cfg(unix)]
pub fn default_endpoint() -> Endpoint {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    Endpoint::Unix(base.join("fonn").join("engine.sock"))
}

#[cfg(not(unix))]
pub fn default_endpoint() -> Endpoint {
    Endpoint::Tcp("127.0.0.1:8765".to_string())
}

#[derive(Debug)]
pub enum ClientError {
    Io(std::io::Error),
    Json(serde_json::Error),
    Protocol(ProtocolError),
    Timeout,
    Closed,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::Io(error) => write!(f, "i/o error: {error}"),
            ClientError::Json(error) => write!(f, "protocol json error: {error}"),
            ClientError::Protocol(error) => write!(f, "{}: {}", error.code, error.message),
            ClientError::Timeout => write!(f, "request timed out"),
            ClientError::Closed => write!(f, "connection closed"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<std::io::Error> for ClientError {
    fn from(error: std::io::Error) -> Self {
        ClientError::Io(error)
    }
}

impl From<serde_json::Error> for ClientError {
    fn from(error: serde_json::Error) -> Self {
        ClientError::Json(error)
    }
}

enum Conn {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            #[cfg(unix)]
            Conn::Unix(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Conn::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            #[cfg(unix)]
            Conn::Unix(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            #[cfg(unix)]
            Conn::Unix(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            #[cfg(unix)]
            Conn::Unix(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

pub struct Client {
    writer: Mutex<WriteHalf<Conn>>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>>,
    next_id: AtomicU64,
    events: broadcast::Sender<Event>,
}

impl Client {
    pub async fn connect(endpoint: &Endpoint) -> Result<Client, ClientError> {
        let conn = match endpoint {
            Endpoint::Tcp(address) => Conn::Tcp(TcpStream::connect(address).await?),
            #[cfg(unix)]
            Endpoint::Unix(path) => Conn::Unix(UnixStream::connect(path).await?),
        };
        let (reader, writer) = split(conn);
        let (event_tx, _) = broadcast::channel(256);
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        tokio::spawn(read_loop(reader, Arc::clone(&pending), event_tx.clone()));
        Ok(Client {
            writer: Mutex::new(writer),
            pending,
            next_id: AtomicU64::new(1),
            events: event_tx,
        })
    }

    pub async fn hello(
        &self,
        client: &str,
        token: Option<String>,
    ) -> Result<HelloResult, ClientError> {
        let params = HelloParams {
            client: client.to_string(),
            protocol: PROTOCOL_VERSION,
            capabilities: vec!["events".to_string(), "media".to_string()],
            token,
        };
        let value = self.request("hello", serde_json::to_value(params)?).await?;
        Ok(serde_json::from_value(value)?)
    }

    pub async fn request(&self, method: &str, params: Value) -> Result<Value, ClientError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().await.insert(id, sender);

        let request = Request {
            id,
            method: method.to_string(),
            params,
        };
        let mut line = serde_json::to_string(&request)?;
        line.push('\n');
        {
            let mut writer = self.writer.lock().await;
            writer.write_all(line.as_bytes()).await?;
            writer.flush().await?;
        }

        match tokio::time::timeout(Duration::from_secs(30), receiver).await {
            Ok(Ok(response)) => match (response.result, response.error) {
                (Some(result), _) => Ok(result),
                (None, Some(error)) => Err(ClientError::Protocol(error)),
                (None, None) => Ok(Value::Null),
            },
            Ok(Err(_)) => Err(ClientError::Closed),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(ClientError::Timeout)
            }
        }
    }

    pub async fn subscribe(&self, topics: &[&str]) -> Result<(), ClientError> {
        self.request("subscribe", serde_json::json!({ "topics": topics }))
            .await?;
        Ok(())
    }

    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    pub async fn next_event(
        &self,
        events: &mut broadcast::Receiver<Event>,
    ) -> Result<Event, ClientError> {
        events.recv().await.map_err(|_| ClientError::Closed)
    }
}

async fn read_loop(
    reader: ReadHalf<Conn>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>>,
    events: broadcast::Sender<Event>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if value.get("id").is_some() {
            if let Ok(response) = serde_json::from_value::<Response>(value) {
                let mut pending = pending.lock().await;
                if let Some(sender) = pending.remove(&response.id) {
                    let _ = sender.send(response);
                }
            }
        } else if let Ok(event) = serde_json::from_value::<Event>(value) {
            let _ = events.send(event);
        }
    }
}
