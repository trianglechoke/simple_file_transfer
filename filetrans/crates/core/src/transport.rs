use anyhow::{Context, Result};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{BufReader, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use crate::protocol::{read_frame, write_frame, Frame};

/// Trait for bidirectional frame transport.
/// Designed to allow swapping TCP for QUIC or other transports in the future.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn send_frame(&mut self, frame: &Frame) -> Result<()>;
    async fn recv_frame(&mut self) -> Result<Frame>;
    async fn close(&mut self) -> Result<()>;
}

/// TCP-based transport using length-prefixed framing.
pub struct TcpTransport {
    reader: BufReader<OwnedReadHalf>,
    writer: BufWriter<OwnedWriteHalf>,
}

impl TcpTransport {
    /// Wrap an existing TcpStream into a TcpTransport.
    pub fn new(stream: TcpStream) -> Self {
        let (read_half, write_half) = stream.into_split();
        Self {
            reader: BufReader::new(read_half),
            writer: BufWriter::new(write_half),
        }
    }

    /// Connect to a remote address and return a TcpTransport.
    pub async fn connect(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr)
            .await
            .with_context(|| format!("failed to connect to {}", addr))?;
        Ok(Self::new(stream))
    }
}

#[async_trait]
impl Transport for TcpTransport {
    async fn send_frame(&mut self, frame: &Frame) -> Result<()> {
        write_frame(&mut self.writer, frame).await
    }

    async fn recv_frame(&mut self) -> Result<Frame> {
        read_frame(&mut self.reader).await
    }

    async fn close(&mut self) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        self.writer
            .shutdown()
            .await
            .context("failed to shutdown writer")?;
        Ok(())
    }
}

/// WebSocket-based transport.
/// Frames are serialized with bincode and sent as WebSocket binary messages.
/// Works through HTTP reverse proxies (nginx, cloudflare, etc.).
pub struct WsTransport {
    ws: WebSocketStream<TcpStream>,
}

impl WsTransport {
    pub fn new(ws: WebSocketStream<TcpStream>) -> Self {
        Self { ws }
    }

    /// Connect to a remote address via WebSocket and return a WsTransport.
    pub async fn connect(addr: &str) -> Result<Self> {
        let tcp = TcpStream::connect(addr)
            .await
            .with_context(|| format!("failed to connect to {}", addr))?;
        let url = format!("ws://{}/ws", addr);
        let (ws, _) = tokio_tungstenite::client_async(url, tcp)
            .await
            .context("WebSocket handshake failed")?;
        Ok(Self { ws })
    }
}

#[async_trait]
impl Transport for WsTransport {
    async fn send_frame(&mut self, frame: &Frame) -> Result<()> {
        let payload = bincode::serialize(frame).context("failed to serialize frame")?;
        self.ws
            .send(Message::Binary(payload))
            .await
            .context("failed to send WebSocket message")?;
        Ok(())
    }

    async fn recv_frame(&mut self) -> Result<Frame> {
        loop {
            match self.ws.next().await {
                Some(Ok(Message::Binary(data))) => {
                    let frame: Frame =
                        bincode::deserialize(&data).context("failed to deserialize frame")?;
                    return Ok(frame);
                }
                Some(Ok(Message::Close(_))) => {
                    anyhow::bail!("WebSocket connection closed by peer");
                }
                Some(Ok(_)) => continue, // skip text, ping, pong
                Some(Err(e)) => anyhow::bail!("WebSocket error: {}", e),
                None => anyhow::bail!("WebSocket stream ended unexpectedly"),
            }
        }
    }

    async fn close(&mut self) -> Result<()> {
        let _ = self.ws.send(Message::Close(None)).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Frame;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_tcp_transport_send_recv() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut transport = TcpTransport::new(stream);

            // Receive Hello
            let frame = transport.recv_frame().await.unwrap();
            match &frame {
                Frame::Hello { version, .. } => assert_eq!(*version, 2),
                _ => panic!("expected Hello frame"),
            }

            // Send HelloAck
            transport
                .send_frame(&Frame::HelloAck { version: 2 })
                .await
                .unwrap();

            // Receive Done
            let frame = transport.recv_frame().await.unwrap();
            assert_eq!(frame, Frame::Done);

            transport.close().await.unwrap();
        });

        let mut client = TcpTransport::connect(&addr.to_string()).await.unwrap();

        client
            .send_frame(&Frame::Hello {
                version: 2,
                capabilities: vec!["tcp".to_string()],
            })
            .await
            .unwrap();

        let ack = client.recv_frame().await.unwrap();
        assert_eq!(ack, Frame::HelloAck { version: 2 });

        client.send_frame(&Frame::Done).await.unwrap();
        client.close().await.unwrap();

        server_handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_tcp_transport_file_data() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let data = vec![0xCD; 32768]; // 32KB of data
        let data_clone = data.clone();

        let server_handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut transport = TcpTransport::new(stream);

            let frame = transport.recv_frame().await.unwrap();
            match frame {
                Frame::FileData { offset, data: d } => {
                    assert_eq!(offset, 0);
                    assert_eq!(d, data_clone);
                }
                _ => panic!("expected FileData"),
            }

            transport.close().await.unwrap();
        });

        let mut client = TcpTransport::connect(&addr.to_string()).await.unwrap();
        client
            .send_frame(&Frame::FileData {
                offset: 0,
                data,
            })
            .await
            .unwrap();
        client.close().await.unwrap();

        server_handle.await.unwrap();
    }
}
