mod webdav;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result};
use clap::Parser;
use futures_util::SinkExt;
use indicatif::{ProgressBar, ProgressStyle};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tracing::{error, info, warn};

use filetrans_core::protocol::{DirEntry, Frame, PROTOCOL_VERSION};
use filetrans_core::receiver::{partial_path, receive_file_data};
use filetrans_core::sender::send_single_file;
use filetrans_core::transport::{TcpTransport, Transport, WsTransport};
use filetrans_core::utils::{resolve_safe_path, sanitize_path, to_local_path};

#[derive(Parser, Debug)]
#[command(name = "filetrans-server", about = "FileTrans server - receive files")]
struct Args {
    /// Port to listen on
    #[arg(short, long, default_value = "9000")]
    port: u16,

    /// Directory to save received files
    #[arg(short, long, default_value = "./received")]
    dir: PathBuf,

    /// Bind address
    #[arg(short, long, default_value = "0.0.0.0")]
    bind: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_timer(tracing_subscriber::fmt::time::uptime())
        .init();

    let args = Args::parse();
    let listen_addr = format!("{}:{}", args.bind, args.port);

    // Create output directory
    tokio::fs::create_dir_all(&args.dir)
        .await
        .with_context(|| format!("failed to create directory: {}", args.dir.display()))?;

    let listener = TcpListener::bind(&listen_addr)
        .await
        .with_context(|| format!("failed to bind to {}", listen_addr))?;

    // ── File watcher (broadcasts change events to /watch WebSocket clients) ──
    let (watch_tx, _) = broadcast::channel::<String>(256);
    let watch_tx = Arc::new(watch_tx);

    {
        let watcher_tx = watch_tx.clone();
        let watch_dir = args.dir.clone();
        std::thread::spawn(move || {
            start_file_watcher(watch_dir, watcher_tx);
        });
    }

    info!("server listening on {}", listen_addr);
    info!("saving files to: {}", args.dir.display());
    info!("accepting raw TCP, WebSocket, and WebDAV connections");
    info!("file watcher active — /watch WebSocket endpoint available");

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        info!("new connection from {}", peer_addr);

        let output_dir = args.dir.clone();
        let wtx = watch_tx.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, &output_dir, wtx).await {
                error!("connection from {} failed: {:?}", peer_addr, e);
            } else {
                info!("connection from {} completed successfully", peer_addr);
            }
        });
    }
}

/// Auto-detect whether the incoming connection is HTTP (WebSocket/WebDAV) or raw TCP,
/// then dispatch to the appropriate handler.
async fn handle_connection(
    stream: tokio::net::TcpStream,
    output_dir: &PathBuf,
    watch_tx: Arc<broadcast::Sender<String>>,
) -> Result<()> {
    // Peek at first byte to detect HTTP vs raw binary protocol
    let mut peek_buf = [0u8; 1];
    let n = stream.peek(&mut peek_buf).await?;

    if n >= 1 && peek_buf[0].is_ascii_uppercase() {
        // Likely an HTTP request — read full headers and dispatch
        let (method, path, headers, body, mut stream) = read_http_request(stream).await?;

        if method == "GET" {
            // Check for WebSocket upgrade
            let upgrade = headers.get("upgrade").map(|s| s.to_lowercase());
            if upgrade.as_deref() == Some("websocket") {
                // Route /watch to file-watch handler, everything else to binary protocol
                if path == "/watch" {
                    info!("detected /watch WebSocket upgrade request");
                    let ws_stream = complete_websocket_upgrade(stream, &headers)
                        .await
                        .context("WebSocket upgrade failed")?;
                    return handle_watch_session(ws_stream, watch_tx).await;
                }

                info!("detected WebSocket upgrade request");
                let ws_stream = complete_websocket_upgrade(stream, &headers)
                    .await
                    .context("WebSocket upgrade failed")?;
                let mut transport = WsTransport::new(ws_stream);
                let result = handle_protocol(&mut transport, output_dir).await;
                let _ = transport.close().await;
                return result;
            }
        }

        // First request is WebDAV — handle it
        info!("WebDAV {} {}", method, path);
        webdav::handle_webdav_request(&mut stream, &method, &path, &headers, output_dir, &body)
            .await?;

        // Keep-alive loop: handle subsequent WebDAV requests on the same connection
        loop {
            let mut next_peek = [0u8; 1];
            match tokio::time::timeout(
                std::time::Duration::from_secs(30),
                stream.peek(&mut next_peek),
            )
            .await
            {
                Ok(Ok(n)) if n > 0 => {}
                _ => break,
            }

            let (method, path, headers, body) =
                read_http_request_continue(&mut stream).await?;

            // WebSocket upgrade can also happen on a keep-alive connection
            if method == "GET" {
                let upgrade = headers.get("upgrade").map(|s| s.to_lowercase());
                if upgrade.as_deref() == Some("websocket") {
                    if path == "/watch" {
                        info!("detected /watch WebSocket upgrade request (keep-alive)");
                        let ws_stream = complete_websocket_upgrade(stream, &headers)
                            .await
                            .context("WebSocket upgrade failed")?;
                        return handle_watch_session(ws_stream, watch_tx).await;
                    }

                    info!("detected WebSocket upgrade request (keep-alive)");
                    let ws_stream = complete_websocket_upgrade(stream, &headers)
                        .await
                        .context("WebSocket upgrade failed")?;
                    let mut transport = WsTransport::new(ws_stream);
                    let result = handle_protocol(&mut transport, output_dir).await;
                    let _ = transport.close().await;
                    return result;
                }
            }

            info!("WebDAV {} {}", method, path);
            webdav::handle_webdav_request(
                &mut stream, &method, &path, &headers, output_dir, &body,
            )
            .await?;

            let connection = headers.get("connection").map(|s| s.to_lowercase());
            if connection.as_deref() == Some("close") {
                break;
            }
        }

        Ok(())
    } else {
        // Raw TCP binary protocol
        let mut transport = TcpTransport::new(stream);
        let result = handle_protocol(&mut transport, output_dir).await;
        let _ = transport.close().await;
        result
    }
}

/// Read a full HTTP request (headers + body based on Content-Length) from a TcpStream.
/// Takes ownership of the stream and returns it (used for the first request).
async fn read_http_request(
    mut stream: tokio::net::TcpStream,
) -> Result<(String, String, HashMap<String, String>, Vec<u8>, tokio::net::TcpStream)> {
    let (method, path, headers, body) = read_http_request_continue(&mut stream).await?;
    Ok((method, path, headers, body, stream))
}

/// Read a full HTTP request from a borrowed TcpStream (used for keep-alive requests).
async fn read_http_request_continue(
    stream: &mut tokio::net::TcpStream,
) -> Result<(String, String, HashMap<String, String>, Vec<u8>)> {
    // Read until we find \r\n\r\n
    let mut buf = Vec::with_capacity(4096);
    let mut byte = [0u8; 1];
    loop {
        stream
            .read_exact(&mut byte)
            .await
            .context("failed to read HTTP request")?;
        buf.push(byte[0]);
        if buf.len() >= 4 && &buf[buf.len() - 4..] == b"\r\n\r\n" {
            break;
        }
        if buf.len() > 8192 {
            anyhow::bail!("HTTP request headers too large");
        }
    }

    let request_str = String::from_utf8_lossy(&buf);

    // Parse request line
    let first_line = request_str.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();

    // Parse headers
    let mut headers = HashMap::new();
    for line in request_str.lines().skip(1) {
        if line.is_empty() {
            break;
        }
        if let Some((key, value)) = line.split_once(':') {
            headers.insert(key.trim().to_lowercase(), value.trim().to_string());
        }
    }

    // Read body if Content-Length is present
    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let mut body = Vec::new();
    if content_length > 0 {
        body.resize(content_length, 0);
        stream.read_exact(&mut body).await?;
    }

    Ok((method, path, headers, body))
}

/// Complete a WebSocket upgrade after headers have already been read.
async fn complete_websocket_upgrade(
    mut stream: tokio::net::TcpStream,
    headers: &HashMap<String, String>,
) -> Result<WebSocketStream<tokio::net::TcpStream>> {
    use tokio::io::AsyncWriteExt;
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    use tokio_tungstenite::tungstenite::protocol::Role;

    let ws_key = headers
        .get("sec-websocket-key")
        .ok_or_else(|| anyhow::anyhow!("missing Sec-WebSocket-Key header"))?;

    let accept_key = derive_accept_key(ws_key.as_bytes());

    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {}\r\n\
         \r\n",
        accept_key
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;

    let ws = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
    info!("WebSocket upgrade complete");

    Ok(ws)
}

/// Protocol handler: handshake, then dispatch to the appropriate mode.
async fn handle_protocol(transport: &mut dyn Transport, output_dir: &Path) -> Result<()> {
    // Handshake
    let hello = transport.recv_frame().await?;
    match hello {
        Frame::Hello {
            version,
            capabilities,
        } => {
            info!(
                "client hello: version={}, capabilities={:?}",
                version, capabilities
            );
            if version != PROTOCOL_VERSION {
                transport
                    .send_frame(&Frame::Error {
                        code: 1,
                        message: format!(
                            "version mismatch: server={}, client={}",
                            PROTOCOL_VERSION, version
                        ),
                    })
                    .await?;
                anyhow::bail!("protocol version mismatch");
            }
            transport
                .send_frame(&Frame::HelloAck {
                    version: PROTOCOL_VERSION,
                })
                .await?;
        }
        other => {
            anyhow::bail!("expected Hello frame, got {:?}", other);
        }
    }

    // Peek at the next frame to determine mode
    let next_frame = transport.recv_frame().await?;
    match next_frame {
        Frame::SendRequest { .. } => {
            handle_one_shot_transfer(transport, output_dir, next_frame).await?;
        }
        Frame::SyncStart { name } => {
            info!("sync session requested for '{}'", name);
            transport
                .send_frame(&Frame::SyncStartAck { accepted: true })
                .await?;
            handle_sync_session(transport, output_dir, &name).await?;
        }
        Frame::SessionStart => {
            info!("interactive session started");
            transport
                .send_frame(&Frame::SessionStartAck { accepted: true })
                .await?;
            handle_session(transport, output_dir).await?;
        }
        other => {
            anyhow::bail!(
                "unexpected frame after handshake: expected SendRequest, SyncStart, or SessionStart, got {:?}",
                other
            );
        }
    }

    Ok(())
}

/// Handle the traditional one-shot file transfer mode.
async fn handle_one_shot_transfer(
    transport: &mut dyn Transport,
    output_dir: &Path,
    send_request_frame: Frame,
) -> Result<()> {
    let (total_files, total_bytes, transfer_name) = match send_request_frame {
        Frame::SendRequest {
            id,
            name,
            total_files,
            total_bytes,
        } => {
            info!(
                "incoming transfer request id={}: '{}' ({} files, {} bytes)",
                id, name, total_files, total_bytes
            );
            transport
                .send_frame(&Frame::SendRequestAck {
                    id,
                    accepted: true,
                })
                .await?;
            (total_files, total_bytes, name)
        }
        _ => unreachable!(),
    };

    let pb = ProgressBar::new(0);
    pb.set_style(
        ProgressStyle::default_bar()
            .template(
                "{spinner:.green} [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({eta}) {msg}",
            )
            .unwrap()
            .progress_chars("#>-"),
    );

    let progress_cb = Box::new(
        move |files_done: u64, total_files: u64, bytes_done: u64, total_bytes: u64| {
            pb.set_length(total_bytes);
            pb.set_position(bytes_done);
            pb.set_message(format!("{}/{} files", files_done, total_files));
        },
    );

    let _ = transfer_name;
    tokio::fs::create_dir_all(output_dir).await?;

    let mut files_done = 0u64;
    let mut bytes_done = 0u64;

    loop {
        let frame = transport.recv_frame().await?;
        match frame {
            Frame::DirStart { path } => {
                let (sanitized, changed) = sanitize_path(&path);
                if changed {
                    warn!("sanitized directory path: '{}' -> '{}'", path, sanitized);
                }
                let local = output_dir.join(to_local_path(&sanitized));
                tokio::fs::create_dir_all(&local).await?;
                info!("created directory: {}", local.display());
            }
            Frame::DirEnd { .. } => {}
            Frame::FileStart {
                path,
                size,
                permissions,
            } => {
                let (sanitized, changed) = sanitize_path(&path);
                if changed {
                    warn!("sanitized file path: '{}' -> '{}'", path, sanitized);
                }
                let local_path = output_dir.join(to_local_path(&sanitized));
                if let Some(parent) = local_path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                let pp = partial_path(&local_path);
                let result = receive_file_data(
                    transport,
                    &pp,
                    size,
                    &Some(progress_cb.clone()),
                    &mut bytes_done,
                    files_done,
                    total_files,
                    total_bytes,
                )
                .await?;
                tokio::fs::rename(&pp, &local_path).await?;
                let _ = permissions;
                files_done += 1;
                info!(
                    "received file: {} ({} bytes, hash ok: {})",
                    local_path.display(),
                    size,
                    result
                );
                progress_cb(files_done, total_files, bytes_done, total_bytes);
            }
            Frame::Done => {
                info!(
                    "transfer complete: {} files, {} bytes",
                    files_done, bytes_done
                );
                transport.send_frame(&Frame::Done).await?;
                break;
            }
            Frame::Error { code, message } => {
                anyhow::bail!("sender error (code {}): {}", code, message);
            }
            other => {
                warn!("unexpected frame during transfer: {:?}", other);
            }
        }
    }

    Ok(())
}

/// Handle an interactive session: persistent connection with command loop.
async fn handle_session(transport: &mut dyn Transport, base_dir: &Path) -> Result<()> {
    loop {
        let frame = transport.recv_frame().await?;
        match frame {
            Frame::ListRequest { path } => {
                let result = handle_list(base_dir, &path).await;
                match result {
                    Ok(entries) => {
                        transport
                            .send_frame(&Frame::ListResponse {
                                path,
                                entries,
                            })
                            .await?;
                    }
                    Err(e) => {
                        transport
                            .send_frame(&Frame::ListResponse {
                                path,
                                entries: vec![],
                            })
                            .await?;
                        warn!("list error: {:?}", e);
                    }
                }
            }
            Frame::MkdirRequest { path } => {
                let result = handle_mkdir(base_dir, &path).await;
                let (success, message) = match result {
                    Ok(()) => (true, "ok".to_string()),
                    Err(e) => (false, format!("{:?}", e)),
                };
                transport
                    .send_frame(&Frame::MkdirResponse {
                        path,
                        success,
                        message,
                    })
                    .await?;
            }
            Frame::DeleteRequest { path } => {
                let result = handle_delete(base_dir, &path).await;
                let (success, message) = match result {
                    Ok(()) => (true, "ok".to_string()),
                    Err(e) => (false, format!("{:?}", e)),
                };
                transport
                    .send_frame(&Frame::DeleteResponse {
                        path,
                        success,
                        message,
                    })
                    .await?;
            }
            Frame::RenameRequest { old_path, new_path } => {
                let result = handle_rename(base_dir, &old_path, &new_path).await;
                let (success, message) = match result {
                    Ok(()) => (true, "ok".to_string()),
                    Err(e) => (false, format!("{:?}", e)),
                };
                transport
                    .send_frame(&Frame::RenameResponse { success, message })
                    .await?;
            }
            Frame::DownloadRequest { path } => {
                let safe = resolve_safe_path(base_dir, &path);
                match safe {
                    Ok(full_path) if full_path.is_file() => {
                        let meta = tokio::fs::metadata(&full_path).await?;
                        transport
                            .send_frame(&Frame::DownloadResponse {
                                path: path.clone(),
                                size: meta.len(),
                                accepted: true,
                            })
                            .await?;
                        send_single_file(transport, &full_path, &path).await?;
                    }
                    Ok(_) => {
                        transport
                            .send_frame(&Frame::DownloadResponse {
                                path,
                                size: 0,
                                accepted: false,
                            })
                            .await?;
                    }
                    Err(e) => {
                        warn!("download path error: {:?}", e);
                        transport
                            .send_frame(&Frame::DownloadResponse {
                                path,
                                size: 0,
                                accepted: false,
                            })
                            .await?;
                    }
                }
            }
            Frame::SendRequest {
                id,
                name,
                total_files,
                total_bytes,
            } => {
                // Upload files into the base directory during session
                info!(
                    "session upload id={}: '{}' ({} files, {} bytes)",
                    id, name, total_files, total_bytes
                );
                transport
                    .send_frame(&Frame::SendRequestAck {
                        id,
                        accepted: true,
                    })
                    .await?;

                let mut files_done = 0u64;
                let mut bytes_done = 0u64;

                loop {
                    let f = transport.recv_frame().await?;
                    match f {
                        Frame::DirStart { path } => {
                            let (sanitized, _) = sanitize_path(&path);
                            let local = base_dir.join(to_local_path(&sanitized));
                            tokio::fs::create_dir_all(&local).await?;
                        }
                        Frame::DirEnd { .. } => {}
                        Frame::FileStart {
                            path,
                            size,
                            permissions,
                        } => {
                            let (sanitized, _) = sanitize_path(&path);
                            let local_path = base_dir.join(to_local_path(&sanitized));
                            if let Some(parent) = local_path.parent() {
                                tokio::fs::create_dir_all(parent).await?;
                            }
                            let pp = partial_path(&local_path);
                            let _ok = receive_file_data(
                                transport,
                                &pp,
                                size,
                                &None,
                                &mut bytes_done,
                                files_done,
                                total_files,
                                total_bytes,
                            )
                            .await?;
                            tokio::fs::rename(&pp, &local_path).await?;
                            let _ = permissions;
                            files_done += 1;
                            info!("session received: {}", local_path.display());
                        }
                        Frame::Done => {
                            transport.send_frame(&Frame::Done).await?;
                            break;
                        }
                        other => {
                            warn!("unexpected frame during session upload: {:?}", other);
                        }
                    }
                }
            }
            Frame::Done => {
                info!("session ended by client");
                break;
            }
            other => {
                warn!("unexpected frame in session: {:?}", other);
            }
        }
    }
    Ok(())
}

async fn handle_list(base_dir: &Path, rel_path: &str) -> Result<Vec<DirEntry>> {
    let target = if rel_path.is_empty() || rel_path == "." || rel_path == "/" {
        resolve_safe_path(base_dir, ".")?
    } else {
        resolve_safe_path(base_dir, rel_path)?
    };

    let mut entries = Vec::new();
    let mut read_dir = tokio::fs::read_dir(&target).await?;

    while let Some(entry) = read_dir.next_entry().await? {
        let meta = entry.metadata().await?;
        let modified = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);

        entries.push(DirEntry {
            name: entry.file_name().to_string_lossy().to_string(),
            is_dir: meta.is_dir(),
            size: if meta.is_file() { meta.len() } else { 0 },
            modified,
        });
    }

    // Sort: directories first, then alphabetically
    entries.sort_by(|a, b| {
        b.is_dir
            .cmp(&a.is_dir)
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
    });

    Ok(entries)
}

async fn handle_mkdir(base_dir: &Path, rel_path: &str) -> Result<()> {
    let target = resolve_safe_path(base_dir, rel_path)?;
    tokio::fs::create_dir_all(&target).await?;
    info!("created directory: {}", target.display());
    Ok(())
}

async fn handle_delete(base_dir: &Path, rel_path: &str) -> Result<()> {
    let target = resolve_safe_path(base_dir, rel_path)?;
    if target.is_dir() {
        tokio::fs::remove_dir_all(&target).await?;
        info!("deleted directory: {}", target.display());
    } else {
        tokio::fs::remove_file(&target).await?;
        info!("deleted file: {}", target.display());
    }
    Ok(())
}

async fn handle_rename(base_dir: &Path, old_rel: &str, new_rel: &str) -> Result<()> {
    let old_target = resolve_safe_path(base_dir, old_rel)?;
    let new_target = resolve_safe_path(base_dir, new_rel)?;
    tokio::fs::rename(&old_target, &new_target).await?;
    info!(
        "renamed: {} -> {}",
        old_target.display(),
        new_target.display()
    );
    Ok(())
}

/// Placeholder for sync session (not yet fully implemented).
async fn handle_sync_session(
    _transport: &mut dyn Transport,
    _output_dir: &Path,
    _name: &str,
) -> Result<()> {
    warn!("sync session mode is not yet implemented");
    Ok(())
}

// ── File Watcher ────────────────────────────────────────────────────

/// Start a blocking file watcher that sends debounced change events via broadcast.
fn start_file_watcher(dir: PathBuf, tx: Arc<broadcast::Sender<String>>) {
    use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let (ntx, nrx) = mpsc::channel::<notify::Result<Event>>();
    let mut watcher = match RecommendedWatcher::new(ntx, Config::default()) {
        Ok(w) => w,
        Err(e) => {
            eprintln!("failed to create file watcher: {}", e);
            return;
        }
    };

    if let Err(e) = watcher.watch(&dir, RecursiveMode::Recursive) {
        eprintln!("failed to watch directory {}: {}", dir.display(), e);
        return;
    }

    // Debounce: collect events, broadcast when 300ms of silence passes
    let debounce = Duration::from_millis(300);
    let mut last_event = Instant::now();
    let mut pending = false;

    loop {
        match nrx.recv_timeout(debounce) {
            Ok(Ok(event)) => {
                // Skip access/metadata-only events
                use notify::EventKind;
                match event.kind {
                    EventKind::Access(_) => continue,
                    EventKind::Other => continue,
                    _ => {}
                }
                last_event = Instant::now();
                pending = true;
            }
            Ok(Err(_)) => continue,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if pending && last_event.elapsed() >= debounce {
                    let msg = serde_json::json!({"type": "changed"}).to_string();
                    let _ = tx.send(msg);
                    pending = false;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
}

/// Handle a /watch WebSocket session: stream file-change events to the client.
async fn handle_watch_session(
    ws_stream: WebSocketStream<tokio::net::TcpStream>,
    watch_tx: Arc<broadcast::Sender<String>>,
) -> Result<()> {
    use futures_util::StreamExt;

    let (mut ws_sink, mut ws_source) = ws_stream.split();
    let mut watch_rx = watch_tx.subscribe();

    info!("watch session started");

    loop {
        tokio::select! {
            // Forward file change events to the WebSocket client
            msg = watch_rx.recv() => {
                match msg {
                    Ok(json) => {
                        if ws_sink.send(Message::Text(json)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("watch client lagged, skipped {} events", n);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            // Detect client disconnect
            frame = ws_source.next() => {
                match frame {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }

    info!("watch session ended");
    Ok(())
}
