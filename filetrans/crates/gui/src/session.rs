use std::path::Path;

use anyhow::{Context, Result};
use tracing::info;

use filetrans_core::protocol::{DirEntry, Frame, PROTOCOL_VERSION};
use filetrans_core::receiver::{partial_path, receive_file_data};
use filetrans_core::sender::send_single_file;
use filetrans_core::transport::{TcpTransport, Transport, WsTransport};

/// Perform the protocol handshake and session start on an already-connected transport.
async fn do_handshake_and_session(transport: &mut dyn Transport) -> Result<()> {
    // Handshake
    transport
        .send_frame(&Frame::Hello {
            version: PROTOCOL_VERSION,
            capabilities: vec!["tcp".to_string()],
        })
        .await?;

    let ack = transport.recv_frame().await?;
    match ack {
        Frame::HelloAck { version } => {
            if version != PROTOCOL_VERSION {
                anyhow::bail!(
                    "protocol version mismatch: client={}, server={}",
                    PROTOCOL_VERSION,
                    version
                );
            }
            info!("handshake complete (version {})", version);
        }
        Frame::Error { code, message } => {
            anyhow::bail!("server error during handshake (code {}): {}", code, message);
        }
        other => {
            anyhow::bail!("unexpected frame during handshake: {:?}", other);
        }
    }

    // Start session
    transport.send_frame(&Frame::SessionStart).await?;

    let session_ack = transport.recv_frame().await?;
    match session_ack {
        Frame::SessionStartAck { accepted: true } => {
            info!("session started");
        }
        Frame::SessionStartAck { accepted: false } => {
            anyhow::bail!("server rejected session");
        }
        other => {
            anyhow::bail!("unexpected frame: expected SessionStartAck, got {:?}", other);
        }
    }

    Ok(())
}

/// Connect to a server, perform handshake, and start a session.
/// Tries WebSocket first (works through nginx/proxies), falls back to raw TCP.
pub async fn connect(addr: &str) -> Result<Box<dyn Transport>> {
    // Try WebSocket first
    match WsTransport::connect(addr).await {
        Ok(mut ws) => {
            info!("connected via WebSocket to {}", addr);
            match do_handshake_and_session(&mut ws).await {
                Ok(()) => return Ok(Box::new(ws)),
                Err(e) => {
                    info!("WebSocket handshake failed: {}, trying raw TCP...", e);
                    let _ = ws.close().await;
                }
            }
        }
        Err(e) => {
            info!("WebSocket connect failed: {}, trying raw TCP...", e);
        }
    }

    // Fall back to raw TCP
    let mut tcp = TcpTransport::connect(addr)
        .await
        .with_context(|| format!("failed to connect to {}", addr))?;
    do_handshake_and_session(&mut tcp).await?;
    info!("connected via raw TCP to {}", addr);
    Ok(Box::new(tcp))
}

/// List remote directory contents.
pub async fn list_dir(transport: &mut dyn Transport, path: &str) -> Result<Vec<DirEntry>> {
    transport
        .send_frame(&Frame::ListRequest {
            path: path.to_string(),
        })
        .await?;

    let resp = transport.recv_frame().await?;
    match resp {
        Frame::ListResponse { entries, .. } => Ok(entries),
        other => anyhow::bail!("unexpected frame: expected ListResponse, got {:?}", other),
    }
}

/// Upload multiple local files to a remote directory.
/// Returns (files_uploaded, bytes_uploaded).
/// Calls `on_progress(file_name, bytes_sent, total_bytes)` per chunk.
pub async fn upload_files<F>(
    transport: &mut dyn Transport,
    local_paths: &[String],
    remote_dir: &str,
    on_progress: F,
) -> Result<(u64, u64)>
where
    F: Fn(&str, u64, u64),
{
    // Pre-scan total
    let mut total_bytes = 0u64;
    let total_files = local_paths.len() as u64;
    for p in local_paths {
        let meta = tokio::fs::metadata(p).await?;
        total_bytes += meta.len();
    }

    let name = if remote_dir.is_empty() || remote_dir == "." {
        "upload".to_string()
    } else {
        remote_dir.to_string()
    };

    transport
        .send_frame(&Frame::SendRequest {
            id: 1,
            name,
            total_files,
            total_bytes,
        })
        .await?;

    let ack = transport.recv_frame().await?;
    match ack {
        Frame::SendRequestAck { accepted: true, .. } => {}
        Frame::SendRequestAck {
            accepted: false, ..
        } => {
            anyhow::bail!("server rejected upload");
        }
        other => {
            anyhow::bail!("unexpected frame: expected SendRequestAck, got {:?}", other);
        }
    }

    let mut bytes_sent = 0u64;
    let mut files_sent = 0u64;

    for local_path_str in local_paths {
        let local_path = Path::new(local_path_str);
        let file_name = local_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "file".to_string());

        // Build remote path: remote_dir/filename
        let transmitted_name = if remote_dir.is_empty() || remote_dir == "." {
            file_name.clone()
        } else {
            format!("{}/{}", remote_dir, file_name)
        };

        let sent = send_single_file(transport, local_path, &transmitted_name).await?;
        bytes_sent += sent;
        files_sent += 1;
        on_progress(&file_name, bytes_sent, total_bytes);
    }

    // Send Done for the upload batch
    transport.send_frame(&Frame::Done).await?;
    // Wait for server Done ack
    let done = transport.recv_frame().await?;
    match done {
        Frame::Done => {}
        other => {
            anyhow::bail!("unexpected frame: expected Done, got {:?}", other);
        }
    }

    Ok((files_sent, bytes_sent))
}

/// Download a remote file to a local directory.
/// Returns the number of bytes downloaded.
pub async fn download_file(
    transport: &mut dyn Transport,
    remote_path: &str,
    local_dir: &str,
) -> Result<u64> {
    transport
        .send_frame(&Frame::DownloadRequest {
            path: remote_path.to_string(),
        })
        .await?;

    let resp = transport.recv_frame().await?;
    match resp {
        Frame::DownloadResponse {
            size,
            accepted: true,
            ..
        } => {
            // Receive the file (FileStart + FileData[] + FileEnd)
            let file_start = transport.recv_frame().await?;
            match file_start {
                Frame::FileStart { path, size: fsize, .. } => {
                    let file_name = Path::new(&path)
                        .file_name()
                        .map(|n| n.to_string_lossy().to_string())
                        .unwrap_or_else(|| "download".to_string());

                    let local_path = Path::new(local_dir).join(&file_name);
                    if let Some(parent) = local_path.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }

                    let pp = partial_path(&local_path);
                    let mut bytes_done = 0u64;
                    let _ok = receive_file_data(
                        transport, &pp, fsize, &None, &mut bytes_done, 0, 1, size,
                    )
                    .await?;

                    tokio::fs::rename(&pp, &local_path).await?;
                    info!("downloaded: {} -> {}", remote_path, local_path.display());
                    Ok(bytes_done)
                }
                other => anyhow::bail!(
                    "unexpected frame: expected FileStart after DownloadResponse, got {:?}",
                    other
                ),
            }
        }
        Frame::DownloadResponse {
            accepted: false, ..
        } => {
            anyhow::bail!("server rejected download for: {}", remote_path);
        }
        other => anyhow::bail!(
            "unexpected frame: expected DownloadResponse, got {:?}",
            other
        ),
    }
}

/// Create a remote directory.
pub async fn create_dir(transport: &mut dyn Transport, path: &str) -> Result<String> {
    transport
        .send_frame(&Frame::MkdirRequest {
            path: path.to_string(),
        })
        .await?;

    let resp = transport.recv_frame().await?;
    match resp {
        Frame::MkdirResponse {
            success, message, ..
        } => {
            if success {
                Ok(message)
            } else {
                anyhow::bail!("mkdir failed: {}", message)
            }
        }
        other => anyhow::bail!("unexpected frame: expected MkdirResponse, got {:?}", other),
    }
}

/// Delete a remote file or directory.
pub async fn delete_item(transport: &mut dyn Transport, path: &str) -> Result<String> {
    transport
        .send_frame(&Frame::DeleteRequest {
            path: path.to_string(),
        })
        .await?;

    let resp = transport.recv_frame().await?;
    match resp {
        Frame::DeleteResponse {
            success, message, ..
        } => {
            if success {
                Ok(message)
            } else {
                anyhow::bail!("delete failed: {}", message)
            }
        }
        other => anyhow::bail!(
            "unexpected frame: expected DeleteResponse, got {:?}",
            other
        ),
    }
}

/// Rename a remote file or directory.
pub async fn rename_item(
    transport: &mut dyn Transport,
    old_path: &str,
    new_path: &str,
) -> Result<String> {
    transport
        .send_frame(&Frame::RenameRequest {
            old_path: old_path.to_string(),
            new_path: new_path.to_string(),
        })
        .await?;

    let resp = transport.recv_frame().await?;
    match resp {
        Frame::RenameResponse { success, message } => {
            if success {
                Ok(message)
            } else {
                anyhow::bail!("rename failed: {}", message)
            }
        }
        other => anyhow::bail!(
            "unexpected frame: expected RenameResponse, got {:?}",
            other
        ),
    }
}

/// Disconnect from server by sending Done and closing transport.
pub async fn disconnect(transport: &mut dyn Transport) -> Result<()> {
    transport.send_frame(&Frame::Done).await?;
    transport.close().await?;
    info!("disconnected from server");
    Ok(())
}
