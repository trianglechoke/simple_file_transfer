use std::path::Path;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tracing::{info, warn};
use walkdir::WalkDir;

use crate::protocol::{Frame, CHUNK_SIZE};
use crate::transport::Transport;
use crate::utils::normalize_path;

/// Callback for progress reporting during sends.
pub type ProgressCallback = Box<dyn Fn(u64, u64) + Send + Sync>; // (bytes_sent, total_bytes)

/// Pre-scan a path to count total files and bytes.
fn scan_path(path: &Path) -> Result<(u64, u64)> {
    let mut total_files = 0u64;
    let mut total_bytes = 0u64;

    if path.is_file() {
        let meta = std::fs::metadata(path)?;
        return Ok((1, meta.len()));
    }

    for entry in WalkDir::new(path).follow_links(false) {
        let entry = entry?;
        if entry.file_type().is_symlink() {
            continue;
        }
        if entry.file_type().is_file() {
            total_files += 1;
            total_bytes += entry.metadata()?.len();
        }
    }

    Ok((total_files, total_bytes))
}

/// Send a single file over the transport.
/// `base_path` is the root being sent, `file_path` is the actual file.
/// The transmitted path is relative to `base_path`.
async fn send_file(
    transport: &mut dyn Transport,
    base_path: &Path,
    file_path: &Path,
    on_progress: &Option<ProgressCallback>,
    bytes_sent: &mut u64,
) -> Result<()> {
    let relative = file_path
        .strip_prefix(base_path)
        .unwrap_or(file_path);
    let transmitted_path = normalize_path(relative);

    let metadata = tokio::fs::metadata(file_path)
        .await
        .with_context(|| format!("failed to read metadata for {}", file_path.display()))?;

    #[cfg(unix)]
    let permissions = {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode()
    };
    #[cfg(not(unix))]
    let permissions = 0o644u32;

    let file_size = metadata.len();

    transport
        .send_frame(&Frame::FileStart {
            path: transmitted_path.clone(),
            size: file_size,
            permissions,
        })
        .await?;

    let mut file = tokio::fs::File::open(file_path)
        .await
        .with_context(|| format!("failed to open {}", file_path.display()))?;

    let mut hasher = Sha256::new();
    let mut offset = 0u64;
    let mut buf = vec![0u8; CHUNK_SIZE];

    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);

        transport
            .send_frame(&Frame::FileData {
                offset,
                data: buf[..n].to_vec(),
            })
            .await?;

        offset += n as u64;
        *bytes_sent += n as u64;

        if let Some(cb) = on_progress {
            cb(*bytes_sent, 0);
        }
    }

    let hash_result = hasher.finalize();
    let mut sha256 = [0u8; 32];
    sha256.copy_from_slice(&hash_result);

    transport.send_frame(&Frame::FileEnd { sha256 }).await?;

    info!("sent file: {} ({} bytes)", transmitted_path, file_size);
    Ok(())
}

/// Send a single file without SendRequest/SendRequestAck wrapping.
/// Used by the server when handling DownloadRequest in session mode.
/// `transmitted_name` is the path sent in FileStart.
/// Returns the number of bytes sent.
pub async fn send_single_file(
    transport: &mut dyn Transport,
    file_path: &Path,
    transmitted_name: &str,
) -> Result<u64> {
    let metadata = tokio::fs::metadata(file_path)
        .await
        .with_context(|| format!("failed to read metadata for {}", file_path.display()))?;

    #[cfg(unix)]
    let permissions = {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode()
    };
    #[cfg(not(unix))]
    let permissions = 0o644u32;

    let file_size = metadata.len();

    transport
        .send_frame(&Frame::FileStart {
            path: transmitted_name.to_string(),
            size: file_size,
            permissions,
        })
        .await?;

    let mut file = tokio::fs::File::open(file_path)
        .await
        .with_context(|| format!("failed to open {}", file_path.display()))?;

    let mut hasher = Sha256::new();
    let mut offset = 0u64;
    let mut buf = vec![0u8; CHUNK_SIZE];

    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);

        transport
            .send_frame(&Frame::FileData {
                offset,
                data: buf[..n].to_vec(),
            })
            .await?;

        offset += n as u64;
    }

    let hash_result = hasher.finalize();
    let mut sha256 = [0u8; 32];
    sha256.copy_from_slice(&hash_result);

    transport.send_frame(&Frame::FileEnd { sha256 }).await?;

    info!("sent file: {} ({} bytes)", transmitted_name, file_size);
    Ok(file_size)
}

/// Send a path (file or directory) over the transport.
/// Performs handshake negotiation (SendRequest/SendRequestAck) then sends content.
pub async fn send_path(
    transport: &mut dyn Transport,
    path: &Path,
    on_progress: Option<ProgressCallback>,
) -> Result<()> {
    let path = path
        .canonicalize()
        .with_context(|| format!("path does not exist: {}", path.display()))?;

    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "unnamed".to_string());

    let (total_files, total_bytes) = scan_path(&path)?;
    info!(
        "scanning complete: {} files, {} bytes",
        total_files, total_bytes
    );

    // Send transfer request
    transport
        .send_frame(&Frame::SendRequest {
            id: 1,
            name: name.clone(),
            total_files,
            total_bytes,
        })
        .await?;

    // Wait for acceptance
    let ack = transport.recv_frame().await?;
    match ack {
        Frame::SendRequestAck { accepted: true, .. } => {}
        Frame::SendRequestAck {
            accepted: false, ..
        } => {
            anyhow::bail!("server rejected the transfer");
        }
        other => {
            anyhow::bail!("unexpected frame: expected SendRequestAck, got {:?}", other);
        }
    }

    let mut bytes_sent = 0u64;

    if path.is_file() {
        // Single file: use parent as base so transmitted path is just the filename
        let base = path.parent().unwrap_or(&path);
        send_file(transport, base, &path, &on_progress, &mut bytes_sent).await?;
    } else if path.is_dir() {
        send_directory(transport, &path, &on_progress, &mut bytes_sent).await?;
    } else {
        anyhow::bail!("path is neither a file nor directory: {}", path.display());
    }

    // Send Done
    transport.send_frame(&Frame::Done).await?;

    // Wait for server's Done
    let done = transport.recv_frame().await?;
    match done {
        Frame::Done => {}
        Frame::Error { code, message } => {
            anyhow::bail!("server error (code {}): {}", code, message);
        }
        other => {
            anyhow::bail!("unexpected frame: expected Done, got {:?}", other);
        }
    }

    info!("transfer complete: {} bytes sent", bytes_sent);
    Ok(())
}

/// Send a directory recursively.
async fn send_directory(
    transport: &mut dyn Transport,
    dir_path: &Path,
    on_progress: &Option<ProgressCallback>,
    bytes_sent: &mut u64,
) -> Result<()> {
    let dir_name = normalize_path(
        Path::new(
            dir_path
                .file_name()
                .unwrap_or(dir_path.as_os_str()),
        ),
    );

    transport
        .send_frame(&Frame::DirStart {
            path: dir_name.clone(),
        })
        .await?;

    // Collect entries using walkdir for consistent ordering
    let base_parent = dir_path.parent().unwrap_or(dir_path);

    for entry in WalkDir::new(dir_path)
        .follow_links(false)
        .sort_by_file_name()
    {
        let entry = entry?;
        let entry_path = entry.path();

        if entry.file_type().is_symlink() {
            warn!("skipping symlink: {}", entry_path.display());
            continue;
        }

        if entry_path == dir_path {
            // Skip the root directory itself (already sent DirStart)
            continue;
        }

        if entry.file_type().is_dir() {
            let rel = entry_path.strip_prefix(base_parent).unwrap_or(entry_path);
            let norm = normalize_path(rel);
            transport
                .send_frame(&Frame::DirStart { path: norm })
                .await?;
        } else if entry.file_type().is_file() {
            send_file(transport, base_parent, entry_path, on_progress, bytes_sent).await?;
        }
    }

    // Send DirEnd for all directories (in reverse order for proper nesting)
    // walkdir visits directories in pre-order, so we collect and reverse
    let dirs: Vec<_> = WalkDir::new(dir_path)
        .follow_links(false)
        .sort_by_file_name()
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_dir())
        .collect();

    for entry in dirs.iter().rev() {
        let rel = entry
            .path()
            .strip_prefix(base_parent)
            .unwrap_or(entry.path());
        let norm = normalize_path(rel);
        transport
            .send_frame(&Frame::DirEnd { path: norm })
            .await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scan_nonexistent() {
        let result = scan_path(Path::new("/nonexistent/path/abc123"));
        assert!(result.is_err());
    }
}
