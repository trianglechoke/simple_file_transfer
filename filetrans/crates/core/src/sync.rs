use std::path::Path;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tracing::info;
use walkdir::WalkDir;

use crate::protocol::{Frame, CHUNK_SIZE};
use crate::transport::Transport;
use crate::utils::normalize_path;

/// Send a single file during a sync session (FileStart → FileData[] → FileEnd).
/// Returns the number of bytes sent.
pub async fn sync_send_file(
    transport: &mut dyn Transport,
    base_path: &Path,
    file_path: &Path,
) -> Result<u64> {
    let relative = file_path.strip_prefix(base_path).unwrap_or(file_path);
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
    }

    let hash_result = hasher.finalize();
    let mut sha256 = [0u8; 32];
    sha256.copy_from_slice(&hash_result);

    transport.send_frame(&Frame::FileEnd { sha256 }).await?;

    info!("sync sent file: {} ({} bytes)", transmitted_path, file_size);
    Ok(file_size)
}

/// Send a directory marker during a sync session.
pub async fn sync_send_dir(
    transport: &mut dyn Transport,
    relative_path: &str,
) -> Result<()> {
    transport
        .send_frame(&Frame::DirStart {
            path: relative_path.to_string(),
        })
        .await?;
    info!("sync sent dir: {}", relative_path);
    Ok(())
}

/// Send a delete command during a sync session.
pub async fn sync_delete_file(
    transport: &mut dyn Transport,
    relative_path: &str,
) -> Result<()> {
    transport
        .send_frame(&Frame::DeleteFile {
            path: relative_path.to_string(),
        })
        .await?;
    info!("sync sent delete: {}", relative_path);
    Ok(())
}

/// Send all files in a directory tree for initial sync.
/// Returns (files_sent, bytes_sent).
pub async fn sync_send_directory_tree(
    transport: &mut dyn Transport,
    base_path: &Path,
) -> Result<(u64, u64)> {
    let mut files_sent = 0u64;
    let mut bytes_sent = 0u64;

    for entry in WalkDir::new(base_path)
        .follow_links(false)
        .sort_by_file_name()
    {
        let entry = entry?;
        let entry_path = entry.path();

        if entry.file_type().is_symlink() {
            continue;
        }

        if entry_path == base_path {
            continue;
        }

        if entry.file_type().is_dir() {
            let rel = entry_path.strip_prefix(base_path).unwrap_or(entry_path);
            let norm = normalize_path(rel);
            sync_send_dir(transport, &norm).await?;
        } else if entry.file_type().is_file() {
            let sent = sync_send_file(transport, base_path, entry_path).await?;
            files_sent += 1;
            bytes_sent += sent;
        }
    }

    Ok((files_sent, bytes_sent))
}
