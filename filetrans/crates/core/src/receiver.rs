use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tracing::{info, warn};
use tokio::io::AsyncWriteExt;

use crate::protocol::Frame;
use crate::transport::Transport;
use crate::utils::{sanitize_path, to_local_path, StreamHasher};

/// Callback for progress reporting during receives.
pub type ProgressCallback = Box<dyn Fn(u64, u64, u64, u64) + Send + Sync>; // (files_done, total_files, bytes_done, total_bytes)

/// Receive files/directories from a transport and write them to `output_dir`.
pub async fn receive_transfer(
    transport: &mut dyn Transport,
    output_dir: &Path,
    on_progress: Option<ProgressCallback>,
) -> Result<()> {
    // Expect SendRequest
    let (total_files, total_bytes, transfer_name) = match transport.recv_frame().await? {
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
            // Accept the transfer
            transport
                .send_frame(&Frame::SendRequestAck {
                    id,
                    accepted: true,
                })
                .await?;
            (total_files, total_bytes, name)
        }
        other => {
            anyhow::bail!(
                "unexpected frame: expected SendRequest, got {:?}",
                other
            );
        }
    };

    // Ensure output directory exists
    tokio::fs::create_dir_all(output_dir)
        .await
        .with_context(|| format!("failed to create output dir: {}", output_dir.display()))?;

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
                tokio::fs::create_dir_all(&local)
                    .await
                    .with_context(|| format!("failed to create dir: {}", local.display()))?;
                info!("created directory: {}", local.display());
            }
            Frame::DirEnd { .. } => {
                // Nothing special to do on dir end
            }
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

                // Ensure parent directory exists
                if let Some(parent) = local_path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }

                // Receive file data into a .partial temp file
                let partial_path = partial_path(&local_path);
                let result = receive_file_data(
                    transport,
                    &partial_path,
                    size,
                    &on_progress,
                    &mut bytes_done,
                    files_done,
                    total_files,
                    total_bytes,
                )
                .await?;

                // Rename .partial to final name
                tokio::fs::rename(&partial_path, &local_path)
                    .await
                    .with_context(|| {
                        format!(
                            "failed to rename {} -> {}",
                            partial_path.display(),
                            local_path.display()
                        )
                    })?;

                // Set permissions on Unix
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if permissions != 0 {
                        let perms = std::fs::Permissions::from_mode(permissions);
                        tokio::fs::set_permissions(&local_path, perms).await.ok();
                    }
                }
                let _ = permissions; // suppress unused warning on Windows

                files_done += 1;
                info!(
                    "received file: {} ({} bytes, hash ok: {})",
                    local_path.display(),
                    size,
                    result
                );

                if let Some(ref cb) = on_progress {
                    cb(files_done, total_files, bytes_done, total_bytes);
                }
            }
            Frame::Done => {
                info!(
                    "transfer '{}' complete: {} files, {} bytes",
                    transfer_name, files_done, bytes_done
                );
                // Send our Done acknowledgment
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

/// Receive file data chunks until FileEnd, writing to `dest_path`.
/// Returns true if SHA256 verification passed.
pub async fn receive_file_data(
    transport: &mut dyn Transport,
    dest_path: &Path,
    expected_size: u64,
    on_progress: &Option<ProgressCallback>,
    bytes_done: &mut u64,
    files_done: u64,
    total_files: u64,
    total_bytes: u64,
) -> Result<bool> {
    let mut file = tokio::fs::File::create(dest_path)
        .await
        .with_context(|| format!("failed to create file: {}", dest_path.display()))?;

    let mut hasher = StreamHasher::new();
    let mut received_bytes = 0u64;

    loop {
        let frame = transport.recv_frame().await?;
        match frame {
            Frame::FileData { offset, data } => {
                if offset != received_bytes {
                    warn!(
                        "unexpected offset: expected {}, got {} (non-sequential writes not supported)",
                        received_bytes, offset
                    );
                }
                hasher.update(&data);
                file.write_all(&data).await?;
                received_bytes += data.len() as u64;
                *bytes_done += data.len() as u64;

                if let Some(ref cb) = on_progress {
                    cb(files_done, total_files, *bytes_done, total_bytes);
                }
            }
            Frame::FileEnd { sha256 } => {
                file.flush().await?;
                drop(file);

                let computed = hasher.finalize();
                if computed != sha256 {
                    warn!(
                        "SHA256 mismatch for {}: expected {:x?}, got {:x?}",
                        dest_path.display(),
                        &sha256[..8],
                        &computed[..8]
                    );
                    return Ok(false);
                }

                if received_bytes != expected_size {
                    warn!(
                        "size mismatch for {}: expected {} bytes, got {}",
                        dest_path.display(),
                        expected_size,
                        received_bytes
                    );
                }

                return Ok(true);
            }
            other => {
                anyhow::bail!(
                    "unexpected frame during file receive: expected FileData/FileEnd, got {:?}",
                    other
                );
            }
        }
    }
}

/// Generate the .partial temp path for a file.
pub fn partial_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .unwrap_or_default()
        .to_os_string();
    name.push(".partial");
    path.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_partial_path() {
        let p = partial_path(Path::new("/tmp/received/photo.jpg"));
        assert_eq!(p, PathBuf::from("/tmp/received/photo.jpg.partial"));
    }

    #[test]
    fn test_partial_path_no_extension() {
        let p = partial_path(Path::new("/tmp/received/README"));
        assert_eq!(p, PathBuf::from("/tmp/received/README.partial"));
    }
}
