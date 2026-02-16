use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Protocol version
pub const PROTOCOL_VERSION: u8 = 2;

/// Chunk size for file data (64KB)
pub const CHUNK_SIZE: usize = 64 * 1024;

/// Directory entry returned by ListResponse.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct DirEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub modified: u64, // Unix timestamp
}

/// All message types in the FileTrans protocol.
///
/// Frames are serialized with bincode and sent over TCP using length-prefixed framing:
/// [4 bytes big-endian length][bincode payload]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum Frame {
    // Handshake
    Hello {
        version: u8,
        capabilities: Vec<String>,
    },
    HelloAck {
        version: u8,
    },

    // Transfer request
    SendRequest {
        id: u64,
        name: String,
        total_files: u64,
        total_bytes: u64,
    },
    SendRequestAck {
        id: u64,
        accepted: bool,
    },

    // Directory markers
    DirStart {
        path: String,
    },
    DirEnd {
        path: String,
    },

    // File transfer
    FileStart {
        path: String,
        size: u64,
        permissions: u32,
    },
    FileData {
        offset: u64,
        data: Vec<u8>,
    },
    FileEnd {
        sha256: [u8; 32],
    },

    // Control
    Progress {
        files_done: u64,
        bytes_done: u64,
    },
    Error {
        code: u16,
        message: String,
    },
    Done,

    // Sync mode
    SyncStart {
        name: String,
    },
    SyncStartAck {
        accepted: bool,
    },

    // Delete operations
    DeleteFile {
        path: String,
    },
    DeleteFileAck {
        path: String,
        success: bool,
    },

    // Interactive session mode (v2)
    SessionStart,
    SessionStartAck {
        accepted: bool,
    },
    ListRequest {
        path: String,
    },
    ListResponse {
        path: String,
        entries: Vec<DirEntry>,
    },
    DownloadRequest {
        path: String,
    },
    DownloadResponse {
        path: String,
        size: u64,
        accepted: bool,
    },
    MkdirRequest {
        path: String,
    },
    MkdirResponse {
        path: String,
        success: bool,
        message: String,
    },
    DeleteRequest {
        path: String,
    },
    DeleteResponse {
        path: String,
        success: bool,
        message: String,
    },
    RenameRequest {
        old_path: String,
        new_path: String,
    },
    RenameResponse {
        success: bool,
        message: String,
    },
}

/// Write a frame to an async writer using length-prefixed framing.
pub async fn write_frame<W: AsyncWriteExt + Unpin>(writer: &mut W, frame: &Frame) -> Result<()> {
    let payload = bincode::serialize(frame).context("failed to serialize frame")?;
    let len = payload.len() as u32;
    writer
        .write_all(&len.to_be_bytes())
        .await
        .context("failed to write frame length")?;
    writer
        .write_all(&payload)
        .await
        .context("failed to write frame payload")?;
    writer.flush().await.context("failed to flush writer")?;
    Ok(())
}

/// Read a frame from an async reader using length-prefixed framing.
pub async fn read_frame<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Frame> {
    let mut len_buf = [0u8; 4];
    reader
        .read_exact(&mut len_buf)
        .await
        .context("failed to read frame length (connection closed?)")?;
    let len = u32::from_be_bytes(len_buf) as usize;

    // Sanity check: reject frames larger than 16MB to prevent OOM
    if len > 16 * 1024 * 1024 {
        anyhow::bail!("frame too large: {} bytes (max 16MB)", len);
    }

    let mut payload = vec![0u8; len];
    reader
        .read_exact(&mut payload)
        .await
        .context("failed to read frame payload")?;

    let frame: Frame = bincode::deserialize(&payload).context("failed to deserialize frame")?;
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn test_frame_roundtrip_hello() {
        let frame = Frame::Hello {
            version: 2,
            capabilities: vec!["tcp".to_string()],
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_file_data() {
        let data = vec![0xAB; 1024];
        let frame = Frame::FileData {
            offset: 65536,
            data: data.clone(),
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_file_end() {
        let sha = [0x42u8; 32];
        let frame = Frame::FileEnd { sha256: sha };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_send_request() {
        let frame = Frame::SendRequest {
            id: 12345,
            name: "photos".to_string(),
            total_files: 50,
            total_bytes: 1_200_000_000,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_multiple_frames() {
        let frames = vec![
            Frame::Hello {
                version: 2,
                capabilities: vec![],
            },
            Frame::HelloAck { version: 2 },
            Frame::Done,
        ];

        let mut buf = Vec::new();
        for f in &frames {
            write_frame(&mut buf, f).await.unwrap();
        }

        let mut cursor = Cursor::new(buf);
        for expected in &frames {
            let decoded = read_frame(&mut cursor).await.unwrap();
            assert_eq!(expected, &decoded);
        }
    }

    #[tokio::test]
    async fn test_frame_roundtrip_all_variants() {
        // Test every Frame variant to ensure full coverage
        let frames = vec![
            Frame::Hello {
                version: 2,
                capabilities: vec!["tcp".to_string(), "quic".to_string()],
            },
            Frame::HelloAck { version: 2 },
            Frame::SendRequest {
                id: u64::MAX,
                name: "test_transfer".to_string(),
                total_files: 999,
                total_bytes: u64::MAX,
            },
            Frame::SendRequestAck {
                id: 42,
                accepted: true,
            },
            Frame::SendRequestAck {
                id: 43,
                accepted: false,
            },
            Frame::DirStart {
                path: "photos/vacation".to_string(),
            },
            Frame::DirEnd {
                path: "photos/vacation".to_string(),
            },
            Frame::FileStart {
                path: "photos/vacation/beach.jpg".to_string(),
                size: 1_000_000,
                permissions: 0o755,
            },
            Frame::FileData {
                offset: 0,
                data: vec![1, 2, 3, 4, 5],
            },
            Frame::FileEnd {
                sha256: [0xAB; 32],
            },
            Frame::Progress {
                files_done: 10,
                bytes_done: 50000,
            },
            Frame::Error {
                code: 404,
                message: "file not found".to_string(),
            },
            Frame::Done,
            Frame::SyncStart {
                name: "project_dir".to_string(),
            },
            Frame::SyncStartAck { accepted: true },
            Frame::DeleteFile {
                path: "old/removed.txt".to_string(),
            },
            Frame::DeleteFileAck {
                path: "old/removed.txt".to_string(),
                success: true,
            },
            Frame::SessionStart,
            Frame::SessionStartAck { accepted: true },
            Frame::ListRequest {
                path: ".".to_string(),
            },
            Frame::ListResponse {
                path: ".".to_string(),
                entries: vec![DirEntry {
                    name: "test.txt".to_string(),
                    is_dir: false,
                    size: 100,
                    modified: 1700000000,
                }],
            },
            Frame::DownloadRequest {
                path: "file.bin".to_string(),
            },
            Frame::DownloadResponse {
                path: "file.bin".to_string(),
                size: 999,
                accepted: true,
            },
            Frame::MkdirRequest {
                path: "newdir".to_string(),
            },
            Frame::MkdirResponse {
                path: "newdir".to_string(),
                success: true,
                message: String::new(),
            },
            Frame::DeleteRequest {
                path: "gone.txt".to_string(),
            },
            Frame::DeleteResponse {
                path: "gone.txt".to_string(),
                success: true,
                message: String::new(),
            },
            Frame::RenameRequest {
                old_path: "a".to_string(),
                new_path: "b".to_string(),
            },
            Frame::RenameResponse {
                success: true,
                message: String::new(),
            },
        ];

        let mut buf = Vec::new();
        for f in &frames {
            write_frame(&mut buf, f).await.unwrap();
        }

        let mut cursor = Cursor::new(buf);
        for expected in &frames {
            let decoded = read_frame(&mut cursor).await.unwrap();
            assert_eq!(expected, &decoded);
        }
    }

    #[tokio::test]
    async fn test_frame_roundtrip_empty_data() {
        let frame = Frame::FileData {
            offset: 0,
            data: vec![],
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_unicode_strings() {
        let frame = Frame::SendRequest {
            id: 1,
            name: "照片/度假/海滩".to_string(),
            total_files: 1,
            total_bytes: 100,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_large_payload() {
        // Test with a large-ish FileData frame (just under the 16MB limit)
        let data = vec![0xCD; 1_000_000]; // 1MB
        let frame = Frame::FileData {
            offset: 0,
            data,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_error_with_unicode() {
        let frame = Frame::Error {
            code: 500,
            message: "服务器内部错误: файл не найден 🚨".to_string(),
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_empty_capabilities() {
        let frame = Frame::Hello {
            version: 255,
            capabilities: vec![],
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_read_frame_truncated_length() {
        // Only 2 bytes instead of 4 - should fail
        let buf = vec![0x00, 0x01];
        let mut cursor = Cursor::new(buf);
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_read_frame_truncated_payload() {
        // Length says 100 bytes but only 10 bytes of payload
        let mut buf = Vec::new();
        buf.extend_from_slice(&100u32.to_be_bytes());
        buf.extend_from_slice(&[0u8; 10]);
        let mut cursor = Cursor::new(buf);
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_read_frame_invalid_payload() {
        // Valid length but garbage payload
        let garbage = vec![0xFF; 50];
        let mut buf = Vec::new();
        buf.extend_from_slice(&(garbage.len() as u32).to_be_bytes());
        buf.extend_from_slice(&garbage);
        let mut cursor = Cursor::new(buf);
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_read_frame_empty_stream() {
        let buf: Vec<u8> = vec![];
        let mut cursor = Cursor::new(buf);
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_frame_length_prefix_correctness() {
        // Verify the length prefix is correct big-endian encoding
        let frame = Frame::Done;
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        // First 4 bytes should be the payload length in big-endian
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        assert_eq!(len, buf.len() - 4, "length prefix should match payload size");
    }

    #[tokio::test]
    async fn test_frame_roundtrip_zero_size_file() {
        let frame = Frame::FileStart {
            path: "empty.txt".to_string(),
            size: 0,
            permissions: 0o644,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_sync_start() {
        let frame = Frame::SyncStart {
            name: "mydir".to_string(),
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_sync_start_ack() {
        let frame = Frame::SyncStartAck { accepted: true };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);

        let frame2 = Frame::SyncStartAck { accepted: false };
        let mut buf2 = Vec::new();
        write_frame(&mut buf2, &frame2).await.unwrap();
        let mut cursor2 = Cursor::new(buf2);
        let decoded2 = read_frame(&mut cursor2).await.unwrap();
        assert_eq!(frame2, decoded2);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_delete_file() {
        let frame = Frame::DeleteFile {
            path: "sub/old.txt".to_string(),
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_delete_file_ack() {
        let frame = Frame::DeleteFileAck {
            path: "sub/old.txt".to_string(),
            success: true,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_max_values() {
        let frame = Frame::FileStart {
            path: "x".repeat(1000),
            size: u64::MAX,
            permissions: u32::MAX,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &frame).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(frame, decoded);
    }

    #[tokio::test]
    async fn test_frame_roundtrip_session_variants() {
        use super::DirEntry;

        let frames = vec![
            Frame::SessionStart,
            Frame::SessionStartAck { accepted: true },
            Frame::SessionStartAck { accepted: false },
            Frame::ListRequest {
                path: "sub/dir".to_string(),
            },
            Frame::ListResponse {
                path: "sub/dir".to_string(),
                entries: vec![
                    DirEntry {
                        name: "folder".to_string(),
                        is_dir: true,
                        size: 0,
                        modified: 1700000000,
                    },
                    DirEntry {
                        name: "file.txt".to_string(),
                        is_dir: false,
                        size: 1234,
                        modified: 1700000100,
                    },
                ],
            },
            Frame::ListResponse {
                path: ".".to_string(),
                entries: vec![],
            },
            Frame::DownloadRequest {
                path: "docs/readme.md".to_string(),
            },
            Frame::DownloadResponse {
                path: "docs/readme.md".to_string(),
                size: 4096,
                accepted: true,
            },
            Frame::DownloadResponse {
                path: "missing.txt".to_string(),
                size: 0,
                accepted: false,
            },
            Frame::MkdirRequest {
                path: "new_folder".to_string(),
            },
            Frame::MkdirResponse {
                path: "new_folder".to_string(),
                success: true,
                message: "ok".to_string(),
            },
            Frame::MkdirResponse {
                path: "existing".to_string(),
                success: false,
                message: "already exists".to_string(),
            },
            Frame::DeleteRequest {
                path: "old/file.txt".to_string(),
            },
            Frame::DeleteResponse {
                path: "old/file.txt".to_string(),
                success: true,
                message: "ok".to_string(),
            },
            Frame::RenameRequest {
                old_path: "a.txt".to_string(),
                new_path: "b.txt".to_string(),
            },
            Frame::RenameResponse {
                success: true,
                message: "ok".to_string(),
            },
        ];

        let mut buf = Vec::new();
        for f in &frames {
            write_frame(&mut buf, f).await.unwrap();
        }

        let mut cursor = Cursor::new(buf);
        for expected in &frames {
            let decoded = read_frame(&mut cursor).await.unwrap();
            assert_eq!(expected, &decoded);
        }
    }
}
