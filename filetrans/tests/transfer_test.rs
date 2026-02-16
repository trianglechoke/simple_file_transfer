use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use tokio::net::TcpListener;

use filetrans_core::protocol::{Frame, PROTOCOL_VERSION};
use filetrans_core::receiver::receive_transfer;
use filetrans_core::sender::send_path;
use filetrans_core::transport::{TcpTransport, Transport};
use filetrans_core::utils::compute_file_sha256;

// ============================================================
// Helper functions
// ============================================================

/// Helper: run a server that does handshake + receive on a random port.
async fn start_test_server(
    output_dir: &Path,
) -> Result<(u16, tokio::task::JoinHandle<Result<()>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let output_dir = output_dir.to_path_buf();

    let handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut transport = TcpTransport::new(stream);

        // Handshake
        let hello = transport.recv_frame().await?;
        match hello {
            Frame::Hello { version, .. } => {
                assert_eq!(version, PROTOCOL_VERSION);
                transport
                    .send_frame(&Frame::HelloAck {
                        version: PROTOCOL_VERSION,
                    })
                    .await?;
            }
            other => anyhow::bail!("expected Hello, got {:?}", other),
        }

        receive_transfer(&mut transport, &output_dir, None).await?;
        transport.close().await?;
        Ok(())
    });

    Ok((port, handle))
}

/// Helper: run a client that does handshake + send.
async fn run_test_client(addr: &str, path: &Path) -> Result<()> {
    let mut transport = TcpTransport::connect(addr).await?;

    transport
        .send_frame(&Frame::Hello {
            version: PROTOCOL_VERSION,
            capabilities: vec![],
        })
        .await?;

    let ack = transport.recv_frame().await?;
    match ack {
        Frame::HelloAck { .. } => {}
        other => anyhow::bail!("expected HelloAck, got {:?}", other),
    }

    send_path(&mut transport, path, None).await?;
    transport.close().await?;
    Ok(())
}

/// Compare two files by SHA256.
async fn files_match(a: &Path, b: &Path) -> Result<bool> {
    let hash_a = compute_file_sha256(a).await?;
    let hash_b = compute_file_sha256(b).await?;
    Ok(hash_a == hash_b)
}

/// Recursively compare two directory trees: structure and file contents.
fn dirs_match(src: &Path, dst: &Path) -> Result<()> {
    for entry in walkdir::WalkDir::new(src).sort_by_file_name() {
        let entry = entry?;
        let rel = entry.path().strip_prefix(src)?;
        let dst_path = dst.join(rel);

        if entry.file_type().is_dir() {
            assert!(
                dst_path.is_dir(),
                "expected directory {} to exist",
                dst_path.display()
            );
        } else if entry.file_type().is_file() {
            assert!(
                dst_path.is_file(),
                "expected file {} to exist",
                dst_path.display()
            );
            let src_content = std::fs::read(entry.path())?;
            let dst_content = std::fs::read(&dst_path)?;
            assert_eq!(
                src_content,
                dst_content,
                "content mismatch: {} vs {}",
                entry.path().display(),
                dst_path.display()
            );
        }
    }
    Ok(())
}

// ============================================================
// 基础传输测试
// ============================================================

#[tokio::test]
async fn test_single_file_transfer() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let test_content = b"Hello, FileTrans! This is a test file with some content.\n".repeat(100);
    let src_file = src_dir.join("test.txt");
    std::fs::write(&src_file, &test_content)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("test.txt");
    assert!(recv_file.exists(), "received file should exist");
    assert!(
        files_match(&src_file, &recv_file).await?,
        "file content should match"
    );

    Ok(())
}

#[tokio::test]
async fn test_directory_transfer() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("mydir");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("root.txt"), "root file")?;
    std::fs::create_dir_all(src_dir.join("subdir"))?;
    std::fs::write(src_dir.join("subdir").join("nested.txt"), "nested file")?;
    std::fs::create_dir_all(src_dir.join("subdir").join("deep"))?;
    std::fs::write(
        src_dir.join("subdir").join("deep").join("deep.txt"),
        "deep file",
    )?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    assert!(recv_dir.join("mydir").join("root.txt").exists());
    assert!(recv_dir.join("mydir").join("subdir").join("nested.txt").exists());
    assert!(recv_dir.join("mydir").join("subdir").join("deep").join("deep.txt").exists());

    assert_eq!(
        std::fs::read_to_string(recv_dir.join("mydir").join("root.txt"))?,
        "root file"
    );
    assert_eq!(
        std::fs::read_to_string(recv_dir.join("mydir").join("subdir").join("nested.txt"))?,
        "nested file"
    );

    Ok(())
}

// ============================================================
// 边界情况测试
// ============================================================

#[tokio::test]
async fn test_empty_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("empty.txt"), b"")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir.join("empty.txt")).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("empty.txt");
    assert!(recv_file.exists());
    assert_eq!(std::fs::read(&recv_file)?.len(), 0);

    Ok(())
}

#[tokio::test]
async fn test_empty_directory() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("emptydir");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    assert!(recv_dir.join("emptydir").exists());
    assert!(recv_dir.join("emptydir").is_dir());

    Ok(())
}

// ============================================================
// Unicode / 特殊字符文件名测试
// ============================================================

#[tokio::test]
async fn test_unicode_filenames() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("unicode_test");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("日本語.txt"), "Japanese content")?;
    std::fs::write(src_dir.join("中文文件.txt"), "Chinese content")?;
    std::fs::write(src_dir.join("emoji_file.txt"), "emoji content")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    assert!(recv_dir.join("unicode_test").join("日本語.txt").exists());
    assert!(recv_dir.join("unicode_test").join("中文文件.txt").exists());
    assert_eq!(
        std::fs::read_to_string(recv_dir.join("unicode_test").join("日本語.txt"))?,
        "Japanese content"
    );

    Ok(())
}

/// 测试韩文、阿拉伯文、带重音符号的文件名
#[tokio::test]
async fn test_unicode_filenames_extended() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("i18n");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("한국어.txt"), "Korean")?;
    std::fs::write(src_dir.join("café.txt"), "French accents")?;
    std::fs::write(src_dir.join("Ñoño.txt"), "Spanish")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    let base = recv_dir.join("i18n");
    assert_eq!(std::fs::read_to_string(base.join("한국어.txt"))?, "Korean");
    assert_eq!(std::fs::read_to_string(base.join("café.txt"))?, "French accents");
    assert_eq!(std::fs::read_to_string(base.join("Ñoño.txt"))?, "Spanish");

    Ok(())
}

/// 测试文件名中包含空格和多个点号
#[tokio::test]
async fn test_filenames_with_spaces_and_dots() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("special_names");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("file with spaces.txt"), "spaces")?;
    std::fs::write(src_dir.join("file.multiple.dots.tar.gz"), "dots")?;
    std::fs::write(src_dir.join(".hidden"), "hidden file")?;
    std::fs::write(src_dir.join("no_extension"), "no ext")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    let base = recv_dir.join("special_names");
    assert_eq!(std::fs::read_to_string(base.join("file with spaces.txt"))?, "spaces");
    assert_eq!(std::fs::read_to_string(base.join("file.multiple.dots.tar.gz"))?, "dots");
    assert_eq!(std::fs::read_to_string(base.join(".hidden"))?, "hidden file");
    assert_eq!(std::fs::read_to_string(base.join("no_extension"))?, "no ext");

    Ok(())
}

// ============================================================
// 大文件 / 多块传输测试
// ============================================================

#[tokio::test]
async fn test_large_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    // 1MB file - tests multi-chunk transfer
    let chunk = vec![0xABu8; 1024];
    let src_file = src_dir.join("large.bin");
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&src_file)?;
        for _ in 0..1024 {
            f.write_all(&chunk)?;
        }
    }

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("large.bin");
    assert!(recv_file.exists());
    assert!(
        files_match(&src_file, &recv_file).await?,
        "large file content should match"
    );

    let recv_meta = std::fs::metadata(&recv_file)?;
    assert_eq!(recv_meta.len(), 1024 * 1024);

    Ok(())
}

/// 测试 5MB 文件 - 确保多个 64KB chunk 的拼接正确
#[tokio::test]
async fn test_5mb_file_integrity() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let src_file = src_dir.join("5mb.bin");
    let total_size: usize = 5 * 1024 * 1024;
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&src_file)?;
        // Write varied data so SHA256 is meaningful
        for i in 0..total_size {
            f.write_all(&[(i % 251) as u8])?;
        }
    }

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("5mb.bin");
    assert_eq!(std::fs::metadata(&recv_file)?.len(), total_size as u64);
    assert!(files_match(&src_file, &recv_file).await?);

    Ok(())
}

/// 测试刚好等于 CHUNK_SIZE (64KB) 的文件 - 边界值
#[tokio::test]
async fn test_exact_chunk_size_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    // Exactly 64KB
    let data: Vec<u8> = (0..65536u32).map(|i| (i % 256) as u8).collect();
    let src_file = src_dir.join("exact_chunk.bin");
    std::fs::write(&src_file, &data)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("exact_chunk.bin");
    assert_eq!(std::fs::metadata(&recv_file)?.len(), 65536);
    assert!(files_match(&src_file, &recv_file).await?);

    Ok(())
}

/// 测试刚好是 CHUNK_SIZE + 1 字节的文件 - 边界 off-by-one
#[tokio::test]
async fn test_chunk_size_plus_one_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let data: Vec<u8> = (0..65537u32).map(|i| (i % 256) as u8).collect();
    let src_file = src_dir.join("chunk_plus_one.bin");
    std::fs::write(&src_file, &data)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("chunk_plus_one.bin");
    assert_eq!(std::fs::metadata(&recv_file)?.len(), 65537);
    assert!(files_match(&src_file, &recv_file).await?);

    Ok(())
}

/// 测试 1 字节文件
#[tokio::test]
async fn test_one_byte_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("tiny.bin"), &[0x42])?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir.join("tiny.bin")).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("tiny.bin");
    assert_eq!(std::fs::read(&recv_file)?, vec![0x42]);

    Ok(())
}

// ============================================================
// 复杂目录结构测试
// ============================================================

/// 测试深度嵌套的目录结构 (10 层)
#[tokio::test]
async fn test_deeply_nested_directories() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("deep_root");
    let recv_dir = temp.path().join("recv");

    // Build 10-level deep path
    let mut current = src_dir.clone();
    for i in 0..10 {
        current = current.join(format!("level_{}", i));
    }
    std::fs::create_dir_all(&current)?;
    std::fs::write(current.join("bottom.txt"), "I am at the bottom")?;

    // Also put a file at the root
    std::fs::write(src_dir.join("top.txt"), "I am at the top")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    // Verify top-level file
    assert_eq!(
        std::fs::read_to_string(recv_dir.join("deep_root").join("top.txt"))?,
        "I am at the top"
    );

    // Verify deeply nested file
    let mut deep_path = recv_dir.join("deep_root");
    for i in 0..10 {
        deep_path = deep_path.join(format!("level_{}", i));
    }
    assert_eq!(
        std::fs::read_to_string(deep_path.join("bottom.txt"))?,
        "I am at the bottom"
    );

    Ok(())
}

/// 测试包含多个子目录和文件的复杂目录树
#[tokio::test]
async fn test_complex_directory_tree() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("project");
    let recv_dir = temp.path().join("recv");

    // Simulate a project structure
    std::fs::create_dir_all(src_dir.join("src").join("components"))?;
    std::fs::create_dir_all(src_dir.join("src").join("utils"))?;
    std::fs::create_dir_all(src_dir.join("tests"))?;
    std::fs::create_dir_all(src_dir.join("docs").join("api"))?;
    std::fs::create_dir_all(src_dir.join("assets").join("images"))?;

    std::fs::write(src_dir.join("README.md"), "# Project\n")?;
    std::fs::write(src_dir.join("src").join("main.rs"), "fn main() {}\n")?;
    std::fs::write(src_dir.join("src").join("components").join("button.rs"), "pub struct Button;\n")?;
    std::fs::write(src_dir.join("src").join("utils").join("helpers.rs"), "pub fn help() {}\n")?;
    std::fs::write(src_dir.join("tests").join("test_main.rs"), "#[test] fn it_works() {}\n")?;
    std::fs::write(src_dir.join("docs").join("api").join("index.html"), "<html></html>")?;

    // Binary file in assets
    let img_data: Vec<u8> = (0..1000).map(|i| (i % 256) as u8).collect();
    std::fs::write(src_dir.join("assets").join("images").join("logo.png"), &img_data)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    // Deep comparison of all files
    dirs_match(&src_dir, &recv_dir.join("project"))?;

    Ok(())
}

/// 测试多个空子目录
#[tokio::test]
async fn test_multiple_empty_subdirectories() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("with_empties");
    let recv_dir = temp.path().join("recv");

    std::fs::create_dir_all(src_dir.join("empty_a"))?;
    std::fs::create_dir_all(src_dir.join("empty_b"))?;
    std::fs::create_dir_all(src_dir.join("has_file"))?;
    std::fs::write(src_dir.join("has_file").join("data.txt"), "data")?;
    std::fs::create_dir_all(src_dir.join("empty_c").join("nested_empty"))?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    let base = recv_dir.join("with_empties");
    assert!(base.join("empty_a").is_dir());
    assert!(base.join("empty_b").is_dir());
    assert!(base.join("empty_c").join("nested_empty").is_dir());
    assert_eq!(std::fs::read_to_string(base.join("has_file").join("data.txt"))?, "data");

    Ok(())
}

// ============================================================
// 二进制内容测试
// ============================================================

/// 测试各种二进制模式（全 0、全 0xFF、随机模式）
#[tokio::test]
async fn test_binary_patterns() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("binary");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    // All zeros
    std::fs::write(src_dir.join("zeros.bin"), &vec![0x00u8; 10000])?;
    // All 0xFF
    std::fs::write(src_dir.join("ones.bin"), &vec![0xFFu8; 10000])?;
    // Every possible byte value
    let all_bytes: Vec<u8> = (0..=255).collect();
    std::fs::write(src_dir.join("all_bytes.bin"), &all_bytes)?;
    // Repeating pattern across chunk boundary
    let pattern: Vec<u8> = (0..70000).map(|i| (i % 7) as u8).collect();
    std::fs::write(src_dir.join("pattern.bin"), &pattern)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    dirs_match(&src_dir, &recv_dir.join("binary"))?;

    Ok(())
}

/// 测试包含 null 字节的文件内容
#[tokio::test]
async fn test_file_with_null_bytes() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let mut data = Vec::new();
    data.extend_from_slice(b"hello");
    data.extend_from_slice(&[0x00; 100]);
    data.extend_from_slice(b"world");
    data.extend_from_slice(&[0x00; 100]);
    std::fs::write(src_dir.join("with_nulls.bin"), &data)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir.join("with_nulls.bin")).await?;
    server_handle.await??;

    assert_eq!(std::fs::read(recv_dir.join("with_nulls.bin"))?, data);

    Ok(())
}

// ============================================================
// 多文件混合测试
// ============================================================

/// 测试同一目录下包含很多小文件
#[tokio::test]
async fn test_many_small_files() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("many_files");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let file_count = 50;
    for i in 0..file_count {
        let content = format!("content of file {}", i);
        std::fs::write(src_dir.join(format!("file_{:03}.txt", i)), &content)?;
    }

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    let base = recv_dir.join("many_files");
    for i in 0..file_count {
        let content = std::fs::read_to_string(base.join(format!("file_{:03}.txt", i)))?;
        assert_eq!(content, format!("content of file {}", i));
    }

    Ok(())
}

/// 测试混合大小文件的目录（空文件、小文件、大文件共存）
#[tokio::test]
async fn test_mixed_file_sizes() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("mixed");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("empty.dat"), b"")?;
    std::fs::write(src_dir.join("tiny.dat"), b"x")?;
    std::fs::write(src_dir.join("small.dat"), &vec![0x41u8; 100])?;
    std::fs::write(src_dir.join("medium.dat"), &vec![0x42u8; 100_000])?;
    // 500KB
    let large_data: Vec<u8> = (0..500_000u32).map(|i| (i % 256) as u8).collect();
    std::fs::write(src_dir.join("large.dat"), &large_data)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    dirs_match(&src_dir, &recv_dir.join("mixed"))?;

    Ok(())
}

// ============================================================
// SHA256 校验测试
// ============================================================

/// 测试空文件的 SHA256 正确性
#[tokio::test]
async fn test_sha256_empty_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let src_file = src_dir.join("empty_hash_test.bin");
    std::fs::write(&src_file, b"")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("empty_hash_test.bin");
    let src_hash = compute_file_sha256(&src_file).await?;
    let recv_hash = compute_file_sha256(&recv_file).await?;
    assert_eq!(src_hash, recv_hash);

    // Known SHA256 of empty data
    // e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
    assert_eq!(src_hash[0], 0xe3);
    assert_eq!(src_hash[1], 0xb0);

    Ok(())
}

// ============================================================
// 进度回调测试
// ============================================================

/// 测试发送端进度回调被正确调用
#[tokio::test]
async fn test_sender_progress_callback() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    // Create a file bigger than one chunk to get multiple progress calls
    let data = vec![0xABu8; 200_000]; // ~200KB = 3+ chunks of 64KB
    let src_file = src_dir.join("progress_test.bin");
    std::fs::write(&src_file, &data)?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let recv_dir_clone = recv_dir.clone();

    let server_handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut transport = TcpTransport::new(stream);
        let hello = transport.recv_frame().await?;
        match hello {
            Frame::Hello { .. } => {
                transport
                    .send_frame(&Frame::HelloAck { version: PROTOCOL_VERSION })
                    .await?;
            }
            other => anyhow::bail!("expected Hello, got {:?}", other),
        }
        receive_transfer(&mut transport, &recv_dir_clone, None).await?;
        transport.close().await?;
        Ok::<(), anyhow::Error>(())
    });

    let addr = format!("127.0.0.1:{}", port);
    let mut transport = TcpTransport::connect(&addr).await?;
    transport
        .send_frame(&Frame::Hello {
            version: PROTOCOL_VERSION,
            capabilities: vec![],
        })
        .await?;
    let _ = transport.recv_frame().await?;

    let progress_count = Arc::new(AtomicU64::new(0));
    let last_bytes = Arc::new(AtomicU64::new(0));
    let pc = progress_count.clone();
    let lb = last_bytes.clone();

    let cb: filetrans_core::sender::ProgressCallback = Box::new(move |bytes_sent, _total| {
        pc.fetch_add(1, Ordering::SeqCst);
        lb.store(bytes_sent, Ordering::SeqCst);
    });

    send_path(&mut transport, &src_file, Some(cb)).await?;
    transport.close().await?;
    server_handle.await??;

    // Should have been called multiple times (at least 3 for 200KB / 64KB chunks)
    assert!(
        progress_count.load(Ordering::SeqCst) >= 3,
        "progress callback should be called at least 3 times, got {}",
        progress_count.load(Ordering::SeqCst)
    );
    // Last reported bytes should equal file size
    assert_eq!(last_bytes.load(Ordering::SeqCst), 200_000);

    Ok(())
}

/// 测试接收端进度回调被正确调用
#[tokio::test]
async fn test_receiver_progress_callback() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("progress_dir");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("a.txt"), "file a content")?;
    std::fs::write(src_dir.join("b.txt"), "file b content here")?;
    std::fs::write(src_dir.join("c.txt"), "file c")?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let recv_dir_clone = recv_dir.clone();

    let max_files_done = Arc::new(AtomicU64::new(0));
    let max_bytes_done = Arc::new(AtomicU64::new(0));
    let mf = max_files_done.clone();
    let mb = max_bytes_done.clone();

    let server_handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut transport = TcpTransport::new(stream);
        let hello = transport.recv_frame().await?;
        match hello {
            Frame::Hello { .. } => {
                transport
                    .send_frame(&Frame::HelloAck { version: PROTOCOL_VERSION })
                    .await?;
            }
            other => anyhow::bail!("expected Hello, got {:?}", other),
        }

        let cb: filetrans_core::receiver::ProgressCallback =
            Box::new(move |files_done, _total_files, bytes_done, _total_bytes| {
                mf.fetch_max(files_done, Ordering::SeqCst);
                mb.fetch_max(bytes_done, Ordering::SeqCst);
            });

        receive_transfer(&mut transport, &recv_dir_clone, Some(cb)).await?;
        transport.close().await?;
        Ok::<(), anyhow::Error>(())
    });

    let addr = format!("127.0.0.1:{}", port);
    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    assert_eq!(max_files_done.load(Ordering::SeqCst), 3);
    assert!(max_bytes_done.load(Ordering::SeqCst) > 0);

    Ok(())
}

// ============================================================
// 协议握手测试
// ============================================================

/// 测试握手后传输仍能正常工作（完整流程端到端）
#[tokio::test]
async fn test_full_handshake_flow() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    std::fs::write(src_dir.join("handshake_test.txt"), "handshake works!")?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let recv_dir_clone = recv_dir.clone();

    let server_handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut transport = TcpTransport::new(stream);

        // Full handshake verification
        let hello = transport.recv_frame().await?;
        match &hello {
            Frame::Hello { version, capabilities } => {
                assert_eq!(*version, PROTOCOL_VERSION);
                assert!(capabilities.contains(&"tcp".to_string()));
            }
            other => anyhow::bail!("expected Hello, got {:?}", other),
        }

        transport
            .send_frame(&Frame::HelloAck { version: PROTOCOL_VERSION })
            .await?;

        receive_transfer(&mut transport, &recv_dir_clone, None).await?;
        transport.close().await?;
        Ok::<(), anyhow::Error>(())
    });

    let addr = format!("127.0.0.1:{}", port);
    let mut transport = TcpTransport::connect(&addr).await?;

    // Client sends Hello with capabilities
    transport
        .send_frame(&Frame::Hello {
            version: PROTOCOL_VERSION,
            capabilities: vec!["tcp".to_string()],
        })
        .await?;

    let ack = transport.recv_frame().await?;
    match &ack {
        Frame::HelloAck { version } => {
            assert_eq!(*version, PROTOCOL_VERSION);
        }
        other => anyhow::bail!("expected HelloAck, got {:?}", other),
    }

    send_path(&mut transport, &src_dir.join("handshake_test.txt"), None).await?;
    transport.close().await?;

    server_handle.await??;

    assert_eq!(
        std::fs::read_to_string(recv_dir.join("handshake_test.txt"))?,
        "handshake works!"
    );

    Ok(())
}

// ============================================================
// 非法路径发送测试
// ============================================================

/// 测试发送不存在的路径应报错
#[tokio::test]
async fn test_send_nonexistent_path_fails() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let recv_dir = temp.path().join("recv");

    let (port, _server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    let result = run_test_client(&addr, &temp.path().join("does_not_exist.txt")).await;
    assert!(result.is_err(), "sending nonexistent path should fail");

    Ok(())
}

// ============================================================
// 同一文件名但不同内容的多次传输
// ============================================================

/// 测试向同一目录传输两次（模拟覆盖场景）
#[tokio::test]
async fn test_overwrite_existing_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    // First transfer
    std::fs::write(src_dir.join("data.txt"), "version 1")?;
    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);
    run_test_client(&addr, &src_dir.join("data.txt")).await?;
    server_handle.await??;
    assert_eq!(std::fs::read_to_string(recv_dir.join("data.txt"))?, "version 1");

    // Second transfer with different content
    std::fs::write(src_dir.join("data.txt"), "version 2 - updated!")?;
    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);
    run_test_client(&addr, &src_dir.join("data.txt")).await?;
    server_handle.await??;
    assert_eq!(
        std::fs::read_to_string(recv_dir.join("data.txt"))?,
        "version 2 - updated!"
    );

    Ok(())
}

// ============================================================
// 文件名极端长度测试
// ============================================================

/// 测试较长文件名（200 字符）
#[tokio::test]
async fn test_long_filename() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("longnames");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    // 200-char filename (within most filesystem limits of 255)
    let long_name = format!("{}.txt", "a".repeat(196));
    std::fs::write(src_dir.join(&long_name), "long filename content")?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    let recv_file = recv_dir.join("longnames").join(&long_name);
    assert!(recv_file.exists());
    assert_eq!(std::fs::read_to_string(&recv_file)?, "long filename content");

    Ok(())
}

// ============================================================
// 目录只包含空文件
// ============================================================

/// 测试目录中全是空文件
#[tokio::test]
async fn test_directory_with_only_empty_files() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("all_empty");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    for i in 0..5 {
        std::fs::write(src_dir.join(format!("empty_{}.txt", i)), b"")?;
    }

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    let base = recv_dir.join("all_empty");
    for i in 0..5 {
        let f = base.join(format!("empty_{}.txt", i));
        assert!(f.exists(), "empty file {} should exist", i);
        assert_eq!(std::fs::read(&f)?.len(), 0);
    }

    Ok(())
}

// ============================================================
// UTF-8 文件内容测试
// ============================================================

/// 测试传输包含各种 UTF-8 内容的文件
#[tokio::test]
async fn test_utf8_file_content() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src");
    let recv_dir = temp.path().join("recv");
    std::fs::create_dir_all(&src_dir)?;

    let content = "你好世界！\nこんにちは世界！\n안녕하세요 세계!\nПривет мир!\n🌍🌎🌏\n";
    let src_file = src_dir.join("multilingual.txt");
    std::fs::write(&src_file, content)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_file).await?;
    server_handle.await??;

    assert_eq!(
        std::fs::read_to_string(recv_dir.join("multilingual.txt"))?,
        content
    );

    Ok(())
}

// ============================================================
// 混合目录: 含多种类型 (空目录、空文件、非空文件、嵌套)
// ============================================================

/// 综合测试：把各种边界情况打包到一个目录里传输
#[tokio::test]
async fn test_comprehensive_mixed_transfer() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src_dir = temp.path().join("src").join("comprehensive");
    let recv_dir = temp.path().join("recv");

    // 空目录
    std::fs::create_dir_all(src_dir.join("empty_dir"))?;
    // 空文件
    std::fs::write(src_dir.join("empty.txt"), b"")?;
    // 1字节文件
    std::fs::write(src_dir.join("one_byte.bin"), &[0xFF])?;
    // 正常文本文件
    std::fs::write(src_dir.join("hello.txt"), "Hello, World!\n")?;
    // 二进制文件
    std::fs::write(src_dir.join("binary.dat"), &(0..=255).collect::<Vec<u8>>())?;
    // 中文文件名
    std::fs::write(src_dir.join("测试.txt"), "测试内容")?;
    // 嵌套
    std::fs::create_dir_all(src_dir.join("sub").join("deep"))?;
    std::fs::write(src_dir.join("sub").join("a.txt"), "a")?;
    std::fs::write(src_dir.join("sub").join("deep").join("b.txt"), "b")?;
    // 空嵌套目录
    std::fs::create_dir_all(src_dir.join("sub").join("empty_nested"))?;
    // 大一点的文件 (超过一个 chunk)
    let big: Vec<u8> = (0..100_000u32).map(|i| (i % 256) as u8).collect();
    std::fs::write(src_dir.join("bigger.bin"), &big)?;

    let (port, server_handle) = start_test_server(&recv_dir).await?;
    let addr = format!("127.0.0.1:{}", port);

    run_test_client(&addr, &src_dir).await?;
    server_handle.await??;

    // Full recursive comparison
    dirs_match(&src_dir, &recv_dir.join("comprehensive"))?;

    // Also specifically check the empty dir and nested empty dir
    assert!(recv_dir.join("comprehensive").join("empty_dir").is_dir());
    assert!(recv_dir.join("comprehensive").join("sub").join("empty_nested").is_dir());

    Ok(())
}
