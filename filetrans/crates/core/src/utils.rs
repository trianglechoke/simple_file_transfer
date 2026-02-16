use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use tokio::io::AsyncReadExt;

/// Normalize a path for transmission: convert to UTF-8 string with forward slashes.
pub fn normalize_path(path: &Path) -> String {
    let s = path.to_string_lossy();
    s.replace('\\', "/")
}

/// Convert a received path (using `/` separators) to a local platform path.
pub fn to_local_path(transmitted_path: &str) -> PathBuf {
    // Split on '/' and join with platform separator
    let parts: Vec<&str> = transmitted_path.split('/').collect();
    let mut pb = PathBuf::new();
    for part in parts {
        if !part.is_empty() {
            pb.push(part);
        }
    }
    pb
}

/// Sanitize a filename for Windows by replacing illegal characters with '_'.
/// Returns the sanitized name and whether any replacement was made.
pub fn sanitize_filename(name: &str) -> (String, bool) {
    const ILLEGAL_CHARS: &[char] = &['<', '>', ':', '"', '|', '?', '*'];
    let mut changed = false;
    let sanitized: String = name
        .chars()
        .map(|c| {
            if ILLEGAL_CHARS.contains(&c) || (c as u32) < 32 {
                changed = true;
                '_'
            } else {
                c
            }
        })
        .collect();
    (sanitized, changed)
}

/// Sanitize an entire path, applying filename sanitization to each component.
pub fn sanitize_path(path: &str) -> (String, bool) {
    let mut any_changed = false;
    let parts: Vec<String> = path
        .split('/')
        .map(|part| {
            if part.is_empty() {
                return String::new();
            }
            let (sanitized, changed) = sanitize_filename(part);
            if changed {
                any_changed = true;
            }
            sanitized
        })
        .collect();
    (parts.join("/"), any_changed)
}

/// Resolve a relative path against a base directory, ensuring the result
/// stays within the base directory (prevents directory traversal attacks).
pub fn resolve_safe_path(base_dir: &Path, relative: &str) -> Result<PathBuf> {
    let local = to_local_path(relative);
    let joined = base_dir.join(&local);

    // Canonicalize base_dir (must exist)
    let canon_base = base_dir
        .canonicalize()
        .with_context(|| format!("base dir does not exist: {}", base_dir.display()))?;

    // For the target, try to canonicalize. If it doesn't exist yet,
    // canonicalize the longest existing prefix and append the rest.
    let canon_target = if joined.exists() {
        joined.canonicalize()?
    } else {
        // Walk up to find existing ancestor
        let mut existing = joined.clone();
        let mut remainder = Vec::new();
        loop {
            if existing.exists() {
                break;
            }
            if let Some(file_name) = existing.file_name() {
                remainder.push(file_name.to_os_string());
                existing = existing.parent().unwrap_or(&existing).to_path_buf();
            } else {
                break;
            }
        }
        let mut result = existing.canonicalize().unwrap_or(existing);
        for part in remainder.into_iter().rev() {
            result.push(part);
        }
        result
    };

    if !canon_target.starts_with(&canon_base) {
        anyhow::bail!(
            "path escapes base directory: {} is not under {}",
            canon_target.display(),
            canon_base.display()
        );
    }

    Ok(canon_target)
}

/// Compute SHA256 hash of a file.
pub async fn compute_file_sha256(path: &Path) -> Result<[u8; 32]> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let result = hasher.finalize();
    let mut hash = [0u8; 32];
    hash.copy_from_slice(&result);
    Ok(hash)
}

/// Compute SHA256 of data in memory (for streaming computation).
pub struct StreamHasher {
    hasher: Sha256,
}

impl StreamHasher {
    pub fn new() -> Self {
        Self {
            hasher: Sha256::new(),
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        self.hasher.update(data);
    }

    pub fn finalize(self) -> [u8; 32] {
        let result = self.hasher.finalize();
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&result);
        hash
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_path_unix() {
        let path = Path::new("photos/vacation/beach.jpg");
        assert_eq!(normalize_path(path), "photos/vacation/beach.jpg");
    }

    #[test]
    fn test_to_local_path() {
        let local = to_local_path("photos/vacation/beach.jpg");
        let expected = PathBuf::from("photos")
            .join("vacation")
            .join("beach.jpg");
        assert_eq!(local, expected);
    }

    #[test]
    fn test_sanitize_filename_clean() {
        let (result, changed) = sanitize_filename("hello.txt");
        assert_eq!(result, "hello.txt");
        assert!(!changed);
    }

    #[test]
    fn test_sanitize_filename_illegal() {
        let (result, changed) = sanitize_filename("file<name>.txt");
        assert_eq!(result, "file_name_.txt");
        assert!(changed);
    }

    #[test]
    fn test_sanitize_path() {
        let (result, changed) = sanitize_path("dir/file:name.txt");
        assert_eq!(result, "dir/file_name.txt");
        assert!(changed);
    }

    #[test]
    fn test_sanitize_path_clean() {
        let (result, changed) = sanitize_path("photos/vacation/beach.jpg");
        assert_eq!(result, "photos/vacation/beach.jpg");
        assert!(!changed);
    }

    #[test]
    fn test_stream_hasher() {
        let mut h = StreamHasher::new();
        h.update(b"hello ");
        h.update(b"world");
        let hash1 = h.finalize();

        let mut h2 = StreamHasher::new();
        h2.update(b"hello world");
        let hash2 = h2.finalize();

        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_stream_hasher_empty() {
        let h = StreamHasher::new();
        let hash = h.finalize();
        // SHA256 of empty input is well-known
        assert_eq!(hash[0], 0xe3);
        assert_eq!(hash[1], 0xb0);
    }

    #[test]
    fn test_stream_hasher_single_byte() {
        let mut h = StreamHasher::new();
        h.update(&[0x42]);
        let hash = h.finalize();
        // Just check it's deterministic
        let mut h2 = StreamHasher::new();
        h2.update(&[0x42]);
        assert_eq!(hash, h2.finalize());
    }

    #[test]
    fn test_stream_hasher_many_updates() {
        let mut h = StreamHasher::new();
        for i in 0..1000u16 {
            h.update(&i.to_be_bytes());
        }
        let hash1 = h.finalize();

        // Same data in one big chunk
        let mut all_data = Vec::new();
        for i in 0..1000u16 {
            all_data.extend_from_slice(&i.to_be_bytes());
        }
        let mut h2 = StreamHasher::new();
        h2.update(&all_data);
        assert_eq!(hash1, h2.finalize());
    }

    #[test]
    fn test_to_local_path_empty() {
        let local = to_local_path("");
        assert_eq!(local, PathBuf::new());
    }

    #[test]
    fn test_to_local_path_single_component() {
        let local = to_local_path("file.txt");
        assert_eq!(local, PathBuf::from("file.txt"));
    }

    #[test]
    fn test_to_local_path_trailing_slash() {
        let local = to_local_path("dir/subdir/");
        // Trailing slash creates an empty part which is skipped
        let expected = PathBuf::from("dir").join("subdir");
        assert_eq!(local, expected);
    }

    #[test]
    fn test_to_local_path_leading_slash() {
        let local = to_local_path("/dir/file.txt");
        // Leading slash creates an empty part which is skipped
        let expected = PathBuf::from("dir").join("file.txt");
        assert_eq!(local, expected);
    }

    #[test]
    fn test_sanitize_filename_all_illegal() {
        let (result, changed) = sanitize_filename("<>:\"|?*");
        assert_eq!(result, "_______");
        assert!(changed);
    }

    #[test]
    fn test_sanitize_filename_control_chars() {
        let input = format!("file{}name.txt", char::from(0x01));
        let (result, changed) = sanitize_filename(&input);
        assert_eq!(result, "file_name.txt");
        assert!(changed);
    }

    #[test]
    fn test_sanitize_filename_unicode_preserved() {
        let (result, changed) = sanitize_filename("中文文件名.txt");
        assert_eq!(result, "中文文件名.txt");
        assert!(!changed);
    }

    #[test]
    fn test_sanitize_path_deep() {
        let (result, changed) = sanitize_path("a/b/c/d:e/f");
        assert_eq!(result, "a/b/c/d_e/f");
        assert!(changed);
    }

    #[test]
    fn test_sanitize_path_only_slashes() {
        let (result, changed) = sanitize_path("///");
        assert_eq!(result, "///");
        assert!(!changed);
    }

    #[test]
    fn test_normalize_path_already_normalized() {
        let path = Path::new("a/b/c.txt");
        assert_eq!(normalize_path(path), "a/b/c.txt");
    }

    #[tokio::test]
    async fn test_compute_file_sha256() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("test.txt");
        std::fs::write(&file_path, b"hello world").unwrap();

        let hash = compute_file_sha256(&file_path).await.unwrap();

        // SHA256("hello world") is well-known
        // b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9
        assert_eq!(hash[0], 0xb9);
        assert_eq!(hash[1], 0x4d);
    }

    #[tokio::test]
    async fn test_compute_file_sha256_empty() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("empty.bin");
        std::fs::write(&file_path, b"").unwrap();

        let hash = compute_file_sha256(&file_path).await.unwrap();
        assert_eq!(hash[0], 0xe3);
        assert_eq!(hash[1], 0xb0);
    }

    #[tokio::test]
    async fn test_compute_file_sha256_nonexistent() {
        let result = compute_file_sha256(Path::new("/nonexistent/file.bin")).await;
        assert!(result.is_err());
    }
}
