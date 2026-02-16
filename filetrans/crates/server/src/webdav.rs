use std::collections::HashMap;
use std::path::Path;
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{info, warn};

use filetrans_core::utils::resolve_safe_path;

/// Handle a WebDAV HTTP request on a raw TcpStream.
pub async fn handle_webdav_request(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    headers: &HashMap<String, String>,
    base_dir: &Path,
    body: &[u8],
) -> Result<()> {
    // Strip leading slash for resolve_safe_path (expects relative paths)
    let rel_path = path.trim_start_matches('/');
    let rel_path = if rel_path.is_empty() { "." } else { rel_path };

    match method {
        "OPTIONS" => handle_options(stream).await,
        "PROPFIND" => handle_propfind(stream, rel_path, headers, base_dir).await,
        "GET" => handle_get(stream, rel_path, base_dir).await,
        "HEAD" => handle_head(stream, rel_path, base_dir).await,
        "PUT" => handle_put(stream, rel_path, headers, base_dir, body).await,
        "DELETE" => handle_delete(stream, rel_path, base_dir).await,
        "MKCOL" => handle_mkcol(stream, rel_path, base_dir).await,
        "MOVE" => handle_move(stream, rel_path, headers, base_dir).await,
        "LOCK" => handle_lock(stream, path).await,
        "UNLOCK" => handle_unlock(stream).await,
        "PROPPATCH" => handle_proppatch(stream, path).await,
        _ => {
            send_response(stream, 405, "Method Not Allowed", &[("Allow", "OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE")], b"Method Not Allowed").await
        }
    }
}

// ── OPTIONS ──────────────────────────────────────────────────────────

async fn handle_options(stream: &mut TcpStream) -> Result<()> {
    send_response(
        stream,
        200,
        "OK",
        &[
            ("DAV", "1, 2"),
            ("Allow", "OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE, LOCK, UNLOCK, PROPPATCH"),
            ("MS-Author-Via", "DAV"),
            ("Content-Length", "0"),
        ],
        b"",
    )
    .await
}

// ── PROPFIND ─────────────────────────────────────────────────────────

async fn handle_propfind(
    stream: &mut TcpStream,
    rel_path: &str,
    headers: &HashMap<String, String>,
    base_dir: &Path,
) -> Result<()> {
    let depth = headers
        .get("depth")
        .map(|s| s.as_str())
        .unwrap_or("1");

    let target = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(_) => {
            return send_response(stream, 404, "Not Found", &[], b"Not Found").await;
        }
    };

    if !target.exists() {
        return send_response(stream, 404, "Not Found", &[], b"Not Found").await;
    }

    let mut responses = String::new();

    // Always include the requested resource itself
    let request_href = if rel_path == "." { "/".to_string() } else { format!("/{}", rel_path) };
    responses.push_str(&propfind_entry(&target, &request_href)?);

    // If depth is "1" and target is a directory, list children
    if depth != "0" && target.is_dir() {
        let mut read_dir = tokio::fs::read_dir(&target).await?;
        while let Some(entry) = read_dir.next_entry().await? {
            let name = entry.file_name().to_string_lossy().to_string();
            let child_href = if request_href == "/" {
                format!("/{}", xml_escape(&name))
            } else {
                format!("{}/{}", request_href.trim_end_matches('/'), xml_escape(&name))
            };
            let child_path = target.join(&name);
            match propfind_entry(&child_path, &child_href) {
                Ok(xml) => responses.push_str(&xml),
                Err(e) => {
                    warn!("propfind entry error for {}: {:?}", name, e);
                }
            }
        }
    }

    let xml_body = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
         <D:multistatus xmlns:D=\"DAV:\">\n\
         {}\
         </D:multistatus>\n",
        responses
    );

    let body_bytes = xml_body.as_bytes();
    send_response(
        stream,
        207,
        "Multi-Status",
        &[
            ("Content-Type", "application/xml; charset=utf-8"),
            ("DAV", "1, 2"),
            ("Cache-Control", "no-cache, no-store, must-revalidate"),
            ("Pragma", "no-cache"),
        ],
        body_bytes,
    )
    .await
}

fn propfind_entry(path: &Path, href: &str) -> Result<String> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("metadata for {}", path.display()))?;

    let is_dir = meta.is_dir();
    let size = if is_dir { 0 } else { meta.len() };
    let modified = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| format_http_date(d.as_secs()))
        .unwrap_or_else(|| "Thu, 01 Jan 1970 00:00:00 GMT".to_string());

    let display_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();

    // Ensure directory hrefs end with /
    let final_href = if is_dir && !href.ends_with('/') {
        format!("{}/", href)
    } else {
        href.to_string()
    };

    let resource_type = if is_dir {
        "<D:resourcetype><D:collection/></D:resourcetype>"
    } else {
        "<D:resourcetype/>"
    };

    let content_type = if is_dir {
        "httpd/unix-directory"
    } else {
        guess_content_type(&display_name)
    };

    Ok(format!(
        "<D:response>\n\
         <D:href>{href}</D:href>\n\
         <D:propstat>\n\
         <D:prop>\n\
         {resource_type}\n\
         <D:getcontentlength>{size}</D:getcontentlength>\n\
         <D:getlastmodified>{modified}</D:getlastmodified>\n\
         <D:displayname>{display_name}</D:displayname>\n\
         <D:getcontenttype>{content_type}</D:getcontenttype>\n\
         <D:supportedlock>\n\
         <D:lockentry>\n\
         <D:lockscope><D:exclusive/></D:lockscope>\n\
         <D:locktype><D:write/></D:locktype>\n\
         </D:lockentry>\n\
         </D:supportedlock>\n\
         </D:prop>\n\
         <D:status>HTTP/1.1 200 OK</D:status>\n\
         </D:propstat>\n\
         </D:response>\n",
        href = xml_escape(&final_href),
        resource_type = resource_type,
        size = size,
        modified = modified,
        display_name = xml_escape(&display_name),
        content_type = content_type,
    ))
}

// ── GET ──────────────────────────────────────────────────────────────

async fn handle_get(stream: &mut TcpStream, rel_path: &str, base_dir: &Path) -> Result<()> {
    let target = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(_) => {
            return send_response(stream, 404, "Not Found", &[], b"Not Found").await;
        }
    };

    if !target.exists() {
        return send_response(stream, 404, "Not Found", &[], b"Not Found").await;
    }

    if target.is_dir() {
        return send_response(stream, 405, "Method Not Allowed", &[], b"Cannot GET a directory").await;
    }

    let meta = tokio::fs::metadata(&target).await?;
    let size = meta.len();
    let content_type = guess_content_type(&target.to_string_lossy());

    // Send headers
    let size_str = size.to_string();
    let header = format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Length: {}\r\n\
         Content-Type: {}\r\n\
         Connection: keep-alive\r\n\
         \r\n",
        size_str, content_type
    );
    stream.write_all(header.as_bytes()).await?;

    // Stream file content
    let mut file = tokio::fs::File::open(&target).await?;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        stream.write_all(&buf[..n]).await?;
    }
    stream.flush().await?;

    info!("WebDAV GET: {} ({} bytes)", target.display(), size);
    Ok(())
}

// ── HEAD ─────────────────────────────────────────────────────────────

async fn handle_head(stream: &mut TcpStream, rel_path: &str, base_dir: &Path) -> Result<()> {
    let target = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(_) => {
            return send_response(stream, 404, "Not Found", &[], b"").await;
        }
    };

    if !target.exists() || target.is_dir() {
        return send_response(stream, 404, "Not Found", &[], b"").await;
    }

    let meta = tokio::fs::metadata(&target).await?;
    let size_str = meta.len().to_string();
    let content_type = guess_content_type(&target.to_string_lossy());

    send_response(
        stream,
        200,
        "OK",
        &[
            ("Content-Length", &size_str),
            ("Content-Type", &content_type),
        ],
        b"",
    )
    .await
}

// ── PUT ──────────────────────────────────────────────────────────────

async fn handle_put(
    stream: &mut TcpStream,
    rel_path: &str,
    headers: &HashMap<String, String>,
    base_dir: &Path,
    body: &[u8],
) -> Result<()> {
    let target = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(e) => {
            warn!("WebDAV PUT path error: {:?}", e);
            return send_response(stream, 403, "Forbidden", &[], b"Forbidden").await;
        }
    };

    // Ensure parent directory exists
    if let Some(parent) = target.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let existed = target.exists();

    // We already have `body` bytes read from the initial request.
    // If content_length > body.len(), we need to read the rest from the stream.
    let mut file_data = body.to_vec();
    if content_length > file_data.len() {
        let remaining = content_length - file_data.len();
        let mut rest = vec![0u8; remaining];
        stream.read_exact(&mut rest).await?;
        file_data.extend_from_slice(&rest);
    }

    tokio::fs::write(&target, &file_data).await?;

    info!("WebDAV PUT: {} ({} bytes)", target.display(), file_data.len());

    if existed {
        send_response(stream, 204, "No Content", &[("Content-Length", "0")], b"").await
    } else {
        send_response(stream, 201, "Created", &[("Content-Length", "0")], b"").await
    }
}

// ── DELETE ───────────────────────────────────────────────────────────

async fn handle_delete(stream: &mut TcpStream, rel_path: &str, base_dir: &Path) -> Result<()> {
    let target = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(_) => {
            return send_response(stream, 404, "Not Found", &[], b"Not Found").await;
        }
    };

    if !target.exists() {
        return send_response(stream, 404, "Not Found", &[], b"Not Found").await;
    }

    if target.is_dir() {
        tokio::fs::remove_dir_all(&target).await?;
        info!("WebDAV DELETE dir: {}", target.display());
    } else {
        tokio::fs::remove_file(&target).await?;
        info!("WebDAV DELETE file: {}", target.display());
    }

    send_response(stream, 204, "No Content", &[("Content-Length", "0")], b"").await
}

// ── MKCOL ────────────────────────────────────────────────────────────

async fn handle_mkcol(stream: &mut TcpStream, rel_path: &str, base_dir: &Path) -> Result<()> {
    let target = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(e) => {
            warn!("WebDAV MKCOL path error: {:?}", e);
            return send_response(stream, 403, "Forbidden", &[], b"Forbidden").await;
        }
    };

    if target.exists() {
        return send_response(stream, 405, "Method Not Allowed", &[], b"Already exists").await;
    }

    tokio::fs::create_dir_all(&target).await?;
    info!("WebDAV MKCOL: {}", target.display());

    send_response(stream, 201, "Created", &[("Content-Length", "0")], b"").await
}

// ── MOVE ─────────────────────────────────────────────────────────────

async fn handle_move(
    stream: &mut TcpStream,
    rel_path: &str,
    headers: &HashMap<String, String>,
    base_dir: &Path,
) -> Result<()> {
    let destination = match headers.get("destination") {
        Some(d) => d,
        None => {
            return send_response(stream, 400, "Bad Request", &[], b"Missing Destination header")
                .await;
        }
    };

    // Parse destination: could be full URL "http://host/path" or just "/path"
    let dest_path = if let Some(idx) = destination.find("://") {
        // Full URL — find the path part after host
        let after_scheme = &destination[idx + 3..];
        match after_scheme.find('/') {
            Some(slash_idx) => &after_scheme[slash_idx..],
            None => "/",
        }
    } else {
        destination.as_str()
    };

    let dest_rel = dest_path.trim_start_matches('/');
    let dest_rel = if dest_rel.is_empty() { "." } else { dest_rel };

    let source = match resolve_safe_path(base_dir, rel_path) {
        Ok(p) => p,
        Err(_) => {
            return send_response(stream, 404, "Not Found", &[], b"Source not found").await;
        }
    };

    let target = match resolve_safe_path(base_dir, dest_rel) {
        Ok(p) => p,
        Err(e) => {
            warn!("WebDAV MOVE destination error: {:?}", e);
            return send_response(stream, 403, "Forbidden", &[], b"Forbidden").await;
        }
    };

    if !source.exists() {
        return send_response(stream, 404, "Not Found", &[], b"Source not found").await;
    }

    let existed = target.exists();

    // Ensure destination parent exists
    if let Some(parent) = target.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    tokio::fs::rename(&source, &target).await?;
    info!(
        "WebDAV MOVE: {} -> {}",
        source.display(),
        target.display()
    );

    if existed {
        send_response(stream, 204, "No Content", &[("Content-Length", "0")], b"").await
    } else {
        send_response(stream, 201, "Created", &[("Content-Length", "0")], b"").await
    }
}

// ── LOCK (stub for Windows Explorer compatibility) ───────────────────

async fn handle_lock(stream: &mut TcpStream, path: &str) -> Result<()> {
    let lock_token = format!("opaquelocktoken:{:x}{:x}",
        std::time::SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos(),
        std::process::id());

    let href = xml_escape(path);
    let xml_body = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
         <D:prop xmlns:D=\"DAV:\">\n\
         <D:lockdiscovery>\n\
         <D:activelock>\n\
         <D:locktype><D:write/></D:locktype>\n\
         <D:lockscope><D:exclusive/></D:lockscope>\n\
         <D:depth>infinity</D:depth>\n\
         <D:owner><D:href>{href}</D:href></D:owner>\n\
         <D:timeout>Second-3600</D:timeout>\n\
         <D:locktoken><D:href>{lock_token}</D:href></D:locktoken>\n\
         <D:lockroot><D:href>{href}</D:href></D:lockroot>\n\
         </D:activelock>\n\
         </D:lockdiscovery>\n\
         </D:prop>\n"
    );

    let lock_token_header = format!("<{}>", lock_token);
    send_response(
        stream,
        200,
        "OK",
        &[
            ("Content-Type", "application/xml; charset=utf-8"),
            ("Lock-Token", &lock_token_header),
        ],
        xml_body.as_bytes(),
    )
    .await
}

// ── UNLOCK (stub) ────────────────────────────────────────────────────

async fn handle_unlock(stream: &mut TcpStream) -> Result<()> {
    send_response(stream, 204, "No Content", &[("Content-Length", "0")], b"").await
}

// ── PROPPATCH (stub) ─────────────────────────────────────────────────

async fn handle_proppatch(stream: &mut TcpStream, path: &str) -> Result<()> {
    let href = xml_escape(path);
    let xml_body = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
         <D:multistatus xmlns:D=\"DAV:\">\n\
         <D:response>\n\
         <D:href>{href}</D:href>\n\
         <D:propstat>\n\
         <D:prop/>\n\
         <D:status>HTTP/1.1 200 OK</D:status>\n\
         </D:propstat>\n\
         </D:response>\n\
         </D:multistatus>\n"
    );

    send_response(
        stream,
        207,
        "Multi-Status",
        &[("Content-Type", "application/xml; charset=utf-8")],
        xml_body.as_bytes(),
    )
    .await
}

// ── Helpers ──────────────────────────────────────────────────────────

async fn send_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> Result<()> {
    let mut header = format!("HTTP/1.1 {} {}\r\n", status, reason);

    // Always include Content-Length unless already specified
    let has_content_length = extra_headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("Content-Length"));
    if !has_content_length {
        header.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }

    // Keep-alive for WebDAV clients (required by Windows WebClient)
    header.push_str("Connection: keep-alive\r\n");

    for (key, value) in extra_headers {
        header.push_str(&format!("{}: {}\r\n", key, value));
    }
    header.push_str("\r\n");

    stream.write_all(header.as_bytes()).await?;
    if !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await?;
    Ok(())
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn format_http_date(unix_secs: u64) -> String {
    // Convert to HTTP-date format: "Thu, 01 Jan 1970 00:00:00 GMT"
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];

    // Simple date calculation from Unix timestamp
    let secs = unix_secs;
    let days = secs / 86400;
    let time_of_day = secs % 86400;
    let hours = time_of_day / 3600;
    let minutes = (time_of_day % 3600) / 60;
    let seconds = time_of_day % 60;

    // Day of week (Jan 1 1970 was Thursday)
    let dow = (days % 7) as usize;

    // Calculate year, month, day
    let (year, month, day) = days_to_ymd(days);

    format!(
        "{}, {:02} {} {} {:02}:{:02}:{:02} GMT",
        DAYS[dow], day, MONTHS[month as usize], year, hours, minutes, seconds
    )
}

fn days_to_ymd(days: u64) -> (u64, u64, u64) {
    // Algorithm to convert days since epoch to year/month/day
    let mut y = 1970;
    let mut remaining = days;

    loop {
        let days_in_year = if is_leap_year(y) { 366 } else { 365 };
        if remaining < days_in_year {
            break;
        }
        remaining -= days_in_year;
        y += 1;
    }

    let leap = is_leap_year(y);
    let month_days: [u64; 12] = [
        31,
        if leap { 29 } else { 28 },
        31, 30, 31, 30, 31, 31, 30, 31, 30, 31,
    ];

    let mut m = 0u64;
    for &md in &month_days {
        if remaining < md {
            break;
        }
        remaining -= md;
        m += 1;
    }

    (y, m, remaining + 1)
}

fn is_leap_year(y: u64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn guess_content_type(name: &str) -> &'static str {
    let lower = name.to_lowercase();
    if lower.ends_with(".txt") || lower.ends_with(".log") {
        "text/plain"
    } else if lower.ends_with(".html") || lower.ends_with(".htm") {
        "text/html"
    } else if lower.ends_with(".css") {
        "text/css"
    } else if lower.ends_with(".js") {
        "application/javascript"
    } else if lower.ends_with(".json") {
        "application/json"
    } else if lower.ends_with(".xml") {
        "application/xml"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".gif") {
        "image/gif"
    } else if lower.ends_with(".pdf") {
        "application/pdf"
    } else if lower.ends_with(".zip") {
        "application/zip"
    } else if lower.ends_with(".mp4") {
        "video/mp4"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else {
        "application/octet-stream"
    }
}
