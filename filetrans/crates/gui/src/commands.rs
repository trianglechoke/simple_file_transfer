use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, State};

#[cfg(target_os = "windows")]
use std::process::Command;

use futures_util::StreamExt;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;

// ── Win32 Shell APIs ────────────────────────────────────────────────
#[cfg(target_os = "windows")]
mod shell {
    #[link(name = "shell32")]
    extern "system" {
        pub fn SHChangeNotify(
            wEventId: i32,
            uFlags: u32,
            dwItem1: *const u16,
            dwItem2: *const core::ffi::c_void,
        );
        pub fn ShellExecuteW(
            hwnd: *const core::ffi::c_void,
            lpOperation: *const u16,
            lpFile: *const u16,
            lpParameters: *const u16,
            lpDirectory: *const u16,
            nShowCmd: i32,
        ) -> isize;
    }

    pub const SHCNE_UPDATEDIR: i32 = 0x0000_1000;
    pub const SHCNF_PATHW: u32 = 0x0005;
    pub const SW_SHOWNORMAL: i32 = 1;

    /// Open a file with the system default application using ShellExecuteW.
    pub fn shell_open(path: &str) -> Result<(), String> {
        let open: Vec<u16> = "open".encode_utf16().chain(std::iter::once(0)).collect();
        let file: Vec<u16> = path.encode_utf16().chain(std::iter::once(0)).collect();
        let ret = unsafe {
            ShellExecuteW(
                std::ptr::null(),
                open.as_ptr(),
                file.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                SW_SHOWNORMAL,
            )
        };
        // ShellExecuteW returns > 32 on success
        if ret as usize > 32 {
            Ok(())
        } else {
            Err(format!("ShellExecuteW failed (code {})", ret))
        }
    }
}

/// Decode bytes from a Windows command output.
/// Windows CJK locales use legacy encodings (e.g. GBK / CP936) for console
/// output, so raw bytes are NOT valid UTF-8. We try UTF-8 first; if that
/// fails we fall back to GBK, then to lossy UTF-8 as a last resort.
#[cfg(target_os = "windows")]
fn decode_windows_output(bytes: &[u8]) -> String {
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.to_string();
    }
    let (cow, _, had_errors) = encoding_rs::GBK.decode(bytes);
    if !had_errors {
        return cow.into_owned();
    }
    String::from_utf8_lossy(bytes).into_owned()
}

use crate::session;
use crate::state::AppState;

/// Directory entry returned to the frontend.
#[derive(Serialize, Deserialize, Clone)]
pub struct JsDirEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub modified: u64,
}

/// Progress event payload.
#[derive(Clone, Serialize)]
pub struct TransferProgress {
    pub file_name: String,
    pub bytes_sent: u64,
    pub total_bytes: u64,
}

#[tauri::command]
pub async fn connect(
    addr: String,
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<String, String> {
    // Disconnect existing session if any
    stop_watch_task(&state).await;
    {
        let mut guard = state.transport.lock().await;
        if let Some(ref mut t) = *guard {
            let _ = session::disconnect(&mut **t).await;
        }
        *guard = None;
    }

    let transport = session::connect(&addr).await.map_err(|e| e.to_string())?;

    {
        let mut guard = state.transport.lock().await;
        *guard = Some(transport);
    }
    {
        let mut addr_guard = state.server_addr.lock().await;
        *addr_guard = addr.clone();
    }

    // Start background watch task for file-change notifications
    start_watch_task(&addr, app.clone(), &state).await;

    Ok(format!("Connected to {}", addr))
}

#[tauri::command]
pub async fn disconnect(state: State<'_, AppState>) -> Result<String, String> {
    stop_watch_task(&state).await;
    let mut guard = state.transport.lock().await;
    if let Some(ref mut t) = *guard {
        session::disconnect(&mut **t).await.map_err(|e| e.to_string())?;
    }
    *guard = None;
    Ok("Disconnected".to_string())
}

/// Start a background task that connects to ws://{addr}/watch and emits
/// `file-changed` Tauri events when the server detects file system changes.
async fn start_watch_task(addr: &str, app: AppHandle, state: &State<'_, AppState>) {
    let addr = addr.to_string();
    let handle = tokio::spawn(async move {
        // Try connecting to the /watch WebSocket endpoint
        let url = format!("ws://{}/watch", addr);
        let tcp = match TcpStream::connect(&addr).await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!("watch: failed to connect to {}: {}", addr, e);
                return;
            }
        };
        let (ws, _) = match tokio_tungstenite::client_async(&url, tcp).await {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!("watch: WebSocket handshake failed for {}: {}", url, e);
                return;
            }
        };

        tracing::info!("watch: connected to {}", url);

        let (_sink, mut stream) = ws.split();
        loop {
            match stream.next().await {
                Some(Ok(Message::Text(_json))) => {
                    let _ = app.emit("file-changed", ());
                }
                Some(Ok(Message::Close(_))) | None => break,
                Some(Err(e)) => {
                    tracing::warn!("watch: WebSocket error: {}", e);
                    break;
                }
                _ => continue,
            }
        }

        tracing::info!("watch: disconnected from {}", url);
    });

    let mut wh = state.watch_handle.lock().await;
    *wh = Some(handle);
}

/// Stop the background watch task if running.
async fn stop_watch_task(state: &State<'_, AppState>) {
    let mut wh = state.watch_handle.lock().await;
    if let Some(handle) = wh.take() {
        handle.abort();
    }
}

#[tauri::command]
pub async fn list_dir(path: String, state: State<'_, AppState>) -> Result<Vec<JsDirEntry>, String> {
    let mut guard = state.transport.lock().await;
    let transport = guard.as_mut().ok_or("Not connected")?;

    let entries = session::list_dir(&mut **transport, &path)
        .await
        .map_err(|e| e.to_string())?;

    Ok(entries
        .into_iter()
        .map(|e| JsDirEntry {
            name: e.name,
            is_dir: e.is_dir,
            size: e.size,
            modified: e.modified,
        })
        .collect())
}

#[tauri::command]
pub async fn upload_files(
    local_paths: Vec<String>,
    remote_dir: String,
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let mut guard = state.transport.lock().await;
    let transport = guard.as_mut().ok_or("Not connected")?;

    let app_clone = app.clone();
    let (files, bytes) = session::upload_files(
        &mut **transport,
        &local_paths,
        &remote_dir,
        move |file_name, bytes_sent, total_bytes| {
            let _ = app_clone.emit(
                "transfer-progress",
                TransferProgress {
                    file_name: file_name.to_string(),
                    bytes_sent,
                    total_bytes,
                },
            );
        },
    )
    .await
    .map_err(|e| e.to_string())?;

    Ok(format!("Uploaded {} files ({} bytes)", files, bytes))
}

#[tauri::command]
pub async fn download_file(
    remote_path: String,
    local_dir: String,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let mut guard = state.transport.lock().await;
    let transport = guard.as_mut().ok_or("Not connected")?;

    let bytes = session::download_file(&mut **transport, &remote_path, &local_dir)
        .await
        .map_err(|e| e.to_string())?;

    Ok(format!("Downloaded {} bytes", bytes))
}

#[tauri::command]
pub async fn delete_item(path: String, state: State<'_, AppState>) -> Result<String, String> {
    let mut guard = state.transport.lock().await;
    let transport = guard.as_mut().ok_or("Not connected")?;

    session::delete_item(&mut **transport, &path)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn create_dir(path: String, state: State<'_, AppState>) -> Result<String, String> {
    let mut guard = state.transport.lock().await;
    let transport = guard.as_mut().ok_or("Not connected")?;

    session::create_dir(&mut **transport, &path)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn rename_item(
    old_path: String,
    new_path: String,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let mut guard = state.transport.lock().await;
    let transport = guard.as_mut().ok_or("Not connected")?;

    session::rename_item(&mut **transport, &old_path, &new_path)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn mount_webdav(
    drive_letter: String,
    state: State<'_, AppState>,
) -> Result<String, String> {
    #[cfg(not(target_os = "windows"))]
    {
        let _ = (drive_letter, state);
        return Err("Mount drive is only supported on Windows".to_string());
    }

    #[cfg(target_os = "windows")]
    {
        let addr = state.server_addr.lock().await.clone();
        if addr.is_empty() {
            return Err("Not connected to any server".to_string());
        }

        let letter = drive_letter
            .trim()
            .chars()
            .next()
            .ok_or("Invalid drive letter")?
            .to_ascii_uppercase();
        if !letter.is_ascii_uppercase() {
            return Err("Drive letter must be A-Z".to_string());
        }

        // Step 1: Run elevated PowerShell to configure WebClient service
        let admin_script = format!(
            "Start-Service WebClient; \
             Set-ItemProperty -Path HKLM:\\\\SYSTEM\\\\CurrentControlSet\\\\Services\\\\WebClient\\\\Parameters \
                 -Name BasicAuthLevel -Value 2 -Type DWord; \
             Set-ItemProperty -Path HKLM:\\\\SYSTEM\\\\CurrentControlSet\\\\Services\\\\WebClient\\\\Parameters \
                 -Name FileSizeLimitInBytes -Value 4294967295 -Type DWord; \
             Restart-Service WebClient"
        );

        let ps_output = Command::new("powershell")
            .args([
                "-Command",
                &format!(
                    "Start-Process powershell -Verb RunAs -Wait -ArgumentList '-Command', '{}'",
                    admin_script
                ),
            ])
            .output()
            .map_err(|e| format!("Failed to run PowerShell: {}", e))?;

        if !ps_output.status.success() {
            let stderr = decode_windows_output(&ps_output.stderr);
            // UAC cancellation is not fatal — WebClient may already be configured
            if !stderr.is_empty() {
                eprintln!("Admin PowerShell warning: {}", stderr);
            }
        }

        // Step 2: Mount with net use
        let url = format!("http://{}/", addr);
        let mount_output = Command::new("net")
            .args(["use", &format!("{}:", letter), &url, "/persistent:no"])
            .output()
            .map_err(|e| format!("Failed to run net use: {}", e))?;

        if mount_output.status.success() {
            // Step 3: Set drive label via registry (MountPoints2\_LabelFromReg)
            // Detect UI language: "秘塔回响" for Chinese, "MetaEcho" otherwise
            let unc_key = format!(
                "##{}#DavWWWRoot",
                addr.replace(':', "@")
            );
            let label_script = format!(
                "$culture = (Get-UICulture).Name; \
                 $label = if ($culture -like 'zh-*') {{ '\u{79D8}\u{5854}\u{56DE}\u{54CD}' }} else {{ 'MetaEcho' }}; \
                 $regPath = 'HKCU:\\Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\MountPoints2\\{unc}'; \
                 if (-not (Test-Path $regPath)) {{ New-Item -Path $regPath -Force | Out-Null }}; \
                 New-ItemProperty -Path $regPath -Name '_LabelFromReg' -Value $label -PropertyType String -Force | Out-Null",
                unc = unc_key,
            );
            let _ = Command::new("powershell")
                .args(["-NoProfile", "-Command", &label_script])
                .output();

            Ok(format!("Mounted {}:\\ -> {}", letter, url))
        } else {
            let stderr = decode_windows_output(&mount_output.stderr);
            let stdout = decode_windows_output(&mount_output.stdout);
            Err(format!("{} {}", stdout.trim(), stderr.trim()).trim().to_string())
        }
    }
}

#[tauri::command]
pub async fn unmount_webdav(drive_letter: String) -> Result<String, String> {
    #[cfg(not(target_os = "windows"))]
    {
        let _ = drive_letter;
        return Err("Unmount drive is only supported on Windows".to_string());
    }

    #[cfg(target_os = "windows")]
    {
        let letter = drive_letter
            .trim()
            .chars()
            .next()
            .ok_or("Invalid drive letter")?
            .to_ascii_uppercase();

        let output = Command::new("net")
            .args(["use", &format!("{}:", letter), "/delete", "/y"])
            .output()
            .map_err(|e| format!("Failed to run net use: {}", e))?;

        if output.status.success() {
            Ok(format!("Unmounted {}:\\", letter))
        } else {
            let stderr = decode_windows_output(&output.stderr);
            let stdout = decode_windows_output(&output.stdout);
            Err(format!("{} {}", stdout.trim(), stderr.trim()).trim().to_string())
        }
    }
}

/// Notify Windows Explorer that a mounted drive's contents have changed.
/// This forces Explorer to refresh directory listings for the given drive letter.
#[tauri::command]
pub async fn refresh_explorer(drive_letter: String) -> Result<(), String> {
    #[cfg(not(target_os = "windows"))]
    {
        let _ = drive_letter;
        return Ok(());
    }

    #[cfg(target_os = "windows")]
    {
        let letter = drive_letter
            .trim()
            .chars()
            .next()
            .ok_or("Invalid drive letter")?
            .to_ascii_uppercase();
        if !letter.is_ascii_uppercase() {
            return Err("Drive letter must be A-Z".to_string());
        }

        let path_str = format!("{}:\\", letter);
        let path_wide: Vec<u16> = path_str
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();

        unsafe {
            shell::SHChangeNotify(
                shell::SHCNE_UPDATEDIR,
                shell::SHCNF_PATHW,
                path_wide.as_ptr(),
                std::ptr::null(),
            );
        }

        Ok(())
    }
}

/// Open a local file path with the system default application (ShellExecuteW).
/// Used when a WebDAV drive is mounted: the file is opened directly via the mount path.
#[tauri::command]
pub async fn open_file_native(path: String) -> Result<(), String> {
    #[cfg(not(target_os = "windows"))]
    {
        let _ = path;
        return Err("open_file_native is only supported on Windows".to_string());
    }

    #[cfg(target_os = "windows")]
    {
        shell::shell_open(&path)
    }
}

/// Download a remote file to a temp directory and open it with the default app.
/// Used when no WebDAV drive is mounted: must download first, then open.
#[tauri::command]
pub async fn download_and_open(
    remote_path: String,
    file_name: String,
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let temp_dir = std::env::temp_dir().join("FileTrans");
    tokio::fs::create_dir_all(&temp_dir)
        .await
        .map_err(|e| format!("Failed to create temp dir: {}", e))?;

    let local_dir = temp_dir.to_string_lossy().to_string();

    // Emit initial progress
    let _ = app.emit(
        "transfer-progress",
        TransferProgress {
            file_name: file_name.clone(),
            bytes_sent: 0,
            total_bytes: 1,
        },
    );

    let bytes = {
        let mut guard = state.transport.lock().await;
        let transport = guard.as_mut().ok_or("Not connected")?;
        session::download_file(&mut **transport, &remote_path, &local_dir)
            .await
            .map_err(|e| e.to_string())?
    };

    // Emit completion
    let _ = app.emit(
        "transfer-progress",
        TransferProgress {
            file_name: file_name.clone(),
            bytes_sent: bytes,
            total_bytes: bytes,
        },
    );

    // Open with system default app
    let local_path = temp_dir.join(&file_name);
    let path_str = local_path.to_string_lossy().to_string();

    #[cfg(target_os = "windows")]
    shell::shell_open(&path_str)?;

    #[cfg(not(target_os = "windows"))]
    return Err("open is only supported on Windows".to_string());

    Ok(format!("Opened {} ({} bytes)", file_name, bytes))
}
