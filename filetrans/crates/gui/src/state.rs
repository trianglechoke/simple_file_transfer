use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use filetrans_core::transport::Transport;

/// Shared application state holding the active session transport.
pub struct AppState {
    pub transport: Arc<Mutex<Option<Box<dyn Transport>>>>,
    pub server_addr: Arc<Mutex<String>>,
    /// Background task that listens for file-change events from the server.
    pub watch_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            transport: Arc::new(Mutex::new(None)),
            server_addr: Arc::new(Mutex::new(String::new())),
            watch_handle: Arc::new(Mutex::new(None)),
        }
    }
}
