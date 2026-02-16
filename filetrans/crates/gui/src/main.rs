#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod session;
mod state;

use state::AppState;

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(AppState::new())
        .invoke_handler(tauri::generate_handler![
            commands::connect,
            commands::disconnect,
            commands::list_dir,
            commands::upload_files,
            commands::download_file,
            commands::delete_item,
            commands::create_dir,
            commands::rename_item,
            commands::mount_webdav,
            commands::unmount_webdav,
            commands::refresh_explorer,
            commands::open_file_native,
            commands::download_and_open,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
