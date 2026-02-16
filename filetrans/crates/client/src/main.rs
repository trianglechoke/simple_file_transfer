use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use indicatif::{ProgressBar, ProgressStyle};
use tracing::info;

use filetrans_core::protocol::{Frame, PROTOCOL_VERSION};
use filetrans_core::receiver::receive_transfer;
use filetrans_core::sender::send_path;
use filetrans_core::transport::{TcpTransport, Transport};

#[derive(Parser, Debug)]
#[command(name = "filetrans-client", about = "FileTrans client - send/receive files")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Send files or directories to the server
    Send {
        /// Server address (host:port)
        #[arg(short, long)]
        addr: String,

        /// Path to file or directory to send
        path: PathBuf,
    },

    /// Receive files from the server
    Recv {
        /// Server address (host:port)
        #[arg(short, long)]
        addr: String,

        /// Directory to save received files
        #[arg(short, long, default_value = "./downloads")]
        dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_timer(tracing_subscriber::fmt::time::uptime())
        .init();

    let args = Args::parse();

    match args.command {
        Command::Send { addr, path } => {
            send_command(&addr, &path).await?;
        }
        Command::Recv { addr, dir } => {
            recv_command(&addr, &dir).await?;
        }
    }

    Ok(())
}

async fn handshake(transport: &mut TcpTransport) -> Result<()> {
    transport
        .send_frame(&Frame::Hello {
            version: PROTOCOL_VERSION,
            capabilities: vec!["tcp".to_string()],
        })
        .await?;

    let ack = transport.recv_frame().await?;
    match ack {
        Frame::HelloAck { version } => {
            if version != PROTOCOL_VERSION {
                anyhow::bail!(
                    "protocol version mismatch: client={}, server={}",
                    PROTOCOL_VERSION,
                    version
                );
            }
            info!("handshake complete (version {})", version);
        }
        Frame::Error { code, message } => {
            anyhow::bail!("server error during handshake (code {}): {}", code, message);
        }
        other => {
            anyhow::bail!("unexpected frame during handshake: {:?}", other);
        }
    }

    Ok(())
}

async fn send_command(addr: &str, path: &PathBuf) -> Result<()> {
    // Validate path exists
    if !path.exists() {
        anyhow::bail!("path does not exist: {}", path.display());
    }

    info!("connecting to {}...", addr);
    let mut transport = TcpTransport::connect(addr)
        .await
        .with_context(|| format!("failed to connect to {}", addr))?;

    handshake(&mut transport).await?;

    // Create progress bar
    let pb = ProgressBar::new(0);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.green} [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({eta})")
            .unwrap()
            .progress_chars("#>-"),
    );

    let progress_cb = Box::new(move |bytes_sent: u64, _total: u64| {
        if pb.length().unwrap_or(0) == 0 {
            // Will be set once we know the total from the first progress update
            pb.set_length(bytes_sent.max(1));
        }
        pb.set_position(bytes_sent);
    });

    send_path(&mut transport, path, Some(progress_cb)).await?;

    transport.close().await?;
    info!("transfer complete!");
    Ok(())
}

async fn recv_command(addr: &str, dir: &PathBuf) -> Result<()> {
    info!("connecting to {}...", addr);
    let mut transport = TcpTransport::connect(addr)
        .await
        .with_context(|| format!("failed to connect to {}", addr))?;

    handshake(&mut transport).await?;

    // Create progress bar
    let pb = ProgressBar::new(0);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.green} [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({eta}) {msg}")
            .unwrap()
            .progress_chars("#>-"),
    );

    let progress_cb = Box::new(move |files_done: u64, total_files: u64, bytes_done: u64, total_bytes: u64| {
        pb.set_length(total_bytes);
        pb.set_position(bytes_done);
        pb.set_message(format!("{}/{} files", files_done, total_files));
    });

    receive_transfer(&mut transport, dir, Some(progress_cb)).await?;

    transport.close().await?;
    info!("receive complete!");
    Ok(())
}
