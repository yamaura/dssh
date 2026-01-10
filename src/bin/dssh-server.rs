#![cfg(unix)]

use anyhow::Result;
use std::{
    fs::OpenOptions,
    io::Write,
    net::SocketAddr,
    os::unix::io::AsRawFd,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use iroh::{
    Endpoint,
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler, Router},
};
use iroh_tickets::endpoint::EndpointTicket;
use libc::{SIG_IGN, SIGHUP, setpgid, setsid};
use tokio::{io, net::TcpStream, pin, sync::Notify};

use dssh::{ALPN, init_tracing};

fn main() -> Result<()> {
    init_tracing();

    if std::env::var_os("IROH_SSH_DAEMON").is_some() {
        // Child: detach from controlling terminal and run the server.
        daemonize_self()?;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        return rt.block_on(run_server());
    }

    // Launcher: spawn detached child, read its first line (ticket), print, and exit.
    let mut child = std::process::Command::new(std::env::current_exe()?)
        .env("IROH_SSH_DAEMON", "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .spawn()?;

    let mut line = String::new();
    if let Some(out) = child.stdout.as_mut() {
        use std::io::BufRead;
        let mut reader = std::io::BufReader::new(out);
        reader.read_line(&mut line)?;
    }

    print!("{line}");
    std::io::stdout().flush().ok();
    // Do not wait for child; it keeps running as the daemon.
    Ok(())
}

fn daemonize_self() -> Result<()> {
    // Detach from controlling terminal so the ssh session can end.
    unsafe {
        // Ignore SIGHUP so we stay alive when the parent session ends.
        libc::signal(SIGHUP, SIG_IGN);
        // Create a new session.
        if setsid() == -1 {
            return Err(anyhow::anyhow!(
                "setsid failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        // Ensure we are not in the parent's process group.
        let _ = setpgid(0, 0);
    }
    Ok(())
}

async fn run_server() -> Result<()> {
    let target: SocketAddr = "127.0.0.1:22".parse().expect("valid loopback");
    let first_seen = Arc::new(AtomicBool::new(false));
    let done = Arc::new(Notify::new());

    let endpoint = Endpoint::builder()
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?;

    endpoint.online().await;

    let ticket = EndpointTicket::new(endpoint.addr());
    println!("{ticket}");
    std::io::stdout().flush().ok();
    redirect_stdio_to_null();

    let router = Router::builder(endpoint)
        .accept(
            ALPN.to_vec(),
            Arc::new(SshForwarder {
                target,
                first_seen,
                done: done.clone(),
            }),
        )
        .spawn();

    done.notified().await;
    let _ = router.shutdown().await;
    Ok(())
}

#[derive(Debug, Clone)]
struct SshForwarder {
    target: SocketAddr,
    first_seen: Arc<AtomicBool>,
    done: Arc<Notify>,
}

impl ProtocolHandler for SshForwarder {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        if self.first_seen.swap(true, Ordering::SeqCst) {
            connection.close(1u32.into(), b"first session already in use");
            tracing::warn!("rejecting incoming connection: first session already in use");
            return Ok(());
        }
        let _notify = NotifyOnDrop {
            notify: self.done.clone(),
        };

        let (mut send, mut recv) = connection.accept_bi().await?;
        let tcp = TcpStream::connect(self.target).await?;
        let (mut tcp_r, mut tcp_w) = io::split(tcp);

        {
            #[allow(unused_mut)]
            let mut c2s = tokio::io::copy(&mut recv, &mut tcp_w);
            #[allow(unused_mut)]
            let mut s2c = tokio::io::copy(&mut tcp_r, &mut send);
            pin!(c2s);
            pin!(s2c);

            tokio::select! {
                r = &mut c2s => {
                    if let Err(e) = r {
                        tracing::debug!(%e, "client->ssh ended");
                    }
                }
                r = &mut s2c => {
                    if let Err(e) = r {
                        tracing::debug!(%e, "ssh->client ended");
                    }
                }
                reason = connection.closed() => {
                    tracing::debug!(?reason, "quic connection closed");
                }
            }
        }

        let _ = send.finish();
        Ok(())
    }
}

/// Sends a notification when dropped, used to signal the first session ended.
struct NotifyOnDrop {
    notify: Arc<Notify>,
}

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.notify.notify_one();
    }
}

fn redirect_stdio_to_null() {
    if let Ok(devnull) = OpenOptions::new().read(true).write(true).open("/dev/null") {
        let fd = devnull.as_raw_fd();
        unsafe {
            libc::dup2(fd, libc::STDOUT_FILENO);
            libc::dup2(fd, libc::STDERR_FILENO);
        }
    }
}
