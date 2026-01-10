use std::time::Duration;

use anyhow::{Result, anyhow};
use clap::Parser;
use iroh::{Endpoint, endpoint::Connection};
use iroh_tickets::endpoint::EndpointTicket;
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::mpsc,
};

use crate::{ALPN, init_tracing, require_direct, spawn_conn_type_logger};

#[derive(Parser, Debug)]
#[command(name = "dssh-client")]
pub struct ClientCli {
    #[arg(short = 't', long = "ticket")]
    pub ticket: Option<String>,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
    pub ssh_args: Vec<String>,
}

pub async fn run_client(args: ClientCli) -> Result<()> {
    init_tracing();

    let ticket = load_ticket(&args).await?;
    let endpoint = Endpoint::bind().await?;

    let addr = ticket.endpoint_addr().clone();
    let conn = endpoint.connect(addr, ALPN).await?;
    let peer = conn.remote_id();

    spawn_conn_type_logger(endpoint.clone(), peer);
    if !require_direct(&endpoint, peer, Duration::from_secs(30)).await {
        return Err(anyhow!("failed to establish direct path within deadline"));
    }

    let shutdown = setup_sighup_handler();
    pipe_stdio(conn, shutdown).await?;

    endpoint.close().await;
    Ok(())
}

async fn load_ticket(args: &ClientCli) -> Result<EndpointTicket> {
    let ticket_str = if let Some(t) = args.ticket.as_ref() {
        t.clone()
    } else if !args.ssh_args.is_empty() {
        fetch_ticket_via_ssh(&args.ssh_args).await?
    } else {
        let mut buf = String::new();
        let mut stdin = io::stdin();
        stdin.read_to_string(&mut buf).await?;
        buf.lines().next().unwrap_or("").trim().to_string()
    };

    if ticket_str.is_empty() {
        return Err(anyhow!("ticket not provided"));
    }

    let ticket: EndpointTicket = ticket_str.parse().map_err(|e| anyhow!("{e:?}"))?;
    Ok(ticket)
}

async fn fetch_ticket_via_ssh(ssh_args: &[String]) -> Result<String> {
    let mut cmd = Command::new("ssh");
    cmd.args(ssh_args);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit());

    let mut child = cmd.spawn()?;
    let mut out = String::new();
    if let Some(mut stdout) = child.stdout.take() {
        stdout.read_to_string(&mut out).await?;
    }
    let _ = child.wait().await?;

    let ticket = out.lines().next().unwrap_or("").trim().to_string();
    if ticket.is_empty() {
        Err(anyhow!("ticket not provided by remote ssh command"))
    } else {
        Ok(ticket)
    }
}

fn setup_sighup_handler() -> mpsc::UnboundedReceiver<()> {
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            if let Ok(mut hup) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            {
                let _ = hup.recv().await;
                let _ = tx.send(());
            }
        }

        #[cfg(not(unix))]
        {
            // Use Ctrl+C as the closest cross-platform equivalent of SIGHUP.
            if tokio::signal::ctrl_c().await.is_ok() {
                let _ = tx.send(());
            }
        }
    });
    rx
}

async fn pipe_stdio(
    connection: Connection,
    mut shutdown: mpsc::UnboundedReceiver<()>,
) -> Result<()> {
    let (mut send, mut recv) = connection.open_bi().await?;

    let mut stdin = io::stdin();
    let mut stdout = io::stdout();

    let (send_tx, mut send_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let res = tokio::io::copy(&mut stdin, &mut send).await;
        let _ = send.finish();
        let _ = send_tx.send(res.map(|_| ()));
    });

    let (recv_tx, mut recv_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let res = tokio::io::copy(&mut recv, &mut stdout).await;
        let _ = stdout.flush().await;
        let _ = recv_tx.send(res.map(|_| ()));
    });

    loop {
        tokio::select! {
            Some(res) = send_rx.recv() => { res?; }
            Some(res) = recv_rx.recv() => { res?; }
            Some(_) = shutdown.recv() => break,
            else => break,
        }
    }

    connection.close(0u32.into(), b"bye!");
    Ok(())
}
