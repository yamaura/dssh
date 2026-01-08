use std::process::Command;

#[cfg(not(unix))]
use anyhow::anyhow;
use anyhow::{Context, Result};
use clap::Parser;

use dssh::client::{ClientCli, run_client};

#[cfg(unix)]
use std::os::unix::process::CommandExt;

#[derive(Parser, Debug)]
#[command(name = "dssh")]
struct SshCli {
    /// Destination passed to ssh and dssh-client
    destination: String,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
    ssh_args: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    // If invoked as `dssh --client ...`, behave like dssh-client.
    let argv: Vec<String> = std::env::args().collect();
    if matches!(argv.get(1).map(String::as_str), Some("--client")) {
        let client_argv = std::iter::once(argv.first().cloned().unwrap_or_else(|| "dssh".into()))
            .chain(argv.into_iter().skip(2))
            .collect::<Vec<_>>();
        let args = ClientCli::parse_from(client_argv);
        return run_client(args).await;
    }

    let args = SshCli::parse();
    run_ssh(args)
}

fn run_ssh(args: SshCli) -> Result<()> {
    // Use self (`dssh --client`) as the ProxyCommand so only this binary needs to be on PATH.
    let exe = std::env::current_exe().context("locate current executable")?;
    let exe = exe
        .canonicalize()
        .unwrap_or(exe)
        .to_string_lossy()
        .into_owned();
    let proxy = format!(
        "ProxyCommand=\"{}\" --client {} dssh-server",
        exe, args.destination
    );

    let mut cmd = Command::new("ssh");
    cmd.arg("-o")
        .arg(proxy)
        .arg(&args.destination)
        .args(&args.ssh_args);

    #[cfg(unix)]
    {
        // Replace the current process; only returns on error.
        return Err(cmd.exec()).context("failed to exec ssh");
    }

    #[cfg(not(unix))]
    {
        let status = cmd.status().context("failed to spawn ssh")?;

        if let Some(code) = status.code() {
            std::process::exit(code);
        }

        Err(anyhow!("ssh terminated by signal"))
    }
}
