use anyhow::Result;
use clap::Parser;

use dssh::client::{ClientCli, run_client};

#[tokio::main]
async fn main() -> Result<()> {
    let args = ClientCli::parse();
    run_client(args).await
}
