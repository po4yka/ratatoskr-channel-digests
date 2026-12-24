#![forbid(unsafe_code)]

//! Event-driven channel acquisition and digest execution worker.

use ratatoskr_channel_digests::{Config, Role, SessionMaterial, install_subscriber, run_worker};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(Role::Worker)?;
    install_subscriber(&config)?;
    let provider = config
        .provider
        .as_ref()
        .ok_or("worker provider configuration is absent")?;
    let session = SessionMaterial::load(provider)?;
    if std::env::args().nth(1).as_deref() == Some("check-config") {
        return Ok(());
    }
    Box::pin(run_worker(config, session)).await?;
    Ok(())
}
