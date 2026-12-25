#![forbid(unsafe_code)]

//! Event-driven channel acquisition and digest execution worker.

use ratatoskr_channel_digests::{
    Config, Role, SessionMaterial, install_subscriber, run_login, run_worker,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(Role::Worker)?;
    let provider = config
        .provider
        .as_ref()
        .ok_or("worker provider configuration is absent")?;
    let command = std::env::args().nth(1);
    if command.as_deref() == Some("login") {
        // Before the log subscriber and the session: login writes no log, and it makes the session.
        let code = match Box::pin(run_login(provider)).await {
            Ok(()) => 0,
            Err(error) => {
                eprintln!("login: {error}");
                1
            }
        };
        // An interrupted question still waits for the terminal, so the runtime would not end.
        std::process::exit(code);
    }
    install_subscriber(&config)?;
    let session = SessionMaterial::load(provider).map_err(|error| error.to_string())?;
    if command.as_deref() == Some("check-config") {
        return Ok(());
    }
    Box::pin(run_worker(config, session)).await?;
    Ok(())
}
