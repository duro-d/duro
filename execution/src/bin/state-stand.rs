//! Disposable, in-memory development fixture. No data survives a restart.
use duro_state_client::stand::Stand;
use std::time::Duration;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::var("DURO_STAND_LISTEN").unwrap_or_else(|_| "127.0.0.1:7100".into());
    let listener = TcpListener::bind(&addr).await?;
    let ttl = std::env::var("DURO_STAND_LEASE_S")
        .unwrap_or_else(|_| "9".into())
        .parse()?;
    if !(1..=3600).contains(&ttl) {
        return Err("invalid DURO_STAND_LEASE_S".into());
    }
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_target(false)
        .init();
    tracing::warn!(operation="start", address=%listener.local_addr()?, lease_seconds=ttl, durable=false);
    Stand::new(Duration::from_secs(ttl))
        .serve(listener, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
