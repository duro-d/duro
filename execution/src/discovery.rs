//! The registry advertises a process, never an object grant.
use std::time::{Duration, Instant};

use duro_worker::Worker;
use etcd_client::{
    Client, Compare, CompareOp, LeaseKeepAliveStream, LeaseKeeper, PutOptions, Txn, TxnOp,
};
use tokio::time::{MissedTickBehavior, timeout};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

const PROBE: Duration = Duration::from_secs(1);

struct Registration {
    client: Client,
    id: i64,
    keeper: LeaseKeeper,
    stream: LeaseKeepAliveStream,
}

impl Registration {
    async fn acquire(endpoints: &[String], worker: &str, address: &str) -> Option<Self> {
        let mut client = Client::connect(endpoints, None).await.ok()?;
        let id = client.lease_grant(6, None).await.ok()?.id();
        let key = format!("/duro/workers/{worker}");
        let txn = Txn::new()
            .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
            .and_then([TxnOp::put(
                key,
                address,
                Some(PutOptions::new().with_lease(id)),
            )]);
        if !client.txn(txn).await.ok()?.succeeded() {
            let _ = client.lease_revoke(id).await;
            return None;
        }
        let (keeper, stream) = client.lease_keep_alive(id).await.ok()?;
        Some(Self {
            client,
            id,
            keeper,
            stream,
        })
    }

    async fn renew(&mut self) -> bool {
        if self.keeper.keep_alive().await.is_err() {
            return false;
        }
        matches!(self.stream.message().await, Ok(Some(response))
            if response.id() == self.id && response.ttl() > 0)
    }

    async fn revoke(mut self) {
        let _ = timeout(PROBE, self.client.lease_revoke(self.id)).await;
    }
}

pub async fn supervise(
    worker: Worker,
    state: Channel,
    endpoints: Vec<String>,
    address: String,
    stop: CancellationToken,
) {
    let mut entry: Option<Registration> = None;
    let mut tick = tokio::time::interval(PROBE);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tick.tick() => {}
        }
        let storage = duro_state_client::healthy(state.clone(), Instant::now() + PROBE).await;
        if let Some(registration) = entry.as_mut() {
            if !matches!(timeout(PROBE, registration.renew()).await, Ok(true)) {
                worker.set_ready(false);
                entry.take().unwrap().revoke().await;
            }
        } else if storage && !endpoints.is_empty() {
            entry = timeout(
                2 * PROBE,
                Registration::acquire(&endpoints, worker.id(), &address),
            )
            .await
            .ok()
            .flatten();
        }
        if stop.is_cancelled() {
            break;
        }
        let registry = endpoints.is_empty() || entry.is_some();
        let ready = storage && registry;
        let changed = worker.ready() != ready;
        worker.set_ready(ready);
        if changed || !ready {
            tracing::info!(
                operation = "readiness",
                worker_id = worker.id(),
                storage,
                registry,
                ready
            );
        }
    }
    worker.set_ready(false);
    if let Some(registration) = entry {
        registration.revoke().await;
    }
}
