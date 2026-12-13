//! Test-only primary. One mutex is the serialization boundary shared by both
//! gRPC services. There is deliberately no disk, replication or TTL on receipts.
mod compare;
mod execution;
mod placement;
mod transfers;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use prost_types::Timestamp;
use tokio::sync::{oneshot, watch};
use tonic::{Response, Status};

use crate::{Error, Operation, Result, pb::*, status};

type Rpc<T> = std::result::Result<Response<T>, Status>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Point {
    BeforeCommit,
    AfterCommit,
}

struct Fault {
    point: Point,
    pause: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

pub struct Pause {
    pub entered: oneshot::Receiver<()>,
    pub resume: oneshot::Sender<()>,
}

#[derive(Clone)]
pub struct Stand(Arc<Mutex<Database>>);

impl Stand {
    pub fn new(lease: Duration) -> Self {
        Self(Arc::new(Mutex::new(Database {
            ttl: lease,
            confirmed: watch::channel(true).0,
            resolvable: true,
            ..Default::default()
        })))
    }

    /// Simulate primary failover without proof of a confirmed boundary.
    pub fn set_confirmed(&self, value: bool) {
        self.0.lock().unwrap().confirmed.send_replace(value);
    }

    /// Fail only ResolveCommit to observe the worker's per-object barrier.
    pub fn set_resolvable(&self, value: bool) {
        self.0.lock().unwrap().resolvable = value;
    }

    pub fn expire(&self, id: &str) {
        let mut db = self.0.lock().unwrap();
        if let Some(lease) = db.objects.get_mut(id).and_then(|o| o.lease.as_mut()) {
            lease.lease_until = Some(Timestamp::from(SystemTime::UNIX_EPOCH));
        }
    }

    pub fn fail_next(&self, id: &str, point: Point) {
        self.0
            .lock()
            .unwrap()
            .faults
            .insert(id.to_owned(), Fault { point, pause: None });
    }

    pub fn pause_next(&self, id: &str, point: Point) -> Pause {
        let (notify, entered) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        self.0.lock().unwrap().faults.insert(
            id.to_owned(),
            Fault {
                point,
                pause: Some((notify, wait)),
            },
        );
        Pause { entered, resume }
    }

    fn transaction<T>(&self, f: impl FnOnce(&mut Database) -> Result<T>) -> Rpc<T> {
        let mut db = self.0.lock().unwrap();
        if !*db.confirmed.borrow() {
            return Err(status(Error::Unavailable));
        }
        f(&mut db).map(Response::new).map_err(status)
    }
}

#[derive(Default)]
struct Database {
    ttl: Duration,
    confirmed: watch::Sender<bool>,
    resolvable: bool,
    term: u64,
    packages: HashMap<(String, String), CodePackage>,
    objects: BTreeMap<String, Object>,
    tokens: HashMap<Vec<u8>, Token>,
    transitions: HashSet<String>,
    faults: HashMap<String, Fault>,
}

struct Token {
    owner: Owner,
    request_id: String,
    abandoned: bool,
}

impl Database {
    fn controller(&self, term: u64) -> Result<()> {
        if term == 0 || term != self.term {
            return Err(Error::StaleController);
        }
        Ok(())
    }

    fn committed(&self, id: &str) -> Result<&Object> {
        self.objects
            .get(id)
            .filter(|o| o.created)
            .ok_or(Error::NotFound)
    }

    fn package(&self, kind: &str, version: &str) -> Result<&CodePackage> {
        self.packages
            .get(&(kind.to_owned(), version.to_owned()))
            .ok_or(Error::NotFound)
    }
}

#[derive(Default)]
struct Object {
    code: Option<CodeRef>,
    created: bool,
    kv: BTreeMap<String, JsonValue>,
    receipts: HashMap<String, (Operation, OperationResult)>,
    epoch: u64,
    revision: u64,
    lease: Option<OwnerLease>,
    reservation: Option<CreateReservation>,
    transfer: Option<PlacementTransfer>,
    replaces: Option<String>,
}

impl Object {
    fn phase(&self) -> Option<TransferPhase> {
        self.transfer.as_ref().map(PlacementTransfer::phase)
    }

    fn pending(&self) -> bool {
        matches!(
            self.phase(),
            Some(TransferPhase::Draining | TransferPhase::Activating)
        )
    }

    fn owner(&self) -> Option<&Owner> {
        self.lease.as_ref()?.owner.as_ref()
    }

    fn live(&self) -> bool {
        self.lease
            .as_ref()
            .and_then(|l| l.lease_until)
            .and_then(|t| SystemTime::try_from(t).ok())
            .is_some_and(|t| t > SystemTime::now())
    }

    fn grant(&mut self, id: &str, worker_id: &str, ttl: Duration) -> Result<OwnerLease> {
        self.epoch = self.epoch.checked_add(1).ok_or(Error::Unavailable)?;
        self.revision = 1;
        let owner = Owner {
            object_id: id.to_owned(),
            worker_id: worker_id.to_owned(),
            epoch: self.epoch,
        };
        let lease = OwnerLease {
            owner: Some(owner),
            lease_until: Some(Timestamp::from(SystemTime::now() + ttl)),
        };
        self.lease = Some(lease.clone());
        Ok(lease)
    }

    fn lookup(&self, operation: &Operation) -> Result<Option<OperationResult>> {
        let Some((original, outcome)) = self.receipts.get(operation.ids().1) else {
            return Ok(None);
        };
        if !compare::same(original, operation) {
            return Err(Error::RequestIdConflict);
        }
        Ok(Some(outcome.clone()))
    }
}

impl Stand {
    /// Serve both sides on a single endpoint, as expected by the Go gateway.
    pub async fn serve(
        self,
        listener: tokio::net::TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> std::result::Result<(), tonic::transport::Error> {
        self.server()
            .await
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from(listener).with_nodelay(Some(true)),
                shutdown,
            )
            .await
    }

    /// Run the same HTTP/2 stack without binding a network port.
    pub async fn in_process(self) -> tonic::transport::Channel {
        let (client, incoming) = duplex();
        let server = self.server().await;
        tokio::spawn(server.serve_with_incoming(incoming));
        client
    }

    /// Use the same state and placement services on an existing IPC stream.
    pub async fn server(self) -> tonic::transport::server::Router {
        use crate::FRAME;
        use execution_state_service_server::ExecutionStateServiceServer as Execution;
        use placement_service_server::PlacementServiceServer as Placement;

        let (reporter, health) = tonic_health::server::health_reporter();
        let mut confirmed = self.0.lock().unwrap().confirmed.subscribe();
        // Reflect the same boundary that gates reads, commits and transfers.
        // Set the initial status before accepting connections, even on IPC.
        let report = move |ready: bool| {
            let reporter = reporter.clone();
            async move {
                let status = if ready {
                    tonic_health::ServingStatus::Serving
                } else {
                    tonic_health::ServingStatus::NotServing
                };
                for name in [
                    "",
                    "duro.v1.ExecutionStateService",
                    "duro.v1.PlacementService",
                ] {
                    reporter.set_service_status(name, status).await;
                }
            }
        };
        let initial = *confirmed.borrow_and_update();
        report(initial).await;
        tokio::spawn(async move {
            while confirmed.changed().await.is_ok() {
                let ready = *confirmed.borrow_and_update();
                report(ready).await;
            }
        });
        tonic::transport::Server::builder()
            .add_service(health)
            .add_service(
                Execution::new(self.clone())
                    .max_encoding_message_size(FRAME)
                    .max_decoding_message_size(FRAME),
            )
            .add_service(
                Placement::new(self)
                    .max_encoding_message_size(FRAME)
                    .max_decoding_message_size(FRAME),
            )
    }
}

/// A bounded byte stream per connection. The generated clients still send
/// protobuf messages with real metadata, status details and flow control.
pub fn duplex() -> (
    tonic::transport::Channel,
    tokio_stream::wrappers::ReceiverStream<std::io::Result<tokio::io::DuplexStream>>,
) {
    use hyper_util::rt::TokioIo;
    use tonic::transport::Endpoint;
    let (send, receive) = tokio::sync::mpsc::channel(4);
    let channel = Endpoint::from_static("http://stand")
        .timeout(Duration::from_secs(8))
        .connect_with_connector_lazy(tower::service_fn(move |_| {
            let tx = send.clone();
            async move {
                let (client, server) = tokio::io::duplex(64 << 10);
                tx.send(Ok(server))
                    .await
                    .map_err(|_| std::io::ErrorKind::BrokenPipe)?;
                Ok::<_, std::io::Error>(TokioIo::new(client))
            }
        }));
    (
        channel,
        tokio_stream::wrappers::ReceiverStream::new(receive),
    )
}
