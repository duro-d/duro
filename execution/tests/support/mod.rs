pub mod process;
use std::time::{Duration, Instant};

use duro_state_client::{Error, Result, classify, pb::*, stand::Stand};
use duro_worker::{Config, Worker};
use operation_result::Outcome;
use placement_service_client::PlacementServiceClient;
use reserve_create_response::Outcome as Reserve;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tonic::transport::{Channel, Endpoint};
use worker_service_client::WorkerServiceClient;

pub type Rpc = WorkerServiceClient<Channel>;
pub type Storage = PlacementServiceClient<Channel>;

pub fn json(s: &str) -> JsonValue {
    JsonValue {
        utf8: s.as_bytes().to_vec(),
    }
}
pub fn ok(s: &str) -> Outcome {
    Outcome::Result(json(s))
}

pub fn package(kind: &str, source: &str, methods: &[&str]) -> CodePackage {
    CodePackage {
        manifest: Some(CodeManifest {
            code: Some(CodeRef {
                r#type: kind.into(),
                version: "1".into(),
                sha256: Sha256::digest(source).to_vec(),
            }),
            format: "esm".into(),
            runtime: "javascript-v8".into(),
            methods: methods.iter().map(|name| name.to_string()).collect(),
        }),
        bundle: source.as_bytes().to_vec(),
    }
}

pub fn quota() -> CodePackage {
    package(
        "Quota",
        include_str!("../../../routing/e2e/fixtures/quota.js"),
        &["spend", "getRemaining"],
    )
}

pub fn auction() -> CodePackage {
    package(
        "Auction",
        include_str!("../../../routing/e2e/fixtures/auction.js"),
        &["bid", "close", "getSummary"],
    )
}

pub fn use_duplex() -> bool {
    std::env::var("DURO_TEST_TRANSPORT").as_deref() == Ok("duplex")
}

async fn listener() -> (TcpListener, Endpoint) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (
        listener,
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(8)),
    )
}

#[derive(Clone)]
pub struct Node {
    pub worker: Worker,
    pub channel: Channel,
    pub rpc: Rpc,
}

impl Node {
    pub async fn new(state: Channel, config: Config) -> Self {
        let worker = Worker::new(state, config).unwrap();
        let channel = if use_duplex() {
            let (client, incoming) = duro_state_client::stand::duplex();
            tokio::spawn(
                worker
                    .clone()
                    .serve_incoming(incoming, std::future::pending()),
            );
            client
        } else {
            let (socket, endpoint) = listener().await;
            tokio::spawn(worker.clone().serve(socket, std::future::pending()));
            endpoint.connect().await.unwrap()
        };
        Self {
            worker,
            rpc: Rpc::new(channel.clone()),
            channel,
        }
    }

    pub fn id(&self) -> String {
        self.worker.id().to_owned()
    }

    pub async fn poll(&self) -> PollWorkerResponse {
        self.rpc
            .clone()
            .poll_worker(PollWorkerRequest {
                worker_id: self.id(),
            })
            .await
            .unwrap()
            .into_inner()
    }

    pub async fn activate(&self, owner: &Owner, transition: Option<&str>) -> Result<()> {
        let transition_id = transition.map(str::to_string);
        let activated = self
            .rpc
            .clone()
            .activate_object(ActivateObjectRequest {
                owner: Some(owner.clone()),
                transition_id: transition_id.clone(),
            })
            .await
            .map_err(|s| classify(&s))?
            .into_inner();
        assert_eq!(activated.owner.as_ref(), Some(owner));
        assert_eq!(activated.transition_id, transition_id);
        Ok(())
    }

    pub async fn confirm(&self, owners: &[Owner]) -> Result<Vec<Owner>> {
        let r = self
            .rpc
            .clone()
            .confirm_assignments(ConfirmAssignmentsRequest {
                worker_id: self.id(),
                assignments: owners.to_vec(),
            })
            .await
            .map_err(|s| classify(&s))?
            .into_inner();
        assert_eq!(r.worker_id, self.id());
        Ok(r.confirmed)
    }

    pub async fn create(&self, r: &CreateObjectRequest) -> Result<Outcome> {
        let response = self
            .rpc
            .clone()
            .create_object(r.clone())
            .await
            .map_err(|s| classify(&s))?
            .into_inner();
        assert_eq!(response.owner, r.owner);
        Ok(response.outcome.unwrap().outcome.unwrap())
    }

    pub async fn invoke(&self, o: &Owner, id: &str, method: &str, data: &str) -> Result<Outcome> {
        let response = self
            .rpc
            .clone()
            .invoke_object(invoke(o, id, method, data))
            .await
            .map_err(|s| classify(&s))?
            .into_inner();
        assert_eq!(response.owner.as_ref(), Some(o));
        Ok(response.outcome.unwrap().outcome.unwrap())
    }

    pub async fn spend(&self, o: &Owner, id: &str, n: usize) -> Result<Outcome> {
        self.invoke(o, id, "spend", &format!(r#"{{"amount":{n}}}"#))
            .await
    }

    pub async fn drain(&self, owner: &Owner, id: &str) -> Result<DrainPhase> {
        let r = self
            .rpc
            .clone()
            .drain_object(DrainObjectRequest {
                source: Some(owner.clone()),
                transition_id: id.into(),
            })
            .await
            .map_err(|s| classify(&s))?
            .into_inner();
        assert_eq!(r.source.as_ref(), Some(owner));
        assert_eq!(r.transition_id, id);
        Ok(r.phase())
    }
}

pub fn invoke(o: &Owner, id: &str, method: &str, data: &str) -> InvokeObjectRequest {
    InvokeObjectRequest {
        owner: Some(o.clone()),
        operation: Some(InvokeOperation {
            object_id: o.object_id.clone(),
            request_id: id.into(),
            method: method.into(),
            argument: Some(json(data)),
        }),
    }
}

pub async fn until(mut condition: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(Instant::now() < end, "condition not met");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub struct Lab {
    pub address: String,
    pub stand: Stand,
    pub state: Channel,
    pub store: Storage,
    pub node: Node,
}

impl Lab {
    pub async fn new(config: Config) -> Self {
        let stand = Stand::new(Duration::from_secs(600));
        let (state, address) = if use_duplex() {
            (stand.clone().in_process().await, String::new())
        } else {
            let (socket, endpoint) = listener().await;
            tokio::spawn(stand.clone().serve(socket, std::future::pending()));
            (
                endpoint.connect().await.unwrap(),
                endpoint.uri().to_string(),
            )
        };
        let mut store = Storage::new(state.clone());
        store
            .register_controller_term(RegisterControllerTermRequest { controller_term: 1 })
            .await
            .unwrap();
        let node = Node::new(state.clone(), config).await;
        Self {
            stand,
            address,
            state,
            store,
            node,
        }
    }

    pub async fn register(&self, pkg: CodePackage) -> Result<CodeRef> {
        let validated = self
            .node
            .rpc
            .clone()
            .validate_code(ValidateCodeRequest {
                code_package: Some(pkg.clone()),
            })
            .await
            .map_err(|s| classify(&s))?
            .into_inner()
            .validated
            .unwrap();
        assert_eq!(
            pkg.manifest.as_ref().unwrap().code.as_ref(),
            Some(&validated)
        );
        let code = self
            .store
            .clone()
            .register_type(RegisterTypeRequest { code: Some(pkg) })
            .await
            .map_err(|s| classify(&s))?
            .into_inner()
            .code
            .unwrap();
        assert_eq!(validated, code);
        Ok(code)
    }

    pub async fn reserve(
        &self,
        kind: &str,
        id: &str,
        request: &str,
        input: &str,
    ) -> CreateObjectRequest {
        let op = CreateOperation {
            r#type: kind.into(),
            version: "1".into(),
            object_id: id.into(),
            request_id: request.into(),
            input: Some(json(input)),
        };
        let res = self
            .store
            .clone()
            .reserve_create(ReserveCreateRequest {
                controller_term: 1,
                operation: Some(op),
                target_worker_id: self.node.id(),
                reservation_token: format!("{id}/{request}").into_bytes(),
            })
            .await
            .unwrap()
            .into_inner();
        let Some(Reserve::Reservation(r)) = res.outcome else {
            panic!("expected a reservation")
        };
        let owner = r.lease.unwrap().owner.unwrap();
        assert_eq!(owner.worker_id, self.node.id());
        self.node.activate(&owner, None).await.unwrap();
        CreateObjectRequest {
            owner: Some(owner),
            operation: r.operation,
            reservation_token: r.reservation_token,
        }
    }

    pub async fn create(&self, kind: &str, id: &str, input: &str) -> Owner {
        let r = self.reserve(kind, id, "init", input).await;
        assert_eq!(self.node.create(&r).await, Ok(ok("null")));
        r.owner.unwrap()
    }

    pub async fn create_quota(&self, id: &str) -> Owner {
        self.register(quota()).await.unwrap();
        self.create("Quota", id, r#"{"limit":10}"#).await
    }

    pub async fn read(&self, id: &str, key: &str) -> Result<Vec<u8>> {
        let response = self
            .store
            .clone()
            .read_object(ReadObjectRequest {
                object_id: id.into(),
            })
            .await
            .map_err(|s| classify(&s))?
            .into_inner();
        response
            .kv
            .get(key)
            .map(|v| v.utf8.clone())
            .ok_or(Error::NotFound)
    }

    pub async fn remaining(&self, id: &str) -> usize {
        serde_json::from_slice(&self.read(id, "remaining").await.unwrap()).unwrap()
    }

    pub async fn begin(&self, owner: &Owner, target: &Node, id: &str) {
        let t = self
            .store
            .clone()
            .begin_transfer(BeginTransferRequest {
                controller_term: 1,
                object_id: owner.object_id.clone(),
                source: Some(owner.clone()),
                target_worker_id: target.id(),
                transition_id: id.into(),
                replaces_transition_id: None,
            })
            .await
            .unwrap()
            .into_inner()
            .transfer
            .unwrap();
        assert_eq!(t.phase(), TransferPhase::Draining);
    }

    pub async fn fence(&self, owner: &Owner, id: &str, expired: bool) -> Owner {
        use fence_transfer_request::Authority;
        let t = self
            .store
            .clone()
            .fence_transfer(FenceTransferRequest {
                controller_term: 1,
                source: Some(owner.clone()),
                transition_id: id.into(),
                authority: Some(if expired {
                    Authority::RequireExpiredLease(())
                } else {
                    Authority::DrainAcknowledged(())
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .transfer
            .unwrap();
        assert_eq!(t.phase(), TransferPhase::Activating);
        let next = t.target.unwrap().owner.unwrap();
        assert!(next.epoch > owner.epoch);
        next
    }

    pub async fn finish(&self, next: &Owner, id: &str) {
        self.store
            .clone()
            .finish_transfer(FinishTransferRequest {
                controller_term: 1,
                activated_owner: Some(next.clone()),
                transition_id: id.into(),
            })
            .await
            .unwrap();
    }
}
