use std::collections::HashSet;
use std::time::{Duration, Instant};

use duro_state_client::{Error, FRAME, MAX_JSON, Operation, Result, pb::*, status};
use tokio::net::TcpListener;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, transport::Server};
use tonic_health::ServingStatus;
use worker_service_server::{WorkerService, WorkerServiceServer};

use crate::{Worker, metrics::Event};

type Rpc<T> = std::result::Result<Response<T>, Status>;

#[derive(Clone, Copy)]
struct Received(Instant);

fn timeout(value: &[u8]) -> Result<Duration> {
    let (unit, digits) = value.split_last().ok_or(Error::InvalidArgument)?;
    if !(1..=8).contains(&digits.len()) || !digits.iter().all(u8::is_ascii_digit) {
        return Err(Error::InvalidArgument);
    }
    let n = digits
        .iter()
        .fold(0u64, |n, d| n * 10 + u64::from(d - b'0'));
    Ok(match unit {
        b'H' => Duration::from_secs(n * 3600),
        b'M' => Duration::from_secs(n * 60),
        b'S' => Duration::from_secs(n),
        b'm' => Duration::from_millis(n),
        b'u' => Duration::from_micros(n),
        b'n' => Duration::from_nanos(n),
        _ => return Err(Error::InvalidArgument),
    })
}

fn result(out: &Result<OperationResult>) -> &'static str {
    if matches!(
        out.as_ref().ok().and_then(|o| o.outcome.as_ref()),
        Some(operation_result::Outcome::DomainRejection(_))
    ) {
        "DOMAIN_REJECTED"
    } else {
        "OK"
    }
}

impl Worker {
    fn deadline<T>(&self, req: &Request<T>) -> Result<Instant> {
        let start = req
            .extensions()
            .get::<Received>()
            .map_or_else(Instant::now, |t| t.0);
        let mut budget = self.0.config.rpc_timeout;
        if let Some(value) = req.metadata().get("grpc-timeout") {
            budget = budget.min(timeout(value.as_bytes())?);
        }
        let end = start + budget;
        (end > Instant::now())
            .then_some(end)
            .ok_or(Error::Unavailable)
    }

    fn reply<T>(&self, event: Event<'_>, reply: Result<T>) -> Rpc<T> {
        event.finish(&reply, "OK");
        reply.map(Response::new).map_err(status)
    }

    async fn call(
        &self,
        owner: Option<Owner>,
        op: Option<Operation>,
        token: Vec<u8>,
        end: Instant,
    ) -> Result<OperationResult> {
        let owner = owner.ok_or(Error::InvalidArgument)?;
        self.check_owner(&owner)?;
        let op = op.ok_or(Error::InvalidArgument)?;
        if owner.object_id != op.ids().0 || (matches!(op, Operation::Create(_)) && token.is_empty())
        {
            return Err(Error::InvalidArgument);
        }
        if token.len() > MAX_JSON {
            return Err(Error::LimitExceeded);
        }
        op.validate()?;
        let node = self.clone();
        self.scheduled(owner.clone(), false, end, async move {
            node.execute(owner, op, token, end).await
        })
        .await
    }

    async fn drain(&self, req: DrainObjectRequest, end: Instant) -> Result<DrainObjectResponse> {
        let start = Instant::now();
        let owner = req.source.ok_or(Error::InvalidArgument)?;
        self.check_owner(&owner)?;
        let transition = req.transition_id;
        if transition.is_empty() || transition.len() > MAX_JSON {
            return Err(Error::InvalidArgument);
        }
        let transfer = {
            let _timer = self.0.metrics.time("check_drain");
            self.0
                .client
                .check_drain(owner.clone(), transition.clone(), end)
                .await?
        };
        let (active, pending) = {
            let mut registry = self.0.registry.lock().unwrap();
            let active = registry.close(&owner, &self.0.scheduler);
            (active, registry.pending(&owner))
        };
        let done = match (active, pending) {
            (true, _) => false,
            (false, Some(pending)) => self.resolve(pending, end).await.is_ok(),
            (false, None) => true,
        };
        let phase = if !done {
            DrainPhase::Draining
        } else {
            self.0.registry.lock().unwrap().drained(&owner);
            self.0.states.lock().unwrap().remove(&owner);
            DrainPhase::Drained
        };
        tracing::info!(operation="transfer",transition_id=%transition,object_id=%owner.object_id,
            source_worker_id=self.id(),target_worker_id=%transfer.target_worker_id,epoch=owner.epoch,
            duration_ms=start.elapsed().as_secs_f64()*1000.0,reason="controller",result=phase.as_str_name());
        self.0.metrics.event(if phase == DrainPhase::Drained {
            "drained"
        } else {
            "draining"
        });
        Ok(DrainObjectResponse {
            source: Some(owner),
            transition_id: transition,
            phase: phase as i32,
        })
    }

    fn confirm(&self, req: ConfirmAssignmentsRequest) -> Result<ConfirmAssignmentsResponse> {
        self.worker_id(&req.worker_id)?;
        if !(1..=128).contains(&req.assignments.len()) {
            return Err(Error::InvalidArgument);
        }
        let mut ids = HashSet::new();
        for owner in &req.assignments {
            self.check_owner(owner)?;
            if !ids.insert(&owner.object_id) {
                return Err(Error::InvalidArgument);
            }
        }
        let mut registry = self.0.registry.lock().unwrap();
        let ready = self.ready();
        let confirmed = req
            .assignments
            .into_iter()
            .filter(|o| ready && registry.confirm(o))
            .collect();
        Ok(ConfirmAssignmentsResponse {
            worker_id: req.worker_id,
            confirmed,
        })
    }

    /// The caller controls readiness (discovery and storage health).
    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> std::result::Result<(), tonic::transport::Error> {
        // serve_with_incoming bypasses Tonic's default TCP_NODELAY.
        let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
        self.serve_incoming(incoming, shutdown).await
    }

    /// Keep the service stack identical for TCP and isolated byte streams.
    pub async fn serve_incoming<IO>(
        self,
        incoming: impl tokio_stream::Stream<Item = std::io::Result<IO>>,
        shutdown: impl Future<Output = ()>,
    ) -> std::result::Result<(), tonic::transport::Error>
    where
        IO: tokio::io::AsyncRead
            + tokio::io::AsyncWrite
            + tonic::transport::server::Connected
            + Send
            + Unpin
            + 'static,
    {
        let (reporter, health) = tonic_health::server::health_reporter();
        let mut ready = self.0.ready.subscribe();
        let report = |ok| {
            let reporter = reporter.clone();
            async move {
                let status = if ok {
                    ServingStatus::Serving
                } else {
                    ServingStatus::NotServing
                };
                reporter.set_service_status("", status).await;
                reporter
                    .set_service_status("duro.v1.WorkerService", status)
                    .await;
            }
        };
        let initial = *ready.borrow_and_update();
        report(initial).await;
        let server = Server::builder()
            .layer(tower::ServiceBuilder::new().map_request(
                |mut request: axum::http::Request<_>| {
                    request.extensions_mut().insert(Received(Instant::now()));
                    request
                },
            ))
            .max_concurrent_streams(1024)
            .timeout(self.0.config.rpc_timeout)
            .add_service(health)
            .add_service(
                WorkerServiceServer::new(self.clone())
                    .max_encoding_message_size(FRAME)
                    .max_decoding_message_size(FRAME),
            )
            .serve_with_incoming_shutdown(incoming, async {
                shutdown.await;
                self.set_ready(false);
            });
        let maintenance = async {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                self.maintain().await;
            }
        };
        let changes = async {
            while ready.changed().await.is_ok() {
                let current = *ready.borrow_and_update();
                report(current).await;
            }
        };
        tokio::select! {
            result=server=>result,
            _=maintenance=>unreachable!(),
            _=changes=>unreachable!(),
        }
    }
}

#[tonic::async_trait]
impl WorkerService for Worker {
    async fn validate_code(&self, req: Request<ValidateCodeRequest>) -> Rpc<ValidateCodeResponse> {
        let event = Event::new(self, "validate", None, "", "");
        let response = async {
            let end = self.deadline(&req)?;
            let pkg = req
                .into_inner()
                .code_package
                .ok_or(Error::InvalidArgument)?;
            let code = self.validate_code_package(pkg, end).await?;
            Ok(ValidateCodeResponse {
                validated: Some(code),
            })
        }
        .await;
        self.reply(event, response)
    }

    async fn activate_object(
        &self,
        req: Request<ActivateObjectRequest>,
    ) -> Rpc<ActivateObjectResponse> {
        let r = req.get_ref();
        let event = Event::new(
            self,
            "activate",
            r.owner.as_ref(),
            "",
            r.transition_id.as_deref().unwrap_or_default(),
        );
        let response = async {
            let end = self.deadline(&req)?;
            let r = req.into_inner();
            let owner = r.owner.ok_or(Error::InvalidArgument)?;
            if r.transition_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > MAX_JSON)
            {
                return Err(Error::InvalidArgument);
            }
            let node = self.clone();
            let generation = owner.clone();
            let transition = r.transition_id.clone().unwrap_or_default();
            self.scheduled(owner.clone(), true, end, async move {
                node.activate(generation, transition, end).await
            })
            .await?;
            if r.transition_id.is_some() {
                self.0.metrics.event("transfer_activation");
            }
            Ok(ActivateObjectResponse {
                owner: Some(owner),
                transition_id: r.transition_id,
            })
        }
        .await;
        self.reply(event, response)
    }

    async fn create_object(&self, req: Request<CreateObjectRequest>) -> Rpc<CreateObjectResponse> {
        let end = self.deadline(&req);
        let r = req.into_inner();
        let event = Event::new(
            self,
            "create",
            r.owner.as_ref(),
            r.operation.as_ref().map_or("", |o| o.request_id.as_str()),
            "",
        );
        let out = match end {
            Err(error) => Err(error),
            Ok(end) => {
                self.call(
                    r.owner.clone(),
                    r.operation.map(Operation::Create),
                    r.reservation_token,
                    end,
                )
                .await
            }
        };
        event.finish(&out, result(&out));
        Ok(Response::new(CreateObjectResponse {
            owner: r.owner,
            outcome: Some(out.map_err(status)?),
        }))
    }

    async fn invoke_object(&self, req: Request<InvokeObjectRequest>) -> Rpc<InvokeObjectResponse> {
        let end = self.deadline(&req);
        let r = req.into_inner();
        let event = Event::new(
            self,
            "invoke",
            r.owner.as_ref(),
            r.operation.as_ref().map_or("", |o| o.request_id.as_str()),
            "",
        );
        let out = match end {
            Err(error) => Err(error),
            Ok(end) => {
                self.call(
                    r.owner.clone(),
                    r.operation.map(Operation::Invoke),
                    Vec::new(),
                    end,
                )
                .await
            }
        };
        event.finish(&out, result(&out));
        Ok(Response::new(InvokeObjectResponse {
            owner: r.owner,
            outcome: Some(out.map_err(status)?),
        }))
    }

    async fn drain_object(&self, req: Request<DrainObjectRequest>) -> Rpc<DrainObjectResponse> {
        let r = req.get_ref();
        let event = Event::new(self, "drain", r.source.as_ref(), "", &r.transition_id);
        let response = async {
            let end = self.deadline(&req)?;
            self.drain(req.into_inner(), end).await
        }
        .await;
        self.reply(event, response)
    }

    async fn poll_worker(&self, req: Request<PollWorkerRequest>) -> Rpc<PollWorkerResponse> {
        let event = Event::new(self, "poll", None, "", "");
        let response = (|| {
            self.deadline(&req)?;
            let id = req.into_inner().worker_id;
            self.worker_id(&id)?;
            let waiting = self.stats().waiting;
            let ready = self.ready();
            let capacity = ready
                && waiting < self.0.config.queue.total
                && self.0.registry.lock().unwrap().capacity();
            Ok(PollWorkerResponse {
                worker_id: id,
                ready,
                has_capacity_for_new_assignments: capacity,
                load: self.0.load.sample(waiting),
            })
        })();
        self.reply(event, response)
    }

    async fn confirm_assignments(
        &self,
        req: Request<ConfirmAssignmentsRequest>,
    ) -> Rpc<ConfirmAssignmentsResponse> {
        self.reply(
            Event::new(self, "confirm", None, "", ""),
            self.deadline(&req)
                .and_then(|_| self.confirm(req.into_inner())),
        )
    }
}

#[test]
fn supports_all_grpc_timeout_units_without_overflow() {
    for (unit, nanos) in [
        ("H", 3_600_000_000_000),
        ("M", 60_000_000_000),
        ("S", 1_000_000_000),
        ("m", 1_000_000),
        ("u", 1000),
        ("n", 1),
    ] {
        assert_eq!(
            timeout(format!("2{unit}").as_bytes()),
            Ok(Duration::from_nanos(nanos * 2))
        );
    }
    for value in ["", "H", "999999999S", "-1n", "2x", " 1S"] {
        assert!(timeout(value.as_bytes()).is_err());
    }
}
