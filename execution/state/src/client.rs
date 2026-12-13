use std::time::Instant;

use tonic::{Request, Response, Status, transport::Channel};

use crate::{Error, FRAME, Result, classify, pb::*};

type State = execution_state_service_client::ExecutionStateServiceClient<Channel>;

#[derive(Clone)]
pub struct Client(State);

impl Client {
    pub fn new(channel: Channel) -> Self {
        Self(
            State::new(channel)
                .max_decoding_message_size(FRAME)
                .max_encoding_message_size(FRAME),
        )
    }

    async fn call<I, O, F>(
        &self,
        deadline: Instant,
        input: I,
        send: impl FnOnce(State, Request<I>) -> F,
    ) -> Result<O>
    where
        F: Future<Output = std::result::Result<Response<O>, Status>>,
    {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Unavailable);
        }
        let mut request = Request::new(input);
        request.set_timeout(remaining);
        let response = tokio::time::timeout_at(deadline.into(), send(self.0.clone(), request))
            .await
            .map_err(|_| Error::Unavailable)?;
        // Tokio polls the inner future first. A stalled executor or slow
        // decoder can produce a ready reply after the caller's deadline.
        if Instant::now() >= deadline {
            return Err(Error::Unavailable);
        }
        response.map(Response::into_inner).map_err(|e| classify(&e))
    }

    pub async fn load(
        &self,
        req: LoadExecutionRequest,
        end: Instant,
    ) -> Result<load_execution_response::Observation> {
        self.call(
            end,
            req,
            |mut s, r| async move { s.load_execution(r).await },
        )
        .await?
        .observation
        .ok_or(Error::Unavailable)
    }

    pub async fn package(&self, code: CodeRef, end: Instant) -> Result<CodePackage> {
        let req = LoadPackageRequest {
            code: Some(code.clone()),
        };
        let pkg = self
            .call(end, req, |mut s, r| async move { s.load_package(r).await })
            .await?
            .code_package
            .ok_or(Error::Unavailable)?;
        if pkg.manifest.as_ref().and_then(|m| m.code.as_ref()) != Some(&code) {
            return Err(Error::Unavailable);
        }
        Ok(pkg)
    }

    pub async fn commit(
        &self,
        req: CommitExecutionRequest,
        end: Instant,
    ) -> Result<CommitExecutionResponse> {
        self.call(
            end,
            req,
            |mut s, r| async move { s.commit_execution(r).await },
        )
        .await
    }

    pub async fn resolve(
        &self,
        req: ResolveCommitRequest,
        end: Instant,
    ) -> Result<lookup_operation_response::Observation> {
        self.call(
            end,
            req,
            |mut s, r| async move { s.resolve_commit(r).await },
        )
        .await?
        .resolution
        .and_then(|r| r.observation)
        .ok_or(Error::Unavailable)
    }

    pub async fn check_drain(
        &self,
        source: Owner,
        transition_id: String,
        end: Instant,
    ) -> Result<PlacementTransfer> {
        let req = CheckDrainRequest {
            source: Some(source.clone()),
            transition_id: transition_id.clone(),
        };
        let t = self
            .call(end, req, |mut s, r| async move { s.check_drain(r).await })
            .await?
            .transfer
            .ok_or(Error::Unavailable)?;
        if t.source.as_ref().and_then(|l| l.owner.as_ref()) != Some(&source)
            || t.transition_id != transition_id
            || t.object_id != source.object_id
            || t.target_worker_id.is_empty()
            || t.phase() == TransferPhase::Unspecified
        {
            return Err(Error::StaleOwner);
        }
        Ok(t)
    }
}

/// Bounded, read-only gRPC health check for the worker's readiness probe.
pub async fn healthy(channel: Channel, end: Instant) -> bool {
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };
    let mut request = Request::new(HealthCheckRequest {
        service: String::new(),
    });
    request.set_timeout(end.saturating_duration_since(Instant::now()));
    let mut client = HealthClient::new(channel);
    matches!(tokio::time::timeout_at(end.into(), client.check(request)).await,
        Ok(Ok(response)) if Instant::now() < end && response.get_ref().status()==ServingStatus::Serving)
}

#[tokio::test]
async fn a_late_ready_future_does_not_extend_the_rpc_deadline() {
    use std::time::Duration;
    let c = Client::new(tonic::transport::Endpoint::from_static("http://stand").connect_lazy());
    let deadline = Instant::now() + Duration::from_millis(15);
    let result = c
        .call(deadline, (), |_, _| async {
            std::thread::sleep(Duration::from_millis(25));
            Ok(Response::new(()))
        })
        .await;
    assert_eq!(result, Err(Error::Unavailable));
}
