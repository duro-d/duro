use std::sync::Arc;
use std::time::Instant;

use duro_runtime::{Call, Package, Prepared, Program, Snapshot};
use duro_state_client::{Error, Operation, Result, check_json, check_outcome, pb::*};
use load_execution_response::Observation as Load;
use lookup_operation_response::Observation as Resolution;
use operation_result::Outcome;

use crate::{Worker, cache::Confirmed, js_error};

enum Lookup {
    Fresh(Loaded),
    Replay(OperationResult),
}

struct Loaded {
    code: CodeRef,
    state: Confirmed,
    reserved: bool,
}

struct Proposal {
    outcome: OperationResult,
    changes: Vec<KeyChange>,
    next: Arc<Snapshot>,
}

fn json(raw: String) -> JsonValue {
    JsonValue {
        utf8: raw.into_bytes(),
    }
}

fn prepare(base: Arc<Snapshot>, value: Prepared) -> Result<Proposal> {
    let (outcome, changes, next) = match value {
        Prepared::Success {
            json: result,
            changes,
        } => {
            let next = if changes.is_empty() {
                base
            } else {
                Arc::new(base.apply(&changes).map_err(js_error)?)
            };
            let writes = changes
                .into_iter()
                .map(|(key, value)| KeyChange {
                    key,
                    value: value.map(json),
                })
                .collect();
            (Outcome::Result(json(result)), writes, next)
        }
        Prepared::Rejected(message) => (Outcome::DomainRejection(message), Vec::new(), base),
    };
    let outcome = OperationResult {
        outcome: Some(outcome),
    };
    check_outcome(&outcome).map_err(|_| Error::InternalError)?;
    Ok(Proposal {
        outcome,
        changes,
        next,
    })
}

fn decode(data: ReadObjectResponse) -> Result<Arc<Snapshot>> {
    let values = data
        .kv
        .into_iter()
        .map(|(key, value)| {
            // A corrupted snapshot must not be reinterpreted by JSON.parse
            // (e.g. duplicate names silently taking the last value).
            check_json(&value.utf8).map_err(|_| Error::Unavailable)?;
            let json = String::from_utf8(value.utf8).map_err(|_| Error::Unavailable)?;
            Ok((key, json))
        })
        .collect::<Result<_>>()?;
    Snapshot::new(values)
        .map(Arc::new)
        .map_err(|_| Error::Unavailable)
}

fn receipt(value: &OperationResult) -> Result<()> {
    check_outcome(value).map_err(|_| Error::Unavailable)
}

impl Worker {
    async fn validate(&self, pkg: CodePackage, end: Instant) -> Result<(CodeRef, Arc<Program>)> {
        let manifest = pkg.manifest.ok_or(Error::InvalidArgument)?;
        let code = manifest.code.ok_or(Error::InvalidArgument)?;
        let package = Package {
            kind: code.r#type.clone(),
            version: code.version.clone(),
            digest: code.sha256.clone(),
            runtime: manifest.runtime,
            format: manifest.format,
            methods: manifest.methods,
            bundle: pkg.bundle,
        };
        let _timer = self.0.metrics.time("validate");
        let program = self
            .0
            .runtime
            .validate(package, end)
            .await
            .map_err(js_error)?;
        Ok((code, program))
    }

    pub(crate) async fn validate_code_package(
        &self,
        pkg: CodePackage,
        end: Instant,
    ) -> Result<CodeRef> {
        self.available()?;
        // Never install unregistered metadata into the shared program cache.
        self.validate(pkg, end).await.map(|(code, _)| code)
    }

    async fn program(&self, code: &CodeRef, end: Instant) -> Result<Arc<Program>> {
        if let Some(program) = self.0.programs.lock().unwrap().get(code) {
            self.0.metrics.event("code_hit");
            return Ok(program);
        }
        self.0.metrics.event("code_miss");
        let pkg = {
            let _timer = self.0.metrics.time("package");
            self.0.client.package(code.clone(), end).await?
        };
        self.0
            .metrics
            .loaded
            .with_label_values(&["code"])
            .inc_by(pkg.bundle.len() as f64);
        // This is a package already accepted by registration. Corrupt
        // persisted data is a service failure, not a bad client invocation.
        let (key, program) = self.validate(pkg, end).await.map_err(|error| match error {
            Error::InvalidArgument | Error::LimitExceeded => Error::Unavailable,
            other => other,
        })?;
        self.0.programs.lock().unwrap().put(key, program.clone());
        Ok(program)
    }

    async fn load(
        &self,
        owner: &Owner,
        transition: String,
        op: Option<&Operation>,
        token: &[u8],
        end: Instant,
    ) -> Result<Lookup> {
        let cached = self.0.states.lock().unwrap().get(owner);
        let req = LoadExecutionRequest {
            owner: Some(owner.clone()),
            transition_id: transition,
            operation: op.cloned().map(Into::into),
            reservation_token: token.to_vec(),
            cached_revision: cached.as_ref().map_or(0, |s| s.revision),
        };
        let _timer = self.0.metrics.time("load");
        let snapshot = match self.0.client.load(req, end).await? {
            Load::Snapshot(s) => s,
            Load::Completed(outcome) if op.is_some() => {
                receipt(&outcome)?;
                self.0.metrics.event("replay");
                return Ok(Lookup::Replay(outcome));
            }
            Load::Completed(_) => return Err(Error::Unavailable),
        };
        if snapshot.owner.as_ref() != Some(owner)
            || snapshot.revision == 0
            || cached
                .as_ref()
                .is_some_and(|s| s.revision > snapshot.revision)
        {
            return Err(Error::Unavailable);
        }
        let code = snapshot.code.ok_or(Error::Unavailable)?;
        let data = if let Some(values) = snapshot.data {
            self.0.metrics.event("state_miss");
            let data = tokio::task::spawn_blocking(move || decode(values))
                .await
                .map_err(|_| Error::InternalError)??;
            self.0
                .metrics
                .loaded
                .with_label_values(&["kv"])
                .inc_by(data.bytes() as f64);
            data
        } else {
            let exact = cached
                .filter(|s| s.revision == snapshot.revision)
                .ok_or(Error::Unavailable)?;
            self.0.metrics.event("state_hit");
            exact.data
        };
        if snapshot.reserved && !data.values().is_empty() {
            return Err(Error::Unavailable);
        }
        Ok(Lookup::Fresh(Loaded {
            code,
            reserved: snapshot.reserved,
            state: Confirmed {
                revision: snapshot.revision,
                data,
            },
        }))
    }

    pub(crate) async fn activate(
        &self,
        owner: Owner,
        transition: String,
        end: Instant,
    ) -> Result<()> {
        self.barrier(&owner, end).await?;
        let Lookup::Fresh(loaded) = self.load(&owner, transition, None, &[], end).await? else {
            return Err(Error::Unavailable);
        };
        self.program(&loaded.code, end).await?;
        if Instant::now() >= end {
            return Err(Error::Unavailable);
        }
        self.0
            .registry
            .lock()
            .unwrap()
            .activate(&owner, loaded.code, loaded.reserved)?;
        self.0.states.lock().unwrap().put(owner, loaded.state);
        Ok(())
    }

    async fn barrier(&self, owner: &Owner, end: Instant) -> Result<()> {
        let request = self.0.registry.lock().unwrap().pending(owner);
        if let Some(request) = request {
            self.resolve(request, end).await?;
        }
        Ok(())
    }

    pub(crate) async fn resolve(
        &self,
        request: Arc<ResolveCommitRequest>,
        end: Instant,
    ) -> Result<()> {
        let start = Instant::now();
        let _timer = self.0.metrics.time("resolve");
        let answer = self.0.client.resolve((*request).clone(), end).await;
        let outcome = match &answer {
            Ok(Resolution::Completed(outcome)) => {
                receipt(outcome)?;
                self.0.metrics.event("resolved_completed");
                Some(outcome)
            }
            Ok(Resolution::Absent(())) => {
                self.0.metrics.event("resolved_absent");
                None
            }
            Err(_) => {
                self.0.metrics.event("unresolved");
                return Err(Error::Unavailable);
            }
        };
        self.0.registry.lock().unwrap().settle(&request, outcome);
        let owner = request.owner.as_ref().expect("local request");
        let op = request
            .operation
            .as_ref()
            .and_then(|o| o.operation.as_ref())
            .expect("local request");
        tracing::info!(operation="resolve", worker_id=self.id(), object_id=%owner.object_id,
            request_id=op.ids().1, epoch=owner.epoch, duration_ms=start.elapsed().as_secs_f64()*1000.0, result=if outcome.is_some() {"completed"} else {"absent"});
        Ok(())
    }

    pub(crate) async fn execute(
        &self,
        owner: Owner,
        op: Operation,
        token: Vec<u8>,
        end: Instant,
    ) -> Result<OperationResult> {
        self.barrier(&owner, end).await?;
        let create = matches!(op, Operation::Create(_));
        let code = self.0.registry.lock().unwrap().code(&owner, create)?;
        let loaded = match self
            .load(&owner, String::new(), Some(&op), &token, end)
            .await?
        {
            Lookup::Fresh(loaded) => loaded,
            Lookup::Replay(receipt) => return Ok(receipt),
        };
        if loaded.code != code || loaded.reserved != create {
            return Err(Error::Unavailable);
        }
        let method = match &op {
            Operation::Create(c) if code.r#type == c.r#type && code.version == c.version => None,
            Operation::Create(_) => return Err(Error::StaleOwner),
            Operation::Invoke(i) => Some(i.method.clone()),
        };
        let program = self.program(&code, end).await?;
        let argument = String::from_utf8(op.argument().ok_or(Error::InvalidArgument)?.utf8.clone())
            .map_err(|_| Error::InvalidArgument)?;
        let call = Call {
            object_id: owner.object_id.clone(),
            method,
            argument,
            state: loaded.state.data.clone(),
        };
        let start = Instant::now();
        let value = {
            let _timer = self.0.metrics.time("js");
            self.0
                .runtime
                .execute(program, call, end)
                .await
                .map_err(js_error)?
        };
        let proposal = tokio::task::spawn_blocking(move || prepare(loaded.state.data, value))
            .await
            .map_err(|_| Error::InternalError)??;
        let revision = loaded.state.revision;
        let commit = CommitExecutionRequest {
            owner: Some(owner.clone()),
            operation: Some(op.clone().into()),
            reservation_token: token,
            code: Some(code),
            expected_revision: revision,
            changes: proposal.changes,
            outcome: Some(proposal.outcome.clone()),
        };

        // Save enough information to close the revision BEFORE putting the
        // commit on the wire. The lock is not held while waiting for storage.
        let pending = self
            .0
            .registry
            .lock()
            .unwrap()
            .begin_commit(&owner, &op, revision)?;
        self.0.states.lock().unwrap().remove(&owner);
        let now = Instant::now();
        if now >= end || now.duration_since(start) >= self.0.config.handler_timeout {
            self.0.registry.lock().unwrap().settle(&pending, None);
            return Err(if now >= end {
                Error::Unavailable
            } else {
                Error::ExecutionTimeout
            });
        }
        let result = {
            let _timer = self.0.metrics.time("commit");
            self.0.client.commit(commit, end).await
        };
        let ack = match result {
            Ok(ack) => ack,
            Err(error) => {
                self.0.metrics.event("commit_error");
                tracing::warn!(operation="commit", worker_id=self.id(), object_id=%owner.object_id,
                    request_id=op.ids().1, epoch=owner.epoch, duration_ms=start.elapsed().as_secs_f64()*1000.0, result=error.as_str_name());
                // A failed RPC, even a transport deadline, is not proof of
                // absence. Keep the barrier until storage provides that proof.
                return Err(error);
            }
        };
        let outcome = ack.outcome.ok_or(Error::Unavailable)?;
        receipt(&outcome)?;
        if ack.applied_revision == 0 {
            self.0.metrics.event("replay");
        } else {
            if ack.applied_revision <= revision || outcome != proposal.outcome {
                return Err(Error::Unavailable);
            }
            if !create || matches!(outcome.outcome, Some(Outcome::Result(_))) {
                self.0.states.lock().unwrap().put(
                    owner,
                    Confirmed {
                        revision: ack.applied_revision,
                        data: proposal.next,
                    },
                );
            }
        }
        self.0
            .registry
            .lock()
            .unwrap()
            .settle(&pending, Some(&outcome));
        Ok(outcome)
    }
}

#[test]
fn ambiguous_json_from_storage_never_enters_a_snapshot_or_receipt() {
    for utf8 in [
        vec![0xff],
        br#"{"x":1,"\u0078":2}"#.to_vec(),
        br#""\uD800""#.to_vec(),
        b"true null".to_vec(),
    ] {
        let value = JsonValue { utf8 };
        let snapshot = ReadObjectResponse {
            kv: [("k".into(), value.clone())].into(),
        };
        assert_eq!(decode(snapshot).unwrap_err(), Error::Unavailable);
        let outcome = OperationResult {
            outcome: Some(Outcome::Result(value)),
        };
        assert_eq!(receipt(&outcome), Err(Error::Unavailable));
    }
}
