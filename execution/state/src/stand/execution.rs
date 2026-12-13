use std::collections::{BTreeMap, HashSet};

use tonic::Request;

use super::{Database, Object, Point, Rpc, Stand, compare};
use crate::{Error, Operation, Result, check_json, check_outcome, pb::*, status};
use execution_state_service_server::ExecutionStateService;
use load_execution_response::Observation::{Completed, Snapshot};
use lookup_operation_response::Observation as Resolution;
use operation_result::Outcome;

const MIB: usize = 1 << 20;

fn operation(input: Option<&LookupOperationRequest>, owner: &Owner) -> Result<Operation> {
    let op = input
        .and_then(|r| r.operation.as_ref())
        .ok_or(Error::InvalidArgument)?;
    op.validate()?;
    if op.ids().0 != owner.object_id {
        return Err(Error::InvalidArgument);
    }
    Ok(op.clone())
}

fn changes(o: &Object, writes: &[KeyChange]) -> Result<BTreeMap<String, JsonValue>> {
    let mut buffer = 0;
    let mut unique = HashSet::new();
    let mut kv = o.kv.clone();
    for change in writes {
        let k = &change.key;
        buffer += k.len() + change.value.as_ref().map_or(0, |v| v.utf8.len());
        if buffer > MIB || k.len() > 256 {
            return Err(Error::LimitExceeded);
        }
        if !unique.insert(k) {
            return Err(Error::InvalidArgument);
        }
        if let Some(value) = &change.value {
            check_json(&value.utf8)?;
            kv.insert(k.clone(), value.clone());
        } else {
            kv.remove(k);
        }
    }
    if kv
        .iter()
        .map(|(k, v)| k.len() + v.utf8.len())
        .sum::<usize>()
        > MIB
    {
        return Err(Error::LimitExceeded);
    }
    Ok(kv)
}

impl Database {
    fn authorize(&self, owner: &Owner, op: Option<&Operation>, token: &[u8]) -> Result<&Object> {
        let o = self
            .objects
            .get(&owner.object_id)
            .ok_or(Error::StaleOwner)?;
        if let Some(Operation::Create(create)) = op {
            let t = self.tokens.get(token).ok_or(Error::StaleOwner)?;
            if t.abandoned
                || t.owner != *owner
                || t.request_id != create.request_id
                || owner.epoch != o.epoch
            {
                return Err(Error::StaleOwner);
            }
            // A rejected create retains only its receipt, without a lease.
            if o.lease.is_none() && o.receipts.contains_key(&create.request_id) {
                return Ok(o);
            }
        } else if !token.is_empty() {
            return Err(Error::InvalidArgument);
        }
        if o.owner() != Some(owner) || !o.live() {
            return Err(Error::StaleOwner);
        }
        Ok(o)
    }

    fn load(&self, r: LoadExecutionRequest) -> Result<LoadExecutionResponse> {
        let owner = r.owner.ok_or(Error::InvalidArgument)?;
        let op = r
            .operation
            .as_ref()
            .map(|req| operation(Some(req), &owner))
            .transpose()?;
        let o = self.authorize(&owner, op.as_ref(), &r.reservation_token)?;
        if o.phase() == Some(TransferPhase::Draining) {
            return Err(Error::StaleOwner);
        }
        if let Some(op) = op.as_ref() {
            if !r.transition_id.is_empty() || o.pending() {
                return Err(Error::StaleOwner);
            }
            if let Some(receipt) = o.lookup(op)? {
                return Ok(LoadExecutionResponse {
                    observation: Some(Completed(receipt)),
                });
            }
            o.can_execute(op, &r.reservation_token)?;
        } else if o.pending() || !r.transition_id.is_empty() {
            let t = o.transfer.as_ref().ok_or(Error::StaleOwner)?;
            if t.transition_id != r.transition_id
                || t.target.as_ref().and_then(|l| l.owner.as_ref()) != Some(&owner)
            {
                return Err(Error::StaleOwner);
            }
        }
        let data =
            (r.cached_revision != o.revision).then(|| ReadObjectResponse { kv: o.kv.clone() });
        Ok(LoadExecutionResponse {
            observation: Some(Snapshot(ExecutionSnapshot {
                owner: Some(owner),
                code: o.code.clone(),
                revision: o.revision,
                reserved: o.reservation.is_some(),
                data,
            })),
        })
    }

    fn commit(&mut self, r: CommitExecutionRequest) -> Result<CommitExecutionResponse> {
        let owner = r.owner.ok_or(Error::InvalidArgument)?;
        let op = operation(r.operation.as_ref(), &owner)?;
        let o = self.authorize(&owner, Some(&op), &r.reservation_token)?;
        if let Some(receipt) = o.lookup(&op)? {
            return Ok(CommitExecutionResponse {
                outcome: Some(receipt),
                applied_revision: 0,
            });
        }
        o.can_execute(&op, &r.reservation_token)?;
        if r.code != o.code || r.expected_revision != o.revision {
            return Err(Error::StaleOwner);
        }
        let outcome = r.outcome.ok_or(Error::InvalidArgument)?;
        check_outcome(&outcome)?;
        let rejected = matches!(outcome.outcome, Some(Outcome::DomainRejection(_)));
        if rejected && !r.changes.is_empty() {
            return Err(Error::InvalidArgument);
        }
        let kv = changes(o, &r.changes)?;
        let next = o.revision.checked_add(1).ok_or(Error::Unavailable)?;
        // Last check on the primary clock, under the same lock as grant/fence.
        if !o.live() {
            return Err(Error::StaleOwner);
        }
        let o = self.objects.get_mut(&owner.object_id).unwrap();
        if matches!(op, Operation::Create(_)) {
            o.reservation = None;
            if rejected {
                o.lease = None;
                o.code = None;
            } else {
                o.created = true;
            }
        }
        o.revision = next;
        o.kv = kv;
        o.receipts
            .insert(op.ids().1.to_owned(), (op, outcome.clone()));
        Ok(CommitExecutionResponse {
            outcome: Some(outcome),
            applied_revision: next,
        })
    }

    fn resolve(&mut self, r: ResolveCommitRequest) -> Result<ResolveCommitResponse> {
        if !self.resolvable {
            return Err(Error::Unavailable);
        }
        let owner = r.owner.ok_or(Error::InvalidArgument)?;
        let op = operation(r.operation.as_ref(), &owner)?;
        if r.expected_revision == 0 {
            return Err(Error::InvalidArgument);
        }
        let o = self
            .objects
            .get_mut(&owner.object_id)
            .ok_or(Error::StaleOwner)?;
        // A fenced attempt may have lost its ID to a different operation.
        // Only a matching receipt proves completion of this attempt. A
        // conflict still permits an absence proof after fencing its revision.
        let result = if let Some((original, receipt)) = o.receipts.get(op.ids().1)
            && compare::same(original, &op)
        {
            Resolution::Completed(receipt.clone())
        } else {
            if o.owner() == Some(&owner) {
                if r.expected_revision > o.revision {
                    return Err(Error::Unavailable);
                }
                if r.expected_revision == o.revision {
                    o.revision = o.revision.checked_add(1).ok_or(Error::Unavailable)?;
                }
            } else if o.epoch < owner.epoch {
                return Err(Error::StaleOwner);
            }
            Resolution::Absent(())
        };
        Ok(ResolveCommitResponse {
            resolution: Some(LookupOperationResponse {
                observation: Some(result),
            }),
        })
    }
}

impl Object {
    fn can_execute(&self, op: &Operation, token: &[u8]) -> Result<()> {
        if self.phase() == Some(TransferPhase::Activating) {
            return Err(Error::StaleOwner);
        }
        match op {
            Operation::Create(_) => {
                let r = self.reservation.as_ref().ok_or(Error::StaleOwner)?;
                let initial = r.operation.as_ref().ok_or(Error::InvalidArgument)?;
                if self.created
                    || r.reservation_token != token
                    || !compare::same(op, &Operation::Create(initial.clone()))
                {
                    return Err(Error::StaleOwner);
                }
            }
            Operation::Invoke(i) => {
                if !self.created {
                    return Err(Error::NotFound);
                }
                if i.method.is_empty() {
                    return Err(Error::InvalidArgument);
                }
            }
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ExecutionStateService for Stand {
    async fn load_execution(&self, r: Request<LoadExecutionRequest>) -> Rpc<LoadExecutionResponse> {
        self.transaction(|db| db.load(r.into_inner()))
    }

    async fn load_package(&self, r: Request<LoadPackageRequest>) -> Rpc<LoadPackageResponse> {
        self.transaction(|db| {
            let code = r.into_inner().code.ok_or(Error::InvalidArgument)?;
            let p = db.package(&code.r#type, &code.version)?;
            if p.manifest.as_ref().and_then(|m| m.code.as_ref()) != Some(&code) {
                return Err(Error::NotFound);
            }
            Ok(LoadPackageResponse {
                code_package: Some(p.clone()),
            })
        })
    }

    async fn commit_execution(
        &self,
        r: Request<CommitExecutionRequest>,
    ) -> Rpc<CommitExecutionResponse> {
        let r = r.into_inner();
        let id = &r
            .owner
            .as_ref()
            .ok_or_else(|| status(Error::InvalidArgument))?
            .object_id;
        let mut fault = self.0.lock().unwrap().faults.remove(id);
        // Keep both injection points outside the transaction so a concurrent
        // resolve or transfer can win against a delayed request.
        if let Some(f) = fault.take_if(|f| f.point == Point::BeforeCommit) {
            f.trigger().await?;
        }
        let result = self.transaction(|db| db.commit(r))?;
        if let Some(f) = fault {
            f.trigger().await?;
        }
        Ok(result)
    }

    async fn resolve_commit(&self, r: Request<ResolveCommitRequest>) -> Rpc<ResolveCommitResponse> {
        self.transaction(|db| db.resolve(r.into_inner()))
    }

    async fn check_drain(&self, r: Request<CheckDrainRequest>) -> Rpc<CheckDrainResponse> {
        self.transaction(|db| {
            let r = r.into_inner();
            let source = r.source.ok_or(Error::InvalidArgument)?;
            let t = db
                .committed(&source.object_id)?
                .transfer
                .as_ref()
                .ok_or(Error::StaleOwner)?;
            if t.transition_id != r.transition_id
                || t.source.as_ref().and_then(|l| l.owner.as_ref()) != Some(&source)
            {
                return Err(Error::StaleOwner);
            }
            Ok(CheckDrainResponse {
                transfer: Some(t.clone()),
            })
        })
    }
}

impl super::Fault {
    async fn trigger(self) -> std::result::Result<(), tonic::Status> {
        let Some((entered, resume)) = self.pause else {
            return Err(status(Error::Unavailable));
        };
        let _ = entered.send(());
        resume.await.map_err(|_| status(Error::Unavailable))
    }
}
