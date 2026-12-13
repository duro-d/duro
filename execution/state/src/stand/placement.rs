//! Placement side of the same in-memory fixture, for testing unmodified clients.
use std::time::SystemTime;

use prost_types::Timestamp;
use sha2::{Digest, Sha256};
use tonic::Request;

use super::{Database, Rpc, Stand, Token, compare};
use crate::{Error, Operation, Result, pb::*};
use lookup_operation_response::Observation;
use placement_service_server::PlacementService;
use reserve_create_response::Outcome;

impl Database {
    fn reserve(&mut self, r: ReserveCreateRequest) -> Result<ReserveCreateResponse> {
        self.controller(r.controller_term)?;
        let create = r.operation.ok_or(Error::InvalidArgument)?;
        let op = Operation::Create(create.clone());
        op.validate()?;
        if r.target_worker_id.is_empty() || r.reservation_token.is_empty() {
            return Err(Error::InvalidArgument);
        }
        let id = &create.object_id;
        if let Some(o) = self.objects.get(id) {
            if let Some(receipt) = o.lookup(&op)? {
                return Ok(ReserveCreateResponse {
                    outcome: Some(Outcome::Completed(receipt)),
                });
            }
            if o.created {
                return Err(Error::ObjectAlreadyExists);
            }
            if let Some(pending) = o.reservation.as_ref() {
                if !pending
                    .operation
                    .as_ref()
                    .is_some_and(|p| compare::same(&Operation::Create(p.clone()), &op))
                {
                    return Err(Error::Unavailable);
                }
                return Ok(ReserveCreateResponse {
                    outcome: Some(Outcome::Reservation(pending.clone())),
                });
            }
        }
        if self.tokens.contains_key(&r.reservation_token) {
            return Err(Error::StaleOwner);
        }
        let code = self
            .package(&create.r#type, &create.version)?
            .manifest
            .as_ref()
            .and_then(|m| m.code.clone())
            .ok_or(Error::NotFound)?;
        let o = self.objects.entry(id.clone()).or_default();
        let lease = o.grant(id, &r.target_worker_id, self.ttl)?;
        self.tokens.insert(
            r.reservation_token.clone(),
            Token {
                owner: lease.owner.clone().unwrap(),
                request_id: create.request_id.clone(),
                abandoned: false,
            },
        );
        let reservation = CreateReservation {
            operation: Some(create),
            reservation_token: r.reservation_token,
            lease: Some(lease),
        };
        o.code = Some(code);
        o.reservation = Some(reservation.clone());
        Ok(ReserveCreateResponse {
            outcome: Some(Outcome::Reservation(reservation)),
        })
    }

    fn abandon(&mut self, r: AbandonCreateRequest) -> Result<AbandonCreateResponse> {
        self.controller(r.controller_term)?;
        let owner = r.owner.ok_or(Error::InvalidArgument)?;
        let t = self
            .tokens
            .get_mut(&r.reservation_token)
            .ok_or(Error::StaleOwner)?;
        if t.owner != owner || t.request_id != r.request_id {
            return Err(Error::StaleOwner);
        }
        if !t.abandoned {
            let o = self
                .objects
                .get_mut(&owner.object_id)
                .ok_or(Error::StaleOwner)?;
            if o.owner() != Some(&owner)
                || o.reservation
                    .as_ref()
                    .is_none_or(|p| p.reservation_token != r.reservation_token)
            {
                return Err(Error::StaleOwner);
            }
            t.abandoned = true;
            o.lease = None;
            o.code = None;
            o.reservation = None;
        }
        Ok(AbandonCreateResponse {})
    }
}

#[tonic::async_trait]
impl PlacementService for Stand {
    async fn register_type(&self, r: Request<RegisterTypeRequest>) -> Rpc<RegisterTypeResponse> {
        self.transaction(|db| {
            let p = r.into_inner().code.ok_or(Error::InvalidArgument)?;
            let manifest = p.manifest.as_ref().ok_or(Error::InvalidArgument)?;
            let code = manifest.code.clone().ok_or(Error::InvalidArgument)?;
            // Count the compact UTF-8 manifest with the hex digest, as the
            // worker does. The protobuf envelope uses a shorter binary hash.
            let json = serde_json::json!({
                "type": code.r#type, "version": code.version,
                "runtime": manifest.runtime, "format": manifest.format,
                "sha256": "0".repeat(64), "methods": manifest.methods,
            });
            if json.to_string().len() + p.bundle.len() > 1 << 20 {
                return Err(Error::LimitExceeded);
            }
            let mut names = std::collections::HashSet::new();
            if code.r#type.is_empty()
                || code.version.is_empty()
                || p.bundle.is_empty()
                || manifest.runtime != "javascript-v8"
                || manifest.format != "esm"
                || manifest
                    .methods
                    .iter()
                    .any(|m| m.is_empty() || !names.insert(m))
                || std::str::from_utf8(&p.bundle).is_err()
                || Sha256::digest(&p.bundle).as_slice() != code.sha256
            {
                return Err(Error::InvalidArgument);
            }
            let key = (code.r#type.clone(), code.version.clone());
            if db.packages.get(&key).is_some_and(|old| old != &p) {
                return Err(Error::CodeVersionConflict);
            }
            db.packages.insert(key, p);
            Ok(RegisterTypeResponse { code: Some(code) })
        })
    }

    async fn describe_object(
        &self,
        r: Request<DescribeObjectRequest>,
    ) -> Rpc<DescribeObjectResponse> {
        self.transaction(|db| {
            let object_id = r.into_inner().object_id;
            let code = db
                .committed(&object_id)?
                .code
                .clone()
                .ok_or(Error::NotFound)?;
            let methods = db
                .package(&code.r#type, &code.version)?
                .manifest
                .as_ref()
                .unwrap()
                .methods
                .clone();
            Ok(DescribeObjectResponse {
                object_id,
                code: Some(code),
                methods,
            })
        })
    }

    async fn read_object(&self, r: Request<ReadObjectRequest>) -> Rpc<ReadObjectResponse> {
        self.transaction(|db| {
            Ok(ReadObjectResponse {
                kv: db.committed(&r.into_inner().object_id)?.kv.clone(),
            })
        })
    }

    async fn get_owner(&self, r: Request<GetOwnerRequest>) -> Rpc<GetOwnerResponse> {
        self.transaction(|db| {
            let o = db.committed(&r.into_inner().object_id)?;
            if o.pending() || (o.lease.is_some() && !o.live()) {
                return Err(Error::Unavailable);
            }
            Ok(GetOwnerResponse {
                assignment: Some(match &o.lease {
                    Some(lease) => get_owner_response::Assignment::Active(lease.clone()),
                    None => get_owner_response::Assignment::Unassigned(()),
                }),
            })
        })
    }

    async fn lookup_operation(
        &self,
        r: Request<LookupOperationRequest>,
    ) -> Rpc<LookupOperationResponse> {
        self.transaction(|db| {
            let op = r.into_inner().operation.ok_or(Error::InvalidArgument)?;
            op.validate()?;
            if let Some(o) = db.objects.get(op.ids().0) {
                if let Some(receipt) = o.lookup(&op)? {
                    return Ok(LookupOperationResponse {
                        observation: Some(Observation::Completed(receipt)),
                    });
                }
                if let Some(create) = o.reservation.as_ref().and_then(|r| r.operation.as_ref())
                    && !compare::same(&Operation::Create(create.clone()), &op)
                {
                    return Err(Error::Unavailable);
                }
            }
            Ok(LookupOperationResponse {
                observation: Some(Observation::Absent(())),
            })
        })
    }

    async fn register_controller_term(
        &self,
        r: Request<RegisterControllerTermRequest>,
    ) -> Rpc<RegisterControllerTermResponse> {
        self.transaction(|db| {
            let term = r.into_inner().controller_term;
            if term == 0 || term < db.term {
                return Err(Error::StaleController);
            }
            db.term = term;
            Ok(RegisterControllerTermResponse {})
        })
    }

    async fn reserve_create(&self, r: Request<ReserveCreateRequest>) -> Rpc<ReserveCreateResponse> {
        self.transaction(|db| db.reserve(r.into_inner()))
    }

    async fn abandon_create(&self, r: Request<AbandonCreateRequest>) -> Rpc<AbandonCreateResponse> {
        self.transaction(|db| db.abandon(r.into_inner()))
    }

    async fn begin_transfer(&self, r: Request<BeginTransferRequest>) -> Rpc<BeginTransferResponse> {
        self.transaction(|db| db.begin(r.into_inner()))
    }

    async fn fence_transfer(&self, r: Request<FenceTransferRequest>) -> Rpc<FenceTransferResponse> {
        self.transaction(|db| db.fence(r.into_inner()))
    }

    async fn finish_transfer(
        &self,
        r: Request<FinishTransferRequest>,
    ) -> Rpc<FinishTransferResponse> {
        self.transaction(|db| db.finish(r.into_inner()))
    }

    async fn list_placements(
        &self,
        r: Request<ListPlacementsRequest>,
    ) -> Rpc<ListPlacementsResponse> {
        self.transaction(|db| db.list(r.into_inner()))
    }

    async fn renew_leases(&self, r: Request<RenewLeasesRequest>) -> Rpc<RenewLeasesResponse> {
        use lease_renewal_result::Outcome;
        self.transaction(|db| {
            let request = r.into_inner();
            db.controller(request.controller_term)?;
            if request.renewals.len() > 128 {
                return Err(Error::InvalidArgument);
            }
            let mut results = Vec::new();
            for entry in request.renewals {
                let mut answer = Outcome::Rejected(());
                if let Some(owner) = entry.owner.as_ref()
                    && let Some(o) = db.objects.get_mut(&owner.object_id)
                    && o.created
                    && o.live()
                    && !o.pending()
                    && o.owner() == Some(owner)
                    && entry.expected_lease_until.is_some()
                {
                    let lease = o.lease.as_mut().unwrap();
                    if entry.expected_lease_until == lease.lease_until {
                        lease.lease_until = Some(Timestamp::from(SystemTime::now() + db.ttl));
                    }
                    answer = Outcome::Current(lease.clone());
                }
                results.push(LeaseRenewalResult {
                    requested_owner: entry.owner,
                    outcome: Some(answer),
                });
            }
            Ok(RenewLeasesResponse { results })
        })
    }
}

#[tokio::test]
async fn a_committed_object_without_a_lease_needs_first_activation() {
    use super::Object;
    use crate::stand::Stand;
    use std::time::Duration;
    let stand = Stand::new(Duration::from_secs(30));
    let id = String::from("unassigned");
    {
        let mut db = stand.0.lock().unwrap();
        db.term = 1;
        db.objects.insert(
            id.clone(),
            Object {
                created: true,
                ..Default::default()
            },
        );
    }
    let channel = stand.in_process().await;
    let mut client = placement_service_client::PlacementServiceClient::new(channel);
    let req = GetOwnerRequest {
        object_id: id.clone(),
    };
    assert_eq!(
        client
            .get_owner(req.clone())
            .await
            .unwrap()
            .into_inner()
            .assignment,
        Some(get_owner_response::Assignment::Unassigned(()))
    );
    let t = client
        .begin_transfer(BeginTransferRequest {
            controller_term: 1,
            transition_id: "first".into(),
            object_id: id,
            target_worker_id: "A".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .transfer
        .unwrap();
    assert!(t.source.is_none());
    assert_eq!(t.phase(), TransferPhase::Activating);
    let owner = t.target.unwrap().owner.unwrap();
    assert_eq!(owner.epoch, 1);
    assert_eq!(
        crate::classify(&client.get_owner(req.clone()).await.unwrap_err()),
        Error::Unavailable
    );
    client
        .finish_transfer(FinishTransferRequest {
            controller_term: 1,
            transition_id: "first".into(),
            activated_owner: Some(owner.clone()),
        })
        .await
        .unwrap();
    let Some(get_owner_response::Assignment::Active(lease)) =
        client.get_owner(req).await.unwrap().into_inner().assignment
    else {
        panic!()
    };
    assert_eq!(lease.owner, Some(owner));
}
