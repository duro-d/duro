//! Exercise the proposed contract using only its public gRPC surface.
//! External mode requires a disposable database with no live controller.
use std::time::{Duration, Instant};

use duro_state_client::{Client, Error, Operation, classify, healthy, pb::*};
use duro_worker::Config;
use fence_transfer_request::Authority;
use load_execution_response::Observation as Load;
use lookup_operation_response::Observation as Lookup;
use tonic::transport::{Channel, Endpoint};

use super::support::{Node, Storage, invoke, json, ok, process::provision, quota};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

async fn reservation(store: &mut Storage, node: &Node) {
    use reserve_create_response::Outcome as Reserve;
    let id = uuid::Uuid::new_v4().to_string();
    let op = CreateOperation {
        object_id: id.clone(),
        request_id: "init".into(),
        r#type: "Quota".into(),
        version: "1".into(),
        input: Some(json(r#"{"limit":-1}"#)),
    };
    let request = ReserveCreateRequest {
        controller_term: 1,
        operation: Some(op.clone()),
        target_worker_id: node.id(),
        reservation_token: uuid::Uuid::new_v4().into_bytes().to_vec(),
    };
    let Some(Reserve::Reservation(first)) = store
        .reserve_create(request.clone())
        .await
        .unwrap()
        .into_inner()
        .outcome
    else {
        panic!()
    };
    let owner = first.lease.unwrap().owner.unwrap();
    node.activate(&owner, None).await.unwrap();
    let abandon = AbandonCreateRequest {
        controller_term: 1,
        owner: Some(owner.clone()),
        request_id: op.request_id.clone(),
        reservation_token: first.reservation_token.clone(),
    };
    for _ in 0..2 {
        store.abandon_create(abandon.clone()).await.unwrap();
    }
    let retry = ReserveCreateRequest {
        reservation_token: uuid::Uuid::new_v4().into_bytes().to_vec(),
        ..request
    };
    let Some(Reserve::Reservation(second)) = store
        .reserve_create(retry.clone())
        .await
        .unwrap()
        .into_inner()
        .outcome
    else {
        panic!()
    };
    let next = second.lease.unwrap().owner.unwrap();
    assert!(next.epoch > owner.epoch);
    let late = CreateObjectRequest {
        owner: Some(owner),
        operation: Some(op.clone()),
        reservation_token: first.reservation_token,
    };
    assert_eq!(node.create(&late).await, Err(Error::StaleOwner));
    node.activate(&next, None).await.unwrap();
    let result = node
        .create(&CreateObjectRequest {
            owner: Some(next),
            operation: Some(op.clone()),
            reservation_token: second.reservation_token,
        })
        .await
        .unwrap();
    assert_eq!(
        result,
        operation_result::Outcome::DomainRejection("Invalid quota".into())
    );
    let receipt = OperationResult {
        outcome: Some(result),
    };
    assert_eq!(
        store
            .lookup_operation(LookupOperationRequest::from(Operation::Create(op)))
            .await
            .unwrap()
            .into_inner()
            .observation,
        Some(Lookup::Completed(receipt.clone()))
    );
    assert_eq!(
        store
            .reserve_create(retry)
            .await
            .unwrap()
            .into_inner()
            .outcome,
        Some(Reserve::Completed(receipt))
    );
    assert_eq!(
        classify(
            &store
                .describe_object(DescribeObjectRequest { object_id: id })
                .await
                .unwrap_err()
        ),
        Error::NotFound
    );
}

async fn renewal(store: &mut Storage, node: &Node, owner: &Owner) {
    let Some(get_owner_response::Assignment::Active(lease)) = store
        .get_owner(GetOwnerRequest {
            object_id: owner.object_id.clone(),
        })
        .await
        .unwrap()
        .into_inner()
        .assignment
    else {
        panic!()
    };
    assert_eq!(lease.owner.as_ref(), Some(owner));
    assert!(lease.lease_until.is_some());
    assert_eq!(
        node.confirm(std::slice::from_ref(owner)).await.unwrap(),
        vec![owner.clone()]
    );
    let batch = RenewLeasesRequest {
        controller_term: 1,
        renewals: vec![LeaseRenewal {
            owner: lease.owner,
            expected_lease_until: lease.lease_until,
        }],
    };
    let renewed = store
        .renew_leases(batch.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(renewed.results.len(), 1);
    assert_eq!(renewed.results[0].requested_owner.as_ref(), Some(owner));
    let Some(lease_renewal_result::Outcome::Current(now)) = &renewed.results[0].outcome else {
        panic!()
    };
    assert_eq!(now.owner.as_ref(), Some(owner));
    assert!(now.lease_until.is_some());
    // Repeating the same observation must not extend the lease twice.
    assert_eq!(
        store.renew_leases(batch).await.unwrap().into_inner(),
        renewed
    );
}

async fn verify(state: Channel) {
    assert!(healthy(state.clone(), end()).await);
    let mut store = Storage::new(state.clone());
    let client = Client::new(state.clone());
    let node = Node::new(state.clone(), Config::default()).await;
    let target = Node::new(state, Config::default()).await;
    store
        .register_controller_term(RegisterControllerTermRequest { controller_term: 1 })
        .await
        .unwrap();
    let pkg = quota();
    let code = node
        .rpc
        .clone()
        .validate_code(ValidateCodeRequest {
            code_package: Some(pkg.clone()),
        })
        .await
        .unwrap()
        .into_inner()
        .validated
        .unwrap();
    for _ in 0..2 {
        let registered = store
            .register_type(RegisterTypeRequest {
                code: Some(pkg.clone()),
            })
            .await
            .unwrap()
            .into_inner()
            .code;
        assert_eq!(registered.as_ref(), Some(&code));
    }
    assert_eq!(client.package(code.clone(), end()).await.unwrap(), pkg);
    reservation(&mut store, &node).await;
    let id = uuid::Uuid::new_v4().to_string();
    let owner = provision(node.rpc.clone(), node.id(), store.clone(), &id).await;
    renewal(&mut store, &node, &owner).await;
    let original = node
        .invoke(
            &owner,
            "read",
            "getRemaining",
            r#"{"x":[1,9007199254740993],"y":null}"#,
        )
        .await;
    assert_eq!(original, Ok(ok(r#"{"remaining":10}"#)));
    assert_eq!(
        node.invoke(
            &owner,
            "read",
            "getRemaining",
            r#"{"y":null,"x":[1,9007199254740992]}"#
        )
        .await,
        Err(Error::RequestIdConflict)
    );
    let op = Operation::Invoke(
        invoke(&owner, "pay", "spend", r#"{"amount":3}"#)
            .operation
            .unwrap(),
    );
    let load = LoadExecutionRequest {
        owner: Some(owner.clone()),
        operation: Some(op.clone().into()),
        ..Default::default()
    };
    let Load::Snapshot(before) = client.load(load.clone(), end()).await.unwrap() else {
        panic!()
    };
    assert_eq!(before.owner.as_ref(), Some(&owner));
    assert_eq!(before.code.as_ref(), Some(&code));
    assert!(!before.reserved && before.revision > 0);
    assert_eq!(before.data.unwrap().kv["remaining"], json("10"));
    let pending = ResolveCommitRequest {
        owner: Some(owner.clone()),
        operation: Some(op.clone().into()),
        expected_revision: before.revision,
    };
    for _ in 0..2 {
        assert_eq!(
            client.resolve(pending.clone(), end()).await,
            Ok(Lookup::Absent(()))
        );
    }
    let outcome = OperationResult {
        outcome: Some(ok(r#"{"remaining":7}"#)),
    };
    let late = CommitExecutionRequest {
        owner: Some(owner.clone()),
        operation: Some(op.clone().into()),
        code: Some(code),
        expected_revision: before.revision,
        changes: vec![KeyChange {
            key: "remaining".into(),
            value: Some(json("7")),
        }],
        outcome: Some(outcome.clone()),
        ..Default::default()
    };
    assert_eq!(
        client.commit(late.clone(), end()).await,
        Err(Error::StaleOwner)
    );
    let Load::Snapshot(after) = client.load(load.clone(), end()).await.unwrap() else {
        panic!()
    };
    assert!(after.revision > before.revision);
    assert_eq!(after.data.unwrap().kv["remaining"], json("10"));
    let (a, b) = tokio::join!(node.spend(&owner, "pay", 3), node.spend(&owner, "pay", 3));
    assert_eq!(a, b);
    assert_eq!(a, Ok(ok(r#"{"remaining":7}"#)));
    let resolution = ResolveCommitRequest {
        expected_revision: after.revision,
        ..pending
    };
    assert_eq!(
        client.resolve(resolution, end()).await,
        Ok(Lookup::Completed(outcome.clone()))
    );
    assert_eq!(
        client.load(load, end()).await,
        Ok(Load::Completed(outcome.clone()))
    );
    let ack = client
        .commit(
            CommitExecutionRequest {
                expected_revision: after.revision,
                ..late.clone()
            },
            end(),
        )
        .await
        .unwrap();
    assert_eq!(ack.applied_revision, 0);
    assert_eq!(ack.outcome, Some(outcome));
    assert_eq!(
        node.spend(&owner, "pay", 4).await,
        Err(Error::RequestIdConflict)
    );

    // A different operation won the key. Resolution must still be able
    // to fence the losing attempt, without returning the winner's receipt.
    let conflict = Operation::Invoke(
        invoke(&owner, "pay", "spend", r#"{"amount":4}"#)
            .operation
            .unwrap(),
    );
    assert_eq!(
        client
            .resolve(
                ResolveCommitRequest {
                    owner: Some(owner.clone()),
                    operation: Some(conflict.into()),
                    expected_revision: after.revision,
                },
                end()
            )
            .await,
        Ok(Lookup::Absent(()))
    );

    let transition = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        node.drain(&owner, &transition).await,
        Err(Error::StaleOwner)
    );
    store
        .begin_transfer(BeginTransferRequest {
            controller_term: 1,
            source: Some(owner.clone()),
            object_id: id.clone(),
            target_worker_id: target.id(),
            transition_id: transition.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let pending = store
        .list_placements(ListPlacementsRequest {
            filter: Some(list_placements_request::Filter::Pending(())),
            page_size: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(pending.placements.len(), 1);
    let Some(placement_entry::Assignment::Transfer(t)) = &pending.placements[0].assignment else {
        panic!()
    };
    assert_eq!(t.transition_id, transition);
    assert_eq!(t.phase(), TransferPhase::Draining);
    assert_eq!(
        node.drain(&owner, &transition).await,
        Ok(DrainPhase::Drained)
    );
    // Source admission is closed and the target has not been activated.
    // These reads must be possible without any worker invocation.
    let description = store
        .describe_object(DescribeObjectRequest {
            object_id: id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(description.object_id, id);
    assert_eq!(description.code, late.code);
    assert_eq!(description.methods, pkg.manifest.unwrap().methods);
    assert_eq!(
        store
            .read_object(ReadObjectRequest {
                object_id: id.clone()
            })
            .await
            .unwrap()
            .into_inner()
            .kv["remaining"],
        json("7")
    );
    let transfer = store
        .fence_transfer(FenceTransferRequest {
            controller_term: 1,
            source: Some(owner.clone()),
            transition_id: transition.clone(),
            authority: Some(Authority::DrainAcknowledged(())),
        })
        .await
        .unwrap()
        .into_inner()
        .transfer
        .unwrap();
    let next = transfer.target.unwrap().owner.unwrap();
    assert!(next.epoch > owner.epoch);
    assert_eq!(next.worker_id, target.id());
    assert_eq!(target.activate(&next, None).await, Err(Error::StaleOwner));
    target.activate(&next, Some(&transition)).await.unwrap();
    assert_eq!(target.spend(&next, "next", 2).await, Err(Error::StaleOwner));
    store
        .finish_transfer(FinishTransferRequest {
            controller_term: 1,
            activated_owner: Some(next.clone()),
            transition_id: transition.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        node.drain(&owner, &transition).await,
        Ok(DrainPhase::Drained)
    );
    // Use the target's actual current revision. A stale revision alone
    // must not be the reason this old owner's commit fails.
    let Load::Snapshot(current) = client
        .load(
            LoadExecutionRequest {
                owner: Some(next.clone()),
                ..Default::default()
            },
            end(),
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(current.revision > 0);
    let old_op = invoke(&owner, "late", "spend", r#"{"amount":3}"#)
        .operation
        .unwrap();
    assert_eq!(
        client
            .commit(
                CommitExecutionRequest {
                    operation: Some(Operation::Invoke(old_op).into()),
                    expected_revision: current.revision,
                    ..late
                },
                end()
            )
            .await,
        Err(Error::StaleOwner)
    );
    assert_eq!(
        target.spend(&next, "pay", 3).await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    assert_eq!(
        target.spend(&next, "next", 2).await,
        Ok(ok(r#"{"remaining":5}"#))
    );
    assert_eq!(
        target
            .invoke(
                &next,
                "read",
                "getRemaining",
                r#"{"y":null,"x":[1.0,9007199254740993]}"#
            )
            .await,
        original
    );
    assert_eq!(
        target.invoke(&next, "fresh", "getRemaining", "null").await,
        Ok(ok(r#"{"remaining":5}"#))
    );
    assert_eq!(
        store
            .read_object(ReadObjectRequest { object_id: id })
            .await
            .unwrap()
            .into_inner()
            .kv["remaining"],
        json("5")
    );
    store
        .register_controller_term(RegisterControllerTermRequest { controller_term: 2 })
        .await
        .unwrap();
    let bad = store
        .register_controller_term(RegisterControllerTermRequest { controller_term: 1 })
        .await
        .unwrap_err();
    assert_eq!(classify(&bad), Error::StaleController);
}

#[tokio::test]
async fn proposed_storage_wire_contract() {
    let stand = duro_state_client::stand::Stand::new(Duration::from_secs(30));
    tokio::time::timeout(Duration::from_secs(30), verify(stand.in_process().await))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "set DURO_CONTRACT_STATE to an isolated fresh gRPC test database"]
async fn external_storage_wire_contract() {
    let endpoint =
        std::env::var("DURO_CONTRACT_STATE").expect("isolated storage endpoint required");
    let channel = Endpoint::from_shared(endpoint)
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), verify(channel))
        .await
        .unwrap();
}
