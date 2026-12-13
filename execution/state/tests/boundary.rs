use std::time::{Duration, Instant};

use duro_state_client::{
    Client, Error, Operation, classify, healthy,
    pb::*,
    stand::{Point, Stand},
};
use load_execution_response::Observation as Load;
use lookup_operation_response::Observation as Lookup;
use operation_result::Outcome;
use placement_service_client::PlacementServiceClient;
use reserve_create_response::Outcome as Reserve;
use sha2::{Digest, Sha256};
use tonic::transport::{Channel, Endpoint};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn json(s: &str) -> JsonValue {
    JsonValue {
        utf8: s.as_bytes().to_vec(),
    }
}
fn result(s: &str) -> OperationResult {
    OperationResult {
        outcome: Some(Outcome::Result(json(s))),
    }
}
fn put(key: &str, value: &str) -> KeyChange {
    KeyChange {
        key: key.into(),
        value: Some(json(value)),
    }
}

struct Lab {
    stand: Stand,
    state: Client,
    placement: PlacementServiceClient<Channel>,
    owner: Owner,
    code: CodeRef,
    reservation: CreateOperation,
}

fn request(create: CreateOperation, token: u8) -> ReserveCreateRequest {
    ReserveCreateRequest {
        controller_term: 1,
        operation: Some(create),
        target_worker_id: "A".into(),
        reservation_token: vec![token],
    }
}

impl Lab {
    async fn new() -> Self {
        let stand = Stand::new(Duration::from_secs(30));
        let channel = if std::env::var("DURO_TEST_TRANSPORT").as_deref() == Ok("duplex") {
            stand.clone().in_process().await
        } else {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(stand.clone().serve(listener, std::future::pending()));
            Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect()
                .await
                .unwrap()
        };
        assert!(healthy(channel.clone(), end()).await);
        let state = Client::new(channel.clone());
        let mut placement = PlacementServiceClient::new(channel);
        placement
            .register_controller_term(RegisterControllerTermRequest { controller_term: 1 })
            .await
            .unwrap();
        let bundle = include_bytes!("../../../routing/e2e/fixtures/quota.js").to_vec();
        let code = CodeRef {
            r#type: "Quota".into(),
            version: "1".into(),
            sha256: Sha256::digest(&bundle).to_vec(),
        };
        let manifest = CodeManifest {
            code: Some(code.clone()),
            format: "esm".into(),
            runtime: "javascript-v8".into(),
            methods: vec!["spend".into(), "getRemaining".into()],
        };
        let pkg = CodePackage {
            manifest: Some(manifest),
            bundle,
        };
        placement
            .register_type(RegisterTypeRequest {
                code: Some(pkg.clone()),
            })
            .await
            .unwrap();
        assert_eq!(state.package(code.clone(), end()).await.unwrap(), pkg);
        let reservation = CreateOperation {
            object_id: "id".into(),
            request_id: "init".into(),
            r#type: "Quota".into(),
            version: "1".into(),
            input: Some(json(r#"{"limit":10}"#)),
        };
        let res = placement
            .reserve_create(request(reservation.clone(), 1))
            .await
            .unwrap()
            .into_inner();
        let Some(Reserve::Reservation(res)) = res.outcome else {
            panic!()
        };
        let owner = res.lease.unwrap().owner.unwrap();
        Self {
            stand,
            state,
            placement,
            owner,
            code,
            reservation,
        }
    }

    fn init(&self) -> CommitExecutionRequest {
        CommitExecutionRequest {
            owner: Some(self.owner.clone()),
            code: Some(self.code.clone()),
            operation: Some(Operation::Create(self.reservation.clone()).into()),
            reservation_token: vec![1],
            expected_revision: 1,
            changes: vec![put("remaining", "10"), put("missing", "null")],
            outcome: Some(result("null")),
        }
    }

    fn invoke(&self, revision: u64) -> CommitExecutionRequest {
        let op = InvokeOperation {
            object_id: "id".into(),
            request_id: "call".into(),
            method: "spend".into(),
            argument: Some(json(r#"{"amount":7,"n":9007199254740993}"#)),
        };
        CommitExecutionRequest {
            owner: Some(self.owner.clone()),
            code: Some(self.code.clone()),
            expected_revision: revision,
            operation: Some(Operation::Invoke(op).into()),
            reservation_token: vec![],
            changes: vec![
                put("remaining", "3"),
                KeyChange {
                    key: "missing".into(),
                    value: None,
                },
            ],
            outcome: Some(result("3")),
        }
    }

    fn load(&self) -> LoadExecutionRequest {
        LoadExecutionRequest {
            owner: Some(self.owner.clone()),
            ..Default::default()
        }
    }

    async fn create(&self) {
        let Load::Snapshot(pending) = self.state.load(self.load(), end()).await.unwrap() else {
            panic!()
        };
        assert!(pending.reserved && pending.data.unwrap().kv.is_empty());
        assert_eq!(
            self.state
                .commit(self.init(), end())
                .await
                .unwrap()
                .applied_revision,
            2
        );
    }

    async fn read(&mut self) -> ReadObjectResponse {
        self.placement
            .read_object(ReadObjectRequest {
                object_id: "id".into(),
            })
            .await
            .unwrap()
            .into_inner()
    }
}

fn resolve(r: &CommitExecutionRequest) -> ResolveCommitRequest {
    ResolveCommitRequest {
        owner: r.owner.clone(),
        operation: r.operation.clone(),
        expected_revision: r.expected_revision,
    }
}

#[tokio::test]
async fn atomic_creation_cache_and_replay_over_grpc() {
    let mut lab = Lab::new().await;
    lab.create().await;
    assert_eq!(
        lab.state
            .commit(lab.init(), end())
            .await
            .unwrap()
            .applied_revision,
        0
    );
    let mut load = lab.load();
    load.cached_revision = 2;
    let Load::Snapshot(hit) = lab.state.load(load.clone(), end()).await.unwrap() else {
        panic!()
    };
    assert!(hit.data.is_none() && !hit.reserved);
    let first = lab.invoke(2);
    let (a, b) = tokio::join!(
        lab.state.commit(first.clone(), end()),
        lab.state.commit(first.clone(), end())
    );
    let mut revisions = [a.unwrap().applied_revision, b.unwrap().applied_revision];
    revisions.sort();
    assert_eq!(revisions, [0, 3]);
    let kv = lab.read().await.kv;
    assert_eq!(kv["remaining"], json("3"));
    assert!(!kv.contains_key("missing"));
    let mut op = first.operation.unwrap().operation.unwrap();
    let Operation::Invoke(ref mut op) = op else {
        panic!()
    };
    op.argument = Some(json(r#"{"n":9007199254740993,"amount":7.0}"#));
    load.operation = Some(Operation::Invoke(op.clone()).into());
    assert_eq!(
        lab.state.load(load.clone(), end()).await,
        Ok(Load::Completed(result("3")))
    );
    op.argument = Some(json(r#"{"n":9007199254740992,"amount":7.0}"#));
    load.operation = Some(Operation::Invoke(op.clone()).into());
    assert_eq!(
        lab.state.load(load, end()).await,
        Err(Error::RequestIdConflict)
    );
}

#[tokio::test]
async fn rejected_init_retains_receipt_without_object_and_allows_new_id() {
    let mut lab = Lab::new().await;
    let mut init = lab.init();
    init.outcome = Some(OperationResult {
        outcome: Some(Outcome::DomainRejection("quota".into())),
    });
    assert_eq!(
        lab.state.commit(init.clone(), end()).await,
        Err(Error::InvalidArgument)
    );
    init.changes.clear();
    lab.state.commit(init.clone(), end()).await.unwrap();
    let read = lab
        .placement
        .read_object(ReadObjectRequest {
            object_id: "id".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(classify(&read), Error::NotFound);
    let replay = lab
        .placement
        .reserve_create(request(lab.reservation.clone(), 2))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay.outcome, init.outcome.map(Reserve::Completed));
    let mut fresh = lab.reservation.clone();
    fresh.request_id = "retry".into();
    let grant = lab
        .placement
        .reserve_create(request(fresh, 3))
        .await
        .unwrap()
        .into_inner();
    let Some(Reserve::Reservation(res)) = grant.outcome else {
        panic!()
    };
    assert!(res.lease.unwrap().owner.unwrap().epoch > lab.owner.epoch);
    assert_eq!(
        lab.state.commit(lab.init(), end()).await,
        Err(Error::StaleOwner)
    );
}

#[tokio::test]
async fn abandonment_and_expiration_both_fence_late_init() {
    let mut lab = Lab::new().await;
    let abandon = AbandonCreateRequest {
        controller_term: 1,
        owner: Some(lab.owner.clone()),
        request_id: "init".into(),
        reservation_token: vec![1],
    };
    for _ in 0..2 {
        lab.placement.abandon_create(abandon.clone()).await.unwrap();
    }
    assert_eq!(
        lab.state.commit(lab.init(), end()).await,
        Err(Error::StaleOwner)
    );
    let stale = lab
        .placement
        .reserve_create(request(lab.reservation.clone(), 1))
        .await
        .unwrap_err();
    assert_eq!(classify(&stale), Error::StaleOwner);
    let grant = lab
        .placement
        .reserve_create(request(lab.reservation.clone(), 2))
        .await
        .unwrap()
        .into_inner();
    let Some(Reserve::Reservation(res)) = grant.outcome else {
        panic!()
    };
    let mut fresh = lab.init();
    fresh.owner = res.lease.unwrap().owner;
    fresh.reservation_token = vec![2];
    lab.stand.expire("id");
    assert_eq!(lab.state.commit(fresh, end()).await, Err(Error::StaleOwner));
}

#[tokio::test]
async fn absence_is_a_fence_even_when_the_commit_is_still_on_the_wire() {
    let mut lab = Lab::new().await;
    lab.create().await;
    let commit = lab.invoke(2);
    let pause = lab.stand.pause_next("id", Point::BeforeCommit);
    let client = lab.state.clone();
    let delayed = commit.clone();
    let task = tokio::spawn(async move { client.commit(delayed, end()).await });
    pause.entered.await.unwrap();
    let barrier = resolve(&commit);
    for _ in 0..2 {
        assert_eq!(
            lab.state.resolve(barrier.clone(), end()).await,
            Ok(Lookup::Absent(()))
        );
    }
    pause.resume.send(()).unwrap();
    assert_eq!(task.await.unwrap(), Err(Error::StaleOwner));
    assert_eq!(lab.read().await.kv["remaining"], json("10"));
    assert_eq!(
        lab.state
            .commit(lab.invoke(3), end())
            .await
            .unwrap()
            .applied_revision,
        4
    );
    assert_eq!(lab.read().await.kv["remaining"], json("3"));
}

#[tokio::test]
async fn failures_on_each_side_of_commit_have_distinct_resolutions() {
    for point in [Point::BeforeCommit, Point::AfterCommit] {
        let mut lab = Lab::new().await;
        lab.create().await;
        let mut cmd = lab.invoke(2);
        // No-write methods still record the observed answer.
        cmd.changes.clear();
        cmd.outcome = Some(result("10"));
        lab.stand.fail_next("id", point);
        assert_eq!(
            lab.state.commit(cmd.clone(), end()).await,
            Err(Error::Unavailable)
        );
        lab.stand.set_confirmed(false);
        assert_eq!(
            lab.state.resolve(resolve(&cmd), end()).await,
            Err(Error::Unavailable)
        );
        assert_eq!(
            lab.state.load(lab.load(), end()).await,
            Err(Error::Unavailable)
        );
        lab.stand.set_confirmed(true);
        let observed = lab.state.resolve(resolve(&cmd), end()).await.unwrap();
        assert_eq!(
            observed,
            if point == Point::BeforeCommit {
                Lookup::Absent(())
            } else {
                Lookup::Completed(result("10"))
            }
        );
        assert_eq!(lab.read().await.kv["remaining"], json("10"));
    }
}

#[tokio::test]
async fn active_transfer_cannot_be_reopened_and_target_requires_an_exact_ack() {
    use fence_transfer_request::Authority;
    let mut lab = Lab::new().await;
    lab.create().await;
    let r = BeginTransferRequest {
        controller_term: 1,
        object_id: "id".into(),
        source: Some(lab.owner.clone()),
        target_worker_id: "B".into(),
        transition_id: "t".into(),
        ..Default::default()
    };
    lab.placement.begin_transfer(r).await.unwrap();
    assert_eq!(
        lab.state.load(lab.load(), end()).await,
        Err(Error::StaleOwner)
    );
    assert!(
        lab.state
            .check_drain(lab.owner.clone(), "bad".into(), end())
            .await
            .is_err()
    );
    let t = lab
        .state
        .check_drain(lab.owner.clone(), "t".into(), end())
        .await
        .unwrap();
    assert_eq!(t.phase(), TransferPhase::Draining);
    let fence = FenceTransferRequest {
        controller_term: 1,
        transition_id: "t".into(),
        source: Some(lab.owner.clone()),
        authority: Some(Authority::RequireExpiredLease(())),
    };
    assert_eq!(
        classify(
            &lab.placement
                .fence_transfer(fence.clone())
                .await
                .unwrap_err()
        ),
        Error::Unavailable
    );
    lab.stand.expire("id");
    let grant = lab
        .placement
        .fence_transfer(fence)
        .await
        .unwrap()
        .into_inner()
        .transfer
        .unwrap();
    let target = grant.target.unwrap().owner.unwrap();
    assert!(target.epoch > lab.owner.epoch);
    assert_eq!(
        lab.state.commit(lab.invoke(2), end()).await,
        Err(Error::StaleOwner)
    );
    let mut load = lab.load();
    load.owner = Some(target.clone());
    assert_eq!(
        lab.state.load(load.clone(), end()).await,
        Err(Error::StaleOwner)
    );
    load.transition_id = "t".into();
    let Load::Snapshot(s) = lab.state.load(load, end()).await.unwrap() else {
        panic!()
    };
    assert_eq!(s.data.unwrap().kv["remaining"], json("10"));
    lab.placement
        .finish_transfer(FinishTransferRequest {
            controller_term: 1,
            activated_owner: Some(target.clone()),
            transition_id: "t".into(),
        })
        .await
        .unwrap();
    let mut replay = lab.invoke(1);
    replay.owner = Some(target);
    lab.state.commit(replay, end()).await.unwrap();
    assert_eq!(lab.read().await.kv["remaining"], json("3"));
}

#[tokio::test]
async fn size_and_code_checks_precede_any_mutation() {
    let mut lab = Lab::new().await;
    lab.create().await;
    for key in ["a".repeat(257), "я".repeat(129)] {
        let mut cmd = lab.invoke(2);
        cmd.changes.push(put(&key, "null"));
        assert_eq!(
            lab.state.commit(cmd, end()).await,
            Err(Error::LimitExceeded)
        );
    }
    let mut cmd = lab.invoke(2);
    cmd.code.as_mut().unwrap().sha256[0] ^= 1;
    assert_eq!(lab.state.commit(cmd, end()).await, Err(Error::StaleOwner));
    let mut cmd = lab.invoke(2);
    cmd.changes.push(put("remaining", "1"));
    assert_eq!(
        lab.state.commit(cmd, end()).await,
        Err(Error::InvalidArgument)
    );
    assert_eq!(
        lab.state.commit(lab.invoke(2), Instant::now()).await,
        Err(Error::Unavailable)
    );
    assert_eq!(lab.read().await.kv["remaining"], json("10"));
    assert_eq!(
        lab.state
            .commit(lab.invoke(2), end())
            .await
            .unwrap()
            .applied_revision,
        3
    );
}

#[tokio::test]
async fn controller_term_paged_renewals_and_competing_creates() {
    use list_placements_request::Filter;
    use placement_entry::Assignment;
    let mut lab = Lab::new().await;
    let mut duplicate = request(lab.reservation.clone(), 2);
    duplicate.target_worker_id = "B".into();
    let result = lab
        .placement
        .reserve_create(duplicate)
        .await
        .unwrap()
        .into_inner();
    let Some(Reserve::Reservation(res)) = result.outcome else {
        panic!()
    };
    assert_eq!(res.reservation_token, [1]);
    let mut different = lab.reservation.clone();
    different.request_id = "other".into();
    assert_eq!(
        classify(
            &lab.placement
                .reserve_create(request(different.clone(), 3))
                .await
                .unwrap_err()
        ),
        Error::Unavailable
    );
    lab.create().await;
    assert_eq!(
        classify(
            &lab.placement
                .reserve_create(request(different.clone(), 3))
                .await
                .unwrap_err()
        ),
        Error::ObjectAlreadyExists
    );
    different.object_id = "next".into();
    lab.placement
        .reserve_create(request(different.clone(), 3))
        .await
        .unwrap();
    let mut list = ListPlacementsRequest {
        filter: Some(Filter::WorkerId("A".into())),
        page_size: 1,
        page_token: vec![],
    };
    let first = lab
        .placement
        .list_placements(list.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.placements.len(), 1);
    let Some(Assignment::Assigned(old)) = first.placements[0].assignment.clone() else {
        panic!()
    };
    assert_eq!(old.owner, Some(lab.owner.clone()));
    assert!(!first.next_page_token.is_empty());
    list.page_token = first.next_page_token;
    let next = lab
        .placement
        .list_placements(list.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next.placements[0].assignment,
        Some(Assignment::Reservation(_))
    ));
    assert!(next.next_page_token.is_empty());
    list.filter = Some(Filter::Expired(()));
    assert_eq!(
        classify(&lab.placement.list_placements(list).await.unwrap_err()),
        Error::InvalidArgument
    );
    let req = RenewLeasesRequest {
        controller_term: 1,
        renewals: vec![LeaseRenewal {
            owner: old.owner,
            expected_lease_until: old.lease_until,
        }],
    };
    let once = lab
        .placement
        .renew_leases(req.clone())
        .await
        .unwrap()
        .into_inner();
    let twice = lab
        .placement
        .renew_leases(req.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        once.results[0].outcome,
        Some(lease_renewal_result::Outcome::Current(_))
    ));
    assert_eq!(once, twice);
    lab.placement
        .register_controller_term(RegisterControllerTermRequest { controller_term: 2 })
        .await
        .unwrap();
    assert_eq!(
        classify(&lab.placement.renew_leases(req).await.unwrap_err()),
        Error::StaleController
    );
}

#[tokio::test]
async fn full_snapshot_fits_in_a_single_grpc_frame() {
    let lab = Lab::new().await;
    let mut init = lab.init();
    init.changes = vec![put("x", &format!("\"{}\"", "a".repeat((1 << 20) - 3)))];
    lab.state.commit(init, end()).await.unwrap();
    let Load::Snapshot(s) = lab.state.load(lab.load(), end()).await.unwrap() else {
        panic!()
    };
    assert_eq!(s.data.unwrap().kv["x"].utf8.len(), (1 << 20) - 1);
    assert_eq!(
        lab.state.commit(lab.invoke(2), end()).await,
        Err(Error::LimitExceeded)
    );
}

#[tokio::test]
async fn resolving_a_lost_attempt_does_not_confuse_a_different_winner() {
    let mut lab = Lab::new().await;
    lab.create().await;
    let original = lab.invoke(2);
    let mut winner = original.clone();
    let Some(Operation::Invoke(i)) = &mut winner.operation.as_mut().unwrap().operation else {
        panic!()
    };
    i.argument = Some(json(r#"{"amount":1}"#));
    winner.changes = vec![put("remaining", "9")];
    winner.outcome = Some(result("9"));
    let pause = lab.stand.pause_next("id", Point::BeforeCommit);
    let client = lab.state.clone();
    let late = original.clone();
    let task = tokio::spawn(async move { client.commit(late, end()).await });
    pause.entered.await.unwrap();
    let ack = lab.state.commit(winner.clone(), end()).await.unwrap();
    assert_eq!(ack.applied_revision, 3);
    for _ in 0..2 {
        assert_eq!(
            lab.state.resolve(resolve(&original), end()).await,
            Ok(Lookup::Absent(()))
        );
        assert_eq!(
            lab.state.resolve(resolve(&winner), end()).await,
            Ok(Lookup::Completed(result("9")))
        );
    }
    pause.resume.send(()).unwrap();
    assert_eq!(task.await.unwrap(), Err(Error::RequestIdConflict));
    let mut load = lab.load();
    load.operation = original.operation;
    assert_eq!(
        lab.state.load(load, end()).await,
        Err(Error::RequestIdConflict)
    );
    let Load::Snapshot(s) = lab.state.load(lab.load(), end()).await.unwrap() else {
        panic!()
    };
    assert_eq!(s.revision, 3);
    assert_eq!(lab.read().await.kv["remaining"], json("9"));
}

#[tokio::test]
async fn expiry_and_controller_rollover_during_activation_require_a_new_target() {
    use fence_transfer_request::Authority;
    let mut lab = Lab::new().await;
    lab.create().await;
    let begin = BeginTransferRequest {
        controller_term: 1,
        object_id: "id".into(),
        transition_id: "one".into(),
        source: Some(lab.owner.clone()),
        target_worker_id: "B".into(),
        ..Default::default()
    };
    let t = lab
        .placement
        .begin_transfer(begin.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        lab.placement
            .begin_transfer(begin)
            .await
            .unwrap()
            .into_inner(),
        t
    );
    let fence = FenceTransferRequest {
        controller_term: 1,
        source: Some(lab.owner.clone()),
        transition_id: "one".into(),
        authority: Some(Authority::DrainAcknowledged(())),
    };
    let b = lab
        .placement
        .fence_transfer(fence.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        lab.placement
            .fence_transfer(fence.clone())
            .await
            .unwrap()
            .into_inner(),
        b
    );
    let b = b.transfer.unwrap().target.unwrap().owner.unwrap();
    lab.placement
        .register_controller_term(RegisterControllerTermRequest { controller_term: 2 })
        .await
        .unwrap();
    assert_eq!(
        classify(&lab.placement.fence_transfer(fence).await.unwrap_err()),
        Error::StaleController
    );
    let replace = BeginTransferRequest {
        controller_term: 2,
        object_id: "id".into(),
        transition_id: "two".into(),
        source: Some(b.clone()),
        target_worker_id: "C".into(),
        replaces_transition_id: Some("one".into()),
    };
    assert_eq!(
        classify(
            &lab.placement
                .begin_transfer(replace.clone())
                .await
                .unwrap_err()
        ),
        Error::StaleOwner
    );
    lab.stand.expire("id");
    let late = FinishTransferRequest {
        controller_term: 2,
        transition_id: "one".into(),
        activated_owner: Some(b.clone()),
    };
    assert_eq!(
        classify(
            &lab.placement
                .finish_transfer(late.clone())
                .await
                .unwrap_err()
        ),
        Error::StaleOwner
    );
    let mut wrong = replace.clone();
    wrong.replaces_transition_id = Some("bogus".into());
    assert_eq!(
        classify(&lab.placement.begin_transfer(wrong).await.unwrap_err()),
        Error::StaleOwner
    );
    let t = lab
        .placement
        .begin_transfer(replace)
        .await
        .unwrap()
        .into_inner()
        .transfer
        .unwrap();
    assert_eq!(t.phase(), TransferPhase::Activating);
    let c = t.target.unwrap().owner.unwrap();
    assert!(c.epoch > b.epoch);
    assert_eq!(
        classify(&lab.placement.finish_transfer(late).await.unwrap_err()),
        Error::StaleOwner
    );
    let mut load = lab.load();
    load.owner = Some(c.clone());
    load.transition_id = "two".into();
    let Load::Snapshot(s) = lab.state.load(load, end()).await.unwrap() else {
        panic!()
    };
    assert_eq!(s.data.unwrap().kv["remaining"], json("10"));
    for _ in 0..2 {
        lab.placement
            .finish_transfer(FinishTransferRequest {
                controller_term: 2,
                transition_id: "two".into(),
                activated_owner: Some(c.clone()),
            })
            .await
            .unwrap();
    }
    let mut old = lab.invoke(1);
    old.owner = Some(b);
    assert_eq!(lab.state.commit(old, end()).await, Err(Error::StaleOwner));
    let mut good = lab.invoke(s.revision);
    good.owner = Some(c);
    lab.state.commit(good, end()).await.unwrap();
    assert_eq!(lab.read().await.kv["remaining"], json("3"));
}

#[tokio::test]
async fn both_kv_and_receipt_cross_the_commit_boundary_together() {
    for point in [Point::BeforeCommit, Point::AfterCommit] {
        let mut lab = Lab::new().await;
        lab.create().await;
        let cmd = lab.invoke(2);
        let op = cmd.operation.clone().unwrap();
        let pause = lab.stand.pause_next("id", point);
        let client = lab.state.clone();
        let task = tokio::spawn(async move { client.commit(cmd, end()).await });
        pause.entered.await.unwrap();
        let data = lab.read().await.kv;
        let receipt = lab
            .placement
            .lookup_operation(op.clone())
            .await
            .unwrap()
            .into_inner()
            .observation
            .unwrap();
        if point == Point::BeforeCommit {
            assert_eq!(data["remaining"], json("10"));
            assert_eq!(data["missing"], json("null"));
            assert_eq!(receipt, Lookup::Absent(()));
        } else {
            assert_eq!(data["remaining"], json("3"));
            assert!(!data.contains_key("missing"));
            assert_eq!(receipt, Lookup::Completed(result("3")));
        }
        pause.resume.send(()).unwrap();
        task.await.unwrap().unwrap();
        let data = lab.read().await.kv;
        assert_eq!(data["remaining"], json("3"));
        assert!(!data.contains_key("missing"));
        assert_eq!(
            lab.placement
                .lookup_operation(op)
                .await
                .unwrap()
                .into_inner()
                .observation,
            Some(Lookup::Completed(result("3")))
        );
    }
}
