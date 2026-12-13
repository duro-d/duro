#[path = "worker/conformance.rs"]
mod conformance;
#[path = "worker/objects.rs"]
mod objects;
#[path = "worker/profiles.rs"]
mod profiles;
#[path = "worker/restarts.rs"]
mod restarts;
#[path = "worker/soak.rs"]
mod soak;
mod support;

use std::time::{Duration, Instant};

use duro_scheduler::Limits;
use duro_state_client::{Error, Operation, classify, healthy, pb::*, stand::Point};
use duro_worker::Config;
use operation_result::Outcome;
use support::*;
use tokio::task::JoinSet;

#[tokio::test]
async fn validation_pinning_creation_and_identity() {
    let lab = Lab::new(Config {
        state_bytes: 0,
        code_bytes: 0,
        ..Config::default()
    })
    .await;
    let node = &lab.node;
    let mut broken = quota();
    broken.bundle.push(b' ');
    assert_eq!(lab.register(broken).await, Err(Error::InvalidArgument));
    let code = lab.register(quota()).await.unwrap();
    let alt = package(
        "Quota",
        "export function init(){};export const methods={}",
        &[],
    );
    assert_eq!(lab.register(alt).await, Err(Error::CodeVersionConflict));
    let mut v2 = package(
        "Quota",
        "export function init(){};export const methods={}",
        &[],
    );
    v2.manifest.as_mut().unwrap().code.as_mut().unwrap().version = "2".into();
    lab.register(v2).await.unwrap();
    let request = lab
        .reserve("Quota", "reserved", "original", r#"{"limit":10}"#)
        .await;
    let owner = request.owner.clone().unwrap();
    assert!(
        node.confirm(std::slice::from_ref(&owner))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        lab.read("reserved", "remaining").await,
        Err(Error::NotFound)
    );
    assert_eq!(node.spend(&owner, "a", 1).await, Err(Error::NotFound));
    let mut wrong = request.clone();
    wrong.reservation_token.push(0);
    assert_eq!(node.create(&wrong).await, Err(Error::StaleOwner));
    assert_eq!(node.create(&request).await, Ok(ok("null")));
    assert_eq!(
        node.spend(&owner, "a", 2).await,
        Ok(ok(r#"{"remaining":8}"#))
    );
    node.activate(&owner, None).await.unwrap();
    assert_eq!(node.create(&request).await, Ok(ok("null")));
    assert_eq!(lab.remaining("reserved").await, 8);
    let described = lab
        .store
        .clone()
        .describe_object(DescribeObjectRequest {
            object_id: "reserved".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(described.code, Some(code));
    assert_eq!(
        node.invoke(&owner, "read", "missing", "null").await,
        Err(Error::NotFound)
    );
    let mut future = owner.clone();
    future.epoch += 1;
    assert_eq!(node.activate(&future, None).await, Err(Error::StaleOwner));
    assert_eq!(node.spend(&future, "b", 1).await, Err(Error::StaleOwner));
    assert_eq!(node.confirm(&[future]).await, Ok(vec![]));
    assert_eq!(
        node.confirm(&[owner.clone(), owner.clone()]).await,
        Err(Error::InvalidArgument)
    );
    assert_eq!(node.confirm(&[]).await, Err(Error::InvalidArgument));
    assert_eq!(
        node.confirm(std::slice::from_ref(&owner)).await,
        Ok(vec![owner.clone()])
    );
    let restart = Node::new(lab.state.clone(), Config::default()).await;
    assert_ne!(node.id(), restart.id());
    assert_eq!(restart.activate(&owner, None).await, Err(Error::StaleOwner));
    assert_eq!(restart.spend(&owner, "z", 1).await, Err(Error::StaleOwner));
    let mut mismatch = invoke(&owner, "x", "spend", "{}");
    mismatch.operation.as_mut().unwrap().object_id = "other".into();
    assert_eq!(
        classify(&node.rpc.clone().invoke_object(mismatch).await.unwrap_err()),
        Error::InvalidArgument
    );
    assert_eq!(
        node.invoke(&owner, "x", "spend", r#"{"a":1,"a":2}"#).await,
        Err(Error::InvalidArgument)
    );
    assert_eq!(
        node.invoke(&owner, "x", "spend", &"9".repeat(65536)).await,
        Err(Error::LimitExceeded)
    );
}

#[tokio::test]
async fn evicted_state_and_bundle_reload_the_pinned_version() {
    // Each cache fits either item separately, but not both.
    let lab = Lab::new(Config {
        state_bytes: 640,
        code_bytes: 2048,
        ..Config::default()
    })
    .await;
    let q = lab.create_quota("q").await;
    assert_eq!(
        lab.node.spend(&q, "pay", 3).await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    let mut newer = package(
        "Quota",
        "export function init(){};export const methods={}",
        &[],
    );
    newer
        .manifest
        .as_mut()
        .unwrap()
        .code
        .as_mut()
        .unwrap()
        .version = "2".into();
    lab.register(newer).await.unwrap();
    lab.register(auction()).await.unwrap();
    let a = lab.create("Auction", "a", r#"{"startPrice":10}"#).await;
    assert_eq!(
        lab.node.spend(&q, "again", 2).await,
        Ok(ok(r#"{"remaining":5}"#))
    );
    assert_eq!(
        lab.node.invoke(&a, "show", "getSummary", "null").await,
        Ok(ok(r#"{"price":10,"bidder":null,"closed":false}"#))
    );
    assert_eq!(
        lab.node.spend(&q, "pay", 3).await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    assert_eq!(lab.remaining("q").await, 5);
    let metrics = lab.node.worker.metrics();
    for name in ["code", "state"] {
        let series = format!(r#"duro_worker_cache{{cache="{name}",kind="evictions"}} "#);
        let count = metrics
            .lines()
            .find_map(|line| line.strip_prefix(&series))
            .unwrap();
        assert!(count.parse::<u64>().unwrap() >= 3, "{series}{count}");
    }
}

#[tokio::test]
async fn full_snapshot_round_trips_and_rejects_an_extra_byte() {
    let lab = Lab::new(Config {
        state_bytes: 0,
        ..Config::default()
    })
    .await;
    let code = r#"
    export async function init(ctx) {
        await ctx.storage.put("k", "x".repeat(1048573));
    }
    export const methods = {
        async grow(ctx) { await ctx.storage.put("", 1); },
        async size(ctx) { return (await ctx.storage.get("k")).length; },
        async shrink(ctx) { await ctx.storage.delete("k"); await ctx.storage.put("small", null); }
    };"#;
    lab.register(package("Blob", code, &["grow", "size", "shrink"]))
        .await
        .unwrap();
    let owner = lab.create("Blob", "blob", "null").await;
    assert_eq!(lab.read("blob", "k").await.unwrap().len(), (1 << 20) - 1);
    assert_eq!(
        lab.node.invoke(&owner, "try", "grow", "null").await,
        Err(Error::LimitExceeded)
    );
    assert_eq!(
        lab.node.invoke(&owner, "size", "size", "null").await,
        Ok(ok("1048573"))
    );
    assert_eq!(
        lab.node.invoke(&owner, "try", "shrink", "null").await,
        Ok(ok("null"))
    );
    assert_eq!(lab.read("blob", "k").await, Err(Error::NotFound));
    assert_eq!(lab.read("blob", "small").await.unwrap(), b"null");
}

#[tokio::test]
async fn rejected_init_and_lost_init_reply() {
    let lab = Lab::new(Config::default()).await;
    lab.register(quota()).await.unwrap();
    let r = lab.reserve("Quota", "q", "wrong", r#"{"limit":-1}"#).await;
    for _ in 0..2 {
        assert_eq!(
            lab.node.create(&r).await,
            Ok(Outcome::DomainRejection("Invalid quota".into()))
        );
        assert_eq!(lab.read("q", "remaining").await, Err(Error::NotFound));
    }
    let retry = lab.reserve("Quota", "q", "new", r#"{"limit":8}"#).await;
    let owner = retry.owner.clone().unwrap();
    assert!(owner.epoch > r.owner.unwrap().epoch);
    lab.stand.fail_next("q", Point::AfterCommit);
    assert_eq!(lab.node.create(&retry).await, Err(Error::Unavailable));
    assert_eq!(lab.remaining("q").await, 8);
    assert_eq!(
        lab.node.spend(&owner, "pay", 1).await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    assert_eq!(lab.node.create(&retry).await, Ok(ok("null")));
    assert_eq!(lab.remaining("q").await, 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_spend_replay_and_auction() {
    let lab = Lab::new(Config::default()).await;
    let owner = lab.create_quota("quota").await;
    let mut calls = JoinSet::new();
    for _ in 0..24 {
        let o = owner.clone();
        let node = lab.node.clone();
        calls.spawn(async move { node.spend(&o, "same", 3).await });
    }
    while let Some(call) = calls.join_next().await {
        assert_eq!(call.unwrap(), Ok(ok(r#"{"remaining":7}"#)));
    }
    assert_eq!(
        lab.node.spend(&owner, "same", 2).await,
        Err(Error::RequestIdConflict)
    );
    assert_eq!(
        lab.node
            .invoke(&owner, "same", "spend", r#"{"amount":3.0}"#)
            .await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    let before = lab
        .node
        .invoke(&owner, "read", "getRemaining", "null")
        .await
        .unwrap();
    let mut spends = JoinSet::new();
    for i in 0..20 {
        let node = lab.node.clone();
        let o = owner.clone();
        spends.spawn(async move { node.spend(&o, &format!("new-{i}"), 1).await.unwrap() });
    }
    let mut remaining = Vec::new();
    let mut rejected = 0;
    while let Some(call) = spends.join_next().await {
        match call.unwrap() {
            Outcome::Result(v) => {
                let value: serde_json::Value = serde_json::from_slice(&v.utf8).unwrap();
                remaining.push(value["remaining"].as_u64().unwrap());
            }
            Outcome::DomainRejection(s) => {
                assert_eq!(s, "Insufficient quota");
                rejected += 1;
            }
        }
    }
    remaining.sort();
    assert_eq!(remaining, (0..7).collect::<Vec<_>>());
    assert_eq!(rejected, 13);
    assert_eq!(lab.remaining("quota").await, 0);
    assert_eq!(
        lab.node
            .invoke(&owner, "read", "getRemaining", "null")
            .await,
        Ok(before)
    );
    lab.register(auction()).await.unwrap();
    let lot = lab.create("Auction", "lot", r#"{"startPrice":100}"#).await;
    let mut bids = JoinSet::new();
    for amount in 101..=132 {
        let node = lab.node.clone();
        let o = lot.clone();
        bids.spawn(async move {
            let input = format!(r#"{{"amount":{amount},"bidder":"a{amount}"}}"#);
            let id = amount.to_string();
            let bid = node.invoke(&o, &id, "bid", &input).await.unwrap();
            let retry = format!(r#"{{"bidder":"a{amount}", "amount":{amount}}}"#);
            assert_eq!(node.invoke(&o, &id, "bid", &retry).await, Ok(bid.clone()));
            if let Outcome::Result(v) = bid {
                let value: serde_json::Value = serde_json::from_slice(&v.utf8).unwrap();
                assert_eq!(value["price"], amount);
            }
        });
    }
    bids.join_all().await;
    assert_eq!(
        lab.node.invoke(&lot, "end", "close", "null").await,
        Ok(ok(r#"{"price":132,"bidder":"a132","closed":true}"#))
    );
    assert!(matches!(
        lab.node
            .invoke(&lot, "late", "bid", r#"{"amount":999,"bidder":"new"}"#)
            .await,
        Ok(Outcome::DomainRejection(_))
    ));
}

#[tokio::test]
async fn failed_js_never_publishes_kv_or_receipt() {
    let lab = Lab::new(Config {
        handler_timeout: Duration::from_millis(300),
        ..Config::default()
    })
    .await;
    let code = r#"
    export async function init(ctx,v) {
      await ctx.storage.put("n", 12);
      if (v) throw Error("not for the client");
    }
    export const methods={ async change(ctx,mode) {
      await ctx.storage.put("n", 20);
      await ctx.storage.put("other", "value");
      switch(mode){
        case "spin": for (;;) {}
        case "error": throw Error("not for the client");
        case "reject": ctx.reject("no");
        case "invalid": return {hidden:()=>true};
        case "large": return "x".repeat(65537);
        case "key": await ctx.storage.put("x".repeat(257),true);
        case "buffer": try { new Uint8Array(65 << 20); } catch {} break;
        case "late": Promise.resolve().then(() => ctx.storage.put("late", 1)); break;
      }
    }};
    "#;
    lab.register(package("Code", code, &["change"]))
        .await
        .unwrap();
    let init = lab.reserve("Code", "bad", "init", "true").await;
    assert_eq!(lab.node.create(&init).await, Err(Error::InternalError));
    assert_eq!(lab.read("bad", "n").await, Err(Error::NotFound));
    let owner = lab.create("Code", "ok", "false").await;
    for (mode, error) in [
        ("spin", Error::ExecutionTimeout),
        ("error", Error::InternalError),
        ("invalid", Error::InternalError),
        ("large", Error::LimitExceeded),
        ("key", Error::LimitExceeded),
        ("buffer", Error::LimitExceeded),
        ("late", Error::InternalError),
    ] {
        let argument = format!(r#""{mode}""#);
        let request = invoke(&owner, "again", "change", &argument);
        let status = lab
            .node
            .rpc
            .clone()
            .invoke_object(request.clone())
            .await
            .unwrap_err();
        assert_eq!(classify(&status), error);
        assert!(!status.message().contains("not for the client"));
        let op = Operation::Invoke(request.operation.unwrap());
        let reply = lab
            .store
            .clone()
            .lookup_operation(LookupOperationRequest::from(op))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            reply.observation,
            Some(lookup_operation_response::Observation::Absent(()))
        );
        assert_eq!(lab.read("ok", "n").await.unwrap(), b"12");
        assert_eq!(lab.read("ok", "other").await, Err(Error::NotFound));
        assert_eq!(lab.read("ok", "late").await, Err(Error::NotFound));
    }
    let rejected = lab
        .node
        .invoke(&owner, "again", "change", r#""reject""#)
        .await
        .unwrap();
    assert_eq!(rejected, Outcome::DomainRejection("no".into()));
    assert_eq!(lab.read("ok", "n").await.unwrap(), b"12");
    assert_eq!(
        lab.node.invoke(&owner, "again", "change", "null").await,
        Err(Error::RequestIdConflict)
    );
    assert_eq!(
        lab.node.invoke(&owner, "new", "change", "null").await,
        Ok(ok("null"))
    );
    assert_eq!(lab.read("ok", "n").await.unwrap(), b"20");
}

#[tokio::test]
async fn incomplete_commit_blocks_only_one_object_and_its_drain() {
    for point in [Point::BeforeCommit, Point::AfterCommit] {
        let lab = Lab::new(Config::default()).await;
        let node = &lab.node;
        let target = Node::new(lab.state.clone(), Config::default()).await;
        let owner = lab.create_quota("blocked").await;
        let other = lab.create_quota("free").await;
        let expected = if point == Point::AfterCommit { 7 } else { 10 };
        lab.stand.set_resolvable(false);
        lab.stand.fail_next("blocked", point);
        assert_eq!(node.spend(&owner, "pay", 3).await, Err(Error::Unavailable));
        assert_eq!(lab.remaining("blocked").await, expected);
        assert_eq!(
            node.spend(&owner, "later", 2).await,
            Err(Error::Unavailable)
        );
        assert_eq!(node.activate(&owner, None).await, Err(Error::Unavailable));
        assert_eq!(
            node.spend(&other, "pay", 1).await,
            Ok(ok(r#"{"remaining":9}"#))
        );
        assert_eq!(
            node.confirm(&[owner.clone(), other.clone()]).await,
            Ok(vec![other])
        );
        assert_eq!(node.drain(&owner, "unknown").await, Err(Error::StaleOwner));
        lab.begin(&owner, &target, "move").await;
        assert_eq!(node.drain(&owner, "move").await, Ok(DrainPhase::Draining));
        assert_eq!(lab.remaining("blocked").await, expected);
        lab.stand.set_resolvable(true);
        assert_eq!(node.drain(&owner, "move").await, Ok(DrainPhase::Drained));
        assert_eq!(node.drain(&owner, "move").await, Ok(DrainPhase::Drained));
        assert_eq!(node.activate(&owner, None).await, Err(Error::StaleOwner));
        let next = lab.fence(&owner, "move", false).await;
        assert_eq!(target.activate(&next, None).await, Err(Error::StaleOwner));
        assert_eq!(
            target.activate(&next, Some("other")).await,
            Err(Error::StaleOwner)
        );
        target.activate(&next, Some("move")).await.unwrap();
        assert_eq!(target.spend(&next, "pay", 3).await, Err(Error::StaleOwner));
        lab.finish(&next, "move").await;
        assert_eq!(
            target.spend(&next, "pay", 3).await,
            Ok(ok(r#"{"remaining":7}"#))
        );
        assert_eq!(
            target.spend(&next, "later", 2).await,
            Ok(ok(r#"{"remaining":5}"#))
        );
        assert_eq!(lab.remaining("blocked").await, 5);
        assert_eq!(node.spend(&owner, "late", 1).await, Err(Error::StaleOwner));
    }
}

#[tokio::test]
async fn primary_loss_cannot_turn_an_unconfirmed_write_into_success() {
    let lab = Lab::new(Config::default()).await;
    let node = &lab.node;
    let first = lab.create_quota("before").await;
    let second = lab.create_quota("after").await;
    // The first reply can only be an error. For the second object, lose the
    // reply to a commit that actually modified the stand's confirmed data.
    let pause = lab.stand.pause_next("before", Point::BeforeCommit);
    let n = node.clone();
    let o = first.clone();
    let attempt = tokio::spawn(async move { n.spend(&o, "pay", 3).await });
    pause.entered.await.unwrap();
    lab.stand.fail_next("after", Point::AfterCommit);
    assert_eq!(node.spend(&second, "pay", 3).await, Err(Error::Unavailable));
    lab.stand.set_confirmed(false);
    pause.resume.send(()).unwrap();
    assert_eq!(attempt.await.unwrap(), Err(Error::Unavailable));
    for owner in [&first, &second] {
        assert_eq!(node.spend(owner, "pay", 3).await, Err(Error::Unavailable));
        assert_eq!(node.spend(owner, "other", 1).await, Err(Error::Unavailable));
    }
    let owners = [first, second];
    assert!(node.confirm(&owners).await.unwrap().is_empty());
    assert!(
        node.worker
            .metrics()
            .contains(r#"duro_worker_current{kind="ambiguous_commits"} 2"#)
    );
    lab.stand.set_confirmed(true);
    // No new invocation or drain. The bounded background resolver must also
    // make progress when the original callers never come back.
    tokio::time::timeout(Duration::from_secs(8), async {
        while node.confirm(&owners).await.unwrap() != owners {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let metrics = node.worker.metrics();
    for series in [
        r#"duro_worker_events_total{event="resolved_completed"} 1"#,
        r#"duro_worker_events_total{event="resolved_absent"} 1"#,
        r#"duro_worker_current{kind="ambiguous_commits"} 0"#,
    ] {
        assert!(metrics.contains(series), "{series}");
    }
    assert_eq!(lab.remaining("before").await, 10);
    assert_eq!(lab.remaining("after").await, 7);
    for owner in owners {
        assert_eq!(
            node.spend(&owner, "pay", 3).await,
            Ok(ok(r#"{"remaining":7}"#))
        );
        assert_eq!(
            node.spend(&owner, "other", 1).await,
            Ok(ok(r#"{"remaining":6}"#))
        );
        assert_eq!(lab.remaining(&owner.object_id).await, 6);
    }
}

#[tokio::test]
async fn wire_deadline_during_commit_does_not_confirm_a_handler_timeout() {
    for point in [Point::BeforeCommit, Point::AfterCommit] {
        let lab = Lab::new(Config::default()).await;
        let node = &lab.node;
        let owner = lab.create_quota("wire").await;
        let pause = lab.stand.pause_next("wire", point);
        let mut rpc = node.rpc.clone();
        let mut call = tonic::Request::new(invoke(&owner, "pay", "spend", r#"{"amount":3}"#));
        call.set_timeout(Duration::from_millis(500));
        let caller = tokio::spawn(async move { rpc.invoke_object(call).await });
        tokio::time::timeout(Duration::from_secs(3), pause.entered)
            .await
            .unwrap()
            .unwrap();
        let status = caller.await.unwrap().unwrap_err();
        assert_eq!(classify(&status), Error::Unavailable);
        until(|| node.worker.stats().running == 0).await;
        assert_eq!(
            lab.remaining("wire").await,
            if point == Point::AfterCommit { 7 } else { 10 }
        );
        assert!(
            node.confirm(std::slice::from_ref(&owner))
                .await
                .unwrap()
                .is_empty()
        );

        // Resolve against the confirmed revision before releasing a late
        // server attempt (which may already have observed cancellation).
        assert_eq!(
            node.spend(&owner, "pay", 3).await,
            Ok(ok(r#"{"remaining":7}"#))
        );
        let _ = pause.resume.send(());
        assert_eq!(
            node.spend(&owner, "other", 2).await,
            Ok(ok(r#"{"remaining":5}"#))
        );
        assert_eq!(lab.remaining("wire").await, 5);
    }
}

#[tokio::test]
async fn a_disconnected_client_cannot_release_an_in_flight_commit() {
    let lab = Lab::new(Config::default()).await;
    let owner = lab.create_quota("q").await;
    let node = &lab.node;
    let pause = lab.stand.pause_next("q", Point::BeforeCommit);
    let request = invoke(&owner, "lost", "spend", r#"{"amount":3}"#);
    let mut rpc = node.rpc.clone();
    let caller = tokio::spawn(async move { rpc.invoke_object(request).await });
    pause.entered.await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    until(|| {
        node.worker
            .metrics()
            .contains(r#"duro_worker_requests_total{operation="invoke",result="CANCELLED"} 1"#)
    })
    .await;
    let o = owner.clone();
    let n = node.clone();
    let waiting = tokio::spawn(async move { n.spend(&o, "later", 1).await });
    until(|| node.worker.stats().waiting == 1).await;
    assert_eq!(lab.remaining("q").await, 10);
    assert_eq!(node.worker.stats().running, 1);
    // A normal commit may span a lease renewal tick, even after disconnect.
    assert_eq!(
        node.confirm(std::slice::from_ref(&owner)).await,
        Ok(vec![owner.clone()])
    );
    pause.resume.send(()).unwrap();
    assert_eq!(waiting.await.unwrap(), Ok(ok(r#"{"remaining":6}"#)));
    assert_eq!(
        node.spend(&owner, "lost", 3).await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    assert_eq!(lab.remaining("q").await, 6);
}

#[tokio::test]
async fn drain_rejects_queue_but_allows_the_started_attempt_to_finish() {
    let lab = Lab::new(Config::default()).await;
    let owner = lab.create_quota("moving").await;
    let node = &lab.node;
    let pause = lab.stand.pause_next("moving", Point::BeforeCommit);
    let n = node.clone();
    let o = owner.clone();
    let started = tokio::spawn(async move { n.spend(&o, "started", 2).await });
    pause.entered.await.unwrap();
    let n = node.clone();
    let o = owner.clone();
    let queued = tokio::spawn(async move { n.spend(&o, "queued", 1).await });
    until(|| node.worker.stats().waiting == 1).await;
    lab.begin(&owner, node, "rotate").await;
    assert_eq!(node.drain(&owner, "rotate").await, Ok(DrainPhase::Draining));
    assert_eq!(queued.await.unwrap(), Err(Error::StaleOwner));
    assert_eq!(node.spend(&owner, "new", 1).await, Err(Error::StaleOwner));
    assert_eq!(node.activate(&owner, None).await, Err(Error::StaleOwner));
    pause.resume.send(()).unwrap();
    assert_eq!(started.await.unwrap(), Ok(ok(r#"{"remaining":8}"#)));
    assert_eq!(node.drain(&owner, "rotate").await, Ok(DrainPhase::Drained));
    let next = lab.fence(&owner, "rotate", false).await;
    node.activate(&next, Some("rotate")).await.unwrap();
    lab.finish(&next, "rotate").await;
    // A repeated drain for the old epoch must leave the new epoch alone.
    assert_eq!(node.drain(&owner, "rotate").await, Ok(DrainPhase::Drained));
    assert_eq!(node.spend(&owner, "new", 1).await, Err(Error::StaleOwner));
    assert_eq!(
        node.spend(&next, "queued", 1).await,
        Ok(ok(r#"{"remaining":7}"#))
    );
    assert_eq!(
        node.spend(&next, "started", 2).await,
        Ok(ok(r#"{"remaining":8}"#))
    );
}

#[tokio::test]
async fn lease_fences_a_delayed_source_even_when_it_still_has_the_object() {
    let lab = Lab::new(Config::default()).await;
    let owner = lab.create_quota("q").await;
    let target = Node::new(lab.state.clone(), Config::default()).await;
    let pause = lab.stand.pause_next("q", Point::BeforeCommit);
    let n = lab.node.clone();
    let o = owner.clone();
    let old = tokio::spawn(async move { n.spend(&o, "stale", 6).await });
    pause.entered.await.unwrap();
    lab.begin(&owner, &target, "move").await;
    lab.stand.expire("q");
    let next = lab.fence(&owner, "move", true).await;
    target.activate(&next, Some("move")).await.unwrap();
    lab.finish(&next, "move").await;
    assert_eq!(
        target.spend(&next, "new", 2).await,
        Ok(ok(r#"{"remaining":8}"#))
    );
    pause.resume.send(()).unwrap();
    assert_eq!(old.await.unwrap(), Err(Error::StaleOwner));
    assert_eq!(lab.remaining("q").await, 8);
    assert_eq!(
        target.spend(&next, "stale", 6).await,
        Ok(ok(r#"{"remaining":2}"#))
    );
    assert_eq!(lab.remaining("q").await, 2);
}

#[tokio::test]
async fn overload_and_cancellation_preserve_capacity_for_a_cold_id() {
    let lab = Lab::new(Config {
        queue: Limits {
            slots: 2,
            per_object: 2,
            total: 3,
        },
        ..Config::default()
    })
    .await;
    let node = &lab.node;
    let hot = lab.create_quota("hot").await;
    let cold = lab.create_quota("cold").await;
    let other = lab.create_quota("other").await;
    let pause = lab.stand.pause_next("hot", Point::BeforeCommit);
    let mut tasks = JoinSet::new();
    for id in ["one", "two", "three"] {
        let o = hot.clone();
        let n = node.clone();
        tasks.spawn(async move { n.spend(&o, id, 1).await });
    }
    pause.entered.await.unwrap();
    until(|| node.worker.stats().waiting == 2).await;
    assert_eq!(node.spend(&hot, "excess", 1).await, Err(Error::Overloaded));
    assert_eq!(
        node.spend(&cold, "independent", 1).await,
        Ok(ok(r#"{"remaining":9}"#))
    );
    let slow = lab.stand.pause_next("cold", Point::BeforeCommit);
    let o = cold.clone();
    let n = node.clone();
    tasks.spawn(async move { n.spend(&o, "second", 1).await });
    slow.entered.await.unwrap();
    let o = other.clone();
    let n = node.clone();
    let abandoned = tokio::spawn(async move { n.spend(&o, "cancel", 2).await });
    until(|| node.worker.stats().waiting == 3).await;
    assert_eq!(node.worker.stats().running, 2);
    assert!(!node.poll().await.has_capacity_for_new_assignments);
    assert_eq!(
        node.spend(&cold, "overflow", 2).await,
        Err(Error::Overloaded)
    );
    abandoned.abort();
    let _ = abandoned.await;
    until(|| node.worker.stats().waiting == 2).await;
    assert!(node.poll().await.has_capacity_for_new_assignments);
    let mut request = tonic::Request::new(invoke(&other, "expired", "spend", r#"{"amount":3}"#));
    request.set_timeout(Duration::from_millis(80));
    let err = node.rpc.clone().invoke_object(request).await.unwrap_err();
    assert_eq!(classify(&err), Error::Unavailable);
    until(|| node.worker.stats().waiting == 2).await;
    slow.resume.send(()).unwrap();
    pause.resume.send(()).unwrap();
    while let Some(call) = tasks.join_next().await {
        assert!(matches!(call.unwrap(), Ok(Outcome::Result(_))));
    }
    assert_eq!(lab.remaining("hot").await, 7);
    assert_eq!(lab.remaining("cold").await, 8);
    assert_eq!(lab.remaining("other").await, 10);
    assert_eq!(node.worker.stats().objects, 0);
    assert_eq!(
        node.spend(&hot, "excess", 1).await,
        Ok(ok(r#"{"remaining":6}"#))
    );
}

#[tokio::test]
async fn readiness_health_load_and_metrics_have_bounded_labels() {
    let lab = Lab::new(Config::default()).await;
    let node = &lab.node;
    let end = || Instant::now() + Duration::from_secs(2);
    assert!(healthy(node.channel.clone(), end()).await);
    let first = node.poll().await;
    assert!(first.ready && first.has_capacity_for_new_assignments);
    assert!(first.load.is_none());
    let owner = lab.create_quota("private-object").await;
    for _ in 0..4 {
        node.spend(&owner, "private-request", 1).await.unwrap();
    }
    let metrics = node.worker.metrics();
    for field in [
        "duro_worker_requests_total",
        "duro_worker_stage_seconds_bucket",
        "duro_worker_rpc_seconds_count",
        "duro_worker_cache",
        "duro_worker_current",
        "duro_worker_events_total",
        "duro_worker_loaded_bytes_total",
    ] {
        assert!(metrics.contains(field), "{field}");
    }
    #[cfg(target_os = "linux")]
    assert!(
        metrics.contains("process_resident_memory_bytes")
            && metrics.contains("process_cpu_seconds_total")
    );
    for token in [
        "private-object",
        "private-request",
        node.worker.id(),
        "remaining",
        "amount",
    ] {
        assert!(!metrics.contains(token), "{token}");
    }
    // Keep Grafana wired to the actual Prometheus exposition, including
    // counter suffixes and histogram buckets.
    let dashboard: serde_json::Value = serde_json::from_str(include_str!(
        "../observability/grafana/dashboards/worker.json"
    ))
    .unwrap();
    for panel in dashboard["panels"].as_array().unwrap() {
        for target in panel["targets"].as_array().unwrap() {
            let expr = target["expr"].as_str().unwrap();
            for name in expr.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
                if name.starts_with("duro_worker_")
                    || (cfg!(target_os = "linux") && name.starts_with("process_"))
                {
                    assert!(
                        metrics.lines().any(|l| l
                            .strip_prefix(name)
                            .is_some_and(|s| s.starts_with([' ', '{']))),
                        "missing {name}"
                    );
                }
            }
        }
    }
    assert!(metrics.contains("duro_worker_events_total{event=\"replay\"} 3"));
    let expiry = end();
    let sample = loop {
        if let Some(sample) = node.poll().await.load {
            break sample;
        }
        assert!(Instant::now() < expiry);
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(sample.window_ms >= 1000);
    assert!((0.0..=1.0).contains(&sample.busy_fraction));
    assert_eq!(sample.queue_limit, 1000);
    assert_eq!(sample.hot_objects.len(), 1);
    let hot = &sample.hot_objects[0];
    assert_eq!(hot.call_count, 5);
    assert_eq!(hot.owner.as_ref(), Some(&owner));
    assert!(0.0 < hot.busy_fraction && hot.busy_fraction <= sample.busy_fraction);
    node.worker.set_ready(false);
    let stopped = node.poll().await;
    assert!(!stopped.ready && !stopped.has_capacity_for_new_assignments);
    assert_eq!(node.confirm(std::slice::from_ref(&owner)).await, Ok(vec![]));
    assert_eq!(
        node.spend(&owner, "unavailable", 1).await,
        Err(Error::Unavailable)
    );
    assert!(!healthy(node.channel.clone(), end()).await);
    node.worker.set_ready(true);
    assert!(node.poll().await.ready);
    lab.stand.set_confirmed(false);
    assert_eq!(
        node.spend(&owner, "private-request", 1).await,
        Err(Error::Unavailable)
    );
    lab.stand.set_confirmed(true);
    assert_eq!(
        node.spend(&owner, "private-request", 1).await,
        Ok(ok(r#"{"remaining":9}"#))
    );
}
