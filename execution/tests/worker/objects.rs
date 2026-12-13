use std::time::Duration;

use duro_state_client::{Error, Operation, pb::*, stand::Point};
use duro_worker::Config;
use lookup_operation_response::Observation;

use super::support::{Lab, json, ok, package};

#[tokio::test]
async fn timeout_before_init_commit_publishes_neither_object_nor_receipt() {
    let lab = Lab::new(Config {
        handler_timeout: Duration::from_millis(250),
        ..Config::default()
    })
    .await;
    lab.register(package(
        "Init",
        r#"
        export async function init(ctx, spin) {
            await ctx.storage.put("exists", true);
            if (spin) for (;;) {}
        }
        export const methods = {};
    "#,
        &[],
    ))
    .await
    .unwrap();
    let first = lab.reserve("Init", "id", "init", "true").await;
    let owner = first.owner.clone().unwrap();
    let mut store = lab.store.clone();
    assert_eq!(lab.node.create(&first).await, Err(Error::ExecutionTimeout));
    assert_eq!(lab.read("id", "exists").await, Err(Error::NotFound));
    assert_eq!(
        store
            .lookup_operation(LookupOperationRequest::from(Operation::Create(
                first.operation.clone().unwrap()
            )))
            .await
            .unwrap()
            .into_inner()
            .observation,
        Some(Observation::Absent(()))
    );
    assert!(
        lab.node
            .confirm(std::slice::from_ref(&owner))
            .await
            .unwrap()
            .is_empty()
    );
    store
        .abandon_create(AbandonCreateRequest {
            controller_term: 1,
            owner: Some(owner.clone()),
            request_id: "init".into(),
            reservation_token: first.reservation_token.clone(),
        })
        .await
        .unwrap();
    let retry = lab.reserve("Init", "id", "retry", "false").await;
    assert!(retry.owner.as_ref().unwrap().epoch > owner.epoch);
    assert_eq!(lab.node.create(&first).await, Err(Error::StaleOwner));
    assert_eq!(lab.node.create(&retry).await, Ok(ok("null")));
    assert_eq!(lab.read("id", "exists").await.unwrap(), b"true");
}

#[tokio::test]
async fn identical_keys_and_request_ids_are_local_to_the_object() {
    let lab = Lab::new(Config::default()).await;
    lab.register(package(
        "Pair",
        r#"
        export async function init(ctx, neighbor) {
            if (ctx.invoke || ctx.storage.invoke || ctx.storage.getObject) throw Error();
            await ctx.storage.put("neighbor", neighbor);
            await ctx.storage.put("local", {id:ctx.objectId, count:0});
            globalThis.leak = neighbor;
        }
        export const methods = {
            async update(ctx, delta) {
                if (globalThis.leak || ctx.invoke || ctx.storage.getObject) throw Error();
                globalThis.leak = 1;
                const item = await ctx.storage.get("local");
                if (item.id !== ctx.objectId) throw Error();
                item.count += delta;
                await ctx.storage.put("local", item);
                item.count = -1;
                return [await ctx.storage.get("neighbor"), await ctx.storage.get("local")];
            }
        };
    "#,
        &["update"],
    ))
    .await
    .unwrap();
    let a = lab.create("Pair", "А", r#""Б""#).await;
    let b = lab.create("Pair", "Б", r#""А""#).await;
    for _ in 0..2 {
        let (one, two) = tokio::join!(
            lab.node.invoke(&a, "same", "update", "2"),
            lab.node.invoke(&b, "same", "update", "3"),
        );
        assert_eq!(one, Ok(ok(r#"["Б",{"id":"А","count":2}]"#)));
        assert_eq!(two, Ok(ok(r#"["А",{"id":"Б","count":3}]"#)));
    }
    assert_eq!(
        lab.node.invoke(&a, "init", "update", "1").await,
        Err(Error::RequestIdConflict)
    );
    assert_eq!(
        lab.read("А", "local").await.unwrap(),
        r#"{"id":"А","count":2}"#.as_bytes()
    );
    assert_eq!(
        lab.read("Б", "local").await.unwrap(),
        r#"{"id":"Б","count":3}"#.as_bytes()
    );
}

#[tokio::test]
async fn read_during_commit_sees_one_complete_version() {
    let lab = Lab::new(Config::default()).await;
    lab.register(package(
        "Swap",
        r#"
        export async function init(ctx) {
            await ctx.storage.put("a",0);
            await ctx.storage.put("old",null);
        }
        export const methods = { async swap(ctx) {
            await ctx.storage.put("a",1);
            await ctx.storage.delete("old");
            await ctx.storage.put("new",null);
        }};
    "#,
        &["swap"],
    ))
    .await
    .unwrap();
    for (point, id) in [
        (Point::BeforeCommit, "before"),
        (Point::AfterCommit, "after"),
    ] {
        let owner = lab.create("Swap", id, "null").await;
        let gate = lab.stand.pause_next(id, point);
        let node = lab.node.clone();
        let call = tokio::spawn(async move { node.invoke(&owner, "swap", "swap", "null").await });
        tokio::time::timeout(Duration::from_secs(3), gate.entered)
            .await
            .unwrap()
            .unwrap();
        let read = || async {
            lab.store
                .clone()
                .read_object(ReadObjectRequest {
                    object_id: id.into(),
                })
                .await
                .unwrap()
                .into_inner()
                .kv
        };
        let old = [("a".into(), json("0")), ("old".into(), json("null"))].into();
        let new = [("a".into(), json("1")), ("new".into(), json("null"))].into();
        assert_eq!(
            &read().await,
            if point == Point::BeforeCommit {
                &old
            } else {
                &new
            }
        );
        gate.resume.send(()).unwrap();
        assert_eq!(call.await.unwrap(), Ok(ok("null")));
        assert_eq!(read().await, new);
        lab.stand.set_confirmed(false);
        assert_eq!(lab.read(id, "a").await, Err(Error::Unavailable));
        lab.stand.set_confirmed(true);
    }
}

#[tokio::test]
async fn reactivation_and_invoke_wait_for_the_same_commit() {
    let lab = Lab::new(Config::default()).await;
    let owner = lab.create_quota("busy").await;
    let gate = lab.stand.pause_next("busy", Point::BeforeCommit);
    let node = lab.node.clone();
    let first = owner.clone();
    let call = tokio::spawn(async move { node.spend(&first, "first", 3).await });
    tokio::time::timeout(Duration::from_secs(3), gate.entered)
        .await
        .unwrap()
        .unwrap();
    let node = lab.node.clone();
    let again = owner.clone();
    let activation = tokio::spawn(async move { node.activate(&again, None).await });
    super::support::until(|| lab.node.worker.stats().waiting == 1).await;
    let node = lab.node.clone();
    let next = tokio::spawn(async move { node.spend(&owner, "next", 2).await });
    super::support::until(|| lab.node.worker.stats().waiting == 2).await;
    assert_eq!(lab.remaining("busy").await, 10);
    gate.resume.send(()).unwrap();
    assert_eq!(call.await.unwrap(), Ok(ok(r#"{"remaining":7}"#)));
    activation.await.unwrap().unwrap();
    assert_eq!(next.await.unwrap(), Ok(ok(r#"{"remaining":5}"#)));
    assert_eq!(lab.remaining("busy").await, 5);
}
