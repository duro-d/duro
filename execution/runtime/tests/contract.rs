use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use duro_runtime::{
    Call, Error, HANDLER_TIMEOUT, MAX_JSON, MIB, Package, Prepared, Program, Runtime, Snapshot,
};
use sha2::{Digest, Sha256};

fn package(source: &str, methods: &[&str]) -> Package {
    Package {
        kind: "Test".into(),
        version: "1".into(),
        digest: Sha256::digest(source).to_vec(),
        runtime: "javascript-v8".into(),
        format: "esm".into(),
        methods: methods.iter().map(|s| s.to_string()).collect(),
        bundle: source.as_bytes().to_vec(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(3)
}

fn runtime() -> Runtime {
    Runtime::new(4, HANDLER_TIMEOUT).unwrap()
}

fn call(method: Option<&str>, argument: &str) -> Call {
    Call {
        method: method.map(str::to_owned),
        object_id: "lot:1".into(),
        argument: argument.into(),
        state: Arc::default(),
    }
}

async fn validate(rt: &Runtime, source: &str, methods: &[&str]) -> Arc<Program> {
    rt.validate(package(source, methods), deadline())
        .await
        .unwrap()
}

async fn run(rt: &Runtime, source: &str) -> Result<Prepared, Error> {
    let source = format!(
        "export function init(){{}} export const methods={{async go(ctx,arg){{{source}}}}};"
    );
    let code = validate(rt, &source, &["go"]).await;
    rt.execute(code, call(Some("go"), "null"), deadline()).await
}

#[tokio::test]
async fn local_storage() {
    let rt = runtime();
    let result = run(
        &rt,
        r#"
        const s = ctx.storage;
        const obj = {a:1};
        await s.put("x", obj);
        obj.a = 2;
        (await s.get("x")).a = 3;
        await s.put("y", null);
        const y = await s.get("y");
        await s.delete("y");
        await s.delete("absent");
        await s.put("__proto__", "other-object-id");
        return [ctx.objectId, await s.get("x"), y, (await s.get("y")) === undefined,
                (await s.get("absent")) === undefined, await s.get("__proto__")];
    "#,
    )
    .await
    .unwrap();
    let Prepared::Success { json, changes } = result else {
        panic!()
    };
    assert_eq!(
        json,
        r#"["lot:1",{"a":1},null,true,true,"other-object-id"]"#
    );
    assert_eq!(changes["x"].as_deref(), Some(r#"{"a":1}"#));
    assert_eq!(changes["y"], None);
    assert_eq!(changes["absent"], None);
}

#[tokio::test]
async fn registration_checks_esm_and_exact_manifest_without_running_init() {
    let rt = runtime();
    let source = r#"export function init(){throw Error("not during validation")}
                    export const methods={run(){return "import('ignored')"}};"#;
    let code = validate(&rt, source, &["run"]).await;
    assert_eq!(
        rt.execute(code.clone(), call(None, "null"), deadline())
            .await,
        Err(Error::Internal)
    );
    assert_eq!(
        rt.execute(code.clone(), call(Some("toString"), "null"), deadline())
            .await,
        Err(Error::NotFound)
    );
    assert_eq!(
        rt.execute(code, call(Some("run"), "broken"), deadline())
            .await,
        Err(Error::InvalidArgument)
    );
    for raw in [
        "export const methods = {};",
        "export function init(){} export const methods={run(){}}; export default 1;",
        "export function init(){} export const methods={run(){}}, extra=1;",
        "export class init {} export const methods={run(){}}",
        "export function* init(){} export const methods={run(){}}",
        "export function init(){} export const methods={run:class {}}",
        "export function init(){} export const methods={async *run(){}}",
        "export function init(){} export const methods = {run: 1};",
        "export function init(){} export const methods = {get run(){return ()=>{}}};",
        "export function init(){} export const methods = {run(){}, extra(){}};",
        "export function init(){} export const methods = {run(){return import('x')}};",
        "import 'https://example.invalid/'; export function init(){} export const methods={run(){}}",
        "export {x} from './other.js'; export function init(){} export const methods={run(){}}",
        "export const init = 42; export const methods = {run(){}};",
        "export const methods = {;",
    ] {
        assert_eq!(
            rt.validate(package(raw, &["run"]), deadline()).await.err(),
            Some(Error::InvalidPackage),
            "{raw}"
        );
    }
    for i in 0..10 {
        let mut pkg = package(source, &["run"]);
        match i {
            0 => pkg.runtime = "node".into(),
            1 => pkg.format = "cjs".into(),
            2 => pkg.digest[0] ^= 1,
            3 => pkg.kind.clear(),
            4 => pkg.version.clear(),
            5 => pkg.methods.push("run".into()),
            6 => pkg.methods.clear(),
            7 => pkg.methods.push("".into()),
            8 => pkg.digest.truncate(31),
            _ => {
                pkg.bundle = vec![0xff];
                pkg.digest = Sha256::digest(&pkg.bundle).to_vec();
            }
        }
        assert_eq!(
            rt.validate(pkg, deadline()).await.err(),
            Some(Error::InvalidPackage),
            "{i}"
        );
    }
}

#[tokio::test]
async fn only_current_storage_for_init_and_methods() {
    let rt = runtime();
    let code = validate(&rt, r#"
        async function probe(ctx) {
          const denied = ["Deno","__bootstrap","require","fetch","XMLHttpRequest",
                          "setTimeout","setInterval","queueMicrotask","Worker","process",
                          "console","WebSocket","Atomics","SharedArrayBuffer","WebAssembly"];
          if (denied.some(k => k in globalThis)) throw Error("host API");
          globalThis.count = (globalThis.count || 0) + 1;
          const previous = await ctx.storage.get("neighbor");
          await ctx.storage.put("neighbor", "lot:2");
          return [count, previous === undefined, Object.keys(ctx).sort(), Object.keys(ctx.storage).sort()];
        }
        export const init = probe;
        export const methods = {probe};
    "#, &["probe"]).await;
    for method in [None, Some("probe")] {
        let result = rt
            .execute(code.clone(), call(method, "null"), deadline())
            .await
            .unwrap();
        let Prepared::Success { json, .. } = result else {
            panic!()
        };
        assert_eq!(
            json,
            r#"[1,true,["objectId","reject","storage"],["delete","get","put"]]"#
        );
    }
}

#[tokio::test]
async fn only_json_results_and_rejections_are_prepared() {
    let rt = runtime();
    assert_eq!(
        run(&rt, "await Promise.resolve();").await,
        Ok(Prepared::Success {
            json: "null".into(),
            changes: BTreeMap::new()
        })
    );
    for failure in [
        "throw Error('private')",
        "return 1n",
        r#"return "\uD800""#,
        r#"await ctx.storage.get("\uD800")"#,
        r#"await ctx.storage.put("\uD800", 1)"#,
        r#"await ctx.storage.put("ok", {"\uDC00":2})"#,
        r#"ctx.reject("\uDC00")"#,
        "return Symbol('bad')",
        "return () => 1",
        "return {a: undefined}",
        "return [NaN]",
        "return new Date()",
        "return [,]",
        "const obj={}; obj.self=obj; return obj",
        "return new Map()",
        "return Promise.reject('failed')",
        "try { await ctx.storage.put('x', undefined); } catch {} return true;",
        "try { await ctx.storage.get(1); } catch {} return true;",
    ] {
        let source = format!("await ctx.storage.put('first', 1); {failure}");
        assert_eq!(run(&rt, &source).await, Err(Error::Internal), "{failure}");
    }
    for reject in [
        "ctx.reject('нет')",
        "try { ctx.reject('нет') } catch {} return 42",
    ] {
        let source = format!("await ctx.storage.put('first', 1); {reject}");
        assert_eq!(
            run(&rt, &source).await,
            Ok(Prepared::Rejected("нет".into()))
        );
    }
}

#[tokio::test]
async fn snapshot_is_read_only_until_applied() {
    let rt = runtime();
    let code = validate(
        &rt,
        r#"export function init(){} export const methods={
        async spend(ctx,n) {
            const v=await ctx.storage.get("quota");
            await ctx.storage.put("quota",v-n);
            await ctx.storage.delete("obsolete");
            return [await ctx.storage.get("quota"), await ctx.storage.get("obsolete")===undefined];
        }
    };"#,
        &["spend"],
    )
    .await;
    let mut op = call(Some("spend"), "3");
    let source = Arc::new(
        Snapshot::new(BTreeMap::from([
            ("quota".into(), "7".into()),
            ("obsolete".into(), "null".into()),
        ]))
        .unwrap(),
    );
    op.state = source.clone();
    let Prepared::Success { json, changes } = rt.execute(code, op, deadline()).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(json, "[4,true]");
    assert_eq!(source.values()["quota"], "7");
    assert_eq!(
        source.apply(&changes).unwrap().values(),
        &BTreeMap::from([("quota".into(), "4".into())])
    );
}

#[tokio::test]
async fn component_byte_limits_include_manifest_and_quotes() {
    let rt = runtime();
    let base = "export function init(){} export const methods={};";
    let size = serde_json::json!({"type":"Test","version":"1","sha256":"0".repeat(64),"runtime":"javascript-v8","format":"esm","methods":[]}).to_string().len();
    let mut code = base.to_owned() + &" ".repeat(MIB - size - base.len());
    let p = validate(&rt, &code, &[]).await;
    code.push(' ');
    assert_eq!(
        rt.validate(package(&code, &[]), deadline()).await.err(),
        Some(Error::LimitExceeded)
    );
    let input = format!("\"{}\"", "x".repeat(MAX_JSON - 2));
    assert!(
        rt.execute(p.clone(), call(None, &input), deadline())
            .await
            .is_ok()
    );
    assert_eq!(
        rt.execute(p, call(None, &(input + " ")), deadline()).await,
        Err(Error::LimitExceeded)
    );
    let Prepared::Success { json, .. } = run(&rt, "return 'x'.repeat(65534)").await.unwrap() else {
        panic!()
    };
    assert_eq!(json.len(), MAX_JSON);
    for failure in [
        "return 'x'.repeat(65535)",
        "ctx.reject('я'.repeat(32769))",
        "await ctx.storage.put('я'.repeat(128)+'x',true)",
        "await ctx.storage.get('x'.repeat(257))",
        "await ctx.storage.delete('x'.repeat(257))",
        "try{await ctx.storage.put('x','a'.repeat(1048574))}catch{};await ctx.storage.delete('x');",
    ] {
        assert_eq!(
            run(&rt, failure).await,
            Err(Error::LimitExceeded),
            "{failure}"
        );
    }
    let Prepared::Success { changes, .. } = run(
        &rt,
        r#"
        const key='я'.repeat(128);
        await ctx.storage.put(key, 'a'.repeat(1048576-258));
        await ctx.storage.put(key, 'b'.repeat(1048576-258));
    "#,
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert_eq!(Snapshot::default().apply(&changes).unwrap().bytes(), MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_interrupts_modules_loops_and_microtasks_and_discards_late_output() {
    let rt = Runtime::new(1, Duration::from_millis(180)).unwrap();
    let looping = "export function init(){} export const methods={}; while(true){}";
    assert_eq!(
        rt.validate(package(looping, &[]), deadline()).await.err(),
        Some(Error::Timeout)
    );
    for loop_code in [
        "while (true) {}",
        "for (;;) {await Promise.resolve()}",
        "return new Promise(()=>{})",
    ] {
        let source = format!("await ctx.storage.put('x',1); {loop_code}");
        let start = Instant::now();
        assert_eq!(run(&rt, &source).await, Err(Error::Timeout), "{loop_code}");
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(run(&rt, "return true;").await.is_ok());
    }
    let quick = package("export function init(){} export const methods={}", &[]);
    assert_eq!(
        rt.validate(quick, Instant::now()).await.err(),
        Some(Error::Deadline)
    );
}

#[tokio::test]
async fn examples_are_real_esm_bundles() {
    let rt = runtime();
    for (source, names, input, method, argument, expected) in [
        (
            include_str!("../../../routing/e2e/fixtures/quota.js"),
            &["spend", "getRemaining"][..],
            r#"{"limit":10}"#,
            "spend",
            r#"{"amount":7}"#,
            r#"{"remaining":3}"#,
        ),
        (
            include_str!("../../../routing/e2e/fixtures/auction.js"),
            &["bid", "close", "getSummary"][..],
            r#"{"startPrice":10}"#,
            "bid",
            r#"{"amount":20,"bidder":"a"}"#,
            r#"{"price":20,"bidder":"a","closed":false}"#,
        ),
    ] {
        let p = validate(&rt, source, names).await;
        let Prepared::Success { json, changes } = rt
            .execute(p.clone(), call(None, input), deadline())
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(json, "null");
        let mut op = call(Some(method), argument);
        op.state = Arc::new(Snapshot::default().apply(&changes).unwrap());
        let Prepared::Success { json, .. } = rt.execute(p, op, deadline()).await.unwrap() else {
            panic!()
        };
        assert_eq!(json, expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_call_does_not_disarm_the_interrupt_or_release_the_slot_early() {
    let rt = Runtime::new(1, Duration::from_millis(300)).unwrap();
    let code = validate(
        &rt,
        "export function init(){while(true){}} export const methods={ok(){return 1}}",
        &["ok"],
    )
    .await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(50),
            rt.execute(code.clone(), call(None, "null"), deadline())
        )
        .await
        .is_err()
    );
    assert_eq!(
        rt.execute(code.clone(), call(Some("ok"), "null"), deadline())
            .await,
        Err(Error::Overloaded)
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let result = rt
                .execute(code.clone(), call(Some("ok"), "null"), deadline())
                .await;
            if result != Err(Error::Overloaded) {
                assert!(result.is_ok());
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let until = Instant::now() + Duration::from_millis(80);
    assert_eq!(
        rt.execute(code, call(None, "null"), until).await,
        Err(Error::Deadline)
    );
}

#[tokio::test]
async fn v8_heap_limit_stops_allocations_and_the_next_invocation_succeeds() {
    let rt = runtime();
    assert_eq!(
        run(&rt, "const arrays = []; for (let i=0;i<40;i++) arrays.push(new Array(500000).fill(i)); return arrays.length;").await,
        Err(Error::LimitExceeded)
    );
    assert!(run(&rt, "return true;").await.is_ok());
}

#[tokio::test]
async fn pathological_nesting_is_rejected_without_using_the_native_call_stack() {
    let rt = runtime();
    let source = format!(
        "export function init(){{}} export const methods={{}}; {}0{};",
        "(".repeat(20000),
        ")".repeat(20000)
    );
    assert!(matches!(
        rt.validate(package(&source, &[]), deadline()).await,
        Err(Error::InvalidPackage | Error::Timeout)
    ));
}

#[tokio::test]
async fn detached_jobs_cannot_change_a_finished_call() {
    let rt = runtime();
    for body in [
        "ctx.storage.put('ok',1); Promise.resolve().then(()=>ctx.storage.put('late',2)); return 1;",
        "ctx.storage.put('ok',1); Promise.resolve().then(()=>{}).then(()=>ctx.storage.put('late',2)); return Promise.resolve(1);",
        "ctx.storage.put('ok',1); Promise.resolve().then(()=>ctx.storage.delete('ok')).catch(()=>{}); return Promise.resolve(1);",
        "ctx.storage.put('ok',1); Promise.resolve().then(()=>ctx.reject('late')).catch(()=>{}); return 1;",
        "return (async()=>{await ctx.storage.put('ok', 1); Promise.resolve().then(()=>ctx.storage.put('late', 2)); return 1;})();",
    ] {
        let source =
            format!("export function init(ctx){{{body}}} export const methods={{go:init}}");
        let code = validate(&rt, &source, &["go"]).await;
        for method in [None, Some("go")] {
            let result = rt
                .execute(code.clone(), call(method, "null"), deadline())
                .await;
            assert_eq!(result, Err(Error::Internal), "{body}");
        }
    }
}

#[tokio::test]
async fn external_buffers_have_an_independent_per_invocation_limit() {
    let rt = runtime();
    let code = validate(
        &rt,
        r#"
        export async function init(ctx, mode) {
            await ctx.storage.put("before", true);
            switch (mode) {
              case 0: {
                const a = new Uint8Array(8 * 1024 * 1024);
                a[0] = 7;
                return [a[0], a[1], a.buffer instanceof ArrayBuffer, ArrayBuffer.isView(a)];
              }
              case 1: {
                const kept = new Uint8Array(40 * 1024 * 1024);
                try { new ArrayBuffer(25 * 1024 * 1024); } catch {}
                return kept.byteLength;
              }
              case 2: new ArrayBuffer(1, {maxByteLength: 1024}); break;
              case 3: new (new Uint8Array(1).buffer.constructor)(1, {maxByteLength: 1024}); break;
              case 4: try { new Uint8Array(65 * 1024 * 1024); } catch {} break;
            }
        }
        export const methods={go:init};
    "#,
        &["go"],
    )
    .await;
    for method in [None, Some("go")] {
        for (mode, error) in [
            ("1", Error::LimitExceeded),
            ("2", Error::Internal),
            ("3", Error::Internal),
            ("4", Error::LimitExceeded),
        ] {
            assert_eq!(
                rt.execute(code.clone(), call(method, mode), deadline())
                    .await,
                Err(error),
                "mode {mode}"
            );
        }
        assert_eq!(
            rt.execute(code.clone(), call(method, "0"), deadline())
                .await,
            Ok(Prepared::Success {
                json: "[7,0,true,true]".into(),
                changes: [("before".to_owned(), Some("true".to_owned()))].into()
            })
        );
    }
    let source = "const a = new ArrayBuffer(65*1024*1024); export function init(){};export const methods={};";
    assert_eq!(
        rt.validate(package(source, &[]), deadline()).await.err(),
        Some(Error::LimitExceeded)
    );
}
