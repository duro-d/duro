use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use deno_core::{
    JsRuntime, ModuleSpecifier, OpState, RuntimeOptions, error::CoreErrorKind, op2, v8,
};
use tokio::runtime::Handle;

use crate::storage::Transaction;
use crate::{Call, Error, MIB, Prepared, Program, Result};

// Empty text is not JSON. It represents a miss on read and a delete on write.
#[op2]
#[string]
fn op_duro_get(state: &mut OpState, #[string] key: &str) -> String {
    state
        .borrow_mut::<Transaction>()
        .get(key)
        .unwrap_or_default()
}

#[op2(fast)]
fn op_duro_write(state: &mut OpState, #[string] key: &str, #[string] value: &str) -> bool {
    state
        .borrow_mut::<Transaction>()
        .change(key, (!value.is_empty()).then_some(value))
}

#[op2(fast)]
fn op_duro_abort(state: &mut OpState) {
    state.borrow_mut::<Transaction>().abort(Error::Internal);
}

#[op2(fast)]
fn op_duro_reject(state: &mut OpState, #[string] message: &str) {
    state.borrow_mut::<Transaction>().reject(message);
}

// A detached reaction can be ahead of the bridge's await continuation in
// the microtask queue. Check the actual return value, without running JS.
#[op2(fast)]
fn op_duro_pending(value: v8::Local<v8::Value>) -> bool {
    v8::Local::<v8::Promise>::try_from(value)
        .is_ok_and(|promise| promise.state() == v8::PromiseState::Pending)
}

deno_core::extension!(
    duro,
    ops = [
        op_duro_get,
        op_duro_write,
        op_duro_abort,
        op_duro_reject,
        op_duro_pending
    ]
);

pub(super) fn run(
    code: &Program,
    call: Option<Call>,
    end: Instant,
    watchdog: &crate::Watchdog,
) -> Result<Option<Prepared>> {
    let buffers = Arc::new(crate::buffers::Budget::default());
    let mut runtime = JsRuntime::try_new(RuntimeOptions {
        extensions: vec![duro::init()],
        #[cfg(duro_snapshot)]
        startup_snapshot: Some(include_bytes!(concat!(env!("OUT_DIR"), "/startup.bin"))),
        create_params: Some(
            v8::CreateParams::default()
                .array_buffer_allocator(buffers.allocator())
                .heap_limits(0, 64 * MIB)
                .allow_atomics_wait(false),
        ),
        ..Default::default()
    })
    .map_err(|_| Error::Internal)?;

    // Module text is supplied by the embedder. Do not allow application code
    // to synthesize an unvalidated module import through eval or Function.
    {
        deno_core::scope!(scope, &mut runtime);
        scope
            .get_current_context()
            .set_allow_generation_from_strings(false);
    }
    let isolate = runtime.v8_isolate().thread_safe_handle();
    let interrupt = isolate.clone();
    let exhausted = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&exhausted);
    runtime.add_near_heap_limit_callback(move |limit, _| {
        flag.store(true, Ordering::Release);
        interrupt.terminate_execution();
        // Let V8 unwind the terminated script without a fatal OOM.
        limit + 16 * MIB
    });
    // This guard is owned by the blocking job. Dropping an outer RPC future
    // must not disarm the only interrupt that can stop a synchronous loop.
    if Instant::now() >= end {
        return Err(Error::Timeout);
    }
    let guard = watchdog.arm(end, isolate);
    let args = call.as_ref().map(|request| {
        serde_json::json!({
            "id": request.object_id, "method": request.method, "input": request.argument
        })
    });
    let spec = serde_json::json!({"names": code.methods, "call": args}).to_string();
    let state = runtime.op_state();
    let validating = call.is_none();
    if let Some(request) = call {
        state.borrow_mut().put(Transaction::new(request.state));
    }
    let result = Handle::current().block_on(async {
        let until = end.into();
        let result = tokio::time::timeout_at(until, evaluate(&mut runtime, code, &spec))
            .await
            .unwrap_or(Err(Error::Timeout));
        // A Promise with no remaining jobs cannot make progress here. Report
        // a confirmed timeout only at the actual time boundary.
        if result == Err(Error::Timeout) && Instant::now() < end {
            tokio::time::sleep_until(until).await;
        }
        result
    });
    drop(guard);
    if exhausted.load(Ordering::Acquire) || buffers.exceeded() {
        return Err(Error::LimitExceeded);
    }
    if validating {
        return result.map(|_| None).map_err(|_| Error::InvalidPackage);
    }
    state
        .borrow_mut()
        .take::<Transaction>()
        .finish(result)
        .map(Some)
}

async fn evaluate(runtime: &mut JsRuntime, code: &Program, spec: &str) -> Result<String> {
    let function = runtime
        .execute_script("duro:bootstrap", include_str!("bootstrap.js"))
        .map_err(|_| Error::Internal)?;
    let url = ModuleSpecifier::parse("duro:bundle").map_err(|_| Error::Internal)?;
    let id = runtime
        .load_main_es_module_from_code(&url, code.source.clone())
        .await
        .map_err(|_| Error::InvalidPackage)?;
    let evaluation = runtime.mod_evaluate(id);
    runtime
        .run_event_loop(Default::default())
        .await
        .map_err(|_| Error::Internal)?;
    evaluation.await.map_err(|_| Error::InvalidPackage)?;
    let namespace = runtime
        .get_module_namespace(id)
        .map_err(|_| Error::Internal)?;
    let (bridge, args) = {
        deno_core::scope!(scope, runtime);
        let function = v8::Local::new(scope, function);
        let bridge = v8::Local::<v8::Function>::try_from(function).map_err(|_| Error::Internal)?;
        let namespace: v8::Local<v8::Value> = v8::Local::new(scope, namespace).into();
        let spec: v8::Local<v8::Value> =
            v8::String::new(scope, spec).ok_or(Error::Internal)?.into();
        (
            v8::Global::new(scope, bridge),
            [
                v8::Global::new(scope, namespace),
                v8::Global::new(scope, spec),
            ],
        )
    };
    let pending = runtime.call_with_args(&bridge, &args);
    let response = runtime
        .with_event_loop_promise(pending, Default::default())
        .await
        .map_err(|e| {
            if matches!(*e.0, CoreErrorKind::PendingPromiseResolution) {
                Error::Timeout
            } else {
                Error::Internal
            }
        })?;
    deno_core::scope!(scope, runtime);
    let result = v8::Local::new(scope, response);
    if !result.is_string() {
        return Err(Error::Internal);
    }
    Ok(result.to_rust_string_lossy(scope))
}

#[tokio::test]
async fn clock_interrupts_a_busy_module_while_the_async_executor_is_stalled() {
    use std::time::Duration;
    let runtime = crate::Runtime::new(1, Duration::from_secs(1)).unwrap();
    let (done, receive) = std::sync::mpsc::channel();
    let job = tokio::task::spawn_blocking(move || {
        let program=Program {
            // Bounded in case of regression so the test itself cannot hang.
            source:"const end=Date.now()+3000; while(Date.now()<end){}; export function init(){};export const methods={}".into(),
            methods:vec![],
        };
        let result = run(
            &program,
            None,
            Instant::now() + Duration::from_millis(150),
            &runtime.watchdog,
        );
        let _ = done.send(());
        result
    });
    // Deliberately keep the only Tokio executor thread out of its event loop.
    let interrupted = receive.recv_timeout(Duration::from_secs(2)).is_ok();
    assert!(job.await.unwrap().is_err());
    assert!(interrupted);
}
