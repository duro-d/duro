mod discovery;

use std::env;
use std::net::SocketAddr;
use std::time::Duration;

use axum::{
    Router,
    http::{StatusCode, header},
    routing::get,
};
use duro_worker::{Config, Worker};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn setting(name: &str, default: &str) -> Result<String> {
    match env::var(name) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Ok(default.to_owned()),
        Err(_) => Err(format!("invalid {name}").into()),
    }
}

fn number(name: &str, default: usize) -> Result<usize> {
    setting(name, &default.to_string())?
        .parse()
        .map_err(|_| format!("invalid {name}").into())
}

fn config() -> Result<Config> {
    let mut config = Config::default();
    config.queue.slots = number("DURO_SLOTS", config.queue.slots)?;
    config.queue.total = number("DURO_QUEUE", config.queue.total)?;
    config.queue.per_object = number("DURO_OBJECT_QUEUE", config.queue.per_object)?;
    config.code_bytes = number("DURO_CODE_BYTES", config.code_bytes)?;
    config.state_bytes = number("DURO_STATE_BYTES", config.state_bytes)?;
    config.assignment_bytes = number("DURO_ASSIGNMENT_BYTES", config.assignment_bytes)?;
    config.commit_bytes = number("DURO_COMMIT_BYTES", config.commit_bytes)?;
    config.handler_timeout = Duration::from_millis(number("DURO_HANDLER_MS", 1000)? as u64);
    config.rpc_timeout = Duration::from_millis(number("DURO_RPC_MS", 5000)? as u64);
    Ok(config)
}

fn probes(worker: Worker) -> Router {
    let node = worker.clone();
    Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route(
            "/readyz",
            get(move || async move {
                if node.ready() {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }),
        )
        .route(
            "/metrics",
            get(move || async move {
                (
                    [(
                        header::CONTENT_TYPE,
                        "text/plain; version=0.0.4; charset=utf-8",
                    )],
                    worker.metrics(),
                )
            }),
        )
}

async fn signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            _=term.recv()=>Ok(()),
            result=tokio::signal::ctrl_c()=>result,
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn run() -> Result<()> {
    let grpc = TcpListener::bind(setting("DURO_LISTEN", "127.0.0.1:7200")?).await?;
    let http = TcpListener::bind(setting("DURO_METRICS", "127.0.0.1:9200")?).await?;
    let addr = grpc.local_addr()?;
    let advertise = setting("DURO_ADVERTISE", &addr.to_string())?;
    let endpoints: Vec<String> = setting("DURO_ETCD", "")?
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if !endpoints.is_empty() {
        let authority: axum::http::uri::Authority = advertise.parse()?;
        if authority.host().is_empty()
            || authority.port_u16().unwrap_or(0) == 0
            || advertise.contains('@')
            || advertise
                .parse::<SocketAddr>()
                .is_ok_and(|s| s.ip().is_unspecified())
        {
            return Err("set DURO_ADVERTISE to a reachable host:port".into());
        }
    }
    let endpoint = setting("DURO_STATE", "http://127.0.0.1:7100")?;
    let state = Endpoint::from_shared(endpoint)?
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy();
    let config = config()?;
    let worker = Worker::new(state.clone(), config.clone()).map_err(|_| "invalid worker limits")?;
    worker.set_ready(false);
    tracing::info!(operation="start",worker_id=worker.id(),grpc=%addr,metrics=%http.local_addr()?,
        discovery=!endpoints.is_empty(), v8=duro_runtime::Runtime::version(), ?config);

    let stop = CancellationToken::new();
    let mut tasks = JoinSet::<Result<()>>::new();
    let observer = worker.clone();
    let cancellation = stop.clone();
    tasks.spawn(async move {
        discovery::supervise(observer, state, endpoints, advertise, cancellation).await;
        Ok(())
    });
    let node = worker.clone();
    let shutdown = stop.clone().cancelled_owned();
    tasks.spawn(async move { Ok(node.serve(grpc, shutdown).await?) });
    let app = probes(worker.clone());
    let shutdown = stop.clone().cancelled_owned();
    tasks.spawn(async move {
        Ok(axum::serve(http, app)
            .with_graceful_shutdown(shutdown)
            .await?)
    });
    let result: Result<()> = tokio::select! {
        result=signal()=>result.map_err(Into::into),
        result=tasks.join_next()=>result.expect("server task")?,
    };
    worker.set_ready(false);
    stop.cancel();
    let graceful = async {
        while let Some(task) = tasks.join_next().await {
            task??;
        }
        // A caller may have gone away after the scheduler started a commit.
        while worker.stats().running > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    };
    tokio::time::timeout(config.rpc_timeout + Duration::from_secs(4), graceful).await??;
    tracing::info!(operation = "stop", worker_id = worker.id());
    result
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_target(false)
        .with_max_level(tracing::Level::INFO)
        .init();
    if let Err(error) = run().await {
        tracing::error!(operation="stop",%error);
        std::process::exit(1);
    }
}

#[tokio::test]
async fn http_probes_follow_readiness_without_disabling_diagnostics() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;
    let worker = Worker::new(
        Endpoint::from_static("http://stand").connect_lazy(),
        Config::default(),
    )
    .unwrap();
    let app = probes(worker.clone());
    let get = |path| {
        app.clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
    };
    for (ready, status) in [
        (false, StatusCode::SERVICE_UNAVAILABLE),
        (true, StatusCode::OK),
        (false, StatusCode::SERVICE_UNAVAILABLE),
    ] {
        worker.set_ready(ready);
        assert_eq!(get("/healthz").await.unwrap().status(), StatusCode::OK);
        assert_eq!(get("/readyz").await.unwrap().status(), status);
        let res = get("/metrics").await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()[header::CONTENT_TYPE],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        let text = to_bytes(res.into_body(), 1 << 20).await.unwrap();
        let metrics = std::str::from_utf8(&text).unwrap();
        assert!(metrics.contains(&format!(
            r#"duro_worker_current{{kind="ready"}} {}"#,
            u8::from(ready)
        )));
        assert!(!metrics.contains(worker.id()));
    }
    assert_eq!(get("/").await.unwrap().status(), StatusCode::NOT_FOUND);
}
