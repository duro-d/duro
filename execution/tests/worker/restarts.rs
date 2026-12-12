use std::collections::HashSet;
use std::process::Stdio;
use std::time::{Duration, Instant};

use duro_state_client::{pb::*, stand::Point};
use duro_worker::Config;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::TcpStream;
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

use super::support::*;

const WAIT: Duration = Duration::from_secs(8);

struct Process {
    child: Child,
    output: Lines<BufReader<ChildStdout>>,
    id: String,
    metrics: String,
    rpc: Rpc,
}

async fn log(output: &mut Lines<BufReader<ChildStdout>>) -> Value {
    let line = timeout(WAIT, output.next_line())
        .await
        .unwrap()
        .unwrap()
        .expect("worker output");
    assert!(!line.contains("secret-value"));
    serde_json::from_str(&line).unwrap()
}

impl Process {
    async fn start(state: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_duro-worker"))
            .env("DURO_LISTEN", "127.0.0.1:0")
            .env("DURO_METRICS", "127.0.0.1:0")
            .env("DURO_STATE", state)
            .env("DURO_ETCD", "")
            .env("TOKIO_WORKER_THREADS", "2")
            .kill_on_drop(true)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        let start = log(&mut output).await;
        assert_eq!(start["operation"], "start");
        let id = start["worker_id"].as_str().unwrap().to_string();
        let metrics = start["metrics"].as_str().unwrap().to_string();
        let ready = log(&mut output).await;
        assert_eq!(ready["ready"], true);
        let rpc = Rpc::connect(format!("http://{}", start["grpc"].as_str().unwrap()))
            .await
            .unwrap();
        Self {
            child,
            output,
            id,
            metrics,
            rpc,
        }
    }

    async fn probe(&self, path: &str) -> String {
        timeout(WAIT, async {
            let mut socket = TcpStream::connect(&self.metrics).await.unwrap();
            let request =
                format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            socket.write_all(request.as_bytes()).await.unwrap();
            let mut body = String::new();
            socket.read_to_string(&mut body).await.unwrap();
            assert!(body.starts_with("HTTP/1.1 200"));
            body
        })
        .await
        .unwrap()
    }

    async fn create(&mut self, lab: &Lab, id: &str) -> Owner {
        use reserve_create_response::Outcome;
        let mut store = lab.store.clone();
        let r = store
            .reserve_create(ReserveCreateRequest {
                controller_term: 1,
                target_worker_id: self.id.clone(),
                operation: Some(CreateOperation {
                    object_id: id.into(),
                    request_id: "init".into(),
                    r#type: "Quota".into(),
                    version: "1".into(),
                    input: Some(json(r#"{"limit":10,"private":"secret-value"}"#)),
                }),
                reservation_token: format!("secret-value/{id}").into_bytes(),
            })
            .await
            .unwrap()
            .into_inner();
        let Some(Outcome::Reservation(r)) = r.outcome else {
            panic!()
        };
        let owner = r.lease.unwrap().owner.unwrap();
        self.rpc
            .activate_object(ActivateObjectRequest {
                owner: Some(owner.clone()),
                transition_id: None,
            })
            .await
            .unwrap();
        let res = self
            .rpc
            .create_object(CreateObjectRequest {
                owner: Some(owner.clone()),
                operation: r.operation,
                reservation_token: r.reservation_token,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(res.outcome.unwrap().outcome, Some(ok("null")));
        assert_eq!(log(&mut self.output).await["operation"], "activate");
        let row = log(&mut self.output).await;
        assert_eq!(row["operation"], "create");
        assert_eq!(row["result"], "OK");
        assert_eq!(row["object_id"], id);
        assert_eq!(row["request_id"], "init");
        assert_eq!(row["epoch"], owner.epoch);
        assert_eq!(row["worker_id"], owner.worker_id);
        assert!(row["duration_ms"].as_f64().unwrap() >= 0.0);
        owner
    }
}

// Exercise process death on both sides of the actual storage mutation.
// Expiry is injected on the stand's clock. This is a safety test, not RTO.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_process_losses_before_and_ten_after_commit() {
    let lab = Lab::new(Config::default()).await;
    lab.register(quota()).await.unwrap();
    let mut identities = HashSet::new();
    let start = Instant::now();
    for i in 0..20 {
        let id = format!("lost-{i}");
        let mut child = Process::start(&lab.address).await;
        assert!(identities.insert(child.id.clone()));
        let owner = child.create(&lab, &id).await;
        if i == 0 {
            child.probe("healthz").await;
            child.probe("readyz").await;
            let metrics = child.probe("metrics").await;
            assert!(metrics.contains("duro_worker_requests_total"));
            assert!(!metrics.contains("secret-value") && !metrics.contains(&id));
        }
        let after = i % 2 == 1;
        let paused = lab.stand.pause_next(
            &id,
            if after {
                Point::AfterCommit
            } else {
                Point::BeforeCommit
            },
        );
        let mut rpc = child.rpc.clone();
        let req = invoke(&owner, "pay", "spend", r#"{"amount":3}"#);
        let caller = tokio::spawn(async move { rpc.invoke_object(req).await });
        timeout(WAIT, paused.entered).await.unwrap().unwrap();
        child.child.kill().await.unwrap();
        assert!(timeout(WAIT, caller).await.unwrap().unwrap().is_err());
        assert_eq!(lab.remaining(&id).await, if after { 7 } else { 10 });
        lab.stand.expire(&id);
        lab.begin(&owner, &lab.node, &id).await;
        let next = lab.fence(&owner, &id, true).await;
        lab.node.activate(&next, Some(&id)).await.unwrap();
        lab.finish(&next, &id).await;
        let _ = paused.resume.send(());
        for _ in 0..2 {
            assert_eq!(
                lab.node.spend(&next, "pay", 3).await,
                Ok(ok(r#"{"remaining":7}"#))
            );
        }
        assert_eq!(
            lab.node.spend(&next, "first-new", 1).await,
            Ok(ok(r#"{"remaining":6}"#))
        );
        assert_eq!(lab.remaining(&id).await, 6);
    }
    eprintln!(
        "20 process losses, 20 recoveries, elapsed {:?}",
        start.elapsed()
    );
}
