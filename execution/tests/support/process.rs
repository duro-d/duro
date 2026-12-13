use super::{Lab, Rpc, Storage, json, ok};
use duro_state_client::pb::*;
use serde_json::Value;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::TcpStream;
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(8);

pub struct Process {
    pub child: Child,
    pub output: Lines<BufReader<ChildStdout>>,
    pub id: String,
    pub metrics: String,
    pub rpc: Rpc,
}

pub async fn log(output: &mut Lines<BufReader<ChildStdout>>) -> Value {
    let line = timeout(WAIT, output.next_line())
        .await
        .unwrap()
        .unwrap()
        .expect("worker output");
    assert!(!line.contains("secret-value"));
    serde_json::from_str(&line).unwrap()
}

impl Process {
    pub async fn start(state: &str, settings: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_duro-worker"))
            .env("DURO_LISTEN", "127.0.0.1:0")
            .env("DURO_METRICS", "127.0.0.1:0")
            .env("DURO_STATE", state)
            .env("DURO_ETCD", "")
            .env("TOKIO_WORKER_THREADS", "2")
            .envs(settings.iter().copied())
            .kill_on_drop(true)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        let start = log(&mut output).await;
        assert_eq!(start["operation"], "start");
        let id = start["worker_id"].as_str().unwrap().to_string();
        let metrics = start["metrics"].as_str().unwrap().to_string();
        timeout(WAIT, async {
            loop {
                let row = log(&mut output).await;
                if row["operation"] == "readiness" && row["ready"] == true {
                    break;
                }
            }
        })
        .await
        .expect("worker became ready");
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

    pub async fn create(&mut self, lab: &Lab, id: &str) -> Owner {
        let owner = provision(self.rpc.clone(), self.id.clone(), lab.store.clone(), id).await;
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

pub async fn provision(mut rpc: Rpc, worker_id: String, mut store: Storage, id: &str) -> Owner {
    use reserve_create_response::Outcome;
    let r = store
        .reserve_create(ReserveCreateRequest {
            controller_term: 1,
            target_worker_id: worker_id,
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
    rpc.activate_object(ActivateObjectRequest {
        owner: Some(owner.clone()),
        transition_id: None,
    })
    .await
    .unwrap();
    let res = rpc
        .create_object(CreateObjectRequest {
            owner: Some(owner.clone()),
            operation: r.operation,
            reservation_token: r.reservation_token,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(res.outcome.unwrap().outcome, Some(ok("null")));

    owner
}

pub async fn probe(metrics: &str, path: &str) -> String {
    probe_status(metrics, path, 200).await
}

pub async fn probe_status(metrics: &str, path: &str, expected: u16) -> String {
    timeout(WAIT, async {
        let mut socket = TcpStream::connect(metrics).await.unwrap();
        let request =
            format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut body = String::new();
        socket.read_to_string(&mut body).await.unwrap();
        assert!(body.starts_with(&format!("HTTP/1.1 {expected} ")), "{body}");
        body
    })
    .await
    .unwrap()
}
