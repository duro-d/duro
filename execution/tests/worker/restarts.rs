use std::collections::HashSet;
use std::process::Stdio;
use std::time::{Duration, Instant};

use duro_state_client::{
    Error, classify,
    pb::*,
    stand::{Pause, Point},
};
use duro_worker::Config;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::timeout;

use super::support::process::{Process, log, probe, probe_status, provision};
use super::support::*;

const WAIT: Duration = Duration::from_secs(8);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loss_of_the_confirmed_boundary_changes_readiness_and_stops_renewal() {
    let lab = Lab::new(Config::default()).await;
    lab.register(quota()).await.unwrap();
    let mut process = if use_duplex() {
        None
    } else {
        let mut p = Process::start(&lab.address, &[]).await;
        let owner = p.create(&lab, "health").await;
        Some((p, owner))
    };
    for ready in [false, true] {
        lab.stand.set_confirmed(ready);
        timeout(WAIT, async {
            while duro_state_client::healthy(lab.state.clone(), Instant::now() + WAIT).await
                != ready
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let Some((p, owner)) = &mut process else {
            continue;
        };
        timeout(WAIT, async {
            loop {
                let row = log(&mut p.output).await;
                if row["operation"] == "readiness" && row["ready"] == ready {
                    assert_eq!(row["storage"], ready);
                    break;
                }
            }
        })
        .await
        .unwrap();
        probe(&p.metrics, "healthz").await;
        probe_status(&p.metrics, "readyz", if ready { 200 } else { 503 }).await;
        let response = p
            .rpc
            .confirm_assignments(ConfirmAssignmentsRequest {
                worker_id: p.id.clone(),
                assignments: vec![owner.clone()],
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response.confirmed,
            if ready { vec![owner.clone()] } else { vec![] }
        );
        let result = p
            .rpc
            .invoke_object(invoke(owner, "pay", "spend", r#"{"amount":3}"#))
            .await;
        if ready {
            assert_eq!(
                result.unwrap().into_inner().outcome.unwrap().outcome,
                Some(ok(r#"{"remaining":7}"#))
            );
            assert_eq!(lab.remaining("health").await, 7);
        } else {
            assert_eq!(classify(&result.unwrap_err()), Error::Unavailable);
        }
    }
    if let Some((mut p, _)) = process {
        p.child.kill().await.unwrap();
    }
}

// Kill the first two owners while transfer is already draining. For the other
// eighteen, start recovery only after death. Both orders must preserve receipts.
async fn start_transfer(lab: &Lab, owner: &Owner) {
    let id = &owner.object_id;
    lab.begin(owner, &lab.node, id).await;
    let early = lab
        .store
        .clone()
        .fence_transfer(FenceTransferRequest {
            controller_term: 1,
            transition_id: id.clone(),
            source: Some(owner.clone()),
            authority: Some(fence_transfer_request::Authority::RequireExpiredLease(())),
        })
        .await
        .unwrap_err();
    assert_eq!(classify(&early), Error::Unavailable);
}

async fn tcp_crash(lab: &Lab, id: &str, point: Point, check_probes: bool) -> (Owner, Pause) {
    let mut child = Process::start(&lab.address, &[]).await;
    let owner = child.create(lab, id).await;
    if check_probes {
        probe(&child.metrics, "healthz").await;
        probe(&child.metrics, "readyz").await;
        let metrics = probe(&child.metrics, "metrics").await;
        assert!(metrics.contains("duro_worker_requests_total"));
        assert!(!metrics.contains("secret-value") && !metrics.contains(id));
    }
    let mut paused = lab.stand.pause_next(id, point);
    let mut rpc = child.rpc.clone();
    let req = invoke(&owner, "pay", "spend", r#"{"amount":3}"#);
    let caller = tokio::spawn(async move { rpc.invoke_object(req).await });
    timeout(WAIT, &mut paused.entered).await.unwrap().unwrap();
    if matches!(id, "lost-0" | "lost-1") {
        start_transfer(lab, &owner).await;
        let drain = child
            .rpc
            .drain_object(DrainObjectRequest {
                source: Some(owner.clone()),
                transition_id: id.into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(drain.phase(), DrainPhase::Draining);
    }
    child.child.kill().await.unwrap();
    assert!(timeout(WAIT, caller).await.unwrap().unwrap().is_err());
    (owner, paused)
}

mod ipc {
    use super::*;
    use tokio::io::copy_bidirectional;
    use tokio_stream::StreamExt;

    pub(super) const CASE: &str = "DURO_TEST_CRASH_CASE";

    // Separate libtest's startup message from the binary gRPC data. Only the
    // test executable takes this path. The production binary always uses TCP.
    const PREAMBLE: &str = "duro-ipc";
    pub(super) async fn child(id: &str) {
        println!("\n{PREAMBLE}");
        let mut link = tokio::io::join(tokio::io::stdin(), tokio::io::stdout());
        let (state, mut incoming) = duro_state_client::stand::duplex();
        tokio::spawn(async move {
            let mut connection = incoming.next().await.unwrap().unwrap();
            copy_bidirectional(&mut connection, &mut link)
                .await
                .unwrap();
        });
        let node = Node::new(state.clone(), Config::default()).await;
        let owner = provision(node.rpc.clone(), node.id(), Storage::new(state), id).await;
        let res = node.spend(&owner, "pay", 3).await;
        panic!("child survived its commit barrier: {res:?}");
    }

    pub(super) async fn crash(lab: &Lab, id: &str, point: Point) -> (Owner, Pause) {
        // Let the parent record the exact original owner and arm the spend
        // barrier before allowing init to return to the child.
        let init = lab.stand.pause_next(id, Point::AfterCommit);
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "restarts::ten_process_losses_before_and_ten_after_commit",
                "--nocapture",
            ])
            .env(CASE, id)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        timeout(WAIT, async {
            let mut line = String::new();
            while line.trim() != PREAMBLE {
                line.clear();
                assert_ne!(
                    output.read_line(&mut line).await.unwrap(),
                    0,
                    "missing child handshake"
                );
            }
        })
        .await
        .unwrap();
        let mut pipes = tokio::io::join(output, child.stdin.take().unwrap());
        let (mut link, io) = tokio::io::duplex(64 << 10);
        let incoming = tokio_stream::once(Ok::<_, std::io::Error>(io));
        let server = lab.stand.clone().server().await;
        let serve = tokio::spawn(async move {
            tokio::select! {
                _ = copy_bidirectional(&mut link, &mut pipes) => {},
                _ = server.serve_with_incoming(incoming.chain(tokio_stream::pending())) => {},
            }
        });
        timeout(WAIT, init.entered).await.unwrap().unwrap();
        let owner = lab
            .store
            .clone()
            .get_owner(GetOwnerRequest {
                object_id: id.into(),
            })
            .await
            .unwrap()
            .into_inner()
            .assignment
            .unwrap();
        let get_owner_response::Assignment::Active(lease) = owner else {
            panic!("expected active owner after init")
        };
        let mut pause = lab.stand.pause_next(id, point);
        init.resume.send(()).unwrap();
        timeout(WAIT, &mut pause.entered).await.unwrap().unwrap();
        if matches!(id, "lost-0" | "lost-1") {
            start_transfer(lab, lease.owner.as_ref().unwrap()).await;
        }
        child.kill().await.unwrap();
        serve.abort();
        (lease.owner.unwrap(), pause)
    }
}

// Exercise process death on both sides of the actual storage mutation.
// Expiry is injected on the stand's clock. This is a safety test, not RTO.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_process_losses_before_and_ten_after_commit() {
    if let Ok(id) = std::env::var(ipc::CASE) {
        assert!(use_duplex());
        ipc::child(&id).await;
        return;
    }
    let lab = Lab::new(Config::default()).await;
    lab.register(quota()).await.unwrap();
    let mut identities = HashSet::new();
    let start = Instant::now();
    for i in 0..20 {
        let id = format!("lost-{i}");
        let after = i % 2 == 1;
        let point = if after {
            Point::AfterCommit
        } else {
            Point::BeforeCommit
        };
        let (owner, paused) = if use_duplex() {
            ipc::crash(&lab, &id, point).await
        } else {
            tcp_crash(&lab, &id, point, i == 0).await
        };
        assert!(identities.insert(owner.worker_id.clone()));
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

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_waits_for_a_dispatched_commit() {
    if use_duplex() {
        return; // SIGTERM exercises the TCP binary and its HTTP listener.
    }
    let lab = Lab::new(Config::default()).await;
    lab.register(quota()).await.unwrap();
    let mut process = Process::start(&lab.address, &[]).await;
    let owner = process.create(&lab, "shutdown").await;
    let gate = lab.stand.pause_next("shutdown", Point::BeforeCommit);
    let mut rpc = process.rpc.clone();
    let req = invoke(&owner, "pay", "spend", r#"{"amount":3}"#);
    let caller = tokio::spawn(async move { rpc.invoke_object(req).await });
    timeout(WAIT, gate.entered).await.unwrap().unwrap();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(process.child.id().unwrap().to_string())
            .status()
            .await
            .unwrap()
            .success()
    );
    // Wait until shutdown has actually stopped accepting HTTP connections.
    timeout(Duration::from_secs(3), async {
        while tokio::net::TcpStream::connect(&process.metrics)
            .await
            .is_ok()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(process.child.try_wait().unwrap().is_none());
    gate.resume.send(()).unwrap();
    let reply = timeout(WAIT, caller)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(
        reply.outcome.unwrap().outcome,
        Some(ok(r#"{"remaining":7}"#))
    );
    assert!(
        timeout(WAIT, process.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(lab.remaining("shutdown").await, 7);
}
