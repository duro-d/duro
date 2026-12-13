//! Run the real binary separately so growing adapter receipts and generator
//! samples never enter the node's RSS. All calls use gRPC on loopback.
use duro_state_client::{
    Error, classify,
    pb::{Owner, operation_result::Outcome},
};
use duro_worker::Config;
use serde_json::Value;
use std::fs::{File, create_dir_all};
use std::io::{BufWriter, Write};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

use super::support::{
    Lab, Rpc, invoke, package,
    process::{Process, probe},
    use_duplex,
};

const COUNT: usize = 64;
const INITIAL: i32 = 1_000_000;
const CACHE: usize = 16 << 10;
const SOURCE: &str = include_str!("../../bench/soak.js");

fn gauge(metrics: &str, name: &str) -> u64 {
    metrics
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(' ')?;
            (key == name).then(|| value.parse::<u64>().unwrap())
        })
        .unwrap_or_else(|| panic!("missing {name}"))
}

async fn spend(mut rpc: Rpc, owner: &Owner, index: usize) -> Option<[i32; 2]> {
    let request = invoke(owner, &format!("spend-{index}"), "spend", "null");
    match rpc.invoke_object(request).await {
        Ok(response) => {
            let reply = response.into_inner();
            assert_eq!(reply.owner.as_ref(), Some(owner));
            let Some(Outcome::Result(value)) = reply.outcome.unwrap().outcome else {
                panic!("unexpected rejection")
            };
            Some(serde_json::from_slice(&value.utf8).unwrap())
        }
        Err(status) => {
            assert_eq!(classify(&status), Error::Overloaded, "{status:?}");
            None
        }
    }
}

struct Sample {
    index: usize,
    object: usize,
    late: u128,
    elapsed: u128,
    outcome: Option<[i32; 2]>,
}

async fn phase(name: &str, secs: usize, owners: &[Owner], rpc: &Rpc, first: usize) -> Vec<Sample> {
    let hot = name == "overload";
    let rate = if hot { 800 } else { 150 };
    let mut tasks = JoinSet::new();
    let mut samples = Vec::with_capacity(rate * secs);
    let mut seed = 421u32;
    let start = Instant::now();
    for i in 0..rate * secs {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        let object = if !hot {
            seed as usize % COUNT
        } else if i % 20 == 19 {
            1 + seed as usize % (COUNT - 1)
        } else {
            0
        };
        let planned = start + Duration::from_micros((i * 1_000_000 / rate) as u64);
        tokio::time::sleep_until(planned.into()).await;
        let rpc = rpc.clone();
        let owner = owners[object].clone();
        let index = first + i;
        tasks.spawn(async move {
            let late = planned.elapsed().as_micros();
            let outcome = spend(rpc, &owner, index).await;
            Sample {
                index,
                object,
                late,
                elapsed: planned.elapsed().as_micros(),
                outcome,
            }
        });
        while let Some(done) = tasks.try_join_next() {
            samples.push(done.unwrap());
        }
    }
    samples.extend(tasks.join_all().await);
    let duration = start.elapsed();
    samples.sort_unstable_by_key(|s| s.index);
    assert_eq!(samples.len(), rate * secs);
    let mut raw = BufWriter::new(File::create(format!("results/soak/{name}.csv")).unwrap());
    writeln!(raw, "index,object,lag_us,elapsed_us,remaining,check").unwrap();
    let mut errors = 0;
    for s in &samples {
        let [remaining, check] = s.outcome.unwrap_or([-1, 0]);
        if remaining < 0 {
            assert!(hot && s.object == 0);
            errors += 1;
        }
        writeln!(
            raw,
            "{},{},{},{},{remaining},{check}",
            s.index, s.object, s.late, s.elapsed
        )
        .unwrap();
    }
    raw.flush().unwrap();
    if hot {
        assert!(errors > 0, "increase offered rate to reach overload");
    }
    eprintln!(
        "{name}: {} offered, {errors} overloaded, {:?} until drain",
        samples.len(),
        duration
    );
    samples
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "Linux release diagnostic, 7 minutes, requires loopback TCP"]
async fn sustained_worker_load() {
    assert!(!use_duplex(), "worker process needs TCP");
    let (edge, seconds) = if std::env::var("DURO_SOAK_SMOKE").as_deref() == Ok("1") {
        (2, 5)
    } else {
        (60, 300)
    };
    create_dir_all("results/soak").unwrap();
    // Never let an interrupted run pass using the previous run's receipt totals.
    let confirmed = "results/soak/confirmed.json";
    File::create(confirmed).unwrap();
    let lab = Lab::new(Config::default()).await;
    lab.register(package("Quota", SOURCE, &["spend"]))
        .await
        .unwrap();
    let mut process = Process::start(
        &lab.address,
        &[
            ("DURO_STATE_BYTES", &CACHE.to_string()),
            ("DURO_SLOTS", "4"),
            ("DURO_OBJECT_QUEUE", "100"),
            ("DURO_QUEUE", "1000"),
        ],
    )
    .await;
    let mut owners = Vec::new();
    for i in 0..COUNT {
        owners.push(process.create(&lab, &format!("object-{i}")).await);
    }
    let mut output = process.output;
    let id = process.id;
    let logs = tokio::spawn(async move {
        let mut counted = 0;
        while let Some(line) = output.next_line().await.unwrap() {
            let row: Value = serde_json::from_str(&line).unwrap();
            assert!(!line.contains("secret-value"));
            if row["operation"] == "invoke" {
                assert_eq!(row["worker_id"], id);
                assert!(row["duration_ms"].as_f64().unwrap() >= 0.);
                assert_eq!(row["epoch"], 1);
                assert!(matches!(row["result"].as_str(), Some("OK" | "OVERLOADED")));
                counted += 1;
            }
        }
        counted
    });
    let metrics = process.metrics.clone();
    let stop = tokio_util::sync::CancellationToken::new();
    let finished = stop.clone();
    let monitor = tokio::spawn(async move {
        let mut out = File::create("results/soak/worker.csv").unwrap();
        writeln!(
            out,
            "elapsed_ms,rss_bytes,cpu_seconds,waiting,running,cache_bytes,evictions,assignments"
        )
        .unwrap();
        let start = Instant::now();
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! { _=finished.cancelled()=>break, _=timer.tick()=>{} }
            let m = probe(&metrics, "metrics").await;
            let current =
                |kind: &str| gauge(&m, &format!(r#"duro_worker_current{{kind="{kind}"}}"#));
            let cache = |kind: &str| {
                gauge(
                    &m,
                    &format!(r#"duro_worker_cache{{cache="state",kind="{kind}"}}"#),
                )
            };
            assert!(current("waiting") <= 1000 && current("running") <= 4);
            assert!(cache("bytes") <= CACHE as u64);
            assert_eq!(current("ready"), 1);
            let rss = gauge(&m, "process_resident_memory_bytes");
            let cpu = gauge(&m, "process_cpu_seconds_total");
            writeln!(
                out,
                "{},{rss},{cpu},{},{},{},{},{}",
                start.elapsed().as_millis(),
                current("waiting"),
                current("running"),
                cache("bytes"),
                cache("evictions"),
                current("assignments")
            )
            .unwrap();
        }
    });
    let mut all = vec![];
    for (name, secs) in [
        ("baseline", edge),
        ("overload", seconds),
        ("recovery", edge),
    ] {
        let calls = phase(name, secs, &owners, &process.rpc, all.len()).await;
        all.extend(calls);
    }
    stop.cancel();
    monitor.await.unwrap();
    let metrics = probe(&process.metrics, "metrics").await;
    for kind in ["waiting", "running", "ambiguous_commits", "pending_commits"] {
        assert_eq!(
            gauge(
                &metrics,
                &format!(r#"duro_worker_current{{kind="{kind}"}}"#)
            ),
            0
        );
    }
    assert!(
        gauge(
            &metrics,
            r#"duro_worker_cache{cache="state",kind="evictions"}"#
        ) > 0
    );
    let mut checked = vec![];
    for (i, owner) in owners.iter().enumerate() {
        let mut successes = all.iter().filter(|s| s.object == i && s.outcome.is_some());
        let sample = successes.next().unwrap();
        let mut values: Vec<_> = std::iter::once(sample)
            .chain(successes)
            .map(|s| s.outcome.unwrap()[0])
            .collect();
        values.sort_unstable();
        let expected = INITIAL - values.len() as i32;
        assert_eq!(values, (expected..INITIAL).collect::<Vec<_>>());
        assert_eq!(
            spend(process.rpc.clone(), owner, sample.index).await,
            sample.outcome
        );
        assert_eq!(lab.remaining(&owner.object_id).await, expected as usize);
        checked.push(expected);
    }
    process.child.kill().await.unwrap();
    assert_eq!(logs.await.unwrap(), all.len() + COUNT);
    // Verify CPU work off the measured path, after closing the child. No
    // dependency on the adapter lease or on the order gRPC replies arrived.
    for [balance, checksum] in all.iter().filter_map(|s| s.outcome) {
        let expected = (0..250000).fold(balance, |v, i| {
            (v ^ i).wrapping_mul(1664525).wrapping_add(1013904223)
        });
        assert_eq!(expected, checksum);
    }
    std::fs::write(confirmed, serde_json::to_string(&checked).unwrap()).unwrap();
}
