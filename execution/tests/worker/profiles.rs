//! Small, open-loop diagnostic. Do not mix these results with NFR-05.
use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};

use duro_state_client::{
    Error,
    pb::{Owner, operation_result::Outcome},
};
use duro_worker::Config;
use serde_json::{Value, json};
use tokio::task::JoinSet;

use super::support::{Lab, package, use_duplex};

const COUNT: usize = 64;
const SEED: u32 = 421;
const LIMIT: i32 = 10000;
const SOURCE: &str = include_str!("../../bench/quota.js");

#[derive(Clone, Copy, PartialEq, Eq)]
enum Profile {
    Short,
    Compute,
    Overload,
}

impl Profile {
    fn name(self) -> &'static str {
        match self {
            Self::Short => "short",
            Self::Compute => "compute",
            Self::Overload => "overload",
        }
    }
    fn iterations(self) -> i32 {
        if self == Self::Short { 0 } else { 250000 }
    }
    fn rate(self) -> usize {
        if self == Self::Overload { 800 } else { 250 }
    }
}

struct Sample {
    index: usize,
    key: usize,
    read: bool,
    lag: u128,
    elapsed: u128,
    remaining: i32,
    check: i32,
    waiting: usize,
}

fn next_key(seed: &mut u32, index: usize, overload: bool) -> usize {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 17;
    *seed ^= *seed << 5;
    if overload {
        if index % 20 == 19 {
            1 + *seed as usize % (COUNT - 1)
        } else {
            0
        }
    } else {
        *seed as usize % COUNT
    }
}

async fn spend(lab: &Lab, owner: &Owner, rid: &str, profile: Profile) -> (i32, i32) {
    let arg = format!(r#"{{"amount":1,"iterations":{}}}"#, profile.iterations());
    match lab.node.invoke(owner, rid, "spend", &arg).await {
        Ok(Outcome::Result(value)) => {
            let value: Value = serde_json::from_slice(&value.utf8).unwrap();
            let field = |key: &str| i32::try_from(value[key].as_i64().unwrap()).unwrap();
            (field("remaining"), field("check"))
        }
        Err(Error::Overloaded) if profile == Profile::Overload => (-1, 0),
        result => panic!("unexpected outcome for {rid}: {result:?}"),
    }
}

async fn drive(lab: Arc<Lab>, owners: &[Owner], profile: Profile, warm: bool) -> Vec<Sample> {
    let mut tasks = JoinSet::new();
    let mut seed = SEED;
    let overload = profile == Profile::Overload && !warm;
    let rate = if warm { 250 } else { profile.rate() };
    let total = if warm { 200 } else { rate * 4 };
    let start = Instant::now();
    for index in 0..total {
        let scheduled = start + Duration::from_micros((index * 1_000_000 / rate) as u64);
        let key = next_key(&mut seed, index, overload);
        let owner = owners[key].clone();
        let lab = lab.clone();
        let read = !overload && index % 5 == 4;
        let rid = format!("{}-{index}", if warm { "warm" } else { "op" });
        tokio::time::sleep_until(scheduled.into()).await;
        tasks.spawn(async move {
            let lag = scheduled.elapsed().as_micros();
            let waiting = lab.node.worker.stats().waiting;
            let (remaining, check) = if read {
                (lab.remaining(&owner.object_id).await as i32, 0)
            } else {
                spend(&lab, &owner, &rid, profile).await
            };
            Sample {
                index,
                key,
                read,
                lag,
                elapsed: scheduled.elapsed().as_micros(),
                remaining,
                check,
                waiting,
            }
        });
    }
    let mut samples = tasks.join_all().await;
    samples.sort_unstable_by_key(|s| s.index);
    assert_eq!(samples.len(), total);
    assert_eq!(lab.node.worker.stats().objects, 0);
    samples
}

fn metric(snapshot: &str, key: &str) -> f64 {
    snapshot
        .lines()
        .find_map(|s| {
            let (name, value) = s.split_once(' ')?;
            (name == key).then(|| value.parse().unwrap())
        })
        .unwrap_or(0.0)
}

async fn verify(
    lab: &Lab,
    owners: &[Owner],
    profile: Profile,
    begin: &[i32],
    samples: &[Sample],
) -> (usize, Vec<i32>) {
    let mut replays = 0;
    let mut final_values = Vec::new();
    for (key, owner) in owners.iter().enumerate() {
        let mut values = Vec::new();
        let mut repeat = None;
        for s in samples.iter().filter(|s| s.key == key) {
            assert!(s.waiting <= 1000);
            if s.remaining < 0 {
                assert!(profile == Profile::Overload && key == 0);
                continue;
            }
            if !s.read {
                let mut expected = s.remaining;
                for i in 0..profile.iterations() {
                    expected = (expected ^ i)
                        .wrapping_mul(1664525)
                        .wrapping_add(1013904223);
                }
                assert_eq!(s.check, expected);
                values.push(s.remaining);
                repeat.get_or_insert(s);
            }
        }
        values.sort_unstable();
        let next = begin[key] - values.len() as i32;
        assert_eq!(values, (next..begin[key]).collect::<Vec<_>>());
        for s in samples.iter().filter(|s| s.key == key && s.read) {
            assert!((next..=begin[key]).contains(&s.remaining));
        }
        if let Some(s) = repeat {
            let reply = spend(lab, owner, &format!("op-{}", s.index), profile).await;
            assert_eq!(reply, (s.remaining, s.check));
            replays += 1;
        }
        let current = lab.remaining(&owner.object_id).await as i32;
        assert_eq!(current, next);
        final_values.push(current);
    }
    (replays, final_values)
}

async fn trial(profile: Profile, run: usize) {
    let lab = Arc::new(Lab::new(Config::default()).await);
    lab.register(package("Counter", SOURCE, &["spend"]))
        .await
        .unwrap();
    let mut owners = Vec::new();
    for i in 0..COUNT {
        owners.push(lab.create("Counter", &format!("k-{i}"), "null").await);
    }
    let warm = drive(lab.clone(), &owners, profile, true).await;
    let mut initial = vec![LIMIT; COUNT];
    for s in warm {
        assert!(s.remaining >= 0);
        initial[s.key] -= i32::from(!s.read);
    }

    let before = lab.node.worker.metrics();
    let busy = lab.node.worker.stats().busy;
    let started = Instant::now();
    let samples = drive(lab.clone(), &owners, profile, false).await;
    let elapsed = started.elapsed();
    let occupied = lab.node.worker.stats().busy - busy;
    let after = lab.node.worker.metrics();
    let delta = |key: &str| metric(&after, key) - metric(&before, key);
    let (replays, final_values) = verify(&lab, &owners, profile, &initial, &samples).await;
    let dropped = samples.iter().filter(|s| s.remaining < 0).count();
    if profile == Profile::Overload {
        assert!(dropped > 0, "did not saturate the lane");
        let (next, _) = spend(&lab, &owners[0], "resumed", profile).await;
        assert_eq!(next, final_values[0] - 1);
    }
    let name = profile.name();
    let values = json!({
        "name":name,"run":run,"seed":SEED,"v8":duro_runtime::Runtime::version(),
        "transport":if use_duplex(){"duplex"} else {"tcp"},
        "count":COUNT,"rate":profile.rate(),"iterations":profile.iterations(),
        "elapsed_us":elapsed.as_micros(),"busy_us":occupied.as_micros(),
        "cpu_s":delta("process_cpu_seconds_total"),"rss_bytes":metric(&after,"process_resident_memory_bytes"),
        "js_s":delta("duro_worker_stage_seconds_sum{stage=\"js\"}"),
        "commit_s":delta("duro_worker_stage_seconds_sum{stage=\"commit\"}"),
        "queue_s":delta("duro_worker_stage_seconds_sum{stage=\"queue\"}"),
        "replays":replays,"before":initial,"after":final_values,"overloaded":dropped,
        "columns":["object","read","lag_us","latency_us","remaining","waiting"],
        "samples":samples.iter().map(|s|json!([s.key,u8::from(s.read),s.lag,s.elapsed,s.remaining,s.waiting])).collect::<Vec<_>>()
    });
    let text = serde_json::to_string(&values)
        .unwrap()
        .replace("],[", "],\n[");
    fs::create_dir_all("results").unwrap();
    fs::write(format!("results/{name}-{run}.json"), format!("{text}\n")).unwrap();
    eprintln!(
        "{name}-{run}: {} requests, {dropped} overloaded, {elapsed:?}",
        samples.len()
    );
}

#[test]
#[ignore = "run explicitly with --release and an idle machine"]
fn measured_profiles() {
    use Profile::*;
    for (profile, run) in [
        (Short, 1),
        (Compute, 1),
        (Compute, 2),
        (Short, 2),
        (Short, 3),
        (Compute, 3),
        (Overload, 1),
    ] {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(6)
            .enable_all()
            .build()
            .unwrap()
            .block_on(trial(profile, run));
    }
}
