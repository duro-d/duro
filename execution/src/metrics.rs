use prometheus::{
    CounterVec, Gauge, HistogramOpts, HistogramTimer, HistogramVec, IntCounterVec, IntGaugeVec,
    Opts, Registry, TextEncoder,
};
use std::time::Instant;

use crate::Worker;
use duro_state_client::{Result, pb::Owner};

pub(crate) struct Metrics {
    registry: Registry,
    requests: IntCounterVec,
    rpc: HistogramVec,
    stages: HistogramVec,
    pub events: IntCounterVec,
    pub loaded: CounterVec,
    counts: IntGaugeVec,
    busy: Gauge,
    caches: IntGaugeVec,
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        macro_rules! metric {
            ($builder:expr) => {{
                let metric = $builder.expect("valid metric");
                registry
                    .register(Box::new(metric.clone()))
                    .expect("unique metric");
                metric
            }};
        }
        #[cfg(target_os = "linux")]
        registry
            .register(Box::new(
                prometheus::process_collector::ProcessCollector::for_self(),
            ))
            .expect("process metrics");
        let latency = |name, help| {
            HistogramOpts::new(name, help).buckets(vec![
                0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
                1.0, 2.5, 5.0, 10.0,
            ])
        };
        let metrics = Self {
            requests: metric!(IntCounterVec::new(
                Opts::new("duro_worker_requests_total", "Completed worker RPCs"),
                &["operation", "result"]
            )),
            rpc: metric!(HistogramVec::new(
                latency("duro_worker_rpc_seconds", "Worker RPC wall time"),
                &["operation"]
            )),
            stages: metric!(HistogramVec::new(
                latency("duro_worker_stage_seconds", "Time in a stage of execution"),
                &["stage"]
            )),
            events: metric!(IntCounterVec::new(
                Opts::new("duro_worker_events_total", "Execution and recovery events"),
                &["event"]
            )),
            loaded: metric!(CounterVec::new(
                Opts::new(
                    "duro_worker_loaded_bytes_total",
                    "KV or package bytes loaded from storage"
                ),
                &["kind"]
            )),
            counts: metric!(IntGaugeVec::new(
                Opts::new("duro_worker_current", "Current worker resources"),
                &["kind"]
            )),
            busy: metric!(Gauge::new(
                "duro_worker_busy_fraction",
                "Fraction of slot time in the last closed window"
            )),
            caches: metric!(IntGaugeVec::new(
                Opts::new(
                    "duro_worker_cache",
                    "Cache usage and evictions since process start"
                ),
                &["cache", "kind"]
            )),
            registry,
        };
        // A counter first exposed at 1 hides its first increment from
        // increase() and rate(). Publish zeroes for the bounded event set.
        for event in [
            "replay",
            "draining",
            "drained",
            "transfer_activation",
            "code_hit",
            "code_miss",
            "state_hit",
            "state_miss",
            "resolved_completed",
            "resolved_absent",
            "unresolved",
            "commit_error",
        ] {
            metrics.events.with_label_values(&[event]);
        }
        for kind in ["code", "kv"] {
            metrics.loaded.with_label_values(&[kind]);
        }
        for operation in ["invoke", "create"] {
            for result in ["OK", "OVERLOADED", "DOMAIN_REJECTED", "CANCELLED"] {
                metrics.requests.with_label_values(&[operation, result]);
            }
        }
        metrics
    }

    pub fn time(&self, stage: &'static str) -> HistogramTimer {
        self.stages.with_label_values(&[stage]).start_timer()
    }

    pub fn queued(&self, admitted: Instant) {
        self.stages
            .with_label_values(&["queue"])
            .observe(admitted.elapsed().as_secs_f64());
    }

    pub fn event(&self, name: &'static str) {
        self.events.with_label_values(&[name]).inc();
    }
}

pub(crate) struct Event<'a> {
    worker: &'a Worker,
    finished: bool,
    action: &'static str,
    start: Instant,
    id: String,
    epoch: u64,
    request: String,
    transition: String,
}

impl<'a> Event<'a> {
    pub fn new(
        worker: &'a Worker,
        action: &'static str,
        owner: Option<&Owner>,
        request: &str,
        transition: &str,
    ) -> Self {
        Self {
            worker,
            finished: false,
            action,
            start: Instant::now(),
            id: owner.map(|o| o.object_id.clone()).unwrap_or_default(),
            epoch: owner.map_or(0, |o| o.epoch),
            request: request.into(),
            transition: transition.into(),
        }
    }

    pub fn finish<T>(mut self, response: &Result<T>, success: &'static str) {
        let result = match response {
            Ok(_) => success,
            Err(e) => e.as_str_name().trim_start_matches("ERROR_CODE_"),
        };
        self.finished = true;
        self.record(result);
    }

    fn record(&self, result: &str) {
        let worker = self.worker;
        let duration = self.start.elapsed().as_secs_f64();
        let metrics = &worker.0.metrics;
        metrics
            .requests
            .with_label_values(&[self.action, result])
            .inc();
        metrics
            .rpc
            .with_label_values(&[self.action])
            .observe(duration);
        if result != "OK" || !matches!(self.action, "poll" | "confirm") {
            tracing::info!(
                operation=self.action, worker_id=worker.id(), object_id=%self.id,
                epoch=self.epoch, request_id=%self.request, transition_id=%self.transition,
                duration_ms=duration*1000.0, result
            );
        }
    }
}

impl Drop for Event<'_> {
    fn drop(&mut self) {
        // The transport can drop the outer RPC while a dispatched job still
        // owns the object. Losing the response says nothing about commit.
        if !self.finished {
            self.record("CANCELLED");
        }
    }
}

impl Worker {
    /// Only static dimensions and protocol enums are used as labels.
    pub fn metrics(&self) -> String {
        let inner = &self.0;
        let metrics = &inner.metrics;
        let stats = self.stats();
        let (assigned, pending, ambiguous) = {
            let registry = inner.registry.lock().unwrap();
            (registry.len(), registry.outstanding, registry.ambiguous)
        };
        for (name, value) in [
            ("ready", usize::from(self.ready())),
            ("running", stats.running),
            ("waiting", stats.waiting),
            ("queue_limit", inner.config.queue.total),
            ("slots", inner.config.queue.slots),
            ("objects", stats.objects),
            ("assignments", assigned),
            ("pending_commits", pending),
            ("ambiguous_commits", ambiguous),
        ] {
            metrics.counts.with_label_values(&[name]).set(value as i64);
        }
        let load = inner.load.sample(stats.waiting);
        metrics.busy.set(load.map_or(0.0, |s| s.busy_fraction));
        let code = inner.programs.lock().unwrap().stats();
        let state = inner.states.lock().unwrap().stats();
        for (name, (entries, used, evictions), limit) in [
            ("code", code, inner.config.code_bytes),
            ("state", state, inner.config.state_bytes),
        ] {
            for (kind, value) in [
                ("entries", entries as i64),
                ("bytes", used as i64),
                ("limit_bytes", limit as i64),
                ("evictions", evictions as i64),
            ] {
                metrics.caches.with_label_values(&[name, kind]).set(value);
            }
        }
        TextEncoder::new()
            .encode_to_string(&metrics.registry.gather())
            .expect("valid metrics")
    }
}
