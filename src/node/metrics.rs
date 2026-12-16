//! Local telemetry only. No status field participates in consensus decisions.
use super::transport::Counters;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::fs;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

fn field(path: &str, key: &str) -> Option<u64> {
    let source = fs::read_to_string(path).ok()?;
    source.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        (words.next()? == key)
            .then(|| words.next()?.parse().ok())
            .flatten()
    })
}

#[derive(Default)]
pub struct PhaseTiming {
    samples: VecDeque<u64>,
    calls: u64,
    total_ns: u128,
}
impl PhaseTiming {
    pub fn record(&mut self, elapsed: Duration) {
        self.calls += 1;
        self.total_ns += elapsed.as_nanos();
        if self.samples.len()>=1024 {self.samples.pop_front();}
        self.samples.push_back(elapsed.as_micros() as u64);
    }
    fn json(&self)->Value {
        let mut v=self.samples.iter().copied().collect::<Vec<_>>();
        v.sort_unstable();
        let pct=|p:usize| v.get((p*v.len()).div_ceil(100).saturating_sub(1)).copied();
        json!({"calls":self.calls,"total_ns":self.total_ns,"window":v.len(),"p50_us":pct(50),"p99_us":pct(99)})
    }
}
pub struct Metrics {
    pub journal_persist: PhaseTiming,
    pub engine_apply: PhaseTiming,
    pub read_barrier: PhaseTiming,
    pub read_execute: PhaseTiming,
    start: Instant,
    last_cpu: Option<(Instant, u64)>,
    cpu_pct: Option<f64>,
    latencies: VecDeque<u64>,
    pub sql_requests: u64,
    pub sql_errors: u64,
    pub completed: u64,
    pub applied: u64,
    pub timed_out: u64,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            journal_persist: PhaseTiming::default(),
            engine_apply: PhaseTiming::default(),
            read_barrier: PhaseTiming::default(),
            read_execute: PhaseTiming::default(),
            start: Instant::now(),
            last_cpu: None,
            cpu_pct: None,
            latencies: VecDeque::new(),
            sql_requests: 0,
            sql_errors: 0,
            completed: 0,
            applied: 0,
            timed_out: 0,
        }
    }

    pub fn complete(&mut self, received: Instant, success: bool) {
        self.completed += 1;
        if !success {
            self.sql_errors += 1;
        }
        if self.latencies.len() >= 1024 {
            self.latencies.pop_front();
        }
        self.latencies
            .push_back(received.elapsed().as_micros() as u64);
    }

    pub fn sample(&mut self, counters: &Counters, pending: usize, internal: bool) -> Value {
        let mut latencies: Vec<u64> = self.latencies.iter().copied().collect();
        latencies.sort_unstable();
        let percentile = |p: usize| {
            let at = (p * latencies.len()).div_ceil(100).saturating_sub(1);
            latencies.get(at).copied()
        };
        // One CPU core is 100%. The cgroup is specific to this node in Compose.
        if internal
            && self
                .last_cpu
                .is_none_or(|(t, _)| t.elapsed() >= Duration::from_millis(250))
        {
            if let Some(us) = field("/sys/fs/cgroup/cpu.stat", "usage_usec") {
                if let Some((then, before)) = self.last_cpu {
                    self.cpu_pct = Some(
                        100.0 * us.saturating_sub(before) as f64
                            / then.elapsed().as_micros().max(1) as f64,
                    );
                }
                self.last_cpu = Some((Instant::now(), us));
            }
        }
        let rss = field("/proc/self/status", "VmRSS:").map(|kib| kib * 1024);
        json!({
            "uptime_ms":self.start.elapsed().as_millis(), "requests":counters.requests.load(Relaxed),
            "sql_requests":self.sql_requests, "sql_errors":self.sql_errors, "sql_completed":self.completed,
            "sql_timeouts":self.timed_out, "applied":self.applied, "pending":pending,
            "latency_us_p50":percentile(50), "latency_us_p99":percentile(99), "latency_samples":latencies.len(),
            "rx_bytes":counters.rx.load(Relaxed), "tx_bytes":counters.tx.load(Relaxed),
            "rpc_failures":counters.failures.load(Relaxed), "requests_rejected":counters.rejected.load(Relaxed),
            "bad_frames":counters.incomplete.load(Relaxed), "cpu_pct":self.cpu_pct, "rss_bytes":rss,
            "timing_phases":{"journal_persist":self.journal_persist.json(),"engine_apply":self.engine_apply.json(),
                "quorum_round":self.read_barrier.json(),"quorum_query_execution":self.read_execute.json()}
        })
    }
}
