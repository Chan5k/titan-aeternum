//! Reproducible physical Store observation. No SQL, Raft, or remote traffic.
#[cfg(target_os = "linux")]
mod local {
    use serde_json::{json, Value};
    use std::{
        collections::BTreeMap,
        fs, io,
        path::Path,
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };
    use titan::storage::{CheckpointBudget, Store};

    fn files(path: &Path) -> io::Result<BTreeMap<String, u64>> {
        fs::read_dir(path)?
            .map(|e| {
                let e = e?;
                Ok((
                    e.file_name().to_string_lossy().into_owned(),
                    e.metadata()?.len(),
                ))
            })
            .collect()
    }
    fn memory(field: &str) -> Option<u64> {
        fs::read_to_string("/proc/self/status")
            .ok()?
            .lines()
            .find(|line| line.starts_with(field))?
            .split_ascii_whitespace()
            .nth(1)?
            .parse()
            .ok()
    }
    fn key(i: usize) -> Vec<u8> {
        (i as u64).to_be_bytes().to_vec()
    }
    fn value(n: u64) -> Vec<u8> {
        n.to_be_bytes().repeat(8)
    }
    fn ns(t: Instant) -> u64 {
        t.elapsed().as_nanos().try_into().unwrap()
    }
    fn pct(samples: &[u64], p: usize) -> Option<u64> {
        if samples.is_empty() {
            return None;
        }
        let mut copy = samples.to_vec();
        copy.sort_unstable();
        Some(copy[(copy.len() * p).div_ceil(100) - 1])
    }
    fn sum(files: &BTreeMap<String, u64>) -> u64 {
        files.values().sum()
    }

    pub fn run() -> Result<(), Box<dyn std::error::Error>> {
        let count: usize = std::env::args()
            .nth(1)
            .ok_or("usage: ... -- COUNT")?
            .parse()?;
        if count < 10_000 {
            return Err("at least 10000 rows required".into());
        }
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let mut store = Store::open(root)?;
        let mut history: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for start in (0..count).step_by(1000) {
            let batch: Vec<_> = (start..(start + 1000).min(count))
                .map(|i| (key(i), Some(value(i as u64))))
                .collect();
            for (k, v) in &batch {
                history.insert(k.clone(), v.clone().unwrap());
            }
            store.apply(&batch)?;
        }
        let start = Instant::now();
        store.checkpoint()?;
        let legacy_checkpoint_ns = ns(start);
        store.enable_checkpoint_generations()?;
        let cuts = 3;
        let mut reports: Vec<Value> = Vec::with_capacity(cuts);
        for cycle in 0..cuts {
            for j in 0..24 {
                let k = key((97 * j + cycle) % count);
                let v = value((count + cycle * 10_000 + j) as u64);
                store.apply(&[(k.clone(), Some(v.clone()))])?;
                history.insert(k, v);
            }
            let at_cut = store.stats().sequence;
            let pre_capture = files(root)?;
            let baseline_rss = memory("VmRSS:");
            let before_hwm = memory("VmHWM:");
            let start = Instant::now();
            let capture = store.begin_checkpoint_generation(CheckpointBudget::default())?;
            let capture_ns = ns(start);
            let captured = files(root)?;
            let cold_start_rss = memory("VmRSS:");
            let (started_tx, started_rx) = mpsc::sync_channel(0);
            let (done_tx, done_rx) = mpsc::channel();
            let worker = thread::spawn(move || {
                let _ = started_tx.send(());
                let start = Instant::now();
                let build = capture.build();
                let finish = Instant::now();
                let duration = finish.duration_since(start).as_nanos() as u64;
                let _ = done_tx.send((build, start, finish, duration));
            });
            started_rx.recv()?;
            let mut writes = Vec::new();
            let mut peak_observed_rss = cold_start_rss;
            let mut max_observed_disk = sum(&captured);
            let worker_output = loop {
                match done_rx.try_recv() {
                    Ok(result) => break result,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        return Err("checkpoint worker disconnected".into())
                    }
                    Err(mpsc::TryRecvError::Empty) if writes.len() >= 128 => {
                        break done_rx.recv_timeout(Duration::from_secs(30))?
                    }
                    Err(mpsc::TryRecvError::Empty) => (),
                }
                let j = writes.len();
                let k = key((i64::try_from(count)? - 1 - (cycle * 997 + j) as i64) as usize);
                let v = value(5_000_000 + (cycle * 10_000 + j) as u64);
                let start = Instant::now();
                store.apply(&[(k.clone(), Some(v.clone()))])?;
                let ack = Instant::now();
                writes.push((start, ack));
                history.insert(k, v);
                peak_observed_rss = peak_observed_rss.max(memory("VmRSS:"));
                max_observed_disk = max_observed_disk.max(sum(&files(root)?));
            };
            worker.join().map_err(|_| "checkpoint worker panicked")?;
            let (output, worker_start, worker_finish, worker_ns) = worker_output;
            let prepared = output?;
            let prepared_files = files(root)?;
            let prepublish_rss = memory("VmRSS:");
            max_observed_disk = max_observed_disk.max(sum(&prepared_files));
            peak_observed_rss = peak_observed_rss.max(prepublish_rss);
            let seal_files: Vec<_> = captured
                .keys()
                .filter(|name| name.starts_with("wal-") && pre_capture.get(*name).is_some())
                .cloned()
                .collect();
            let sealed_bytes: u64 = seal_files.iter().map(|name| captured[name]).sum();
            let samples: Vec<u64> = writes
                .iter()
                .map(|(s, e)| e.duration_since(*s).as_nanos() as u64)
                .collect();
            let complete_overlap = writes
                .iter()
                .filter(|(s, e)| *s >= worker_start && *e < worker_finish)
                .count();
            let start = Instant::now();
            let published = store.publish_checkpoint_generation(prepared)?;
            let publish_ns = ns(start);
            assert_eq!(published.checkpoint_sequence, at_cut);
            assert_eq!(published.durable_sequence, at_cut + writes.len() as u64);
            let post_publish_hwm = memory("VmHWM:");
            let after = files(root)?;
            let reclaimed_wal: u64 = seal_files
                .iter()
                .filter(|n| !after.contains_key(*n))
                .map(|n| captured[n])
                .sum();
            assert_eq!(reclaimed_wal, sealed_bytes);
            assert_eq!(after.keys().filter(|n| n.starts_with("wal-")).count(), 1);
            assert_eq!(
                after
                    .keys()
                    .filter(|n| n.starts_with("checkpoint-") && n.ends_with(".pages"))
                    .count(),
                1
            );
            assert_eq!(after.keys().filter(|n| n.ends_with(".staging")).count(), 0);
            drop(store);
            store = Store::open(root)?;
            assert_eq!(store.stats().sequence, published.durable_sequence);
            assert_eq!(
                store.prefix(b"")?,
                history.clone().into_iter().collect::<Vec<_>>()
            );
            reports.push(json!({
                "cycle":cycle,"cut":at_cut,"durable":published.durable_sequence,
                "capture_ns":capture_ns,"worker_ns":worker_ns,"publish_ns":publish_ns,
                "all_acks":writes.len(),"complete_write_calls_during_timed_build":complete_overlap,
                "raw_foreground_write_ns":samples,"write_p50_ns":pct(&samples,50),"write_p95_ns":pct(&samples,95),
                "write_p99_ns":pct(&samples,99),"max_write_ns":samples.iter().max(),
                "seal_bytes":sealed_bytes,"retained_suffix_bytes_without_header":published.retained_suffix_bytes,
                "retained_suffix_frames":published.retained_suffix_frames,"reclaimed_wal_bytes":reclaimed_wal,
                "files_before_capture":pre_capture,"files_after_capture":captured,"files_before_publish":prepared_files,"files_after_publish":after,
                "pre_capture_process_rss_kib":baseline_rss,"pre_capture_process_hwm_kib":before_hwm,
                "observed_peak_process_rss_kib_during_checkpoint":peak_observed_rss,
                "post_publish_process_hwm_kib":post_publish_hwm,
                "max_observed_file_length_sum_bytes":max_observed_disk,
                "independently_reopened_records":history.len()
            }));
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "scope":"Linux native local physical Store only", "records":count,
                "legacy_checkpoint_without_concurrent_writes_ns":legacy_checkpoint_ns,
                "synchronization":"fsync per foreground WAL append and sequence fence, normal selector/page/directory fences",
                "rss":"Process-wide; sampled during work plus cumulative kernel high-water mark, not isolated worker-exclusive RSS",
                "disk":"Observed logical file lengths, not allocated blocks",
                "cycles":reports
            }))?
        );
        Ok(())
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(target_os = "linux")]
    return local::run();
    #[cfg(not(target_os = "linux"))]
    Err("Linux /proc is required for this measurement".into())
}
