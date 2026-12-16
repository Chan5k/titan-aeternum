use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use titan::phase4_storage::RecordStore;
use titan::phase5_kernel::*;

fn context(principal: &str, priority: Priority, work: u64) -> Context {
    Context {
        principal: principal.to_owned(),
        trace_id: 100,
        transaction_id: Some(21),
        priority,
        work,
        scratch_bytes: 32,
        logical_io_bytes: work.saturating_mul(8),
        timeout: Duration::from_secs(30),
    }
}

fn more(_: &mut Step<'_>) -> Result<Progress, String> {
    Ok(Progress::More)
}
fn done(_: &mut Step<'_>) -> Result<Progress, String> {
    Ok(Progress::Done)
}

#[test]
fn rejects_bad_limits_context_and_overflow_before_reserving() {
    for quantum in [0, 4097] {
        assert!(Kernel::new(Limits {
            quantum,
            ..Limits::default()
        })
        .is_err());
    }
    let mut limits = Limits::default();
    limits.global.work = u64::MAX;
    limits.per_principal.work = u64::MAX;
    limits.global.logical_io_bytes = u64::MAX;
    limits.per_principal.logical_io_bytes = u64::MAX;
    let mut k = Kernel::new(limits).unwrap();
    let c = context("reader", Priority::Interactive, 1);
    for invalid in [
        Context {
            timeout: Duration::ZERO,
            ..c.clone()
        },
        Context {
            work: 0,
            ..c.clone()
        },
        Context {
            scratch_bytes: usize::MAX,
            ..c.clone()
        },
        Context {
            principal: "".into(),
            ..c.clone()
        },
        Context {
            principal: "a".repeat(65),
            ..c.clone()
        },
        Context {
            principal: "a\nb".into(),
            ..c.clone()
        },
    ] {
        assert!(k.submit(invalid, done).is_err());
        assert_eq!(k.pressure(), Resources::default());
    }
    k.submit(
        Context {
            work: u64::MAX,
            logical_io_bytes: u64::MAX,
            ..c.clone()
        },
        done,
    )
    .unwrap();
    assert!(k
        .submit(
            Context {
                logical_io_bytes: 0,
                ..c.clone()
            },
            done
        )
        .is_err());
    assert!(k
        .submit(
            Context {
                principal: "reader2".into(),
                ..c
            },
            done
        )
        .is_err());
    assert_eq!(k.pressure().jobs, 1);
    assert_eq!(k.dispatch().unwrap().status, Status::Complete);
    assert_eq!(k.pressure(), Resources::default());
}

#[test]
fn rejects_each_individual_cap_without_drift_and_backs_off_bulk() {
    let cap = Resources {
        jobs: 2,
        scratch_bytes: 64,
        work: 6,
        logical_io_bytes: 48,
    };
    let mut k = Kernel::new(Limits {
        global: Resources { jobs: 3, ..cap },
        per_principal: cap,
        bulk: Resources { jobs: 1, ..cap },
        ..Limits::default()
    })
    .unwrap();
    let a = context("a", Priority::Analytical, 3);
    let b = context("b", Priority::Background, 1);
    let c = context("c", Priority::Interactive, 3);
    k.submit(a, done).unwrap();
    let before = k.pressure();
    assert_eq!(k.submit(b, done).unwrap_err(), "bulk ceiling");
    for extra in [
        Context {
            scratch_bytes: 33,
            ..c.clone()
        },
        Context {
            work: 4,
            ..c.clone()
        },
        Context {
            logical_io_bytes: 25,
            ..c.clone()
        },
    ] {
        assert_eq!(
            k.submit(
                Context {
                    principal: "a".into(),
                    ..extra.clone()
                },
                done
            )
            .unwrap_err(),
            "principal quota"
        );
        assert_eq!(k.submit(extra, done).unwrap_err(), "global quota");
        assert_eq!(k.pressure(), before);
    }
    k.submit(c, done).unwrap();
    assert_eq!(k.pressure(), cap);
    assert_eq!(k.principal_pressure("a"), before);
    while let Some(t) = k.dispatch() {
        assert_eq!(t.status, Status::Complete);
    }
    assert_eq!(k.pressure(), Resources::default());
}

#[test]
fn reservation_returns_on_yield_and_every_terminal_path() {
    let mut k = Kernel::new(Limits {
        quantum: 2,
        ..Limits::default()
    })
    .unwrap();
    k.submit(context("analyst", Priority::Interactive, 3), |s| {
        s.charge_io(8)?;
        s.scratch[0] += 1;
        if s.scratch[0] == 3 {
            Ok(Progress::Done)
        } else {
            Ok(Progress::More)
        }
    })
    .unwrap();
    let t = k.dispatch().unwrap();
    assert_eq!(
        (t.work, t.status, t.logical_io_bytes),
        (2, Status::Yielded, 16)
    );
    assert_eq!(
        k.pressure(),
        Resources {
            jobs: 1,
            scratch_bytes: 32,
            work: 1,
            logical_io_bytes: 8
        }
    );
    let t = k.dispatch().unwrap();
    assert_eq!(
        (
            t.work,
            t.status,
            t.logical_io_bytes,
            t.transaction_id,
            t.trace_id
        ),
        (1, Status::Complete, 8, Some(21), 100)
    );
    assert_eq!(k.pressure(), Resources::default());

    let c = context("analyst", Priority::Interactive, 1);
    k.submit(c.clone(), more).unwrap();
    let exhausted = k.dispatch().unwrap();
    assert_eq!((exhausted.work, exhausted.status), (1, Status::WorkLimit));
    k.submit(c.clone(), |s| {
        s.charge_io(5)?;
        let _ = s.charge_io(4);
        Ok(Progress::Done)
    })
    .unwrap();
    let t = k.dispatch().unwrap();
    assert_eq!(
        (t.work, t.status, t.logical_io_bytes),
        (1, Status::IoLimit, 5)
    );
    k.submit(c.clone(), |_| Err("not for browser".into()))
        .unwrap();
    let t = k.dispatch().unwrap();
    assert_eq!(t.status, Status::Failed);
    assert_eq!(t.error.as_deref(), Some("not for browser"));
    assert!(!serde_json::to_string(&t)
        .unwrap()
        .contains("not for browser"));
    k.submit(c.clone(), |_| panic!("intentional unwind"))
        .unwrap();
    k.submit(c, done).unwrap();
    assert_eq!(k.dispatch().unwrap().status, Status::Panicked);
    assert_eq!(k.dispatch().unwrap().status, Status::Complete);
    assert!(k.dispatch().is_none());
    assert_eq!(k.pressure(), Resources::default());
}

#[test]
fn queued_and_in_callback_cancellation_and_deadline_exhaustion() {
    let calls = Cell::new(0);
    let mut k = Kernel::new(Limits::default()).unwrap();
    let c = context("a", Priority::Interactive, 8);
    let probe = |_: &mut Step<'_>| {
        calls.set(calls.get() + 1);
        Ok(Progress::More)
    };
    let ticket = k.submit(c.clone(), probe).unwrap();
    ticket.cancel();
    ticket.cancel();
    let t = k.dispatch().unwrap();
    assert_eq!((t.status, t.work, calls.get()), (Status::Cancelled, 0, 0));

    let exp = k
        .submit(
            Context {
                timeout: Duration::from_millis(1),
                ..c.clone()
            },
            probe,
        )
        .unwrap();
    std::thread::sleep(exp.deadline().saturating_duration_since(Instant::now()));
    let t = k.dispatch().unwrap();
    assert_eq!((t.status, t.work, calls.get()), (Status::Expired, 0, 0));

    let (begin_tx, begin_rx) = std::sync::mpsc::channel();
    let (confirm_tx, confirm_rx) = std::sync::mpsc::channel();
    let ticket = k
        .submit(c.clone(), move |_| {
            begin_tx.send(()).unwrap();
            confirm_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(Progress::Done)
        })
        .unwrap();
    let worker = std::thread::spawn(move || {
        begin_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        ticket.cancel();
        confirm_tx.send(()).unwrap();
    });
    let t = k.dispatch().unwrap();
    worker.join().unwrap();
    assert_eq!((t.status, t.work), (Status::Cancelled, 1));

    k.submit(
        Context {
            timeout: Duration::from_millis(30),
            ..c
        },
        |s| {
            std::thread::sleep(
                s.ticket
                    .deadline()
                    .saturating_duration_since(Instant::now()),
            );
            Ok(Progress::Done)
        },
    )
    .unwrap();
    let t = k.dispatch().unwrap();
    assert_eq!((t.status, t.work), (Status::Expired, 1));
    assert_eq!(k.pressure(), Resources::default());
}

#[test]
fn sustained_noise_cannot_starve_other_owners_or_siblings() {
    // At every dispatch the noisy principal has eight competing jobs, most
    // freshly submitted after completion; the quiet principal has only one.
    let index: BTreeMap<u32, u64> = (0..1_024)
        .map(|key| (key, u64::from(key) * 11 + 23))
        .collect();
    let total = Cell::new(0);
    let mut n = 0;
    let mut k = Kernel::new(Limits::default()).unwrap();
    let cold = k
        .submit(context("noise", Priority::Background, 1_024), |s| {
            s.charge_io(8)?;
            total.set(total.get() + index[&n]);
            n += 1;
            Ok(if n == 1_024 {
                Progress::Done
            } else {
                Progress::More
            })
        })
        .unwrap();
    let hot = context("noise", Priority::Interactive, 1);
    for _ in 0..7 {
        k.submit(hot.clone(), done).unwrap();
    }
    assert_eq!(k.submit(hot.clone(), done).unwrap_err(), "principal quota");
    let quiet = k
        .submit(context("quiet", Priority::Interactive, 64_000), more)
        .unwrap();
    let mut quiet_turns = 0_i32;
    let mut noise_turns = 0;
    let mut cold_turns = 0;
    let mut last = None;
    let mut largest_gap = 0;
    for turn_no in 0..10_000 {
        let t = k.dispatch().unwrap();
        assert!(t.work <= t.granted && t.work > 0);
        if t.job_id == quiet.id() {
            assert_eq!(t.work, 8);
            quiet_turns += 1;
        } else {
            noise_turns += 1;
            if t.job_id == cold.id() {
                if let Some(previous) = last {
                    largest_gap = largest_gap.max(turn_no - previous - 1);
                }
                last = Some(turn_no);
                assert_eq!(t.work, 2);
                cold_turns += 1;
                if t.status == Status::Complete {
                    break;
                }
            } else {
                assert_eq!(t.status, Status::Complete);
                k.submit(hot.clone(), done).unwrap();
            }
        }
        assert!((noise_turns - quiet_turns).abs() <= 1);
    }
    assert_eq!(cold_turns, 512);
    assert_eq!(largest_gap, 15);
    assert_eq!(total.get(), index.values().sum::<u64>());
    assert_eq!(noise_turns, quiet_turns + 1);
    quiet.cancel();
    while k.dispatch().is_some() {}
    assert_eq!(k.pressure(), Resources::default());
    println!("starvation: noise={noise_turns} quiet={quiet_turns} cold={cold_turns} maximum_intervening={largest_gap} checksum={}",total.get());
}

#[test]
fn independent_reservation_model_matches_20k_mixed_decisions() {
    let mut k = Kernel::new(Limits::default()).unwrap();
    let mut model = HashMap::<u64, (Ticket, u64, u64, usize)>::new();
    let mut seed = 0x5EEDu64;
    let mut submitted = 0;
    let mut refused = 0;
    let mut cancelled = 0;
    for _ in 0..20_000 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let x = seed >> 32;
        match x % 8 {
            0..=2 => {
                let principal = format!("p{}", x % 13);
                let mut spec = context(&principal, Priority::Analytical, 1 + x % 19);
                spec.scratch_bytes = (x % 99) as usize;
                let (work, io, bytes) = (spec.work, spec.logical_io_bytes, spec.scratch_bytes);
                match k.submit(spec, |s| {
                    s.charge_io(3)?;
                    Ok(Progress::More)
                }) {
                    Ok(t) => {
                        submitted += 1;
                        model.insert(t.id(), (t, work, io, bytes));
                    }
                    Err(_) => {
                        refused += 1;
                    }
                }
            }
            3 => {
                let mut ids = model.keys().copied().collect::<Vec<_>>();
                ids.sort_unstable();
                if !ids.is_empty() {
                    model[&ids[x as usize % ids.len()]].0.cancel();
                }
            }
            _ => {
                if let Some(turn) = k.dispatch() {
                    let (ticket, work, io, _) = model.get_mut(&turn.job_id).unwrap();
                    let expected = if ticket.cancelled() {
                        0
                    } else {
                        (*work).min(4)
                    };
                    assert_eq!(
                        (u64::from(turn.work), turn.logical_io_bytes),
                        (expected, expected * 3)
                    );
                    *work -= expected;
                    *io -= expected * 3;
                    let status = if ticket.cancelled() {
                        cancelled += 1;
                        Status::Cancelled
                    } else if *work == 0 {
                        Status::WorkLimit
                    } else {
                        Status::Yielded
                    };
                    assert_eq!(turn.status, status);
                    if status != Status::Yielded {
                        model.remove(&turn.job_id);
                    }
                } else {
                    assert!(model.is_empty());
                }
            }
        }
        assert_eq!(
            k.pressure(),
            Resources {
                jobs: model.len(),
                work: model.values().map(|j| j.1).sum(),
                logical_io_bytes: model.values().map(|j| j.2).sum(),
                scratch_bytes: model.values().map(|j| j.3).sum()
            }
        );
    }
    assert!(submitted > 1000 && cancelled > 100 && refused > 100);
    println!(
        "accounting: decisions=20000 accepted={submitted} refused={refused} cancelled={cancelled}"
    );
}

#[test]
fn real_record_store_snapshot_reads_are_stepped_during_sibling_work() {
    let dir = tempfile::tempdir().unwrap();
    let db = RecordStore::open(dir.path()).unwrap();
    let mut writer = db.begin().unwrap();
    for key in 0..256_u32 {
        writer
            .put(&key.to_be_bytes(), &(i64::from(key) * 13 - 5).to_le_bytes())
            .unwrap();
    }
    let initial = writer.commit().unwrap();
    let mut snapshot = db.begin().unwrap();
    let report = run_with_reads(256, |key| {
        let bytes = snapshot
            .get(&key.to_be_bytes())
            .map_err(|e| e.to_string())?
            .ok_or("lost row")?;
        Ok(i64::from_le_bytes(
            bytes.try_into().map_err(|_| "not an i64")?,
        ))
    })
    .unwrap();
    assert_eq!(snapshot.commit().unwrap(), initial);
    assert_eq!(report.foreground_reads, 256);
    assert_eq!(report.foreground_sum, 13 * 255 * 256 / 2 - 5 * 256);
    assert_eq!(report.total_work, 512);
    assert_eq!(report.logical_io_bytes, 4096);
    assert_eq!(report.max_turn_gap, 5);
    assert_eq!(report.peak_reserved_bytes, 232);
    assert_eq!(report.remaining_reserved_bytes, 0);
    assert!(report.results_match);
    let traces: Vec<_> = report
        .trace
        .iter()
        .filter(|t| t.status == Status::Complete)
        .map(|t| t.principal.as_str())
        .collect();
    assert!(
        traces.contains(&"maintenance")
            && traces.contains(&"interactive")
            && traces.contains(&"analyst")
    );
    println!(
        "record_store: reads={} sum={} total_work={} max_turn_gap={} wall_ns={}",
        report.foreground_reads,
        report.foreground_sum,
        report.total_work,
        report.max_turn_gap,
        report.trace.iter().map(|t| t.wall_ns).sum::<u64>()
    );
}

#[test]
fn demo_rejects_bad_counts_bad_reads_and_arithmetic_overflow() {
    assert!(run_with_reads(0, |_| unreachable!()).is_err());
    assert!(run_with_reads(257, |_| unreachable!()).is_err());
    assert_eq!(
        run_with_reads(8, |_| Err("read error".into())).unwrap_err(),
        "read error"
    );
    assert_eq!(
        run_with_reads(2, |_| Ok(i64::MAX)).unwrap_err(),
        "sum overflow"
    );
    let r = run_demo().unwrap();
    assert!(r.results_match);
    assert_eq!(r.foreground_sum, 64 * 63 * 9 / 2 - 10 * 64);
    assert_eq!(r.total_work, 320);
    assert_eq!(
        (r.completed_jobs, r.cancelled_jobs, r.expired_jobs),
        (3, 1, 1)
    );
    assert_eq!(r.max_turn_gap, 5);
    assert_eq!(r.trace.iter().filter(|t| t.work == 0).count(), 2);
}

#[test]
fn short_reads_finish_inside_shared_workload_with_exact_principal_order() {
    for count in [1, 8, 9, 16, 63] {
        let r = run_with_reads(count, |i| Ok(-i64::from(i))).unwrap();
        let n = i64::from(count);
        assert!(r.results_match);
        assert_eq!(r.foreground_sum, -n * (n - 1) / 2);
        let trace = r.trace;
        let done = trace
            .iter()
            .position(|t| t.principal == "interactive" && t.status == Status::Complete)
            .unwrap();
        assert_eq!(done + 1, 3 * count.div_ceil(8) as usize);
        assert_eq!(trace[0].work, 4);
        assert_eq!(trace[1].work, 2);
        assert!(trace[done + 1..]
            .iter()
            .any(|t| t.principal == "analyst" && t.status == Status::Complete));
        assert!(trace[done + 1..]
            .iter()
            .any(|t| t.principal == "maintenance" && t.status == Status::Complete));
        for turn in trace {
            assert!(turn.work <= turn.granted && turn.granted <= 8);
            assert_eq!(turn.logical_io_bytes, 8 * u64::from(turn.work));
        }
    }
}
