//! Offline deterministic replay against TITAN's actual Raft simulation entry point.
//! Copy to examples/phase3_campaign.rs in an isolated worktree; see phase3-baseline.md.
use sha2::{Digest, Sha256};
use std::io::{self,Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use titan::raft::simulation::{inspect_with_snapshots,run_with_snapshots};
use serde_json::json;

fn main() {
    let a:Vec<_>=std::env::args().skip(1).map(|s| s.parse::<u64>().expect("integer")).collect();
    assert!(a.len()==3 && a[0]<a[1] && a[1]<=10_000_000 && (1..=6).contains(&a[2]), "start end_exclusive threads");
    let (begin,end,n)=(a[0],a[1],a[2]);
    let cursor = AtomicU64::new(begin);
    let start = Instant::now();
    let mut total=0;
    let mut failed=0;
    let mut digest = Sha256::new();
    let blocks=std::thread::scope(|s| {
        let lanes:Vec<_>=(0..n).map(|_| s.spawn(||{
            let mut work=vec![];
            loop {
                let b=cursor.fetch_add(10_000,Ordering::Relaxed);
                if b>=end {break;}
                let e=(b+10_000).min(end);
                let mut h=Sha256::new();
                let mut sum=[0_u64;11];
                let mut failures=Vec::new();
                for seed in b..e {
                    let result=run_with_snapshots(seed,true);
                    h.update(seed.to_le_bytes());
                    h.update(serde_json::to_vec(&result).unwrap());
                    match result {
                        Ok(r) => {
                            assert!(r.seed==seed && r.ticks>0 && r.final_index>0);
                            let row=[r.ticks,r.deliveries,r.drops,r.duplicates,r.crashes,r.disk_failures,r.elections,r.compactions,r.installations,r.writes_completed,r.reads_completed];
                            for (i, v) in row.iter().enumerate(){sum[i]+=v;}
                        }
                        Err(reason)=>{
                            let (out,trace)=inspect_with_snapshots(seed,true);
                            let trace_digest=format!("{:x}",Sha256::digest(serde_json::to_vec(&trace).unwrap()));
                            failures.push(json!({"seed":seed,"reason":reason,"rerun":out,"events_sha256":trace_digest}));
                        }
                    }
                }
                let row=json!({"start":b,"end_exclusive":e,"snapshots":true,"attempted":e-b,"passed":e-b-failures.len() as u64,
                     "failures":failures,"sha256":format!("{:x}",h.finalize()),
                     "passed_tallies":{"ticks":sum[0],"deliveries":sum[1],"dropped":sum[2],"duplicates":sum[3],
                     "crashes":sum[4],"disk_failures":sum[5],"elections":sum[6],"compactions":sum[7],"installs":sum[8],
                     "put_responses":sum[9],"get_responses":sum[10]}});
                let mut out=io::stdout().lock();
                writeln!(out,"{}",row).unwrap();
                out.flush().unwrap();
                work.push((b,e,failures.len() as u64,row));
            }
            work
        })).collect();
        let mut blocks=Vec::new();
        for t in lanes{blocks.extend(t.join().unwrap());}
        blocks.sort_unstable_by_key(|r| r.0);
        blocks
    });
    for (b,e,f,r) in &blocks{
        assert_eq!(*b,begin+total);
        total+=e-b;
        failed+=f;
        digest.update(serde_json::to_vec(r).unwrap());
        digest.update(b"\n");
    }
    assert_eq!(total,end-begin);
    println!("{}",json!({"summary":true,"attempted":total,"passed":total-failed,"failed":failed,"begin":begin,
        "end_exclusive":end,"threads":n,"sorted_blocks_sha256":format!("{:x}",digest.finalize()),
        "elapsed_seconds":start.elapsed().as_secs_f64()}));
    if failed!=0 {std::process::exit(1);}
}

