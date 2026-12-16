"""Measure replicated indexed reads against a real TITAN dataset."""
from concurrent.futures import ThreadPoolExecutor
import argparse
import json
import random
import statistics
import time
from titan_client import Client, ROOT

def measure(table, count, operations, workers):
    if not table.replace("_","").isalnum(): raise ValueError("Invalid table identifier")
    rng=random.Random(632)
    ids=[rng.randrange(count) for _ in range(operations)]
    def runner(indices):
        client=Client()
        result=[]
        for i in indices:
            started=time.perf_counter_ns()
            response=client.sql(f"SELECT amount FROM {table} WHERE id = ?",[i])
            result.append((i,(time.perf_counter_ns()-started)/1e6))
            assert response["rows"]==[[(i*17)%173]],(i,response)
        return result
    begin=time.perf_counter()
    with ThreadPoolExecutor(workers) as pool:
        out=[ms for batch in pool.map(runner,[ids[n::workers] for n in range(workers)]) for _,ms in batch]
    elapsed=time.perf_counter()-begin
    return {"workers":workers,"operations":len(out),"seconds":round(elapsed,4),
            "ops_per_second":round(len(out)/elapsed,1),"p50_ms":round(statistics.median(out),3),
            "p99_ms":round(sorted(out)[max(0,(99*len(out)+99)//100-1)],3)}

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table")
    parser.add_argument("--records",type=int,required=True)
    parser.add_argument("--ops",type=int,default=128)
    args=parser.parse_args()
    if not 1<=args.records<=100000 or not 1<=args.ops<=2000:parser.error("workload exceeds benchmark limits")
    result={"environment":"Windows Docker Desktop, Ryzen 9 9900X, 24 Docker CPUs, ~30.2 GiB Docker RAM",
            "durability":"Raft quorum + durable apply; each read goes through replicated SQL",
            "records":args.records,"table":args.table,"seed":632,
            "runs":[measure(args.table,args.records,args.ops,w) for w in (1,8)]}
    directory=ROOT/"evidence"
    directory.mkdir(exist_ok=True)
    (directory/"benchmark.json").write_text(json.dumps(result,indent=2),encoding="utf-8")
    print(json.dumps(result,indent=2))