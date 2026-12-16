export type Peer = {id:number;addr:string;blocked:boolean;match_index:number;last_seen_ms?:number|null;in_blocked?:boolean;out_blocked?:boolean;delay_ms?:number;drop_pct?:number;incoming?:{drop_pct:number;delay_ms:number};outgoing?:{drop_pct:number;delay_ms:number}}
export type EventLine = {ts_ms:number;kind:string;detail:string}
export type Trace = {tick:number;node:number;kind:string;detail:string;term:number;commit:number;role:string}
export type PlanStep = {id:number;parent:number|null;operator:string;detail:string;estimated_rows:number;estimated_cost:number;actual_rows:number|null;elapsed_us:number|null}
export type QueryResult = {columns:string[];rows:unknown[][];affected:number;plan:PlanStep[]}
export type Reply<T>={ok:boolean;read_path?:string;result?:T;index?:number;term?:number;roundtrip_ms?:number;leader_id?:number;code?:string;error?:string}
export type Relation = {name:string;columns:{name:string;kind:string;primary:boolean;unique:boolean;nullable:boolean}[];rows:number}
export type Storage = {sequence:number;checkpoint_sequence:number;keys:number;wal_bytes:number;dirty_records:number;pages:number;cache_pages:number;cache_limit:number;cache_hits:number;cache_misses:number;splits:number;merges:number;recovered_batches:number;torn_bytes:number}
export type Engine = {applied_index:number;version:number;committed:number;aborted:number;conflicts:number;expired:number;reads:number;writes:number;deduplicated:number;versions:number;isolation:string;locks:unknown[];storage:Storage;catalog:Relation[];
active:{id:string;snapshot:number;expires_at:number;writes:boolean;reads:number;failed:boolean;savepoints:number}[];history:{index:number;tx:string;status:string;version:number}[]}
export type Metrics = {timing_phases?:Record<string,{calls:number;window:number;p50_us:number|null;p99_us:number|null}>;requests:number;sql_requests:number;sql_errors:number;rx_bytes:number;tx_bytes:number;uptime_ms:number;latency_us_p50:number;latency_us_p99:number;latency_samples?:number;cpu_pct?:number|null;rss_bytes?:number|null}
export type NodeBase = {id:number;port:number}
export type Online = NodeBase & {online:true;snapshot_index?:number;retained_log_entries?:number;voted_for?:number|null;quorum_read_rounds?:number;role:string;leader_id:number|null;term:number;commit_index:number;applied_index:number;last_log_index:number;peers:Peer[];events:EventLine[];metrics:Metrics;engine:Engine;storage:Storage;catalog:Relation[];log:{index:number;term:number;kind:string;committed:boolean}[]}
export type DBNode= Online | (NodeBase & {online:false;error:string})
export type Frame={nodes:DBNode[];at:number}
export type View={frame:Frame;frames:Frame[];chosen:DBNode;online:Online[];leader?:Online;select:(id:number)=>void}
export const asNode=(id?:number|null)=>id?'node-'+String(id).padStart(2,'0'):'—'
export const fmt=(n:number|null|undefined,d=0)=>n==null||!Number.isFinite(n)?'—':n.toLocaleString('en-US',{maximumFractionDigits:d,minimumFractionDigits:d})
export const stamp=(t?:number)=>t?new Date(t).toLocaleTimeString('en-GB',{hour12:false}):'—'
export const bytes=(n?:number|null)=>n==null?'—':n>=1048576?fmt(n/1048576,1)+' MiB':n>=1024?fmt(n/1024,1)+' KiB':fmt(n)+' B'
export const duration=(n?:number|null)=>n==null?'—':n>=1000?fmt(n/1000,2)+' ms':fmt(n)+' µs'
export const elapsed=(ms:number)=>[Math.floor(ms/3600000),Math.floor(ms/60000)%60,Math.floor(ms/1000)%60].map(n=>String(n).padStart(2,'0')).join(':')
export const percent=(n:number,total:number)=>total>0?fmt(n*100/total,1)+'%':'—'
export const events=(nodes:Online[])=>nodes.flatMap(n=>n.events.map(ev=>({...ev,node:n.id}))).sort((a,b)=>b.ts_ms-a.ts_ms)
export const onlineNodes=(f:Frame)=>f.nodes.filter((n):n is Online=>n.online)
export function stats(frames:Frame[],fn:(n:Online)=>number|null|undefined,id?:number,rate=false) {
  return frames.map((f,i)=>{
    const cur=onlineNodes(f).filter(n=>!id||id===n.id)
    const prev=i?onlineNodes(frames[i-1]):[]
    const values=cur.map(n=>{
      const v=fn(n)
      if(v==null||!rate)return v
      const old=prev.find(m=>m.id===n.id),prior=old?fn(old):null
      const delta=i?f.at-frames[i-1].at:0
      return prior!=null&&old&&n.metrics.uptime_ms>=old.metrics.uptime_ms&&v>=prior&&delta>0?(v-prior)*1000/delta:null
    }).filter((v):v is number=>v!=null)
    return values.length?values.reduce((sum,n)=>sum+n,0):null
  })
}
export async function command<T>(body:Record<string,unknown>):Promise<Reply<T>> {
  try {
    const response=await fetch('/command',{method:'POST',headers:{'Content-Type':'application/json','X-Titan':'console'},body:JSON.stringify(body),signal:AbortSignal.timeout(18000)})
    return await response.json() as Reply<T>
  } catch {return {ok:false,error:'Console connection interrupted. Check status before retrying.'}}
}
