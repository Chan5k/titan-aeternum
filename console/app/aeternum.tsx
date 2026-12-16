'use client'

import {useEffect, useRef, useState} from 'react'
import {Archive, ArrowDownToLine, Cpu, History, Play, RefreshCw, Search, Timer} from 'lucide-react'
import {bytes,fmt} from './model'
import {KVs,Panel,Table} from './ui'
import './aeternum.css'

type Report={id:string;label:string}
type Summary={
 native_available:boolean
 reports:Report[]
 equivalence:null|{status:string;cases:number;comparisons:number;negative_controls:number;scope:string}
}
type Interval={valid_from:number;valid_to:number;revision:number}
type Entry=Interval & {value:string}
type Check={valid_at:number;as_of:number;entry:Entry|null}
type Turn={
 job_id:number;principal:string;trace_id:number;priority:string
 work:number;granted:number;logical_io_bytes:number;status:string;wall_ns:number
}
type ResponseMap={
 status:{scope:string;watermark:number;revision_limit:number}
 correct:Interval & {key:string}
 query:Check & {key:string;watermark:number}
 history:{key:string;watermark:number;entries:Entry[]}
 scenario:{scope:string;record:string;watermark:number;checks:Check[];verified_after_reopen:boolean;reconstruction_matches:boolean}
 kernel:{scope:string;expected_foreground_sum:number;report:{
  foreground_reads:number;foreground_sum:number;total_work:number;peak_reserved_bytes:number
  max_turn_gap:number;cancelled_jobs:number;expired_jobs:number;results_match:boolean;trace:Turn[]
 }}
}
type Operation=keyof ResponseMap
type RequestMap={
 status:object;scenario:object;kernel:object
 correct:{key:string;valid_from:number;valid_to:number;value:string}
 query:{key:string;valid_at:number;as_of:number|null}
 history:{key:string}
}
type Result={ [K in Operation]:{op:K;data:ResponseMap[K]} }[Operation]
const utf8=new TextEncoder()
const interval=(e:Interval)=>'['+e.valid_from+', '+e.valid_to+')'
const text=(e:unknown)=>e instanceof Error?e.message:'Local research workspace unavailable.'
const integer=(s:string,min=-10000000,max=10000000)=>/^-?\d+$/.test(s)&&Number(s)>=min&&Number(s)<=max

async function request<T>(path:string,body?:object,signal?:AbortSignal):Promise<T>{
 const deadline=AbortSignal.timeout(60000)
 const response=await fetch('/aeternum-api/'+path,{
  cache:'no-store',signal:signal?AbortSignal.any([signal,deadline]):deadline,
  ...(body?{method:'POST',headers:{'Content-Type':'application/json','X-Titan':'console'},body:JSON.stringify(body)}:{})
 })
 const reply=await response.json().catch(()=>null)
 if(!response.ok||reply?.ok!==true)throw new Error(reply?.error||'Research request failed (HTTP '+response.status+').')
 return reply
}

function Value({entry}:{entry:Entry|null}){
 return entry?<code className="ae-value">{JSON.stringify(entry.value)}</code>:<span className="fine">No value</span>
}

function Observation({result}:{result:Result}){
 if(result.op==='status')return <KVs rows={[
  ['Latest revision',fmt(result.data.watermark)],['Revision capacity',fmt(result.data.revision_limit)],['Scope',result.data.scope]
 ]}/>
 if(result.op==='correct')return <div className="ae-note" role="status">
  <strong className="good">Saved revision {result.data.revision}</strong>
  <code className="ae-value">{JSON.stringify(result.data.key)} &middot; {interval(result.data)}</code>
 </div>
 if(result.op==='query'){
  const q=result.data
  return <div>
   <div className="ae-note"><strong>Value at business time {q.valid_at}</strong><Value entry={q.entry}/></div>
   <KVs rows={[
    ['Key',JSON.stringify(q.key)],['As of revision',q.as_of],['Latest on read',q.watermark],
    ...(q.entry?[['Winning revision',q.entry.revision],['Original interval',interval(q.entry)]] as [string,number|string][]:[])
   ]}/>
  </div>
 }
 if(result.op==='history'){
  const h=result.data
  return <>
   <div className="ae-note fine"><strong>History of {JSON.stringify(h.key)}</strong>{h.entries.length} corrections through revision {h.watermark}</div>
   <Table cols={['Revision','Business interval','Value']} rows={h.entries.map(e=>[e.revision,interval(e),<Value entry={e}/>])} empty="No corrections for this key."/>
  </>
 }
 if(result.op==='scenario'){
  const s=result.data
  return <>
   <div className="ae-note"><strong>{s.record} &middot; revision {s.watermark}</strong><span className="fine">{s.scope}</span></div>
   <Table cols={['Time','As of','Winner','Value']} rows={s.checks.map(q=>[q.valid_at,q.as_of,q.entry?.revision??'None',<Value entry={q.entry}/>])}/>
   <div className="ae-note fine">
    <span className={s.verified_after_reopen?'good':'bad'}>{s.verified_after_reopen?'Verified after reopen':'Reopen not verified'}</span>
    <span className={s.reconstruction_matches?'good':'bad'}>{s.reconstruction_matches?'Reconstruction matched':'Reconstruction mismatch'}</span>
   </div>
  </>
 }
 const {report:r,expected_foreground_sum:expected,scope}=result.data
 const matches=r.results_match&&r.foreground_sum===expected
 return <>
  <div className="ae-note"><strong className={matches?'good':'bad'}>{matches?'Results matched':'Result mismatch'}</strong>
   <span className="fine">{scope}</span>
  </div>
  <KVs rows={[
   ['Foreground reads',fmt(r.foreground_reads)],['Sum / expected',fmt(r.foreground_sum)+' / '+fmt(expected)],
   ['Callbacks',fmt(r.total_work)],['Peak scratch reserved',bytes(r.peak_reserved_bytes)],
   ['Max turn gap',fmt(r.max_turn_gap)],['Cancelled / expired',fmt(r.cancelled_jobs)+' / '+fmt(r.expired_jobs)]
  ]}/>
  <div className="ae-note fine">Dispatch trace &middot; {fmt(r.trace.length)} turns. Times are wall time, not CPU.</div>
  <Table cols={['Turn','Job','Principal','Priority','Status','Work / grant','Logical I/O','Wall (ns)','Trace']}
   rows={r.trace.map((t,i)=>[i+1,t.job_id,t.principal,t.priority,t.status,t.work+' / '+t.granted,bytes(t.logical_io_bytes),fmt(t.wall_ns),t.trace_id])}/>
 </>
}

function Evidence({data}:{data:Summary}){
 const [selected,select]=useState(''),[content,show]=useState<{id:string;text:string;error?:boolean}>()
 const strip=useRef<HTMLDivElement>(null)
 const {reports,equivalence:eq}=data
 const id=(reports.find(r=>r.id===selected)??reports[0])?.id
 useEffect(()=>{
  if(!id)return
  const ctrl=new AbortController()
  show(undefined)
  request<{text:string}>('report?id='+encodeURIComponent(id),undefined,ctrl.signal)
   .then(r=>{if(!ctrl.signal.aborted)show({id,text:r.text})})
   .catch(e=>{if(!ctrl.signal.aborted)show({id,text:text(e),error:true})})
  return ()=>ctrl.abort()
 },[id,data])
 return <Panel title="Research archive" extra={<span className="ae-inline fine"><Archive size={13}/>Saved evidence, not live telemetry</span>}>
  {eq&&<div className="ae-note fine">
   <strong>SQL equivalence: {eq.status}</strong><span>{fmt(eq.cases)} cases</span>
   <span>{fmt(eq.comparisons)} comparisons</span><span>{fmt(eq.negative_controls)} negative controls</span>
   <span>{eq.scope}</span>
  </div>}
  {id?<><div className="toolbar tabs" ref={strip} role="tablist" aria-label="Aeternum reports">
   {reports.map((r,i)=><button key={r.id} role="tab" id={'ae-tab-'+r.id} aria-selected={r.id===id} aria-controls="ae-report"
    data-aeternum-report={r.id} tabIndex={r.id===id?0:-1} onClick={()=>select(r.id)} onKeyDown={e=>{
     const n=reports.length
     const j=e.key==='Home'?0:e.key==='End'?n-1:e.key==='ArrowRight'?(i+1)%n:e.key==='ArrowLeft'?(i+n-1)%n:-1
     if(j<0)return
     e.preventDefault();select(reports[j].id);strip.current?.querySelectorAll('button')[j]?.focus()
    }}>{r.label}</button>)}
  </div>
  <div id="ae-report" role="tabpanel" aria-labelledby={'ae-tab-'+id}>
   {content?.id!==id?<div className="ae-note fine" role="status">Reading archive...</div>:
    content.error?<div className="warning" role="alert">{content.text}</div>:
    <pre key={id} tabIndex={0}>{content.text}</pre>}
  </div></>:<p className="ae-note fine">No archived reports in this checkout.</p>}
 </Panel>
}

function ResearchTools({available}:{available:boolean}){
 const [key,setKey]=useState('rate'),[value,setValue]=useState('100')
 const [from,setFrom]=useState('0'),[to,setTo]=useState('20'),[at,setAt]=useState('7'),[asOf,setAsOf]=useState('')
 const [busy,wait]=useState<Operation>()
 const [error,warn]=useState<{op:Operation;message:string}>()
 const [sandbox,observe]=useState<Result>(),[demo,measure]=useState<Result>()
 const keyBytes=utf8.encode(key).byteLength,valueBytes=utf8.encode(value).byteLength
 const disabled=!available||!!busy,invalidKey=!keyBytes||keyBytes>96
 const validInterval=integer(from)&&integer(to)&&Number(from)<Number(to)
 const validRevision=asOf===''||integer(asOf,0,8192)
 const isDemo=(op:Operation)=>op==='scenario'||op==='kernel'
 async function run<K extends Operation>(op:K,input:RequestMap[K]){
  if(disabled)return
  const assign=isDemo(op)?measure:observe
  wait(op);warn(undefined);assign(undefined)
  try{
   const {result}=await request<{result:ResponseMap[K]}>('command',{op,...input})
   if(!result)throw new Error('Empty native response.')
   assign({op,data:result} as Result)
  }catch(e){warn({op,message:text(e)+(op==='correct'?' Check History before retrying.':'')})}
  finally{wait(undefined)}
 }
 function output(showDemo:boolean){
  const r=showDemo?demo:sandbox
  return <div aria-live="polite">
   {busy&&isDemo(busy)===showDemo&&<div className="ae-note fine">Running {busy}...</div>}
   {error&&isDemo(error.op)===showDemo&&<div className="warning" role="alert">{error.message}</div>}
   {r&&<div className="ae-result" data-result={r.op}><Observation result={r}/><details><summary>Native response</summary><pre tabIndex={0}>{JSON.stringify(r.data,null,2)}</pre></details></div>}
  </div>
 }
 function query(){
  if(!invalidKey&&integer(at)&&validRevision)void run('query',{key,valid_at:Number(at),as_of:asOf===''?null:Number(asOf)})
 }
 return <div className="equal ae-tools">
  <Panel title="Temporal sandbox" extra={<button className="textlink" data-op="status" disabled={disabled} onClick={()=>void run('status',{})}>Store status</button>}>
   <div className="stack padded">
    <p className="fine">Corrections persist in a single local engine, separate from replicated SQL. Use integers for business time.</p>
    <label className="ae-field"><span>Key <small className={invalidKey?'attention':''}>{keyBytes} / 96 B</small></span>
     <input aria-label="Temporal key" autoComplete="off" spellCheck={false} aria-invalid={invalidKey} value={key} disabled={disabled} onChange={e=>setKey(e.target.value)}/>
    </label>
    <div className="ae-fields">
     <label className="ae-field"><span>Valid from &middot; inclusive</span>
      <input aria-label="Valid from" value={from} aria-invalid={!integer(from)} disabled={disabled} onChange={e=>setFrom(e.target.value)}/>
     </label>
     <label className="ae-field"><span>Valid to &middot; exclusive</span>
      <input aria-label="Valid to" value={to} aria-invalid={!validInterval} disabled={disabled} onChange={e=>setTo(e.target.value)}/>
     </label>
    </div>
    {!validInterval&&<div className="attention fine">{integer(from)&&integer(to)?'The end must come after the start.':'Use integers from -10,000,000 to 10,000,000.'}</div>}
    <label className="ae-field"><span>Value <small className={valueBytes>1024?'bad':''}>{fmt(valueBytes)} / 1,024 B</small></span>
     <textarea aria-label="Temporal value" rows={2} placeholder="Empty text is a value, not deletion." value={value}
      aria-invalid={valueBytes>1024} disabled={disabled} spellCheck={false} onChange={e=>setValue(e.target.value)}/>
    </label>
    <div className="ae-inline"><button className="button" data-op="correct" disabled={disabled||invalidKey||!validInterval||valueBytes>1024}
     onClick={()=>void run('correct',{key,value,valid_from:Number(from),valid_to:Number(to)})}><ArrowDownToLine size={14}/>Save correction</button>
     <span className="fine">Appends a revision. Earlier values remain readable.</span>
    </div>
   </div>
   <form className="stack padded" onSubmit={e=>{e.preventDefault();query()}}>
    <h3>What was known at revision</h3>
    <div className="ae-fields">
     <label className="ae-field"><span>Business time</span>
      <input aria-label="Business time" aria-invalid={!integer(at)} value={at} disabled={disabled} onChange={e=>setAt(e.target.value)}/>
     </label>
     <label className="ae-field"><span>As of revision</span>
      <input aria-label="As of revision" inputMode="numeric" aria-invalid={!validRevision} placeholder="Latest" value={asOf} disabled={disabled} onChange={e=>setAsOf(e.target.value)}/>
     </label>
    </div>
    {!integer(at)&&<div className="attention fine">Use an integer from -10,000,000 to 10,000,000.</div>}
    <p className={validRevision?'fine':'attention fine'}>{validRevision?'Blank reads the latest revision. Revision 0 is before any writes.':'Use a revision between 0 and 8,192 or leave it blank.'}</p>
    <div className="ae-inline">
     <button className="button primary" type="submit" data-op="query" disabled={disabled||invalidKey||!integer(at)||!validRevision}><Search size={14}/>Query</button>
     <button className="button" type="button" data-op="history" disabled={disabled||invalidKey} onClick={()=>void run('history',{key})}><History size={14}/>History</button>
    </div>
   </form>
   {output(false)}
  </Panel>
  <Panel title="Native experiments" extra={<span className="fine">Disposable stores</span>}>
   <div className="ae-experiment">
    <div><strong>Retroactive correction</strong>
     <p className="fine">Reopen a sample contract, read overlapping intervals at different revisions, then check a point against the event log.</p></div>
    <button className="button" data-op="scenario" disabled={disabled} onClick={()=>void run('scenario',{})}><Play size={13}/>Run scenario</button>
   </div>
   <div className="ae-experiment">
    <div><strong>Cooperative scheduling</strong>
     <p className="fine">Run recovered temporal reads beside background work. This scheduler does not manage the SQL cluster.</p></div>
    <button className="button" data-op="kernel" disabled={disabled} onClick={()=>void run('kernel',{})}><Cpu size={13}/>Kernel demo</button>
   </div>
   {output(true)}
  </Panel>
 </div>
}

export function Aeternum(){
 const [data,setData]=useState<Summary>(),[revision,reload]=useState(0),[busy,wait]=useState(true),[error,say]=useState('')
 useEffect(()=>{
  const ctrl=new AbortController()
  wait(true);say('')
  request<Summary>('overview',undefined,ctrl.signal)
   .then(r=>{if(!ctrl.signal.aborted)setData(r)})
   .catch(e=>{if(!ctrl.signal.aborted)say(text(e))})
   .finally(()=>{if(!ctrl.signal.aborted)wait(false)})
  return ()=>ctrl.abort()
 },[revision])
 return <div className="stack enter ae" aria-label="Aeternum lab" role="region">
  <div className="ae-inline ae-heading">
   <Timer size={16}/><strong>Aeternum</strong><span className="fine">Phase V &middot; Local research</span><span className="grow"/>
   <button className="button" aria-label="Refresh Aeternum and reports" disabled={busy} onClick={()=>reload(v=>v+1)}><RefreshCw size={13}/>{busy?'Refreshing...':'Refresh'}</button>
  </div>
  {error&&<div className="warning" role="alert">{data?'Last loaded overview. ':''}{error}</div>}
  {!data&&busy&&<div className="loading" role="status">Opening local research workspace...</div>}
  {data&&<>
   {!data.native_available&&<div className="warning" role="alert">Native lab unavailable. Check the Phase V launcher, then refresh. Archived reports remain separate.</div>}
   <ResearchTools available={data.native_available&&!error&&!busy}/>
   <Evidence data={data}/>
  </>}
 </div>
}
