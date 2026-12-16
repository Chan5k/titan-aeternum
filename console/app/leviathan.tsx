'use client'

import {useEffect, useRef, useState} from 'react'
import {ArrowDownToLine, Boxes, ChartNoAxesColumn, FileText, Play, RefreshCw, Search} from 'lucide-react'
import {fmt} from './model'
import {Empty, Metric, Panel, Table} from './ui'
import './leviathan.css'

type Item={id:string;label:string}
type Manifest={
 record_available:boolean
 summary:{
  records:{records:number;wal_bytes_per_mutation:number;p50_ms:number;p99_ms:number}[]
  migrated_rows:number|null
  clients:{name:string;status:string}[]
  qualification_passed:number|null
  tenant_history_count:number|null
 }
 jobs:(Item & {description:string})[]
 reports:Item[]
}
type Job=Item & {state:'running'|'completed'|'failed';output:string;started_at:string;finished_at:string|null}
type RecordResult={sequence:number;records:number;key?:string;value?:string|null;exists?:boolean}
type Op='put'|'get'|'stats'

function message(error:unknown){return error instanceof Error?error.message:'No response from the local lab.'}

async function request<T>(path:string,body?:object,signal?:AbortSignal):Promise<T>{
 const timeout=new AbortController()
 const cancel=()=>timeout.abort()
 signal?.addEventListener('abort',cancel)
 const timer=setTimeout(cancel,30000)
 try{
  const response=await fetch('/leviathan-api/'+path,{
   cache:'no-store',signal:timeout.signal,
   ...(body?{method:'POST',headers:{'Content-Type':'application/json','X-Titan':'console'},body:JSON.stringify(body)}:{})
  })
  const payload=await response.json().catch(()=>null)
  if(!response.ok||payload?.ok!==true)
   throw new Error(payload?.error||('Lab request unavailable (HTTP '+response.status+').'))
  return payload
 }catch(error){
  if(timeout.signal.aborted)throw new Error('The local lab did not respond within 30 seconds.')
  throw error
 }finally{
  clearTimeout(timer)
  signal?.removeEventListener('abort',cancel)
 }
}

function RecordSandbox({available}:{available:boolean}){
 const [key,setKey]=useState(''),[value,setValue]=useState('')
 const [busy,setBusy]=useState<Op>(),[reply,setReply]=useState<{op:Op;result:RecordResult}>()
 const [error,setError]=useState('')
 const encoder=new TextEncoder()
 const keyBytes=encoder.encode(key).byteLength,valueBytes=encoder.encode(value).byteLength
 const invalidKey=!key||keyBytes>96
 const blocked=!!busy||!available
 async function run(op:Op){
  if(blocked||(op!=='stats'&&invalidKey)||(op==='put'&&valueBytes>4096))return
  setBusy(op);setError('');setReply(undefined)
  try{
   const {result}=await request<{result:RecordResult}>('record',op==='stats'?{op}:op==='get'?{op,key}:{op,key,value})
   setReply({op,result})
  }catch(e){
   setError(message(e)+(op==='put'?' Check the key with Get before retrying.':''))
  }finally{setBusy(undefined)}
 }
 return <Panel title="Record sandbox" cls="lv-sandbox" extra={<span className={'badge '+(available?'good':'attention')}><i/>{available?'Single engine':'Unavailable'}</span>}>
  <div className="stack padded">
   <p className="fine">{available?'Put creates or replaces a local MVCC record. This store is separate from replicated SQL.':'The record engine is not available. Check the Phase IV launcher and refresh.'}</p>
   <label className="lv-field">
    <span>Key <small className={keyBytes>96?'bad':'fine'}>{keyBytes} / 96 B</small></span>
    <input aria-label="Record key" autoComplete="off" spellCheck={false} aria-invalid={keyBytes>96} placeholder="e.g. account:42" value={key} disabled={blocked}
     onKeyDown={e=>{if(e.key==='Enter'&&!e.nativeEvent.isComposing){e.preventDefault();void run('get')}}}
     onChange={e=>setKey(e.target.value)}/>
   </label>
   <label className="lv-field">
    <span>Value <small className={valueBytes>4096?'bad':'fine'}>{fmt(valueBytes)} / 4,096 B</small></span>
    <textarea aria-label="Record value" rows={2} placeholder="UTF-8 text, including an empty string" spellCheck={false} value={value}
     disabled={blocked} aria-invalid={valueBytes>4096} onChange={e=>setValue(e.target.value)}/>
   </label>
   <div className="lv-row">
    <button className="button primary" disabled={blocked||invalidKey||valueBytes>4096} onClick={()=>void run('put')}><ArrowDownToLine size={14}/>Put</button>
    <button className="button" disabled={blocked||invalidKey} onClick={()=>void run('get')}><Search size={14}/>Get</button>
    <button className="button" disabled={blocked} onClick={()=>void run('stats')}><ChartNoAxesColumn size={14}/>Stats</button>
   </div>
  </div>
  <div aria-live="polite">
   {error&&<div className="warning" role="alert">{error}</div>}
   {busy&&<div className="lv-caption fine">Waiting for {busy}...</div>}
   {reply&&<>
    <div className="lv-caption lv-row fine">
     <strong>{reply.op==='stats'?'Store statistics':reply.op==='put'?'Put complete':reply.result.exists?'Record found':'Key not found'}</strong>
     <span className="grow"/>Sequence {fmt(reply.result.sequence)} &middot; {fmt(reply.result.records)} records
    </div>
    <pre aria-label="Record result" className="lv-output" tabIndex={0}>{JSON.stringify(reply.result,null,2)}</pre>
   </>}
  </div>
 </Panel>
}

const pendingKey='titan.leviathan.pending'
const localTime=(s:string)=>new Date(s).toLocaleTimeString('en-GB',{hour12:false})

function Drills({jobs}:{jobs:Manifest['jobs']}){
 const [job,setJob]=useState<Job>(),[starting,start]=useState('')
 const [pending,follow]=useState(''),[error,say]=useState(''),[retry,setRetry]=useState(0)
 const busy=!!starting||!!pending
 useEffect(()=>{
  try{follow(sessionStorage.getItem(pendingKey)||'')}catch{}
 },[])
 function receive(next:Job){
  setJob(next)
  if(next.state==='running'){
   follow(next.id)
   try{sessionStorage.setItem(pendingKey,next.id)}catch{}
  }else{
   follow('')
   try{sessionStorage.removeItem(pendingKey)}catch{}
  }
 }
 useEffect(()=>{
  if(!pending)return
  const controller=new AbortController()
  let timer:ReturnType<typeof setTimeout>
  async function poll(){
   try{
    const reply=await request<{job:Job}>('job?id='+encodeURIComponent(pending),undefined,controller.signal)
    if(controller.signal.aborted)return
    receive(reply.job)
    if(reply.job.state==='running')timer=setTimeout(poll,1000)
   }catch(e){
    if(!controller.signal.aborted)say('Status unavailable. '+message(e))
   }
  }
  void poll()
  return ()=>{clearTimeout(timer);controller.abort()}
 },[pending,retry])
 async function launch(id:string){
  if(busy)return
  say('');start(id);setJob(undefined)
  try{
   const reply=await request<{job:Job}>('jobs',{id})
   receive(reply.job)
  }catch(e){say(message(e))}
  finally{start('')}
 }
 const state=job?.state
 return <Panel title="Validation drills" cls="lv-drills" extra={<span className="fine">Isolated fixtures</span>}>
  {!jobs.length&&<Empty text="No validation jobs available"/>}
  {jobs.map(item=><div key={item.id} className="lv-drill">
   <div><strong>{item.label.replace(/^Run (.)/,(_,letter:string)=>letter.toUpperCase())}</strong><p className="fine">{item.description}</p></div>
   <button className="button" aria-label={item.label} data-job={item.id} disabled={busy} onClick={()=>void launch(item.id)}><Play size={13}/>{starting===item.id?'Starting...':'Run'}</button>
  </div>)}
  <div className="lv-caption lv-row fine" role="status">
   <span data-job-state={error&&pending?'unknown':state||(starting?'starting':pending?'checking':'idle')} className={'badge '+(error?'attention':state==='completed'?'good':state==='failed'?'bad':busy?'attention':'')}>
    <i/>{error&&pending?'Unconfirmed':state||(starting?'Starting':pending?'Checking':'Idle')}
   </span>
   {job&&<><strong>{job.label.replace(/^Run (.)/,(_,letter:string)=>letter.toUpperCase())}</strong><span className="grow"/><time dateTime={job.started_at}>{localTime(job.started_at)}{job.finished_at?' - '+localTime(job.finished_at):''}</time></>}
   {!busy&&!job&&!error&&<span>Runs here leave the saved reports unchanged.</span>}
  </div>
  {error&&<div className="warning" role="alert">{error}
   {pending&&<>
    <button className="button" onClick={()=>{say('');setRetry(n=>n+1)}}>Retry status</button>
    <button className="button" onClick={()=>{
     try{sessionStorage.removeItem(pendingKey)}catch{}
     setJob(undefined);follow('');say('Status tracking stopped. This does not cancel the drill.')
    }}>Stop tracking</button>
   </>}
  </div>}
  {job&&<pre className="lv-output" aria-label="Job output" tabIndex={0}>{job.output||(state==='running'?'Waiting for output...':'No output captured.')}</pre>}
 </Panel>
}

function ReportSummary({id,summary}:{id:string;summary:Manifest['summary']}){
 if(id==='storage')return <div className="lv-storage">
  <Table cols={['Records','WAL / update','p50 (ms)','p99 (ms)']} empty="No storage measurements in this checkout" rows={summary.records.map(row=>[
   fmt(row.records),fmt(row.wal_bytes_per_mutation)+' B',fmt(row.p50_ms,3),fmt(row.p99_ms,3)
  ])}/>
  <p className="fine lv-caption">Durable point updates, 256 per size. WAL counts exclude filesystem and checkpoint writes. No SQL or replication.</p>
 </div>
 if(id==='compatibility')return <>
  <div className="lv-drivers">
   {summary.clients.map((client,i)=><div key={i}><code>{client.name}</code><span className={'fine '+(client.status==='Scoped probe passed'?'good':client.status.startsWith('Unsupported')?'bad':'attention')}>{client.status}</span></div>)}
  </div>
  <p className="fine lv-caption">Client-specific probes against a local gateway. This is not a running PostgreSQL endpoint or a full compatibility guarantee.</p>
 </>
 const context:Record<string,string>={
  migration:'Offline, single-table conversion from a stopped SQL fixture. No live node is migrated.',
  tenants:'Temporary, independent TITAN groups were tested. These are stored results, not active tenants.',
  qualification:'Local validation on disposable fixtures. A passing drill does not certify production readiness.'
 }
 return context[id]?<p className="fine lv-caption">{context[id]}</p>:null
}

function Reports({data,revision}:{data:Manifest;revision:number}){
 const {reports,summary}=data
 const [choice,choose]=useState(''),[text,setText]=useState<string>(),[error,say]=useState('')
 const strip=useRef<HTMLDivElement>(null)
 const active=reports.find(item=>item.id===choice)??reports[0]
 const id=active?.id
 useEffect(()=>{
  if(!id)return
  const controller=new AbortController()
  say('');setText(undefined)
  request<{text:string}>('report?id='+encodeURIComponent(id),undefined,controller.signal)
   .then(reply=>{if(!controller.signal.aborted)setText(reply.text)})
   .catch(e=>{if(!controller.signal.aborted)say(message(e))})
  return ()=>controller.abort()
 },[id,revision])
 if(!active)return <Empty text="No saved reports in this checkout"/>
 return <Panel title="Saved reports" extra={<span className="fine lv-row"><FileText size={13}/>Release evidence</span>}>
  <div className="toolbar tabs" role="tablist" aria-label="Leviathan reports" ref={strip}>
   {reports.map((item,index)=><button type="button" role="tab" id={'lv-tab-'+item.id} key={item.id} data-report={item.id} tabIndex={item.id===id?0:-1}
     aria-selected={item.id===id} aria-controls="lv-report" onClick={()=>choose(item.id)}
     onKeyDown={e=>{
      const end=reports.length-1
      const next=e.key==='Home'?0:e.key==='End'?end:e.key==='ArrowRight'?(index+1)%(end+1):e.key==='ArrowLeft'?(index+end)%(end+1):-1
      if(next<0)return
      e.preventDefault();choose(reports[next].id)
      strip.current?.querySelectorAll('button')[next]?.focus()
     }}>{item.label}</button>)}
  </div>
  <div role="tabpanel" aria-labelledby={'lv-tab-'+id} id="lv-report">
   <ReportSummary id={id} summary={summary}/>
   {error?<div className="warning" role="alert">{error}</div>:text===undefined?<div className="lv-caption fine" role="status">Reading report...</div>:
    <pre key={id} aria-label="Report text" tabIndex={0} className="lv-output lv-report">{text}</pre>}
  </div>
 </Panel>
}

export function Leviathan(){
 const [data,setData]=useState<Manifest>(),[revision,revise]=useState(0),[busy,wait]=useState(true),[error,say]=useState('')
 useEffect(()=>{
  const controller=new AbortController()
  say('');wait(true)
  request<Manifest>('overview',undefined,controller.signal)
   .then(result=>{if(!controller.signal.aborted)setData(result)})
   .catch(e=>{if(!controller.signal.aborted)say(message(e))})
   .finally(()=>{if(!controller.signal.aborted)wait(false)})
  return ()=>controller.abort()
 },[revision])
 const summary=data?.summary
 const largest=summary?.records.length?Math.max(...summary.records.map(row=>row.records)):null
 return <div className="stack enter lv" aria-label="Leviathan lab" role="region">
  <div className="lv-row lv-heading">
   <Boxes size={16}/><strong>Leviathan</strong><span className="fine">Phase IV</span>
   <span className="grow"/>
   <button className="button" disabled={busy} onClick={()=>revise(n=>n+1)} aria-label="Refresh lab and reports"><RefreshCw size={13}/>{busy?'Refreshing...':'Refresh'}</button>
  </div>
  {error&&<div className="warning" role="alert">{data?'Last loaded overview. ':''}{error}</div>}
  {busy&&!data&&<div className="loading" role="status">Opening the local lab...</div>}
  {data&&summary&&<>
   <div className="equal">
    <RecordSandbox available={data.record_available}/>
    <Drills jobs={data.jobs}/>
   </div>
   <h3>Saved release measurements</h3>
   <section aria-label="Saved release measurements" className="panel metrics">
    <Metric name="Largest store" value={fmt(largest)} sub="Records after reopen"/>
    <Metric name="Offline migration" value={fmt(summary.migrated_rows)} sub="Rows migrated"/>
    <Metric name="Tenant drill" value={fmt(summary.tenant_history_count)} sub="History sections"/>
    <Metric name="Qualification" value={fmt(summary.qualification_passed)} sub="Checks passed"/>
   </section>
   <Reports data={data} revision={revision}/>
  </>}
 </div>
}
