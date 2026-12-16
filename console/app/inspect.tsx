import {useEffect,useRef,useState} from 'react'
import {ArrowUpRight, LockKeyhole, Server, ArrowDown, Crown, CircleDot, Minus, Plus, Scan, PanelRight, Check, ChevronRight, RotateCw, ShieldAlert} from 'lucide-react'
import {asNode,bytes,duration,elapsed,events,fmt,percent,stats,View,DBNode,Online,stamp,command} from './model'
import {Empty,KVs,Panel,Table,Timeline,Metric,Role,Meter,Spark} from './ui'
import {usePref,Resize} from './panes'

function Link({id,select}:{id:number;select:View['select']}){return <button className="textlink" onClick={()=>select(id)}>{asNode(id)}</button>}
function unavailable(n:Exclude<DBNode,Online>){return <Panel title={asNode(n.id)} extra={<Role n={n}/>}><Empty text={n.error+'. Select a connected node.'}/></Panel>}

function Topology({view,inspector,toggle}:{view:View;inspector:boolean;toggle:()=>void}){
 const {leader,frame,select,chosen}=view
 const [zoom,setZoom]=useState(1),[pan,setPan]=useState({x:0,y:0}),[mode,layout]=useState('leader')
 const [menu,context]=useState<{id:number;x:number;y:number}>()
 const drag=useRef({x:0,y:0})
 const popup=useRef<HTMLDivElement>(null)
 useEffect(()=>{
  if(!menu)return
  popup.current?.querySelector('a')?.focus()
  function close(){context(undefined)}
  function esc(e:KeyboardEvent){if(e.key==='Escape')close()}
  window.addEventListener('keydown',esc)
  window.addEventListener('click',close)
  return ()=>{window.removeEventListener('click',close);window.removeEventListener('keydown',esc)}
 },[menu])
 const others=frame.nodes.filter(n=>n.id!==leader?.id)
 const coords=frame.nodes.map(n=>{
  const idx=others.indexOf(n),count=others.length
  if(n.id===leader?.id)return {x:50,y:50,n}
  const x=count===1?80:count===3&&idx===2?50:idx%2?81:19
  const y=count===1?50:count===2?(idx?70:30):count===5&&idx===4?50:idx<2?21:79
  return {x:count===5&&idx===4?50:x,y,n}
 })
 const edges=coords.flatMap((p,i)=>coords.slice(i+1).map(q=>{
   const a=p.n.online?p.n.peers.find(r=>r.id===q.n.id):null
   const b=q.n.online?q.n.peers.find(r=>r.id===p.n.id):null
   if(!a&&!b)return null
   const blocked=a?.blocked||b?.blocked,linked=q.n.online&&p.n.online,main=p.n.id===leader?.id||q.n.id===leader?.id
   const impaired=[a,b].some(r=>r?.incoming?.delay_ms||r?.outgoing?.delay_ms||r?.incoming?.drop_pct||r?.outgoing?.drop_pct)
   if(mode==='leader'&&leader&&!main&&!blocked&&!impaired)return null
   if(mode==='selected'&&p.n.id!==chosen.id&&q.n.id!==chosen.id)return null
   return <line key={p.n.id+'-'+q.n.id} x1={p.x+'%'} y1={p.y+'%'} x2={q.x+'%'} y2={q.y+'%'}
     className={blocked?'cut':!linked?'off':impaired?'impaired':main?'replication':'peer'}>
     <title>{asNode(p.n.id)+' to '+asNode(q.n.id)+(blocked?' · partitioned':!linked?' · endpoint offline':impaired?' · impaired':' · configured peer')}</title>
    </line>
 }))
 return <Panel title="Replication topology" cls="graphpanel" extra={<div className="graph-controls">
   <select aria-label="Filter links" value={mode} onChange={e=>layout(e.target.value)}><option value="leader">Leader paths</option><option value="all">All peers</option><option value="selected">Selected node</option></select>
   <button className="icon" aria-label="Zoom out" disabled={zoom<=.6} onClick={()=>setZoom(Math.max(.6,zoom-.2))}><Minus size={14}/></button>
   <button className="icon" aria-label="Reset viewport" title="Reset zoom & pan" onClick={()=>{setZoom(1);setPan({x:0,y:0})}}><Scan size={14}/></button>
   <button className="icon" aria-label="Zoom in" disabled={zoom>=2} onClick={()=>setZoom(Math.min(2,zoom+.2))}><Plus size={14}/></button>
   <button className="icon" aria-pressed={inspector} aria-label="Toggle node inspector" onClick={toggle}><PanelRight size={14}/></button></div>}>
   <div className="viewport" onPointerDown={e=>{if(e.button!==0||(e.target as Element).closest('button'))return; e.currentTarget.setPointerCapture(e.pointerId);drag.current={x:e.clientX-pan.x,y:e.clientY-pan.y}}}
    onPointerMove={e=>{if(e.currentTarget.hasPointerCapture(e.pointerId))setPan({x:e.clientX-drag.current.x,y:e.clientY-drag.current.y})}}>
   <div className="topology" style={{transform:'translate('+pan.x+'px,'+pan.y+'px) scale('+zoom+')'}}><svg width="100%" height="100%">{edges}</svg>
    {coords.map(({x,y,n})=><button key={n.id} style={{left:x+'%',top:y+'%'}} onClick={()=>{select(n.id);if(!inspector)toggle()}}
      onContextMenu={e=>{e.preventDefault();const rect=e.currentTarget.getBoundingClientRect();context({id:n.id,x:Math.min(innerWidth-174,e.clientX||rect.left),y:Math.min(innerHeight-128,e.clientY||rect.top)})}}
      aria-pressed={n.id===chosen.id} className={'node '+(n.online?n.role:'disconnected')}>
      <span>{n.id===leader?.id?<Crown size={14}/>:<Server size={13}/>} {asNode(n.id)}</span>
      <small>{n.online?n.role:'offline'}{n.online&&leader&&leader.id!==n.id&&' · '+Math.max(0,leader.commit_index-n.applied_index)+' lag'}</small>
      <code className="node-applied">{n.online?'Applied '+fmt(n.applied_index):':'+n.port}</code>
    </button>)}
   </div></div>
   {menu&&<div ref={popup} className="context-menu" aria-label={'Inspect '+asNode(menu.id)} style={{left:menu.x,top:menu.y}} onBlur={e=>{if(!e.currentTarget.contains(e.relatedTarget))context(undefined)}}>
    {['consensus','storage','performance'].map(p=><a key={p} href={'#'+p+'/node/'+menu.id}>{p}<ChevronRight size={12}/></a>)}
   </div>}
   <div className="legend"><span><i/> Leader link</span><span><i/> Peer</span><span><i/> Partition</span><span><i/> Impaired</span><span className="grow"/><small>{Math.round(zoom*100)}% · Lag in entries</small></div>
 </Panel>
}

export function Overview(v:View) {
 const {frame,frames,chosen:n,leader,online,select}=v
 const [inspector,toggle]=usePref('show-inspector',true),[width,resize]=usePref('inspector-width',298),[metrics,measure]=useState(false)
 const sql=stats(frames,n=>n.metrics.sql_requests,undefined,true)
 const total=frame.nodes.length,quorum=Math.floor(total/2)+1
 const lag=leader?Math.max(...online.map(n=>leader.commit_index-n.applied_index),0):null
 const blocked=online.reduce((sum,n)=>sum+n.peers.filter(p=>p.blocked).length,0)
 const impaired=online.some(n=>n.peers.some(p=>p.incoming?.delay_ms||p.outgoing?.delay_ms||p.incoming?.drop_pct||p.outgoing?.drop_pct))
 const warning=online.length<quorum?'Too few reachable nodes':!leader?'No unique leader':blocked?'Network partition policy':impaired?'Network impairment policy':online.length<total?'Unreachable replicas':lag?'Apply lag observed':null
 const traffic=n.online?stats(frames,a=>a.metrics.rx_bytes+a.metrics.tx_bytes,n.id,true):[]
 return <div className="overview">
 <div className="metrics monitor">
   <Metric name="Nodes reachable" value={<>{online.length} <small>/ {total}</small></>} sub={'Quorum requires '+quorum}/>
   <Metric name="Leader term" value={fmt(leader?.term)} sub={leader?asNode(leader.id):'No unique leader'}/>
   <Metric name="Commit index" value={fmt(leader?.commit_index)} sub={'Max apply lag: '+fmt(lag)} points={frames.map(f=>{const ls=f.nodes.filter((x):x is Online=>x.online&&x.role==='leader');return ls.length===1?ls[0].commit_index:null})}/>
   <Metric name="SQL requests / s" value={fmt(sql.at(-1),1)} sub="Reporting nodes" points={sql}/>
   <Metric name="Leader p99" value={duration(leader?.metrics.latency_us_p99)} sub={leader?fmt(leader.metrics.latency_samples)+(leader.metrics.latency_samples===1?' SQL sample':' SQL samples'):'No unique leader'}/>
 </div>
 <div className={'overview-split '+(inspector?'has-details':'')} style={{'--detail-width':width+'px'} as React.CSSProperties}>
  <Topology view={v} inspector={inspector} toggle={()=>toggle(!inspector)}/>
  {inspector&&<div className="node-detail">
   <Resize vertical reverse label="Inspector width" value={width} min={252} max={490} change={resize}/>
   {!n.online?unavailable(n):<Panel title={asNode(n.id)} extra={<Role n={n}/>}>
   <div className="tabs toolbar"><button aria-pressed={!metrics} onClick={()=>measure(false)}>Properties</button><button aria-pressed={metrics} onClick={()=>measure(true)}>Resources</button></div>
   {metrics?<><KVs rows={[['Memory · RSS',bytes(n.metrics.rss_bytes)],['CPU · cgroup',n.metrics.cpu_pct==null?'—':fmt(n.metrics.cpu_pct,1)+'%'],['SQL errors',fmt(n.metrics.sql_errors)],['Network I/O',traffic.at(-1)!=null?bytes(traffic.at(-1))+'/s':'—']]}/><div className="node-chart">
    <Spark values={traffic} large format={v=>bytes(v)+'/s'}/></div></>:<KVs rows={[['Address','127.0.0.1:'+n.port],['Uptime',elapsed(n.metrics.uptime_ms)],['Current term',fmt(n.term)],['Last log index',fmt(n.last_log_index)],['Commit index',fmt(n.commit_index)],['Applied index',fmt(n.applied_index)],['Storage keys',fmt((n.engine?.storage??n.storage)?.keys)],['SQL errors',fmt(n.metrics.sql_errors)]]}/>}
   <a className="footlink" href={'#'+(metrics?'performance':'consensus')+'/node/'+n.id}>Inspect {metrics?'performance':'consensus'} <ArrowUpRight size={13}/></a>
  </Panel>}</div>}
 </div>
 <Panel title="Replica placement" cls="replicas" extra={<a className={'textlink '+(warning?'attention':'good')} href={blocked?'#chaos':'#consensus'}>{warning?<ShieldAlert size={14}/>:<Check size={14}/>}{warning??'No observed apply lag'}</a>}>
  <Table cols={['Node','Role','Term','Last log','Committed','Applied','Apply lag','p99','RSS','WAL']} rows={frame.nodes.map(x=>[<Link key="id" id={x.id} select={id=>{select(id);toggle(true)}}/>,<Role key="role" n={x}/>,...(x.online?[fmt(x.term),fmt(x.last_log_index),fmt(x.commit_index),fmt(x.applied_index),leader?fmt(Math.max(0,leader.commit_index-x.applied_index)):'—',duration(x.metrics.latency_us_p99),bytes(x.metrics.rss_bytes),bytes(x.engine?.storage?.wal_bytes)]:Array(8).fill('—'))])}/>
 </Panel>
 <Panel title="Recent events" cls="recent" extra={<a href="#consensus" className="textlink">Consensus <ArrowUpRight size={13}/></a>}><Timeline items={events(online).slice(0,30)}/></Panel>
 </div>
}

export function Consensus({chosen:n}:View){
 if(!n.online)return unavailable(n)
 return <><div className="panel metrics"><Metric name="Term" value={fmt(n.term)} sub={n.role}/><Metric name="Leader" value={asNode(n.leader_id)} sub="Local observation"/><Metric name="Commit index" value={fmt(n.commit_index)} sub={fmt(n.applied_index)+' applied'}/><Metric name="Last log" value={fmt(n.last_log_index)} sub={fmt(n.last_log_index-n.commit_index)+' uncommitted'}/></div>
 <div className="panel toolbar"><span className="fine">Durable snapshot</span><strong className="mono">{fmt(n.snapshot_index)}</strong><span className="grow"/><span className="fine">Retained entries</span><strong className="mono">{fmt(n.retained_log_entries)}</strong><span className="grow"/><span className="fine">Voted for</span><strong className="mono">{asNode(n.voted_for)}</strong><span className="grow"/><span className="fine">Quorum read rounds</span><strong className="mono">{fmt(n.quorum_read_rounds)}</strong></div><Panel title="Peers" extra={<span className="fine">{asNode(n.id)} · local view</span>}><Table cols={['Peer','Endpoint','Network policy','Match index','Last seen']} rows={n.peers.map(p=>[asNode(p.id),p.addr,p.blocked?'Partitioned':p.incoming?.delay_ms||p.outgoing?.delay_ms||p.incoming?.drop_pct||p.outgoing?.drop_pct?'Impaired':'Open',n.role==='leader'?fmt(p.match_index):'—',stamp(p.last_seen_ms??undefined)])}/></Panel>
 <div className="equal"><Panel title="Log entries" extra={<span className="fine">Most recent first</span>}><Table cols={['Index','Term','Kind','Status']} rows={[...(n.log??[])].reverse().map(l=>[l.index,l.term,l.kind,l.committed?<span className="good">Committed</span>:'Pending'])}/></Panel>
 <Panel title="Node timeline"><Timeline items={events([n]).slice(0,50)}/></Panel></div></>
}

export function Transactions({chosen:n}:View){
 if(!n.online)return unavailable(n)
 const e=n.engine
 if(!e)return <Empty text="Transaction metrics unavailable"/>
 return <><div className="panel metrics">
   <Metric name="Active" value={fmt(e.active.length)} sub={e.isolation}/>
   <Metric name="Committed" value={fmt(e.committed)} sub={'Version '+fmt(e.version)}/>
   <Metric name="Aborts" value={fmt(e.aborted)} sub={percent(e.aborted,e.aborted+e.committed)+' of outcomes'}/>
   <Metric name="Conflicts" value={fmt(e.conflicts)} sub={fmt(e.expired)+' expired'}/>
 </div>
 <Panel title="Active snapshots" extra={<span className="fine">{asNode(n.id)}</span>}>
   <Table cols={['Transaction','Snapshot','Expiry index','Reads','Writes','Savepoints','Status']} rows={e.active.map(t=>[opaque(t.id),fmt(t.snapshot),String(t.expires_at),fmt(t.reads),t.writes?'Yes':'No',t.savepoints,t.failed?'Failed':'Active'])} empty="No active transactions"/>
 </Panel>
 <div className="split"><Panel title="Transaction history"><Table cols={['Index','Transaction','Version','Outcome']} rows={[...e.history].sort((a,b)=>b.index-a.index).map(t=>[fmt(t.index),opaque(t.tx),t.version,t.status])} empty="No recorded transactions"/></Panel>
 <Panel title="Concurrency" extra={<LockKeyhole size={15}/>}><KVs rows={[['Isolation',e.isolation],['Locks',fmt(e.locks?.length)],['Versions',fmt(e.versions)],['Reads',fmt(e.reads)],['Writes',fmt(e.writes)],['Deduplicated',fmt(e.deduplicated)]]}/>{!!e.locks?.length&&<pre>{JSON.stringify(e.locks,null,2)}</pre>}</Panel></div></>
}
function opaque(tx:string){return tx?.length>12?'…'+tx.slice(-10):tx||'—'}
type Idx={id:number;level:number;leaf:boolean;children:number[];used:number;capacity:number}
type PageInfo={id:number;slots:number;used:number;capacity:number;free:number;fragmented:number}
export function StorageInspector({chosen:n,live}:View&{live:boolean}){
 const [confirm,arm]=useState(false),[busy,making]=useState(false),[message,notify]=useState('')
 async function checkpoint(){
   if(!live||busy||!n.online||n.role!=='follower')return
   making(true);notify('')
   const r=await command<{applied_index:number}>({node:n.id,type:'checkpoint',confirm:true})
   notify(r.ok?'Checkpoint written through index '+fmt(r.result?.applied_index)+'.':r.error??'Checkpoint failed')
   making(false);arm(false)
 }
 const [id,pick]=useState(0)
 if(!n.online)return unavailable(n)
 const s=n.engine?.storage??n.storage,engine=n.engine as typeof n.engine&{index_layout?:Idx[];page_layout?:PageInfo[]}
 if(!s)return <Empty text="Storage telemetry unavailable"/>
 const index=engine.index_layout??[],pages=engine.page_layout??[],current=index.find(k=>k.id===id)??index[0],parent=index.find(k=>k.children.includes(current?.id))
 function chip(child:Idx){return <button className="chip" key={child.id} onClick={()=>pick(child.id)}>{child.leaf?'Leaf':'Branch'} #{child.id}</button>}
 return <><div className="panel metrics">
  <Metric name="Store keys" value={fmt(s.keys)} sub={'Sequence '+fmt(s.sequence)}/>
  <Metric name="Pages" value={fmt(s.pages)} sub={fmt(s.dirty_records)+' dirty records'}/>
  <Metric name="WAL size" value={bytes(s.wal_bytes)} sub={'Checkpoint '+fmt(s.checkpoint_sequence)}/>
  <Metric name="Cache hit rate" value={percent(s.cache_hits,s.cache_hits+s.cache_misses)} sub={fmt(s.cache_hits)+' hits · '+fmt(s.cache_misses)+' misses'}/>
 </div>
 <div className="split"><Panel title="B+ tree" extra={<span className="fine">Resident index · {index.length} nodes sampled</span>}>
 {current?<div className="tree">{parent&&<>{chip(parent)}<ArrowDown size={16}/></>}
  <div className="branch"><b>{current.level===0?'Root':current.leaf?'Leaf':'Branch'} #{current.id}</b><span>Level {current.level} · {current.used} / {current.capacity} {current.leaf?'slots':'children'}</span><Meter n={current.used} total={current.capacity}/></div>
  {current.children.length>0&&<><ArrowDown size={16}/><div className="chips">{index.filter(i=>current.children.includes(i.id)).map(chip)}{current.children.some(c=>!index.find(i=>i.id===c))&&<span className="fine">More children outside sample</span>}</div></>}
 </div>:<Empty text="No resident index layout reported"/>}</Panel>
 <Panel title="Page cache" extra={<DatabaseIcon/>}><div className="padded"><div className="between"><b>{fmt(s.cache_pages)} / {fmt(s.cache_limit)} pages</b><span className="fine">{percent(s.cache_pages,s.cache_limit)}</span></div><Meter n={s.cache_pages} total={s.cache_limit}/></div><KVs rows={[['Splits',fmt(s.splits)],['Merges',fmt(s.merges)],['Recovered batches',fmt(s.recovered_batches)],['Torn bytes',bytes(s.torn_bytes)]]}/></Panel></div>
 <div className="panel toolbar storage-tools">
 <span className="fine">{!live?'Disconnected':message||(!confirm?(n.role==='follower'?'Checkpoint the selected follower to refresh the page sample.':'Select a follower to write a manual checkpoint.'):'Write both stores on '+asNode(n.id)+'? Replication may pause briefly.')}</span>
 <span className="grow"/>
 {n.role==='follower'&&(confirm?<><button className="button" disabled={busy} onClick={()=>arm(false)}>Cancel</button><button className="button warn" disabled={!live||busy} onClick={()=>void checkpoint()}>{busy?'Writing…':'Confirm checkpoint'}</button></>:<button className="button" disabled={!live} onClick={()=>{notify('');arm(true)}}>Write checkpoint</button>)}
 </div>
 <Panel title="On-disk pages" extra={<span className="fine">Checkpoint · {pages.length} sampled</span>}><Table cols={['Page','Slots','Used','Free','Fragmented','Fill']} rows={pages.map(p=>[p.id,p.slots,bytes(p.used),bytes(p.free),bytes(p.fragmented),<div key="meter" className="usage"><Meter n={p.used} total={p.capacity}/>{percent(p.used,p.capacity)}</div>])} empty="No checkpoint pages reported"/></Panel></>
}
const DatabaseIcon=()=> <CircleDot size={15}/>
export function Performance({frames:history,chosen:n}:View){
 const [seconds,range]=useState(90),[pinned,pin]=useState<number>(),[filter,search]=useState('')
 const last=history.at(-1)!.at,frames=history.filter(f=>last-f.at<=seconds*1000),times=frames.map(f=>f.at)
 const hovered=times.findIndex(t=>t===pinned),at=hovered<0?times.length-1:hovered
 if(!n.online)return unavailable(n)
 type Chart=[string,(n:Online)=>number|null|undefined,(v:number)=>string,boolean?]
 const charts:Chart[]=[['SQL requests / s',n=>n.metrics.sql_requests,v=>fmt(v,2),true],['p50 latency',n=>n.metrics.latency_us_p50,duration],['p99 latency',n=>n.metrics.latency_us_p99,duration],['Resident memory',n=>n.metrics.rss_bytes,bytes],['CPU usage',n=>n.metrics.cpu_pct,v=>fmt(v,2)+'%'],['Network in / s',n=>n.metrics.rx_bytes,bytes,true],['Network out / s',n=>n.metrics.tx_bytes,bytes,true],['Raft WAL size',n=>n.storage?.wal_bytes,bytes],['Engine WAL size',n=>n.engine?.storage?.wal_bytes,bytes],['Store batches / s',n=>n.engine?.storage?.sequence,v=>fmt(v,2),true],['Journal batches / s',n=>n.storage?.sequence,v=>fmt(v,2),true],['Page cache misses / s',n=>n.engine?.storage?.cache_misses,v=>fmt(v,2),true]]
 const phases=Object.entries(n.metrics.timing_phases??{})
 function seek(x:number){
  const t=times[0]+x*(last-times[0])
  pin(times.reduce((a,b)=>Math.abs(t-b)<Math.abs(t-a)?b:a))
 }
 const shown=charts.filter(([title])=>title.toLowerCase().includes(filter.trim().toLowerCase()))
 return <>
 <div className="panel toolbar">
  <input value={filter} placeholder="Find metric" aria-label="Filter metrics" onChange={e=>search(e.target.value)}/>
  <select value={seconds} aria-label="Metric time range" onChange={e=>{range(Number(e.target.value));pin(undefined)}}>{[15,30,60,90,180].map(v=><option key={v} value={v}>Last {v} s</option>)}</select>
  <span className="fine">{frames.length} samples · {stamp(frames[0].at)} – {stamp(last)}</span><span className="grow"/>
  <input type="range" min={0} max={frames.length-1} aria-label="Inspect sample" value={at} onChange={e=>pin(times[Number(e.target.value)])}/>
  <time>{stamp(times[at])}</time><button className="button" disabled={hovered<0} onClick={()=>pin(undefined)}>Latest</button>
 </div>
 <div className="fine">{asNode(n.id)} · Network includes console traffic · Latency from {fmt(n.metrics.latency_samples)} recent SQL samples · CPU reflects the host cgroup and may include other processes.</div>
 {!shown.length&&<Empty text="No matching metrics"/>}
 <div className="charts">{shown.map(([title,fn,format,rate])=>{
   const points=stats(frames,fn,n.id,rate),v=points[at]
   return <Panel title={title} key={title} extra={<time>{stamp(times[at])}</time>}><div className="chart-area" onPointerMove={e=>{const box=e.currentTarget.querySelector('svg')?.getBoundingClientRect();if(box)seek((e.clientX-box.x)/box.width)}}>
   <b>{v!=null?format(v):'—'}</b>{!points.some(x=>x!=null)?<Empty text="No measurement reported"/>:<Spark values={points} times={times} cursor={hovered} large format={format}/>}</div></Panel>
 })}</div>
 {!!phases.length&&<Panel title="Stage timing" extra={<span className="fine">Most recent report · {asNode(n.id)}</span>}><Table cols={['Stage','Calls','Window','p50','p99']} rows={phases.map(([phase,stats])=>[phase,fmt(stats.calls),fmt(stats.window),duration(stats.p50_us),duration(stats.p99_us)])}/></Panel>}
 </>
}
