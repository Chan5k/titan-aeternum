import {useEffect,useState} from 'react'
import {Cable,Pause,Play,SkipBack,SkipForward,Unplug,RotateCcw} from 'lucide-react'
import {asNode,View,Trace,command,events,fmt} from './model'
import {Panel,Table,KVs,Timeline,Empty} from './ui'
export function Chaos({online,frame,live}:View&{live:boolean}){
 const [fault,set]=useState<{node:number;peer:number;blocked:boolean}>(),[busy,wait]=useState(false),[notice,say]=useState('')
 const links=frame.nodes.flatMap((a,i)=>frame.nodes.slice(i+1).map(b=>{
   const fwd=a.online?a.peers.find(p=>p.id===b.id):undefined,back=b.online?b.peers.find(p=>p.id===a.id):undefined
   return {node:a.id,peer:b.id,fwd,back,blocked:!!(fwd?.blocked||back?.blocked)}
 }))
 async function submit(){
   if(!fault||busy||!live)return
   wait(true);say('')
   const r=await command({type:'partition',...fault,confirm:true})
   say(r.ok?asNode(fault.node)+' ↔ '+asNode(fault.peer)+(fault.blocked?' partition applied.':' policy cleared.'):(r.error??'Action failed'))
   wait(false);set(undefined)
 }
 return <><p className="fine">Only TITAN replication traffic between two local peers is affected. Policies remain until healed or the process restarts. No host network changes.</p>
 {fault&&<div className="warning" role="alert"><div className="grow">{fault.blocked?'Block replication':'Reset link policies'} between {asNode(fault.node)} and {asNode(fault.peer)}? {fault.blocked?'A quorum loss may stop writes.':'Clears delay and packet loss too.'}</div><button className="button" disabled={busy} onClick={()=>set(undefined)}>Cancel</button><button className="button warn" onClick={()=>void submit()} disabled={!live||busy}>{busy?'Applying…':'Confirm'}</button></div>}
 {notice&&<div className="fine" role="status">{notice}</div>}
 <div className="equal"><Panel title="Peer links" cls="links" extra={<span className="fine">{links.filter(l=>l.blocked).length} partitioned</span>}>
   <Table cols={['Endpoints','Policy','Action']} rows={links.map(l=>[asNode(l.node)+' ↔ '+asNode(l.peer),l.blocked?<span className="bad">{l.fwd?.blocked&&l.back?.blocked?'Blocked':'Partial'}</span>:!l.fwd||!l.back?'Unknown':'Open',
    <button className="button" key="toggle" disabled={!live||busy||!!fault||(!l.blocked&&(!l.fwd||!l.back))} onClick={()=>{say('');set({node:l.node,peer:l.peer,blocked:!l.blocked})}}>{l.blocked?<Cable size={14}/>:<Unplug size={14}/>}{l.blocked?'Heal':'Partition'}</button>])}/>
 </Panel>
 <div className="stack"><Panel title="Live convergence"><Table cols={['Node','Role','Term','Committed','Applied']} rows={frame.nodes.map(n=>[asNode(n.id),...(n.online?[n.role,n.term,n.commit_index,n.applied_index]:['offline','—','—','—'])])}/></Panel><Panel title="Cluster events"><Timeline items={events(online).slice(0,20)}/></Panel></div>
 </div></>
}
export function Replay({leader,online,live,visible}:View&{live:boolean;visible:boolean}){
 const [seed,input]=useState('42'),[used,loaded]=useState(''),[trace,load]=useState<Trace[]>([]),[index,jump]=useState(0),[busy,wait]=useState(false),[playing,play]=useState(false),[error,say]=useState(''),[speed,rate]=useState(200)
 const target=leader??online[0],entry=trace[index],end=trace.length-1,valid=!!seed.trim()&&Number.isSafeInteger(Number(seed))&&Number(seed)>=0
 useEffect(()=>{
   if(!playing)return
   if(!visible||index>=end){play(false);return}
   const timeout=setTimeout(()=>jump(i=>Math.min(end,i+1)),speed)
   return ()=>clearTimeout(timeout)
 },[playing,visible,index,end,speed])
 async function fetchTrace(){
   if(!live||!target||busy||!valid)return
   wait(true);play(false);say('')
   const response=await command<Trace[]>({node:target.id,type:'replay',seed:Number(seed)})
   if(response.ok&&Array.isArray(response.result)){load(response.result);loaded(seed);jump(0)}
   else say(response.error??'Invalid simulation response.')
   wait(false)
 }
 const byNode=new Map<number,Trace>()
 for(const e of trace.slice(0,index+1))if(e.node)byNode.set(e.node,e)
 return <><div className="panel toolbar replay"><label htmlFor="seed">Seed</label><input id="seed" type="number" step={1} min={0} value={seed} onChange={e=>input(e.target.value)}/><button className="button primary" onClick={()=>void fetchTrace()} disabled={!target||!live||!valid||busy}><RotateCcw size={14}/>{busy?'Running…':'Generate trace'}</button><span className="grow"/><span className="fine">Deterministic Raft simulation · isolated from live data</span></div>
 {error&&<div className="warning">{error}</div>}
 {!entry?<Panel title="Event inspector"><Empty text="Choose a seed and generate a trace from the database simulation runtime."/></Panel>:<>
 <div className="panel toolbar replay">
 <button className="button" aria-label="Previous event" disabled={!index} onClick={()=>{play(false);jump(index-1)}}><SkipBack size={15}/></button>
 <button className="button" aria-label={playing?'Pause':'Play'} onClick={()=>{if(index===end)jump(0);play(!playing)}}>{playing?<Pause size={15}/>:<Play size={15}/>}</button>
 <button className="button" aria-label="Next event" disabled={index===end} onClick={()=>{play(false);jump(index+1)}}><SkipForward size={15}/></button>
 <select aria-label="Playback speed" value={speed} onChange={e=>rate(Number(e.target.value))}><option value={1000}>1/s</option><option value={200}>5/s</option><option value={50}>20/s</option></select>
 <input aria-label="Trace position" className="grow" type="range" min="0" max={end} value={index} onChange={e=>{play(false);jump(Number(e.target.value))}}/>
 <span className="mono">{fmt(index+1)} / {fmt(trace.length)}</span></div>
 <div className="equal"><Panel title={'Seed '+used+' · tick '+entry.tick}><KVs rows={[['Node',entry.node?asNode(entry.node):'Global'],['Event',entry.kind],['Role',entry.role],['Term',entry.term],['Commit',entry.commit]]}/><div className="padded mono">{entry.detail}</div></Panel>
 <Panel title="Last observed states"><Table cols={['Node','Role','Term','Commit','Tick']} rows={[...byNode.values()].sort((a,b)=>a.node-b.node).map(t=>[asNode(t.node),t.role,t.term,t.commit,t.tick])} empty="No node event yet"/></Panel></div>
 <Panel title="Trace timeline"><div className="history">{trace.slice(Math.max(index-5,0),index+6).map((t,j)=>{const i=Math.max(index-5,0)+j;return <button key={i} aria-pressed={i===index} onClick={()=>{jump(i);play(false)}}><time>#{i+1}</time><span>Tick {t.tick}</span><code>{t.node?asNode(t.node):'Global'} · {t.kind}</code><span>{t.detail}</span></button>})}</div></Panel>
 </>}
 </>
}