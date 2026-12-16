'use client'

import {useEffect, useRef, useState, type CSSProperties} from 'react'
import dynamic from 'next/dynamic'
import {
  Activity, ChevronRight, PanelLeft, PanelBottom, Menu, X, Search, Sun, Moon,
  Maximize, Minimize, PanelLeftOpen, AlignJustify, ArrowUpRight, CircleDot,
  Database, TerminalSquare, Network, Layers, HardDrive, Waypoints, FlaskConical,
  History, Keyboard, ChevronDown, Table2, Server, Radio, ChevronsDownUp, Plus, Boxes, Timer
} from 'lucide-react'
import {Frame, View, asNode, stamp, onlineNodes, events, fmt} from './model'
import {Overview, Transactions, StorageInspector, Consensus, Performance} from './inspect'
import {Timeline} from './ui'
import {Resize, usePref} from './panes'

const loading = ()=> <div className="loading" role="status">Opening workspace…</div>
const Workspace = dynamic(()=>import('./workspace').then(m=>m.Workspace),{loading})
const Chaos = dynamic(()=>import('./lab').then(m=>m.Chaos),{loading})
const Replay = dynamic(()=>import('./lab').then(m=>m.Replay),{loading})
const Leviathan = dynamic(()=>import('./leviathan').then(m=>m.Leviathan),{loading})
const Aeternum = dynamic(()=>import('./aeternum').then(m=>m.Aeternum),{loading})
const sections = [
 ['Cluster overview',Network,'cluster'],['SQL workspace',TerminalSquare,'sql'],
 ['Storage inspector',HardDrive,'storage'],['Transactions',Layers,'transactions'],
 ['Consensus',Waypoints,'consensus'],['Performance',Activity,'performance'],
 ['Chaos lab',FlaskConical,'chaos'],['Simulation replay',History,'replay'],
 ['Leviathan',Boxes,'leviathan'],['Aeternum',Timer,'aeternum']
] as const
const groups:Record<number,string> = {0:'Workspace',2:'Engine',6:'Laboratory'}

function useSamples() {
 const [frames,setFrames] = useState<Frame[]>([]), [live,connected] = useState(false)
 useEffect(()=>{
  let stopped=false, socket: WebSocket, timer: ReturnType<typeof setTimeout>, stale: ReturnType<typeof setTimeout>
  function start() {
   const ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/stream')
   socket=ws
   function watch() {
    clearTimeout(stale)
    stale=setTimeout(()=>{connected(false);ws.close()},6500)
   }
   watch()
   ws.onmessage=e=>{
    if(stopped||ws!==socket||ws.readyState!==WebSocket.OPEN)return
    let next:Frame
    try {next=JSON.parse(e.data)} catch {ws.close();return}
    if(!Array.isArray(next.nodes)||!Number.isFinite(next.at)){ws.close();return}
    connected(true)
    setFrames(last=>[...last.slice(-119),next])
    watch()
   }
   ws.onclose=()=>{
    clearTimeout(stale)
    if(stopped)return
    connected(false)
    timer=setTimeout(start,1600)
   }
  }
  start()
  return ()=>{stopped=true;clearTimeout(timer);clearTimeout(stale);socket.close()}
 },[])
 return {frames,live}
}

type Action={label:string;group:string;hint?:string;go:()=>void}
function Palette({actions,close,help}:{actions:Action[];close:()=>void;help:boolean}) {
 const ref=useRef<HTMLDialogElement>(null)
 const [q,type]=useState(''),[cursor,set]=useState(0)
 const found=actions.filter(a=>(!help||a.hint)&&[a.label,a.group].join(' ').toLowerCase().includes(q.trim().toLowerCase()))
 const index=Math.min(cursor,found.length-1)
 useEffect(()=>{const dialog=ref.current!;dialog.showModal();return ()=>dialog.close()},[])
 useEffect(()=>{ref.current?.querySelector('[aria-selected="true"]')?.scrollIntoView({block:'nearest'})},[index])
 function choose(a:Action|undefined){if(a){close();a.go()}}
 return <dialog className="palette" ref={ref} aria-label={help?'Keyboard shortcuts':'Command palette'}
   onCancel={e=>{e.preventDefault();close()}} onClick={e=>{if(e.target===ref.current)close()}}>
  <div>
   <div className="query"><Search size={16}/><input autoFocus aria-label="Find a command" role="combobox" aria-controls="commands" aria-expanded="true"
     aria-activedescendant={index>=0?'command-'+index:undefined} placeholder={help?'Keyboard shortcuts':'Find workspaces, nodes and tables…'}
     value={q} onChange={e=>{type(e.target.value);set(0)}} onKeyDown={e=>{
       if(e.key==='ArrowDown'||e.key==='ArrowUp'){e.preventDefault();set((index+(e.key==='ArrowDown'?1:-1)+found.length)%(found.length||1))}
       if(e.key==='Enter'){e.preventDefault();choose(found[index])}
     }}/><button aria-label="Close palette" className="icon" onClick={close}><X size={15}/></button></div>
   <div id="commands" role="listbox" aria-label="Available commands">
    {found.map((a,i)=><div id={'command-'+i} key={i} role="option" aria-selected={i===index} onClick={()=>choose(a)}>
      <span>{a.group}</span>{a.label}<span className="grow"/>{a.hint&&<kbd>{a.hint}</kbd>}
    </div>)}
    {!found.length&&<div className="empty">No matches</div>}
   </div>
   <div className="palette-foot">↑ ↓ Navigate · Enter Select · Esc Close <span className="grow"/> Run SQL: Ctrl + Enter</div>
  </div>
 </dialog>
}

export default function Console() {
 const {frames,live}=useSamples()
 const [active,go]=useState(0), [open,drawer]=useState(false), [palette,displayPalette]=useState<'search'|'keys'>()
 const [selected,select]=useState(0), [tabs,setTabs]=useState([0]), [focusMode,focus]=useState(false)
 const [filter,search]=useState(''),[table,setTable]=useState(''), [dirty,mark]=useState(false)
 const [compact,condense]=usePref('compact',true), [rail,collapse]=usePref('rail',false)
 const [light,setLight]=usePref('light',false), [dock,setDock]=usePref('dock',false)
 const [height,setHeight]=usePref('log-height',188), [width,setWidth]=usePref('nav-width',206)
 const [visited,visit]=useState<number[]>([])
 const [host,setHost]=useState('')
 const navRef=useRef<HTMLElement>(null),toggleRef=useRef<HTMLButtonElement>(null)
 const trigger=useRef<HTMLElement|null>(null)
 function show(next?:'keys'|'search') {
   if(next&&!palette)trigger.current=document.activeElement instanceof HTMLElement?document.activeElement:null
   displayPalette(next)
 }
 useEffect(()=>{
   if(!palette&&trigger.current){
     const previous=trigger.current;trigger.current=null
     if(previous.isConnected&&previous.getClientRects().length)previous.focus({preventScroll:true})
     else toggleRef.current?.focus({preventScroll:true})
   }
 },[palette])
 useEffect(()=>{
   document.querySelector<HTMLElement>('main > .tabline .worktab.current')?.scrollIntoView({block:'nearest',inline:'nearest'})
 },[active,tabs])
 useEffect(()=>{
    const desktop=window.matchMedia('(min-width:951px)')
    const resize=()=>{if(desktop.matches)drawer(false)}
    desktop.addEventListener('change',resize)
    return ()=>desktop.removeEventListener('change',resize)
 },[])
 function jump(i:number) {location.hash=sections[i][2];drawer(false);if(i===1)setTable('')}
 useEffect(()=>{
   setHost(location.host)
   function change(){
    const [page,kind,key]=location.hash.slice(1).split('/')
    const ix=Math.max(0,sections.findIndex(s=>s[2]===page))
    go(ix);drawer(false)
    if(kind==='node'&&/^[1-9]\d*$/.test(key))select(Number(key))
    try{setTable(kind==='table'&&ix===1?decodeURIComponent(key||''):'')}catch{setTable('')}
    setTabs(prev=>prev.includes(ix)?prev:[...prev,ix])
    visit(prev=>[ix,...prev.filter(p=>p!==ix)])
    try{sessionStorage.setItem('titan.route',location.hash)}catch{}
   }
   try{
    if(!location.hash&&sessionStorage.getItem('titan.route')?.startsWith('#'))history.replaceState(null,'',sessionStorage.getItem('titan.route'))
    const saved=JSON.parse(sessionStorage.getItem('titan.tabs')||'null')
    if(Array.isArray(saved))setTabs([...new Set([0,...saved.filter(i=>Number.isInteger(i)&&i>=0&&i<sections.length)])])
   }catch{}
   change()
   window.addEventListener('hashchange',change)
   return ()=>window.removeEventListener('hashchange',change)
 },[])
 useEffect(()=>{if(host)try{sessionStorage.setItem('titan.tabs',JSON.stringify(tabs))}catch{}},[host,tabs])
 useEffect(()=>{
  function key(e:KeyboardEvent){
   if(e.key==='Escape'){if(!palette){drawer(false);focus(false)}return}
   if(palette)return
   if((e.ctrlKey||e.metaKey)&&!e.altKey){
    switch(e.key.toLowerCase()){
     case 'k': e.preventDefault();show('search');break
     case 'b': e.preventDefault();collapse(!rail);break
     case 'j': e.preventDefault();setDock(!dock);break
     case '/': e.preventDefault();show('keys');break
     case 'm': e.preventDefault();focus(!focusMode);break
    }
   }
   if(e.altKey&&!e.ctrlKey&&/^[0-9]$/.test(e.key)){e.preventDefault();jump((Number(e.key)+9)%10)}
  }
  window.addEventListener('keydown',key,true)
  return ()=>window.removeEventListener('keydown',key,true)
 },[palette,rail,dock,focusMode,collapse,setDock])
 useEffect(()=>{
  if(!open)return
  navRef.current?.querySelector<HTMLButtonElement>('button.mobile')?.focus()
  return ()=>toggleRef.current?.focus()
 },[open])
 const frame=frames.at(-1),online=frame?onlineNodes(frame):[]
 const leaders=online.filter(n=>n.role==='leader'),leader=leaders.length===1?leaders[0]:undefined
 const chosen=frame?.nodes.find(n=>n.id===selected)??leader??online[0]??frame?.nodes[0]
 function inspect(id:number) {
  select(id)
  const hash='#'+sections[active][2]+(id?'/node/'+id:'')
  history.replaceState(null,'',hash)
  try{sessionStorage.setItem('titan.route',hash)}catch{}
 }
 const data:View|undefined=frame&&chosen?{frame,frames,chosen,online,leader,select:inspect}:undefined
 const recent=visited.filter(i=>i!==active)
 const actions:Action[]=[
  ...sections.map(([label],i)=>({label,group:recent.includes(i)?'Recent':'Go to',hint:'Alt '+((i+1)%10),go:()=>jump(i)})),
  ...(frame?.nodes||[]).map(n=>({label:asNode(n.id)+' · '+(n.online?n.role:'offline'),group:'Inspect',go:()=>{select(n.id);location.hash='cluster/node/'+n.id}})),
  ...(leader?.catalog??[]).map(t=>({label:t.name,group:'Table',go:()=>{setTable(t.name);location.hash='sql/table/'+encodeURIComponent(t.name)}})),
  {label:'Toggle navigation',group:'View',hint:'Ctrl B',go:()=>collapse(!rail)},
  {label:'Toggle events panel',group:'View',hint:'Ctrl J',go:()=>setDock(!dock)},
  {label:'Toggle focus mode',group:'View',hint:'Ctrl M',go:()=>focus(!focusMode)},
  {label:'Toggle density',group:'View',go:()=>condense(!compact)},
  {label:'Switch color theme',group:'View',go:()=>setLight(!light)},
  {label:'Command palette',group:'Find',hint:'Ctrl K',go:()=>show('search')},
  {label:'Keyboard shortcuts',group:'Help',hint:'Ctrl /',go:()=>show('keys')}
 ]
 const stream=events(online)
 const status=!live?frame?'Last snapshot':'Connecting':!online.length?'Nodes offline':online.length!==frame?.nodes.length?'Partial view':leaders.length!==1?'Election':'Connected'
 const visible=live&&online.length>0
 const clusterView=active!==8&&active!==9
 return <div className={['app',open?'open':'',rail?'rail':'',focusMode?'focus-mode':'',compact?'compact':'',light?'light':''].join(' ')}
  style={{'--nav-width':width+'px','--log-height':height+'px'} as CSSProperties}>
  <header inert={open}>
   <button ref={toggleRef} className="mobile icon" aria-label="Navigation" onClick={()=>drawer(true)}><Menu size={18}/></button>
   <div className="logo"><img src="/titan.svg" alt="" width="24" height="24"/>TITAN</div>
   <button className="desktop icon" aria-label="Toggle navigation" title="Toggle navigation (Ctrl+B)" onClick={()=>collapse(!rail)}><PanelLeft size={16}/></button>
   <div className="crumb"><Database size={14}/>Local cluster<ChevronRight size={12}/><h1>{sections[active][0]}</h1></div>
   <span className="grow"/>
   <button className="search-launch" aria-label="Command palette" onClick={()=>show('search')}><Search size={14}/><span>Find or run a command</span><kbd>Ctrl K</kbd></button>
   <button className="icon desktop" title={compact?'Comfortable density':'Compact density'} aria-label="Toggle density" onClick={()=>condense(!compact)}>{compact?<AlignJustify size={16}/>:<ChevronsDownUp size={16}/>}</button>
   <button className="icon" title={light?'Dark theme':'Light theme'} aria-label="Switch theme" onClick={()=>setLight(!light)}>{light?<Moon size={16}/>:<Sun size={16}/>}</button>
   <button className="icon" title="Focus mode (Ctrl+M)" aria-label="Toggle focus mode" aria-pressed={focusMode} onClick={()=>focus(!focusMode)}>{focusMode?<Minimize size={16}/>:<Maximize size={16}/>}</button>
  </header>
  <div className="workbench">
   {open&&<button className="scrim" onClick={()=>drawer(false)} aria-label="Dismiss navigation"/>}
   <aside ref={navRef} aria-label="Workspace navigation">
    <div className="nav-head"><span>Navigator</span><span className="grow"/><button className="mobile icon" aria-label="Close menu" onClick={()=>drawer(false)}><X size={16}/></button></div>
    <nav>{sections.map(([title,Icon,id],i)=><div key={id}>{groups[i]&&<h3>{groups[i]}</h3>}
     <a href={'#'+id} title={title+'  Alt+'+((i+1)%10)} aria-label={title} aria-current={active===i?'page':undefined} onClick={()=>drawer(false)}>
      <Icon size={15}/><span>{title}</span>
     </a></div>)}</nav>
    <div className="sources">
     <h3>Connections</h3>
     <details open><summary><ChevronRight size={12}/><Database size={14}/>Local cluster <small>{frame?online.length+'/'+frame.nodes.length:'…'}</small></summary>
     {frame?.nodes.map(n=><a key={n.id} href={'#cluster/node/'+n.id} onClick={()=>{drawer(false);select(n.id)}} aria-current={n.id===chosen?.id?'true':undefined}><Server size={13}/>{asNode(n.id)}<small className={!n.online?'bad':n.role==='leader'?'good':''}>{n.online?n.role:'offline'}</small></a>)}</details>
     {leader&&<details><summary><ChevronRight size={12}/><Table2 size={14}/>Tables <small>{leader.catalog.length}</small></summary>
     {leader.catalog.length?leader.catalog.map(t=><a key={t.name} href={'#sql/table/'+encodeURIComponent(t.name)} onClick={()=>{setTable(t.name);drawer(false)}}><Table2 size={13}/>{t.name}</a>):<span className="fine padded">No tables</span>}</details>}
    </div>
    <button className="shortcuts" aria-label="Keyboard shortcuts" title="Keyboard shortcuts (Ctrl+/)" onClick={()=>{drawer(false);show('keys')}}><Keyboard size={16}/><span>Keyboard shortcuts</span><kbd>Ctrl /</kbd></button>
    <Resize label="Navigation width" value={width} change={setWidth} min={188} max={340} vertical/>
   </aside>
   <main inert={open}>
    <div className="tabline"><div className="tablist" aria-label="Open workspaces">
     {tabs.map(i=>{const [label,Icon,id]=sections[i];return <div key={id} className={'worktab '+(i===active?'current':'')}>
      <a href={'#'+id} aria-current={active===i?'page':undefined}><Icon size={14}/>{label}{i===1&&dirty&&<CircleDot size={11} aria-label="Modified draft"/>}</a>
      {i!==0&&<button aria-label={'Close '+label+' tab'} onClick={()=>{setTabs(tabs.filter(t=>t!==i));if(active===i)jump(recent.find(n=>tabs.includes(n))??0)}}><X size={12}/></button>}
     </div>})}
     <button className="icon" aria-label="Open workspace" onClick={()=>show('search')}><Plus size={15}/></button>
    </div>
    {data&&clusterView&&![1,6,7].includes(active)&&<div className="chooser"><select aria-label="Inspect node" value={selected} onChange={e=>inspect(Number(e.target.value))}><option value={0}>Auto · {asNode(chosen?.id)}</option>{frame?.nodes.map(n=><option key={n.id} value={n.id}>{asNode(n.id)} · {n.online?n.role:'offline'}</option>)}</select><ChevronDown size={13}/></div>}
    {!active&&<a href="#sql" className="button primary action"><TerminalSquare size={14}/>Open SQL</a>}</div>
    <div className="content" ref={el=>{if(el&&el.dataset.view!==String(active)){el.scrollTop=0;el.dataset.view=String(active)}}}>
     {clusterView&&!live&&frame&&<div className="warning" role="alert">Connection lost. Last snapshot: {stamp(frame.at)}. Commands paused.</div>}
     {clusterView&&data&&!online.length&&<div className="warning" role="alert">No reachable database nodes. {data.chosen.online?'':data.chosen.error+'.'} Check cluster processes and credentials.</div>}
     {clusterView&&leaders.length>1&&<div className="warning" role="alert">Multiple nodes report leadership. Check link policies before issuing writes.</div>}
     {visited.includes(8)&&<div hidden={active!==8}><Leviathan/></div>}
     {visited.includes(9)&&<div hidden={active!==9}><Aeternum/></div>}
     {!data?clusterView&&<div className="loading">Connecting to local cluster…</div>:<>
      {active!==1&&active!==7&&clusterView&&<div key={active} className="stack enter">{active===0?<Overview {...data}/>:active===2?<StorageInspector key={data.chosen.id} {...data} live={visible}/>:active===3?<Transactions {...data}/>:active===4?<Consensus {...data}/>:active===5?<Performance {...data}/>:<Chaos {...data} live={visible}/>}</div>}
      {visited.includes(1)&&<div hidden={active!==1}><Workspace {...data} live={visible} visible={active===1} light={light} table={table} mark={mark}/></div>}
      {visited.includes(7)&&<div hidden={active!==7}><div className="stack"><Replay {...data} live={visible} visible={active===7}/></div></div>}
     </>}
    </div>
    {dock&&<div className="dock">
     <Resize label="Event panel height" value={height} min={116} max={460} change={setHeight} reverse/>
     <div className="dock-bar"><Radio size={14}/>Cluster events <span className="fine">{fmt(stream.length)} reported</span><span className="grow"/>
      <input placeholder="Filter events" aria-label="Filter events" value={filter} onChange={e=>search(e.target.value)}/>
      <button className="icon" aria-label="Close events" onClick={()=>setDock(false)}><X size={14}/></button></div>
     <Timeline items={stream.filter(e=>[e.kind,e.detail,asNode(e.node)].join(' ').toLowerCase().includes(filter.trim().toLowerCase()))}/>
    </div>}
   </main>
  </div>
  <footer inert={open}>
    <span className={status==='Connected'?'good':visible?'attention':'bad'} role="status"><i/>{status}</span>
    <span className="desktop">{host}</span><span className="desktop">{online.length}/{frame?.nodes.length??'–'} reachable</span>
    {leader&&<span className="desktop">Term {fmt(leader.term)} · {asNode(leader.id)}</span>}
    <span className="grow"/><button title="Events (Ctrl+J)" aria-expanded={dock} onClick={()=>setDock(!dock)}><PanelBottom size={14}/>Events</button>
    <time title="Latest frame · local time">{stamp(frame?.at)}</time>
  </footer>
  {palette&&<Palette help={palette==='keys'} actions={actions} close={()=>show(undefined)}/>}
 </div>
}
