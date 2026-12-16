import {useEffect,useRef,useState} from 'react'
import Editor,{loader,type OnMount} from '@monaco-editor/react'
import {Plus,X,Save,Play,Workflow,Clock3,Table2,ChevronLeft,ChevronRight,Check,Rows3,ArrowDown,KeyRound,AlertTriangle} from 'lucide-react'
import {View,asNode,fmt,command,duration,stamp,QueryResult,Reply,PlanStep} from './model'
import {Panel,KVs,Empty} from './ui'
import {usePref,Resize} from './panes'
import {ResultGrid} from './results'
if(typeof window!=='undefined')loader.config({paths:{vs:'/vs'}})
type Entry={sql:string;at:number;ok:boolean;node:number;ms?:number}
const keywords=['SELECT','DISTINCT','WHERE','FROM','LIMIT','INSERT INTO','VALUES','UPDATE','SET','DELETE FROM','JOIN','ON','GROUP BY','ORDER BY','DESC','ASC','AS','COUNT','SUM','AVG','MIN','MAX','CREATE TABLE','CREATE INDEX','PRIMARY KEY','NOT NULL','INTEGER','REAL','TEXT','BOOLEAN','EXPLAIN ANALYZE','BEGIN','ROLLBACK','COMMIT','SAVEPOINT','ROLLBACK TO']
const key='titan.sql.session'
function printable(v:unknown){return v===null?<em>NULL</em>:typeof v==='string'?v:JSON.stringify(v)}
function planGraph(plan:PlanStep[],active:number,set:(n:number)=>void){
 const current=plan.find(p=>p.id===active)??plan[0]
 if(!current)return <Empty text="No plan was returned for this statement."/>
 const row=(step:PlanStep,depth=0):React.ReactNode=>{
   if(depth>plan.length)return null
   const children=plan.filter(p=>p.parent===step.id&&p.id!==step.id)
   return <div key={step.id} className="subplan"><button className="operator" aria-pressed={current.id===step.id} onClick={()=>set(step.id)}>
     <b>{step.operator}</b><span>{step.actual_rows!=null?fmt(step.actual_rows)+' rows':'Est. '+fmt(step.estimated_rows)+' rows'} · {duration(step.elapsed_us)}</span>
    </button>{!!children.length&&<><ArrowDown size={16}/><div className="children">{children.map(c=>row(c,depth+1))}</div></>}</div>
 }
 return <div className="plan"><div className="flow">{plan.filter(p=>p.parent==null||!plan.some(a=>a.id===p.parent)||p.parent===p.id).map(p=>row(p))}</div>
 <div className="detail"><KVs rows={[['Operator',current.operator],['Estimated rows',fmt(current.estimated_rows)],['Estimated cost',fmt(current.estimated_cost,2)],['Actual rows',fmt(current.actual_rows)],['Elapsed',duration(current.elapsed_us)]]}/><p>{current.detail}</p></div></div>
}
export function Workspace({leader,online,live,visible,light,table,mark}:View&{live:boolean;visible:boolean;light:boolean;table:string;mark:(dirty:boolean)=>void}){
 const catalog=leader?.catalog??leader?.engine?.catalog??[],catalogRef=useRef(catalog)
 catalogRef.current=catalog
 const [ready,setReady]=useState(false), [raw,setRaw]=useState(false)
 const [docs,saveDocs]=useState<{name:string;text:string;saved:string}[]>([{name:'Query 1',text:'',saved:''}])
 const [current,activate]=useState(0), [mode,setMode]=useState<'query'|'sql'>('sql'), [sentMode,path]=useState('sql')
 const [height,setHeight]=usePref('editor-height',279),[filter,setFilter]=useState(''), [notice,notify]=useState('')
 const doc=docs[current],sql=doc.text,dirty=docs.some(d=>d.text!==d.saved)
 const lastTable=useRef(''),area=useRef<HTMLTextAreaElement>(null)
 const editor=useRef<import('monaco-editor').editor.IStandaloneCodeEditor|null>(null)
 function edit(text:string){saveDocs(prev=>prev.map((d,i)=>i===current?{...d,text}:d))}
 function save(){
   const updated=docs.map((d,i)=>i===current?{...d,saved:d.text}:d)
   try{localStorage.setItem('titan.saved.sql',JSON.stringify(updated.filter(d=>d.saved).map(d=>({...d,text:d.saved}))));saveDocs(updated);notify('Saved on this device')}
   catch{notify('Cannot save to local storage')}
 }
 function change(i:number){activate(i);show(undefined);pick(0);notify('')}
 function add(text='',name=''){
   saveDocs([...docs,{name:name||'Query '+(docs.length+1),text,saved:''}]);change(docs.length)
 }
 function discard(i:number){
   const closed=docs[i]
   if((closed.text||closed.saved)&&!confirm('Close '+closed.name+'? Its draft and any local saved copy will be removed.'))return
   const keep=docs.filter((_,k)=>k!==i)
   try{localStorage.setItem('titan.saved.sql',JSON.stringify(keep.filter(d=>d.saved).map(d=>({...d,text:d.saved}))))}catch{notify('Cannot update saved queries');return}
   saveDocs(keep);change(Math.max(0,i===current?0:i<current?current-1:current))
 }
 const [busy,loading]=useState(false),[tx,session]=useState<string>(),[reply,show]=useState<Reply<QueryResult>>(),[tab,pick]=useState(0),[step,focus]=useState(0),[history,record]=useState<Entry[]>([]),[lastNode,setLast]=useState(0)
 const executeRef=useRef<()=>void>(()=>{}),inflight=useRef(false),submitted=useRef(''),registered=useRef<{dispose:()=>void}|null>(null)
 useEffect(()=>{
   try{
     const cached=sessionStorage.getItem('titan.query.drafts')
     const saved=JSON.parse(cached??localStorage.getItem('titan.saved.sql')??'[]')
     if(Array.isArray(saved)&&saved.length&&saved.every(d=>typeof d?.text==='string'&&typeof d?.saved==='string'&&typeof d?.name==='string')){
       saveDocs(saved)
       const index=Number(sessionStorage.getItem('titan.query.current'))
       if(Number.isInteger(index)&&index>=0&&index<saved.length)activate(index)
     } else {
       const text=catalog.length?'SELECT *\nFROM '+catalog[0].name+'\nLIMIT 50;':'SELECT 1;'
       saveDocs([{name:'Query 1',text,saved:''}])
     }
   }catch{edit('SELECT 1;')}
   setReady(true)
 },[])
 useEffect(()=>{
   if(!ready)return
   mark(dirty)
   try{sessionStorage.setItem('titan.query.drafts',JSON.stringify(docs));sessionStorage.setItem('titan.query.current',String(current))}catch{notify('Session storage unavailable')}
 },[ready,current,docs,dirty,mark])
 useEffect(()=>{
   if(ready&&visible) document.querySelector<HTMLElement>('.editor-panel .worktab.current')?.scrollIntoView({inline:'nearest',block:'nearest'})
 },[ready,current,visible])
 useEffect(()=>{
   if(!table)lastTable.current=''
   if(!visible||!ready||!table||busy||lastTable.current===table||!catalog.some(t=>t.name===table))return
   lastTable.current=table
   const text='SELECT * FROM '+table+' LIMIT 50;'
   const found=docs.findIndex(d=>d.text===text)
   if(found>=0)change(found)
   else add(text,table)
 },[table,visible,ready,catalog,busy])
 useEffect(()=>{
   try {const entries:unknown=JSON.parse(sessionStorage.getItem(key)??'[]');if(Array.isArray(entries))record(entries.slice(0,40));session(sessionStorage.getItem('titan.tx')||undefined)}catch{}
   return ()=>{registered.current?.dispose()}
 },[])
 const mount:OnMount=(ed,m)=>{
   editor.current=ed
   m.editor.defineTheme('titan',{base:'vs-dark',inherit:true,rules:[{token:'keyword',foreground:'9ebcf9',fontStyle:'bold'},{token:'number',foreground:'efc385'},{token:'string',foreground:'c2b9ff'}],colors:{'editor.background':'#101113','editor.lineHighlightBackground':'#191c21','editorLineNumber.foreground':'#657183','editorCursor.foreground':'#9ebcf9','editor.selectionBackground':'#273956'}})
   m.editor.setTheme(light?'vs':'titan')
   ed.addCommand(m.KeyMod.CtrlCmd|m.KeyCode.Enter,()=>executeRef.current())
   registered.current?.dispose()
   registered.current=m.languages.registerCompletionItemProvider('sql',{triggerCharacters:['.',' '],provideCompletionItems(model,pos){
     const w=model.getWordUntilPosition(pos),range=new m.Range(pos.lineNumber,w.startColumn,pos.lineNumber,w.endColumn)
     const suggestion=(label:string,detail:string,kind:import('monaco-editor').languages.CompletionItemKind)=>({label,detail,kind,insertText:label,range})
     return {suggestions:[...keywords.map(k=>suggestion(k,'SQL',m.languages.CompletionItemKind.Keyword)),...catalogRef.current.flatMap(t=>[suggestion(t.name,'Table',m.languages.CompletionItemKind.Struct),...t.columns.map(c=>suggestion(c.name,t.name+' · '+c.kind,m.languages.CompletionItemKind.Field))])]}
   }})
 }
 async function run(explain=false,explicit?:string){
   const selection=raw&&area.current?sql.slice(area.current.selectionStart,area.current.selectionEnd):editor.current?.getModel()?.getValue()===sql&&editor.current.getSelection()?editor.current.getModel()?.getValueInRange(editor.current.getSelection()!):''
   const text=explicit??(selection?.trim()||sql.trim())
   if(!leader||!text||inflight.current||!live||!visible)return
   const request=explain?'EXPLAIN ANALYZE '+text:text
   if(mode==='query'&&(tx||!/^\s*(SELECT|EXPLAIN)\b/i.test(request))){notify('Quorum mode accepts only SELECT or EXPLAIN outside transactions.');return}
   if(!/^(SELECT|EXPLAIN|BEGIN|START TRANSACTION|SAVEPOINT|ROLLBACK|COMMIT|CANCEL)\b/i.test(request)&&!confirm('Submit this statement to '+asNode(leader.id)+'? It may change stored data.\n\n'+request.slice(0,900)))return
   path(mode);notify('')
   const begin=/^(BEGIN|START TRANSACTION)\b/i.test(request)
   const end=/^(COMMIT|CANCEL|ROLLBACK)(\s+(WORK|TRANSACTION))?\s*;?\s*$/i.test(request)
   const id=tx??(begin?crypto.randomUUID():undefined)
   inflight.current=true;loading(true);setLast(leader.id);submitted.current=request
   const response=await command<QueryResult>(mode==='query'?{node:leader.id,type:mode,sql:request}:{node:leader.id,type:mode,sql:request,tx:id})
   const r:Reply<QueryResult>=response.ok&&mode==='query'&&response.read_path!=='quorum'?{ok:false,error:'The server did not confirm a quorum read.'}:response
   show(r);loading(false);inflight.current=false;focus(0);pick(r.ok&&/^EXPLAIN\b/i.test(request)?1:0)
   if(r.ok&&(begin||end)){
     const active=end?undefined:id
     session(active)
     try{if(active)sessionStorage.setItem('titan.tx',active);else sessionStorage.removeItem('titan.tx')}catch{}
   }
   if(!r.ok&&r.error?.includes('25P01')){session(undefined);try{sessionStorage.removeItem('titan.tx')}catch{}}
   const recent=[{sql:request,at:Date.now(),node:leader.id,ok:r.ok,ms:r.roundtrip_ms},...history].slice(0,40)
   record(recent);try{sessionStorage.setItem(key,JSON.stringify(recent))}catch{}
 }
 executeRef.current=()=>void run()
 const result=reply?.result
 const allowed=live&&!!leader&&!!sql.trim()&&!busy
 if(!ready)return null
 const tables=catalog.filter(t=>t.name.toLowerCase().includes(filter.toLowerCase()))
 return <div className="stack">
  <div className="sql-grid">
   <Panel title="Catalog" extra={<span className="fine">{catalog.length} {catalog.length===1?'table':'tables'}</span>} cls="catalog">
    <input className="find-table" aria-label="Filter catalog" placeholder="Find table" value={filter} onChange={e=>setFilter(e.target.value)}/>
    {tables.length?tables.map(t=><details key={t.name}><summary><Table2 size={14}/>{t.name}<span className="fine">{fmt(t.rows)}</span></summary>
    {t.columns.map(c=><div key={c.name} className="column">{c.primary&&<KeyRound size={11}/>}{c.name}<small>{c.kind}</small></div>)}
    <button className="textlink" disabled={busy} onClick={()=>add('SELECT * FROM '+t.name+' LIMIT 50;',t.name)}>Load SELECT</button></details>):<Empty text={!leader?'No leader':filter?'No matches':'No tables yet'}/>}
   </Panel>
   <div className="panel editor-panel">
    <div className="tabline"><div className="tablist">{docs.map((d,i)=><div className={'worktab '+(i===current?'current':'')} key={i}>
    <button className="query-tab" disabled={busy} onClick={()=>change(i)}>{d.name}{d.text!==d.saved?' •':''}</button>
    {docs.length>1&&<button aria-label={'Close query '+(i+1)} disabled={busy} onClick={()=>discard(i)}><X size={12}/></button>}</div>)}</div>
    <button aria-label="New query" className="icon" disabled={busy} onClick={()=>add()}><Plus size={15}/></button>
    <button aria-label="Save query" className="icon" disabled={!sql.trim()} onClick={save}><Save size={14}/></button></div>
    <div className="toolbar"><span className="fine">{leader?asNode(leader.id)+' · leader':online.length?'No unique leader':'Disconnected'}</span><span className="grow"/><span className="fine">{tx?'Transaction · '+tx.slice(-6):'Autocommit'}</span><button className="textlink" onClick={()=>setRaw(!raw)}>{raw?'Monaco':'Plain text'}</button></div>
    {raw?<textarea ref={area} style={{height}} spellCheck={false} aria-label="SQL editor" value={sql} onChange={e=>edit(e.target.value)} onKeyDown={e=>{if(e.key==='Enter'&&(e.ctrlKey||e.metaKey))void run()}}/>:<Editor key={current} height={height} language="sql" theme={light?"vs":"titan"} value={sql} onChange={v=>edit(v??'')} onMount={mount} loading={<div className="fine">Loading local Monaco…</div>} options={{automaticLayout:true,fontFamily:'JetBrains Mono Variable, monospace',fontSize:14,lineHeight:24,padding:{top:15,bottom:13},tabSize:2,scrollBeyondLastLine:false,minimap:{enabled:false},wordWrap:'on',quickSuggestions:true,ariaLabel:'SQL editor',fixedOverflowWidgets:true}}/>}
    <div className="toolbar bottom"><select aria-label="Execution path" value={mode} disabled={busy||!!tx} onChange={e=>setMode(e.target.value as 'sql'|'query')}><option value="sql">Durable SQL</option><option value="query">Quorum read · no receipt</option></select>
    {mode==='sql'&&(tx?<><button className="button" disabled={!live||!leader||busy} onClick={()=>void run(false,'COMMIT')}>Commit</button><button className="button" disabled={!live||!leader||busy} onClick={()=>void run(false,'ROLLBACK')}>Rollback</button></>:<button className="button" disabled={!live||!leader||busy} onClick={()=>void run(false,'BEGIN')}>Begin</button>)}<span className="grow"/>
    <button className="button" disabled={!allowed||!/^(SELECT|WITH)\b/i.test(sql.trim())} onClick={()=>void run(true)}><Workflow size={15}/> Explain</button>
    <button className="button primary" disabled={!allowed} onClick={()=>void run()}><Play size={14} fill="currentColor"/>{busy?'Running…':'Run'}<kbd>Ctrl ↵</kbd></button></div>
   </div>
  </div>
  {notice&&<div role="status" className="fine">{notice}</div>}
  <div className="splitter"><Resize label="Editor height" min={120} max={700} value={height} change={setHeight}/></div>
  <div className="panel results"><div className="toolbar tabs">{['Results','Query plan','History'].map((t,i)=><button key={i} aria-pressed={tab===i} onClick={()=>pick(i)}>{i===0?<Rows3 size={15}/>:i===1?<Workflow size={15}/>:<Clock3 size={15}/>}{t}</button>)}
   <span className="grow"/>{tab===2&&!!history.length&&<button className="textlink" onClick={()=>{record([]);try{sessionStorage.removeItem(key)}catch{}}}>Clear</button>}
  </div>
  {tab===2?<div className="history">{!history.length?<Empty text="No queries in this browser session"/>:history.map((h,i)=><button key={i} disabled={busy} onClick={()=>{edit(h.sql);pick(0)}}><time>{stamp(h.at)}</time><span>{asNode(h.node)}</span><code>{h.sql}</code><span className={h.ok?'good':'bad'}>{h.ok?fmt(h.ms,2)+' ms':'Error'}</span></button>)}</div>
  :!reply?<Empty text="Run a query to inspect its results and plan."/>:!reply.ok?<div className="warning"><AlertTriangle size={15}/> {reply.code} {reply.error}</div>
  :result&&<>
    <div className="summary" title={submitted.current}><Check size={15}/> {asNode(lastNode)} · {fmt(reply.roundtrip_ms,2)} ms round trip · {sentMode==='query'?'quorum read (no receipt)':'index '+fmt(reply.index)} · {fmt(result.rows.length)} {result.rows.length===1?'row':'rows'} · {fmt(result.affected)} affected</div>
    {tab===1?planGraph(result.plan??[],step,focus):result.columns.length>0?<ResultGrid key={history[0]?.at} result={result}/>:<Empty text="Statement completed. No result rows."/>}
  </>}
  </div>
 </div>
}
