// Public surface is a fixed local lab. No requested command, executable, path,
// port, SQL or process parameter can be passed through these handlers.
import {spawn} from 'node:child_process'
import {createHash,randomUUID} from 'node:crypto'
import {mkdir,readFile,realpath,stat} from 'node:fs/promises'
import path from 'node:path'

const ROOT=path.resolve(import.meta.dirname,'..')
const CACHE=path.join(ROOT,'.titan-local')
const JOBS=new Map([
  ['benchmark',{label:'Run point benchmark',description:'Benchmark 10,000 records in a disposable WSL store; sync every update and verify after reopen.'}],
  ['migration',{label:'Run migration demo',description:'Create a disposable legacy SQL store and verify a 1,025-row offline migration into a fresh record store.'}],
  ['qualification',{label:'Run qualification suite',description:'Run five checks on disposable fixtures: migration, PostgreSQL wire behavior, tenant policy and recovery, plus offline replay.'}],
])
const REPORTS=new Map([
  ['storage',{label:'Record engine',file:'docs/phase4-storage.md'}],
  ['compatibility',{label:'PostgreSQL compatibility',file:'docs/phase4-compatibility.md'}],
  ['migration',{label:'Migration witness',file:'evidence/phase4-migrate-live.json'}],
  ['tenants',{label:'Tenant recovery',file:'docs/phase4-tenants.md'}],
  ['qualification',{label:'Qualification results',file:'docs/phase4-results.md'}],
])
const MAX_BODY=32*1024
const OUT=60*1024
const executions=new Map()
let activeJob=null,recordBusy=false
class HttpError extends Error{constructor(status,message){super(message);this.status=status}}
function fail(status,message){throw new HttpError(status,message)}
function exact(o,fields){
  return o!==null && typeof o==='object' && !Array.isArray(o) &&
    Object.keys(o).length===fields.length && fields.every(k=>Object.hasOwn(o,k))
}

async function safeText(file,limit){
  const absolute=path.join(ROOT,file)
  const resolved=await realpath(absolute)
  const root=await realpath(ROOT)
  const relative=path.relative(root,resolved)
  if(!relative||relative.startsWith('..'+path.sep)||path.isAbsolute(relative))throw Error('Not a local artifact')
  const s=await stat(resolved)
  if(!s.isFile()||s.size>limit)throw Error('No bounded artifact')
  return (await readFile(resolved,'utf8')).replace(/^\uFEFF/,'')
}
async function evidence(file,lines=false){
  try{
    const t=await safeText('evidence/'+file,2*1024*1024)
    return lines?t.split(/\r?\n/).filter(Boolean).map(s=>JSON.parse(s)):JSON.parse(t)
  }catch{return lines?[]:{}}
}
async function overview(){
  const [scale,clients,qualification,tenants,record_available]=await Promise.all([
    evidence('phase4-offline-acceptance.json'),evidence('phase4-pgclients.jsonl',true),
    evidence('phase4-qualification-final.jsonl',true),evidence('phase4-tenants.json'),
    verified('titan-phase4-record-console-linux').then(()=>true,()=>false),
  ])
  const drivers=clients.filter(r=>r.check==='driver'&&typeof r.name==='string').map(r=>({name:r.name,status:r.outcome==='read exact row'?'Scoped probe passed':r.outcome==='failed'?'Unsupported in probe':'See compatibility report'}))
  for(const name of ['psql','psycopg'])if(clients.some(r=>r.check===name))drivers.unshift({name,status:name==='psycopg'?'Partial: cleanup warning':'Scoped probe passed'})
  const complete=qualification.findLast(x=>x.kind==='complete')
  return {ok:true,record_available,summary:{records:Array.isArray(scale.records)?scale.records:[],migrated_rows:scale.migrated_rows??null,
    clients:drivers,qualification_passed:complete?.passed??null,tenant_history_count:tenants.history?Object.keys(tenants.history).length:null},
    jobs:[...JOBS].map(([id,j])=>({id,...j})),reports:[...REPORTS].map(([id,{label}])=>({id,label}))}
}

async function verified(name){
  const exe=path.join(CACHE,name)
  const [bin,text]=await Promise.all([readFile(exe),readFile(exe+'.sha256','utf8')])
  const expected=text.trim().split(/\s+/)[0]
  if(!/^[a-f0-9]{64}$/.test(expected)||createHash('sha256').update(bin).digest('hex')!==expected)throw Error('Binary digest mismatch')
  return exe
}
function linux(p){
  if(process.platform!=='win32')return p
  const m=/^([A-Z]):[\\/](.+)$/i.exec(p)
  if(!m)throw Error('Local drive required')
  return '/mnt/'+m[1].toLowerCase()+'/'+m[2].replace(/\\/g,'/')
}
function start(argv,seconds,append,input=null){
  const limit=['timeout','--kill-after=3s',seconds+'s',...argv]
  const [command,args]=process.platform==='win32'?['wsl.exe',['-d','Ubuntu','--exec',...limit]]:[limit[0],limit.slice(1)]
  const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>!k.startsWith('TITAN_')))
  return new Promise((resolve,reject)=>{
    const child=spawn(command,args,{cwd:ROOT,windowsHide:true,env,stdio:['pipe','pipe','pipe']})
    child.stdout.setEncoding('utf8');child.stderr.setEncoding('utf8')
    child.stdout.on('data',append);child.stderr.on('data',append)
    child.on('error',reject);child.on('close',(code,signal)=>resolve({code,signal}))
    child.stdin.on('error',()=>{})
    child.stdin.end(input)
  })
}
function sanitize(text){
  return text.replace(/\x1b\[[0-?]*[ -/]*[@-~]/g,'').replace(/[\x00-\x08\x0B-\x1F\x7F]/g,'')
    .replaceAll(ROOT,'<project>').replaceAll(linux(ROOT),'<project>')
}
async function runJob(job){
  try{
    let argv,seconds=75
    if(job.preset==='benchmark'){
      await verified('titan-phase4-record-bench-linux')
      argv=['python3','-B',linux(path.join(ROOT,'tools','phase4_record_job.py')),'10000','--seconds','45']
    }else{
      const fixture=linux(await verified('titan-phase4-linux'))
      const migrator=linux(await verified('titan-phase4-migrate-linux'))
      if(job.preset==='migration'){
        argv=['python3','-B',linux(path.join(ROOT,'tests','phase4_migrate_live.py')),'--fixture',fixture,'--migrator',migrator]
      }else{
        const runDir=path.join(CACHE,'browser-runs')
        await mkdir(runDir,{recursive:true})
        const out=linux(path.join(runDir,job.id+'.jsonl'))
        argv=['python3','-B',linux(path.join(ROOT,'tools','phase4_qualification.py')),'--binary',fixture,'--migrator',migrator,'--output',out]
        seconds=360
      }
    }
    const r=await start(argv,seconds,text=>{job.output=sanitize((job.output+text).slice(-OUT))})
    job.state=r.code===0?'completed':'failed'
    if(r.code!==0)job.output+=r.code===124?'\nThe local lab exceeded its time limit.':'\nThe local lab did not complete successfully.'
  }catch{
    job.state='failed';job.output+='The checked local tools could not start. Verify the WSL setup and release files.'
  }finally{job.finished_at=new Date().toISOString();activeJob=null}
}
function launch(o){
  if(!exact(o,['id'])||typeof o.id!=='string'||!JOBS.has(o.id))fail(400,'Choose an available lab.')
  if(activeJob)fail(409,'A local lab is already running.')
  const job={id:randomUUID(),preset:o.id,label:JOBS.get(o.id).label,state:'running',output:'',started_at:new Date().toISOString(),finished_at:null}
  executions.set(job.id,job)
  while(executions.size>12)executions.delete(executions.keys().next().value)
  activeJob=job.id
  void runJob(job)
  return {ok:true,job}
}
async function record(o){
  if(!o||!['stats','get','put'].includes(o.op)||
    !exact(o,o.op==='stats'?['op']:o.op==='get'?['op','key']:['op','key','value'])||
    (o.op!=='stats'&&(typeof o.key!=='string'||Buffer.byteLength(o.key)<1||Buffer.byteLength(o.key)>96))||
    (o.op==='put'&&(typeof o.value!=='string'||Buffer.byteLength(o.value)>4096)))fail(400,'Invalid record operation or field length.')
  if(recordBusy)fail(409,'The local record sandbox is busy. Try again.')
  recordBusy=true
  try{
    const exe=await verified('titan-phase4-record-console-linux')
    let raw='',tooLarge=false
    const r=await start([linux(exe)],15,t=>{if(raw.length+t.length>OUT)tooLarge=true;else raw+=t},JSON.stringify(o)+'\n')
    if(r.code!==0||tooLarge)fail(503,'The record process did not complete. Read the key before retrying a write.')
    const result=JSON.parse(raw)
    if(result?.ok!==true){
      if(result?.ok===false && typeof result.error==='string')fail(400,result.error.slice(0,200))
      fail(503,'Invalid sandbox response.')
    }
    return result
  }catch(e){
    if(e instanceof HttpError)throw e
    fail(503,'The verified record sandbox is unavailable.')
  }finally{recordBusy=false}
}
async function body(req){
  let bytes=0
  const chunks=[]
  if(Number(req.headers['content-length'])>MAX_BODY){req.resume();fail(413,'Request is too large.')}
  for await(const part of req.iterator({destroyOnReturn:false})){
    bytes+=part.length
    if(bytes>MAX_BODY){req.resume();fail(413,'Request is too large.')}
    chunks.push(part)
  }
  try{return JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(Buffer.concat(chunks)))}
  catch{fail(400,'Invalid JSON request.')}
}
export async function leviathanApi(req,res,permitted){
  const send=(status,o)=>{
    res.writeHead(status,{'Content-Type':'application/json; charset=utf-8'})
    res.end(JSON.stringify(o))
  }
  try{
    const u=new URL(req.url,'http://127.0.0.1')
    const endpoint=u.pathname.replace('/leviathan-api/','')
    if(req.method==='GET'){
      if(endpoint==='overview')return send(200,await overview())
      if(endpoint==='job'){
        const job=executions.get(u.searchParams.get('id'))
        if(!job)fail(404,'Run not found. Runs are kept for this server session.')
        return send(200,{ok:true,job})
      }
      if(endpoint==='report'){
        const report=REPORTS.get(u.searchParams.get('id'))
        if(!report)fail(404,'Report not found.')
        try{return send(200,{ok:true,text:await safeText(report.file,256*1024)})}
        catch{fail(404,'Report not available in this checkout.')}
      }
    }else if(req.method==='POST'){
      if(!permitted(req)||req.headers['content-type']!=='application/json'||req.headers['x-titan']!=='console')
        fail(403,'Same-origin console requests only.')
      if(endpoint==='record')return send(200,await record(await body(req)))
      if(endpoint==='jobs')return send(202,launch(await body(req)))
    }else fail(405,'Method not allowed.')
    fail(404,'Leviathan route not found.')
  }catch(e){
    if(!res.headersSent&&!res.destroyed)send(e instanceof HttpError?e.status:500,
      {ok:false,error:e instanceof HttpError?e.message:'The local lab command failed.'})
  }
}
