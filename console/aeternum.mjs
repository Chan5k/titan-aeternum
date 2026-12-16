// Aeternum is an opt-in single-host research sandbox. Requests can select only
// one checked native operation; no filesystem paths, SQL or host inputs.
import {spawn} from 'node:child_process'
import {createHash} from 'node:crypto'
import {readFile,stat,realpath} from 'node:fs/promises'
import path from 'node:path'

const ROOT=path.resolve(import.meta.dirname,'..')
const BIN=path.join(ROOT,'.titan-local','titan-phase5-research-linux')
const BODY_CAP=16*1024
const REPORTS=new Map([
  ['architecture',{label:'Architecture audit',file:'docs/phase5-architecture.md'}],
  ['compaction',{label:'Snapshot safety',file:'docs/phase5-compaction.md'}],
  ['temporal',{label:'Temporal semantics',file:'docs/phase5_temporal.md'}],
  ['kernel',{label:'Managed execution',file:'docs/phase5-kernel.md'}],
  ['protocol',{label:'Replicated point drill',file:'docs/phase5_replicated_points.md'}],
  ['equivalence',{label:'Optimizer equivalence',file:'docs/phase5-equivalence.md'}],
  ['durability',{label:'Failure boundaries',file:'docs/phase5_failpoints.md'}],
])
let busy=false
class HttpError extends Error{constructor(status,message){super(message);this.status=status}}
function fail(status,message){throw new HttpError(status,message)}
function exact(o,fields){return o!==null&&typeof o==='object'&&!Array.isArray(o)&&Object.keys(o).length===fields.length&&fields.every(k=>Object.hasOwn(o,k))}
function between(s,min,max){return typeof s==='string'&&Buffer.byteLength(s)>=min&&Buffer.byteLength(s)<=max}
function clock(n){return Number.isSafeInteger(n)&&Math.abs(n)<=10_000_000}
function validate(o){
  if(exact(o,['op'])&&['status','scenario','kernel'].includes(o.op))return
  if(o?.op==='history'&&exact(o,['op','key'])&&between(o.key,1,96))return
  if(o?.op==='query'&&exact(o,['op','key','valid_at','as_of'])&&between(o.key,1,96)&&clock(o.valid_at)&&
     (o.as_of===null||Number.isSafeInteger(o.as_of)&&o.as_of>=0&&o.as_of<=8192))return
  if(o?.op==='correct'&&exact(o,['op','key','valid_from','valid_to','value'])&&between(o.key,1,96)&&
     between(o.value,0,1024)&&clock(o.valid_from)&&clock(o.valid_to)&&o.valid_from<o.valid_to)return
  fail(400,'Use a supported operation, a bounded key, and a valid time or revision.')
}
async function boundedBody(req){
  const blocks=[];let total=0
  if(Number(req.headers['content-length'])>BODY_CAP){req.resume();fail(413,'Request is too large.')}
  for await(const part of req.iterator({destroyOnReturn:false})){
    total+=part.length
    if(total>BODY_CAP){req.resume();fail(413,'Request is too large.')}
    blocks.push(part)
  }
  try{return JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(Buffer.concat(blocks)))}
  catch{fail(400,'Invalid JSON request.')}
}
async function verifyBinary(){
  const [p,s]=await Promise.all([readFile(BIN),readFile(BIN+'.sha256','utf8')])
  const h=s.trim().split(/\s+/)[0]
  if(!/^[a-f0-9]{64}$/.test(h)||createHash('sha256').update(p).digest('hex')!==h)throw Error('Research helper digest mismatch')
}
function linux(p){
  if(process.platform!=='win32')return p
  const m=/^([A-Z]):[\\/](.+)$/i.exec(p)
  if(!m)throw Error('Local drive required')
  return '/mnt/'+m[1].toLowerCase()+'/'+m[2].replace(/\\/g,'/')
}
async function report(file,cap=256*1024){
  const x=await realpath(path.join(ROOT,file))
  const rel=path.relative(await realpath(ROOT),x)
  if(!rel||rel==='..'||rel.startsWith('..'+path.sep)||path.isAbsolute(rel))throw Error('Not a local artifact')
  const s=await stat(x)
  if(!s.isFile()||s.size>cap)throw Error('Not a bounded local artifact')
  return (await readFile(x,'utf8')).replace(/^\uFEFF/,'')
}
async function overview(){
  const native_available=await verifyBinary().then(()=>true,()=>false)
  const reports=(await Promise.all([...REPORTS].map(async([id,x])=>{
    try{await stat(path.join(ROOT,x.file));return {id,label:x.label}}
    catch{return null}
  }))).filter(Boolean)
  const e=await report('evidence/phase5-equivalence.json').then(x=>JSON.parse(x),()=>null)
  const equivalence=e?{status:e.status,cases:e.cases,comparisons:e.comparisons,negative_controls:e.negative_controls,
    scope:'archived bounded comparison against actual TITAN SQL and independent references'}:null
  return {ok:true,native_available,reports,equivalence}
}
function run(o){
  return new Promise((resolve,reject)=>{
    const args=['timeout','--kill-after=3s','25s',linux(BIN)]
    const program=process.platform==='win32'?'wsl.exe':args.shift()
    const argv=process.platform==='win32'?['-d','Ubuntu','--exec',...args]:args
    const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>!k.startsWith('TITAN_')))
    const child=spawn(program,argv,{cwd:ROOT,windowsHide:true,env,stdio:['pipe','pipe','pipe']})
    let stdout='',tooMuch=false
    child.stderr.resume()
    child.stdout.setEncoding('utf8')
    child.stdout.on('data',data=>{
      if(stdout.length+data.length>2_097_152)tooMuch=true
      else if(!tooMuch)stdout+=data
    })
    child.on('error',reject);child.stdin.on('error',()=>{})
    child.on('close',code=>{
      if(code!==0||tooMuch)return reject(Error('Native research command failed'))
      try{resolve(JSON.parse(stdout))}catch(e){reject(e)}
    })
    child.stdin.end(JSON.stringify(o)+'\n')
  })
}

export async function aeternumApi(req,res,permitted){
  const send=(n,o)=>{res.writeHead(n,{'Content-Type':'application/json; charset=utf-8'});res.end(JSON.stringify(o))}
  try{
    const u=new URL(req.url,'http://127.0.0.1')
    if(req.method==='GET'&&u.pathname==='/aeternum-api/overview')return send(200,await overview())
    if(req.method==='GET'&&u.pathname==='/aeternum-api/report'){
      const id=u.searchParams.get('id')
      if(!REPORTS.has(id))fail(404,'Research report not found.')
      try{return send(200,{ok:true,text:await report(REPORTS.get(id).file)})}
      catch{fail(404,'Research report not available in this checkout.')}
    }
    if(req.method==='POST'&&u.pathname==='/aeternum-api/command'){
      if(!permitted(req)||req.headers['content-type']!=='application/json'||req.headers['x-titan']!=='console')
        fail(403,'Same-origin console requests only.')
      const o=await boundedBody(req)
      validate(o)
      if(busy)fail(409,'One research operation is already in progress.')
      busy=true
      try{
        await verifyBinary()
        const result=await run(o)
        if(result?.ok===true)return send(200,result)
        if(result?.ok===false&&typeof result.error==='string')
          fail(400,result.error.replace(/(?:[A-Za-z]:[\\/]|\/mnt\/|\/home\/)\S+/g,'<local path>').slice(0,200))
        fail(503,'Invalid native research result.')
      }catch(e){
        if(e instanceof HttpError)throw e
        fail(503,'Native research helper unavailable or timed out. Check history before retrying a correction.')
      }finally{busy=false}
    }
    if(req.method!=='GET'&&req.method!=='POST')fail(405,'Method not allowed.')
    fail(404,'Research route not found.')
  }catch(e){
    if(!res.headersSent&&!res.destroyed)send(e instanceof HttpError?e.status:500,
      {ok:false,error:e instanceof HttpError?e.message:'Local research command failed.'})
  }
}
