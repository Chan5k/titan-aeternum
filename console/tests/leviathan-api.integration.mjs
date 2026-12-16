// Real HTTP tests on a disposable MONOLITH worker; no user SQL changes.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import net from 'node:net'
import {setTimeout as delay} from 'node:timers/promises'

const listener=net.createServer()
listener.listen(0,'127.0.0.1')
await once(listener,'listening')
const {port}=listener.address()
const closed=once(listener,'close')
listener.close()
await closed
const url='http://127.0.0.1:'+port
const worker=spawn(process.execPath,['server.mjs'],{cwd:new URL('..',import.meta.url),
  windowsHide:true,env:{...process.env,TITAN_CONSOLE_LOCAL_STOP:'0',TITAN_CONSOLE_PORT:String(port),
    TITAN_TOKEN:'unused-local-only-integration-token',TITAN_PORTS:'65200'},
  stdio:['ignore','pipe','pipe']})
let diagnostics=''
worker.stderr.on('data',x=>{diagnostics+=x})
const ended=once(worker,'exit')
const path='/leviathan-api/'
const get=route=>fetch(url+path+route)
const post=(route,input,origin=url)=>fetch(url+path+route,{method:'POST',
  headers:{origin,'content-type':'application/json','x-titan':'console'},body:JSON.stringify(input)})
async function waitReady(){
  for(let i=0;i<60;i++){
    if(worker.exitCode!==null)break
    try{if((await fetch(url+'/healthz')).status===200)return}catch{}
    await delay(50)
  }
  throw Error('Disposable browser server did not start: '+diagnostics)
}
async function job(id){
  const res=await post('jobs',{id})
  assert.equal(res.status,202)
  return (await res.json()).job
}
async function endJob(id){
  for(let i=0;i<180;i++){
    const res=await get('job?id='+id)
    assert.equal(res.status,200)
    const {job}=await res.json()
    if(job.state!=='running')return job
    await delay(350)
  }
  throw Error('Timed out waiting for the real lab job')
}
try{
  await waitReady()
  const summary=await (await get('overview')).json()
  assert.equal(summary.ok,true)
  assert.deepEqual(summary.summary.records.map(r=>r.records),[10000,100000,1000000,10000000])
  assert.equal(summary.summary.migrated_rows,1025)
  assert(summary.summary.clients.some(x=>x.name==='Django'&&x.status==='Unsupported in probe'))
  const report=await (await get('report?id=compatibility')).json()
  assert.match(report.text,/Rollback|ROLLBACK/)
  assert.equal((await get('report?id='+encodeURIComponent('../.env'))).status,404)
  assert.equal((await post('jobs',{id:'migration'},'https://cross-origin.invalid')).status,403)
  assert.equal((await post('jobs',{id:'migration',path:'x'})).status,400)
  assert.equal((await post('jobs',{id:'../../../something'})).status,400)
  assert.equal((await post('record',{op:'put',key:'x',value:'x'.repeat(40000)})).status,413)
  assert.equal((await post('record',{op:'put',key:'x',value:'x'.repeat(4097)})).status,400)
  const first=await job('migration')
  assert.equal((await post('jobs',{id:'migration'})).status,409)
  const done=await endJob(first.id)
  assert.equal(done.state,'completed',done.output)
  assert.match(done.output,/"verified_rows": 1025/)
  const benchmark=await endJob((await job('benchmark')).id)
  assert.equal(benchmark.state,'completed',benchmark.output)
  assert.match(benchmark.output,/"wal_bytes_per_mutation":82/)
  if(process.argv.includes('--record')){
    assert.equal(summary.record_available,true)
    const key='api-proof-'+Date.now()
    const value='Exact value: Ã©'
    const added=await (await post('record',{op:'put',key,value})).json()
    assert.equal(added.ok,true,added.error)
    const found=await (await post('record',{op:'get',key})).json()
    assert.equal(found.ok,true,found.error)
    assert.equal(found.result.value,value)
    assert.equal(found.result.sequence,added.result.sequence)
    assert.equal((await post('record',{op:'delete',key})).status,400)
  }
  console.log('Verified local reports, bounded operations, origin checks, migration and native benchmark'+(process.argv.includes('--record')?', and native persistent records.':'.'))
}finally{
  if(worker.exitCode===null)worker.kill()
  await ended
}
