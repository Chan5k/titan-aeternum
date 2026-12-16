// Real HTTP server integration. Run after building the console and starting the checked cluster.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import net from 'node:net'
import {setTimeout as delay} from 'node:timers/promises'

const live=new URL(process.env.TITAN_CONSOLE_URL || 'http://127.0.0.1:3094')
assert.equal(live.hostname,'127.0.0.1','Use only the isolated local console')
const r=await fetch(new URL('/readyz',live))
assert.equal(r.status,200)
assert.equal((await r.json()).ready,true)

async function freePort(){
  const s=net.createServer()
  s.listen(0,'127.0.0.1')
  await once(s,'listening')
  const {port}=s.address()
  const closed=once(s,'close')
  s.close()
  await closed
  return port
}

const port=await freePort()
let absent=await freePort()
while(absent===port)absent=await freePort()
const child=spawn(process.execPath,['server.mjs'],{
  cwd:new URL('..',import.meta.url),
  env:{...process.env,TITAN_TOKEN:'unused-offline-test-token-only',TITAN_CONSOLE_PORT:String(port),
       TITAN_PORTS:String(absent),TITAN_CONSOLE_LOCAL_STOP:'0'},
  stdio:['ignore','pipe','pipe']
})
const ended=once(child,'exit')
let boot=false
try {
  for(let i=0;i<60;i++){
    if(child.exitCode!==null)throw new Error('Second console launch failed')
    try{
      const res=await fetch('http://127.0.0.1:'+port+'/healthz')
      if(res.status===200 && (await res.json()).ok===true){boot=true;break}
    }catch{}
    await delay(50)
  }
  assert.equal(boot,true,'Management process should be live')
  const res=await fetch('http://127.0.0.1:'+port+'/readyz')
  assert.equal(res.status,503)
  const data=await res.json()
  assert.equal(data.ready,false)
  assert.equal(data.online,0)
  assert.equal(data.configured,1)
  console.log('Ready release returned 200; isolated console with no database returned liveness 200 and readiness 503.')
}finally{
  if(child.exitCode===null)child.kill()
  await ended
}
