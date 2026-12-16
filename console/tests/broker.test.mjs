import {test} from 'node:test'
import assert from 'node:assert/strict'
import {parseAction,request} from '../broker.mjs'
import net from 'node:net'
import {once} from 'node:events'
const ports=new Map([[1,9411],[2,9412]])
test('Actions cannot select an arbitrary endpoint, change credentials, send raft frames or leak parameters',()=>{
  const cmd=parseAction({node:2,type:'sql',sql:'SELECT 1',token:'bad',port:1234,address:'example.invalid'},ports)
  assert.deepEqual(Object.keys(cmd).sort(),['request_id','sql','tx','type'])
  for(const body of [null,{type:'raft',node:1},{type:'sql',sql:'SELECT 1',node:0},{type:'sql',sql:'SELECT 1',node:1,tx:'bad\nid'},{type:'sql',sql:'x'.repeat(65537),node:2},{type:'replay',seed:Infinity,node:1},{type:'replay',seed:-1,node:1}])assert.throws(()=>parseAction(body,ports))
})
test('Fault endpoint requires explicit confirmation, two different configured nodes and a boolean state',()=>{
  const valid={node:1,peer:2,type:'partition',blocked:true,confirm:true}
  for(const patch of [{peer:1},{peer:7},{blocked:'true'},{confirm:false},{node:'1'}])assert.throws(()=>parseAction({...valid,...patch},ports))
  assert.deepEqual(parseAction(valid,ports),{type:'partition',peer:2,blocked:true})
})
test('Checkpoint requires confirmation and only forwards the checkpoint command',()=>{
  assert.throws(()=>parseAction({node:2,type:'checkpoint'},ports))
  assert.deepEqual(parseAction({node:2,type:'checkpoint',port:8080,confirm:true},ports),{type:'checkpoint'})
})
test('Transport consumes one UTF-8 frame and handles bad replies',async()=>{
  let count=0
  const server=net.createServer(s=>s.once('data',data=>{
    const incoming=JSON.parse(data)
    assert.equal(incoming.token,'server-secret')
    if(++count===1){const bytes=Buffer.from(JSON.stringify({ok:true,result:'✓'})+'\n');s.write(bytes.subarray(0,-4));s.end(bytes.subarray(-4))}
    else s.end('broken frame\n')
  }))
  server.listen(0,'127.0.0.1');await once(server,'listening')
  try {
   const run=()=>request(server.address().port,'server-secret',{type:'status',token:'user-input'})
   assert.equal((await run()).result,'✓')
   await assert.rejects(run,/Malformed/)
  } finally {server.close()}
})
test('quorum read requests do not receive durable receipts or transaction IDs',()=>{
  const targets=new Map([[1,9531]])
  assert.deepEqual(parseAction({type:'query',node:1,sql:'SELECT 1'},targets),{type:'query',sql:'SELECT 1'})
  for(const payload of [{tx:'draft'},{request_id:'receipt'},{sql:' '}]){
    assert.throws(()=>parseAction({type:'query',node:1,sql:'SELECT 1',...payload},targets))
  }
})
