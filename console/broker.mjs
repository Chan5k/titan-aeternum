import net from 'node:net'
import {randomUUID} from 'node:crypto'

export function request(port, token, body, timeout=1600) {
  return new Promise((resolve,reject)=>{
    const socket=net.createConnection({host:'127.0.0.1',port})
    const timer=setTimeout(()=>done(Error('Request timed out. Check cluster state before retrying.')),timeout)
    let buffer='', finished=false
    function done(error,result) {
      if(finished) return
      finished=true;clearTimeout(timer);socket.destroy()
      if(error) reject(error);else resolve(result)
    }
    socket.setEncoding('utf8')
    socket.once('connect',()=>socket.write(JSON.stringify({...body,token})+'\n'))
    socket.on('error',()=>done(Error('Node unreachable')))
    socket.on('end',()=>done(Error('Response incomplete')))
    socket.on('data',chunk=>{
      buffer+=chunk
      if(buffer.length>8*1024*1024) return done(Error('Result exceeds 8 MiB. Add LIMIT.'))
      const end=buffer.indexOf('\n')
      if(end<0) return
      try {
        const response=JSON.parse(buffer.slice(0,end))
        if(typeof response.ok!=='boolean') throw Error()
        return done(null,response)
      } catch {done(Error('Malformed database response'))}
    })
  })
}

export function parseAction(body,ports) {
  if(!body || !ports.has(body.node)) throw Error('Select a configured node.')
  if(body.type==='sql' && typeof body.sql==='string' && body.sql.trim() && body.sql.length<=65536 && (body.tx===undefined || typeof body.tx==='string' && /^[a-zA-Z0-9_-]{1,80}$/.test(body.tx))) {
    return {type:'sql',sql:body.sql,tx:body.tx,request_id:randomUUID()}
  }
  if(body.type==='query' && typeof body.sql==='string' && body.sql.trim() && body.sql.length<=65536 && !Object.hasOwn(body,'tx') && !Object.hasOwn(body,'request_id'))return {type:'query',sql:body.sql}
  if(body.type==='checkpoint' && body.confirm===true)return {type:'checkpoint'}
  if(body.type==='partition' && body.confirm===true && body.peer!==body.node && ports.has(body.peer) && typeof body.blocked==='boolean') {
    return {type:'partition',peer:body.peer,blocked:body.blocked}
  }
  if(body.type==='replay' && Number.isSafeInteger(body.seed) && body.seed>=0) return {type:'replay',seed:body.seed}
  throw Error('Invalid request.')
}

export async function execute(body,ports,token){
  const cmd=parseAction(body,ports)
  const start=performance.now()
  if(cmd.type==='checkpoint'){
    const status=await request(ports.get(body.node),token,{type:'status'})
    if(!status.ok||status.result?.role!=='follower'||status.result?.id!==body.node)return {ok:false,error:'Choose a connected follower. Checkpoints may stall writes on the leader.'}
  }
  if(cmd.type==='partition'){
    const results=await Promise.allSettled([request(ports.get(body.node),token,cmd,4000),request(ports.get(body.peer),token,{...cmd,peer:body.node},4000)])
    if(results.some(res=>res.status!=='fulfilled' || !res.value.ok)) return {ok:false,error:'One or both nodes did not confirm. Check link state, then retry or heal both ends.'}
    return {ok:true,result:{blocked:cmd.blocked}}
  }
  const reply=await request(ports.get(body.node),token,cmd,15000)
  return {...reply,roundtrip_ms:performance.now()-start}
}

export async function snapshot(ports,token) {
  const nodes=await Promise.all([...ports].map(async([id,port])=>{
    try {
      const r=await request(port,token,{type:'status'})
      if(!r.ok) throw Error(r.code==='UNAUTHORIZED'?'Authentication rejected':'Status rejected')
      if(r.result?.id!==id) throw Error('Node ID mismatch')
      return {...r.result,port,online:true}
    } catch(e) {return {id,port,online:false,error:e.message}}
  }))
  return {at:Date.now(),nodes}
}
