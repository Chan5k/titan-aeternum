// Same-origin loopback server. No endpoint can forward a raw message or change host/port.
import http from 'node:http'
import {createReadStream,existsSync} from 'node:fs'
import {stat,unlink} from 'node:fs/promises'
import path from 'node:path'
import {WebSocketServer, WebSocket} from 'ws'
import {execute,snapshot,request} from './broker.mjs'
import {leviathanApi} from './leviathan.mjs'
import {aeternumApi} from './aeternum.mjs'

const root=import.meta.dirname, out=path.join(root,'out'), monaco=path.join(root,'node_modules','monaco-editor','min','vs')
const port=Number(process.env.TITAN_CONSOLE_PORT || 3094)
if(!Number.isInteger(port)||port<1024||port>65535) throw Error('Invalid TITAN_CONSOLE_PORT')
const hosts=new Set(['127.0.0.1:'+port,'localhost:'+port])
const token=process.env.TITAN_TOKEN
if(!token) throw Error('Set TITAN_TOKEN to your local cluster token before starting the console.')
const list=(process.env.TITAN_PORTS||'9591,9592,9593,9594,9595').split(',').map(Number)
if(!list.length || list.length>5 || list.some(p=>!Number.isInteger(p)||p<1024||p>65535) || new Set(list).size!==list.length) throw Error('Invalid TITAN_PORTS')
const ports=new Map(list.map((p,i)=>[i+1,p]))
if(!existsSync(path.join(out,'index.html'))) throw Error('Build the console first: npm run build')
const mime={'.html':'text/html; charset=utf-8','.css':'text/css','.js':'text/javascript','.json':'application/json','.ttf':'font/ttf','.woff2':'font/woff2','.woff':'font/woff','.txt':'text/plain','.svg':'image/svg+xml','.ico':'image/x-icon'}
const permitted=req=>hosts.has(req.headers.host)&&req.headers.origin==='http://'+req.headers.host
let snapshotInProgress
function currentSnapshot(){
  if(!snapshotInProgress)snapshotInProgress=snapshot(ports,token).finally(()=>{snapshotInProgress=undefined})
  return snapshotInProgress
}
let readinessInProgress
async function observeReadiness(){
  const view=await currentSnapshot()
  const leaders=view.nodes.filter(n=>n.online&&n.role==='leader')
  const result={ready:false,observed_at:view.at,online:view.nodes.filter(n=>n.online).length,configured:ports.size}
  if(leaders.length!==1 || result.online<Math.floor(ports.size/2)+1)return result
  try {
    const read=await request(ports.get(leaders[0].id),token,{type:'query',sql:'SELECT 1'},2000)
    return {...result,ready:read.ok===true&&read.read_path==='quorum'}
  } catch {return result}
}
function readiness(){
  if(!readinessInProgress)readinessInProgress=observeReadiness().finally(()=>{readinessInProgress=undefined})
  return readinessInProgress
}
const server=http.createServer(async(req,res)=>{
  res.setHeader('X-Content-Type-Options','nosniff')
  res.setHeader('X-Frame-Options','DENY')
  res.setHeader('Cross-Origin-Resource-Policy','same-origin')
  res.setHeader('Referrer-Policy','no-referrer')
  res.setHeader('Cache-Control','no-store')
  res.setHeader('Content-Security-Policy',`default-src 'self'; connect-src 'self' ws://127.0.0.1:${port} ws://localhost:${port}; script-src 'self' 'unsafe-inline' 'unsafe-eval'; worker-src 'self' blob:; style-src 'self' 'unsafe-inline'; font-src 'self' data:; img-src 'self' data: blob:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'; object-src 'none'`)
  const fail=(status,error)=>res.writeHead(status,{'Content-Type':'application/json'}).end(JSON.stringify({ok:false,error}))
  if(!hosts.has(req.headers.host)||req.headers['sec-fetch-site']==='cross-site') return fail(403,'Forbidden')
  if((req.url||'').startsWith('/leviathan-api/'))return await leviathanApi(req,res,permitted)
  if((req.url||'').startsWith('/aeternum-api/'))return await aeternumApi(req,res,permitted)
  if(req.method==='GET' && req.url==='/healthz')return res.writeHead(200,{'Content-Type':'application/json'}).end('{"ok":true}')
  if(req.method==='GET' && req.url==='/readyz'){
    try {
      const result=await readiness()
      res.writeHead(result.ready?200:503,{'Content-Type':'application/json'}).end(JSON.stringify(result))
    } catch {fail(503,'Readiness check failed')}
    return
  }
  if(req.method==='POST'&&req.url==='/command'){
    if(!permitted(req)||req.headers['content-type']!=='application/json'||req.headers['x-titan']!=='console')return fail(403,'Same-origin requests only.')
    let data=''
    req.setEncoding('utf8')
    try{
      for await(const chunk of req){data+=chunk;if(data.length>100000)return fail(413,'Request too large')}
      const parsed=JSON.parse(data)
      const result=await execute(parsed,ports,token)
      res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify(result))
    }catch(error){fail(400,error instanceof SyntaxError?'Invalid JSON':error.message)}
    return
  }
  if(req.method!=='GET'&&req.method!=='HEAD') return fail(405,'Method not allowed')
  const uri=req.url.split('?')[0]
  const file=uri==='/'?'index.html':uri.slice(1)
  if(!uri.startsWith('/')||!/^[-A-Za-z0-9_./]+$/.test(file)||file.includes('..')||file.includes('//'))return fail(404,'Not found')
  const asset=file.startsWith('vs/')?path.join(monaco,file.slice(3)):path.join(out,file)
  const ext=path.extname(asset)
  try {
    if(!Object.hasOwn(mime,ext)||!(await stat(asset)).isFile()) return fail(404,'Not found')
    res.setHeader('Content-Type',mime[ext])
    if(file.startsWith('_next/static/')||file.startsWith('vs/'))res.setHeader('Cache-Control','private,max-age=3600')
    if(req.method==='HEAD')return res.end()
    createReadStream(asset).on('error',()=>res.destroy()).pipe(res)
  } catch {fail(404,'Not found')}
})
const ws=new WebSocketServer({noServer:true,maxPayload:1024})
server.on('upgrade',(req,socket,head)=>{
  if(!permitted(req)||req.url!=='/stream')return socket.destroy()
  ws.handleUpgrade(req,socket,head,client=>{client.on('error',()=>client.terminate());client.on('message',()=>client.close());void broadcast().catch(error => console.error('Snapshot error:',error.message))})
})
let busy=false
async function broadcast(){
  if(!ws.clients.size||busy)return
  busy=true
  try {
    const data=JSON.stringify(await currentSnapshot())
    for(const c of ws.clients)if(c.readyState===WebSocket.OPEN&&c.bufferedAmount<1024*1024)c.send(data)
  } finally {busy=false}
}
setInterval(() => { void broadcast().catch(error => console.error('Snapshot error:',error.message)) },1500).unref()
if(process.env.TITAN_CONSOLE_LOCAL_STOP==='1'){
  const stop=path.resolve(root,'..','.titan-local','stop-console')
  let stopping=false
  setInterval(async ()=>{
    if(stopping || !existsSync(stop)) return
    stopping=true
    for(const c of ws.clients)c.terminate()
    server.close()
    server.closeAllConnections()
    await unlink(stop).catch(()=>{})
  },500).unref()
}
server.listen(port,'127.0.0.1',()=>console.log('TITAN console at http://127.0.0.1:'+port))
