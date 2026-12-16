// From console/: node tests/aeternum.mjs. Requires the live local Phase V build.
// Writes two immutable corrections to ONE random sandbox key. Does not submit
// SQL, invoke chaos actions, change cluster state, or touch existing keys.
import assert from 'node:assert/strict'
import {randomUUID, createHash} from 'node:crypto'
import {mkdir, readFile, writeFile} from 'node:fs/promises'
import path from 'node:path'
import {chromium} from 'playwright'

const base = new URL(process.env.TITAN_CONSOLE_URL || 'http://127.0.0.1:3094/')
assert.match(base.href, /^http:\/\/(?:127\.0\.0\.1|localhost):[0-9]+\/$/, 'Local console only')
const url = base.href + '#aeternum'
const api = base.href + 'aeternum-api/'
const root = path.resolve(import.meta.dirname, '../..')
const output = path.join(root, 'evidence', 'phase5-browser-review')
const read = async file => (await readFile(path.join(root, file), 'utf8')).replace(/^\uFEFF/, '')
const hash = text => createHash('sha256').update(text).digest('hex')
const key = 'qa-' + randomUUID()
const results = {
  started: new Date().toISOString(), url, key,
  reports: {}, commands: [], routes: [], layouts: {}, errors: [], passed: false,
}
const lab = p => p.getByRole('region', {name:'Aeternum lab'})
const field = (p,name) => lab(p).getByLabel(name,{exact:true})
const action = (p,op) => lab(p).locator('[data-op="' + op + '"]')
const resultFor = (p,op) => lab(p).locator('[data-result="' + op + '"]')
const route = async (p,id) => {
  await p.locator('nav a[aria-current="page"][href="#'+id+'"]').waitFor({state:'attached'})
  await p.locator('.tablist a[aria-current="page"][href="#'+id+'"]').waitFor()
  assert.equal(new URL(p.url()).hash, '#'+id)
  results.routes.push(id)
}
async function inspect(p,name) {
  await p.evaluate(()=>document.fonts.ready)
  const layout = await p.evaluate(()=>{
    const content = document.querySelector('main .content')
    const region = document.querySelector('[aria-label="Aeternum lab"]')
    return {
      width:innerWidth, height:innerHeight,
      pageOverflow:document.documentElement.scrollWidth - innerWidth,
      contentOverflow:content.scrollWidth - content.clientWidth,
      labOverflow:region.scrollWidth - region.clientWidth,
    }
  })
  results.layouts[name] = layout
  await p.screenshot({path:path.join(output,name+'.png'),animations:'disabled'})
  assert.ok(Math.max(layout.pageOverflow,layout.contentOverflow,layout.labOverflow)<=1,
    name+' overflow: '+JSON.stringify(layout))
}

async function newPage(browser,width,height,isMobile=false) {
  const p = await browser.newPage({viewport:{width,height},isMobile,hasTouch:isMobile})
  p.setDefaultTimeout(25000)
  p.on('pageerror', e => results.errors.push(e.message))
  p.on('console', item => { if(item.type()==='error') results.errors.push(item.text()) })
  p.on('response', r => { if(r.status()>=400) results.errors.push(r.status()+' '+r.url()) })
  await p.route('**/*', req => {
    const target = req.request()
    if(target.method() === 'GET' || target.method() === 'HEAD') return req.continue()
    if(target.url()===api+'command' && target.method()==='POST') {
      const body = target.postDataJSON()
      if(['scenario','kernel','status'].includes(body.op) ||
        (['history','query','correct'].includes(body.op) && body.key===key)) return req.continue()
    }
    results.errors.push('Blocked unexpected request '+target.method()+' '+target.url())
    return req.abort()
  })
  return p
}

async function observe(p,predicate,run) {
  const [response] = await Promise.all([p.waitForResponse(predicate),run()])
  const message = await response.json()
  assert.equal(response.status(),200,JSON.stringify(message))
  assert.equal(message.ok,true,message.error)
  return [message,response.request()]
}

async function command(p,body) {
  const {op} = body
  const [reply,request] = await observe(p,
    r=>r.url()===api+'command' && r.request().postDataJSON().op===op,
    ()=>action(p,op).click())
  assert.deepEqual(request.postDataJSON(),body)
  const data = reply.result
  results.commands.push({viewport:p.viewportSize().width,request:body,result:data})
  await renderedResult(p,op,data)
  return data
}

async function writeInterval(p,from,to,value) {
  await field(p,'Temporal key').fill(key)
  await field(p,'Valid from').fill(String(from))
  await field(p,'Valid to').fill(String(to))
  await field(p,'Temporal value').fill(value)
  const approved = await command(p,{op:'correct',key,valid_from:from,valid_to:to,value})
  assert.ok(Number.isSafeInteger(approved.revision) && approved.revision>0)
  assert.deepEqual(approved,{key,revision:approved.revision,valid_from:from,valid_to:to})
  return {revision:approved.revision,valid_from:from,valid_to:to,value}
}

async function lookup(p,valid_at,as_of,expected) {
  await field(p,'Temporal key').fill(key)
  await field(p,'Business time').fill(String(valid_at))
  await field(p,'As of revision').fill(as_of===null ? '' : String(as_of))
  const row = await command(p,{op:'query',key,valid_at,as_of})
  assert.ok(Number.isSafeInteger(row.watermark) && row.watermark>=0 && row.watermark>=row.as_of)
  assert.deepEqual(row,{key,valid_at,as_of:as_of??row.watermark,watermark:row.watermark,entry:expected})
}

async function temporal(p) {
  const initial = await command(p,{op:'status'})
  assert.match(initial.scope,/separate from SQL and Raft/i)
  assert.equal(initial.revision_limit,8192)
  assert.ok(initial.watermark+2<=initial.revision_limit,'Need two fresh revisions in the sandbox')
  await field(p,'Temporal key').fill('\u00e9'.repeat(49))
  assert.ok(await action(p,'query').isDisabled())
  await field(p,'Temporal key').fill('\u00e9'.repeat(48))
  assert.ok(await action(p,'query').isEnabled())
  await field(p,'Temporal value').fill('\u00e9'.repeat(513))
  assert.ok(await action(p,'correct').isDisabled())
  await field(p,'Temporal value').fill('\u00e9'.repeat(512))
  assert.ok(await action(p,'correct').isEnabled())
  await field(p,'Temporal value').fill('pending')
  await field(p,'Business time').fill('1.5')
  assert.ok(await action(p,'query').isDisabled())
  await field(p,'Business time').fill('7')
  await field(p,'As of revision').fill('8193')
  assert.ok(await action(p,'query').isDisabled())
  await lookup(p,5,null,null)
  await field(p,'Valid from').fill('10')
  await field(p,'Valid to').fill('10')
  assert.ok(await action(p,'correct').isDisabled(),'Invalid half-open interval cannot be committed')
  const old = await writeInterval(p,0,20,'prior \u00e9 '+key.slice(-8))
  const now = await writeInterval(p,5,10,'later \u2713 '+key.slice(-8))
  assert.ok(initial.watermark<old.revision && old.revision<now.revision)
  // Expectations deliberately enumerated, not computed from the server's answer.
  for(const sample of [[-1,null,null],[7,0,null],[7,old.revision,old],[7,now.revision,now],
    [0,null,old],[4,null,old],[5,null,now],[9,null,now],[10,null,old],[20,null,null]]) {
    await lookup(p,...sample)
  }
  await p.reload()
  await route(p,'aeternum')
  await lookup(p,7,null,now)
  await lookup(p,7,old.revision,old)
  const history = await command(p,{op:'history',key})
  assert.deepEqual(history.entries,[old,now])
  assert.equal(history.key,key)
  assert.ok(history.watermark>=now.revision)
  await resultFor(p,'history').scrollIntoViewIfNeeded()
  await inspect(p,'history')
  console.log('Verified revision history, transaction visibility, boundaries and reload:',key)
  return {old,now}
}

async function scenario(p) {
  const data = await command(p,{op:'scenario'})
  assert.equal(data.verified_after_reopen,true)
  assert.equal(data.reconstruction_matches,true)
  assert.equal(data.watermark,3)
  const initial = {revision:1,valid_from:0,valid_to:20,value:'100'}
  const corrected = {revision:2,valid_from:5,valid_to:10,value:'125'}
  const backfill = {revision:3,valid_from:0,valid_to:4,value:'110'}
  assert.deepEqual(data.checks,[
    [7,1,initial],[7,2,corrected],[1,2,initial],[1,3,backfill],[4,3,initial],[20,3,null],
  ].map(([valid_at,as_of,entry])=>({valid_at,as_of,entry})))
  console.log('Verified six native disposable historical reads and reconstruction result')
}

async function scheduler(p) {
  const {report,expected_foreground_sum} = await command(p,{op:'kernel'})
  // Four passes over keys 0..15. Each pass reads the old eight even keys
  // and the latest eight odd keys, each of which was raised by 100.
  const oracle = 4*((15*16)/2 + 8*100)
  assert.equal(expected_foreground_sum,oracle)
  assert.equal(report.foreground_sum,oracle)
  assert.equal(report.foreground_reads,64)
  assert.equal(report.results_match,true)
  assert.equal(report.completed_jobs,3)
  assert.equal(report.cancelled_jobs,1)
  assert.equal(report.expired_jobs,1)
  assert.equal(report.remaining_reserved_bytes,0)
  assert.equal(report.peak_reserved_bytes,8+23*8+8+16+16)
  const work = new Map(), last = new Map(), end = new Map()
  let gap=0, total=0, bytes=0
  for(const [index,turn] of report.trace.entries()) {
    const id=turn.job_id
    assert.ok(!end.has(id),'Terminal job cannot run again')
    assert.ok(turn.work>=0 && turn.work<=turn.granted && turn.granted<=8)
    assert.equal(turn.logical_io_bytes,turn.work*8)
    if(last.has(id)) gap=Math.max(gap,index-last.get(id)-1)
    last.set(id,index)
    if(turn.status!=='yielded') end.set(id,turn.status)
    work.set(turn.trace_id,(work.get(turn.trace_id)??0)+turn.work)
    total+=turn.work
    bytes+=turn.logical_io_bytes
  }
  assert.deepEqual([...work].sort(),[[1,128],[2,128],[3,64],[4,0],[5,0]])
  assert.deepEqual([...end.values()].sort(),['cancelled','complete','complete','complete','expired'])
  assert.equal(total,320)
  assert.equal(bytes,2560)
  assert.equal(total,report.total_work)
  assert.equal(bytes,report.logical_io_bytes)
  assert.equal(gap,report.max_turn_gap)
  assert.ok(gap<=5)
  const table=resultFor(p,'kernel').locator('tbody')
  const rows=await table.locator('tr').evaluateAll(rows=>rows.map(r=>Array.from(r.cells,c=>c.textContent)))
  const expectedRows=report.trace.map((turn,index)=>[
    index+1,turn.job_id,turn.principal,turn.priority,turn.status,turn.work+' / '+turn.granted,
    turn.logical_io_bytes+' B',turn.wall_ns.toLocaleString('en-US'),turn.trace_id,
  ].map(String))
  assert.deepEqual(rows,expectedRows)
  await resultFor(p,'kernel').scrollIntoViewIfNeeded()
  await inspect(p,'kernel')
  results.independentScheduler={oracle,workByTraceId:Object.fromEntries(work),total,bytes,gap}
  console.log('Recomputed scheduler foreground sum and per-dispatch counters',results.independentScheduler)
}

async function renderedResult(p,op,data) {
  const box = resultFor(p,op)
  await box.waitFor()
  await p.waitForFunction(([op,data])=>{
    const report=document.querySelector('[data-result="'+op+'"] details pre')
    if(!report?.textContent)return false
    return JSON.stringify(JSON.parse(report.textContent))===JSON.stringify(data)
  },[op,data])
  const text = await box.innerText()
  if(op==='query' && data.entry===null) assert.match(text,/No value/)
  if(op==='scenario') {
    assert.match(text,/Verified after reopen/)
    assert.match(text,/Reconstruction matched/)
    assert.equal(await box.locator('tbody tr').count(),6)
  }
  if(op==='query' && data.entry!==null) assert.ok(text.includes(data.entry.value),'Visible winner mismatch: '+text)
  if(op==='history') for(const row of data.entries) assert.ok(text.includes(row.value),'Visible history missing: '+row.value)
  if(op==='kernel') {
    assert.match(text,/Results matched/)
    assert.match(text,/wall time, not CPU/i)
    assert.equal(await box.locator('tbody tr').count(), data.report.trace.length)
    assert.match(text,/\b64\b/)
    assert.match(text,/3[ ,.\u00a0\u202f]?680/)
  }
}

const reports = {
  architecture:'docs/phase5-architecture.md', compaction:'docs/phase5-compaction.md',
  temporal:'docs/phase5_temporal.md', kernel:'docs/phase5-kernel.md',
  protocol:'docs/phase5_replicated_points.md', equivalence:'docs/phase5-equivalence.md',
  durability:'docs/phase5_failpoints.md',
}

async function checkReports(p,overview) {
  const relative='.titan-local/titan-phase5-research-linux'
  const nativeSHA=hash(await readFile(path.join(root,relative)))
  assert.equal(nativeSHA,(await read(relative+'.sha256')).trim().split(/\s+/)[0])
  results.nativeSHA256=nativeSHA
  results.auditFiles={}
  for(const file of ['src/phase5_temporal.rs','src/phase5_kernel.rs','examples/phase5_research.rs',
    'console/aeternum.mjs','console/app/aeternum.tsx','console/tests/aeternum.mjs']) {
    results.auditFiles[file]=hash((await read(file)).replace(/\r\n/g,'\n'))
  }
  assert.equal(overview.native_available,true)
  const raw=await read('evidence/phase5-equivalence.json')
  const oracle=JSON.parse(raw)
  for(const key of ['status','cases','comparisons','negative_controls']) {
    assert.equal(overview.equivalence[key],oracle[key],key)
  }
  assert.match(overview.equivalence.scope,/archived bounded/i)
  assert.equal(oracle.counterexamples,0)
  assert.equal(oracle.negative_controls,oracle.fresh_witness_replays)
  assert.deepEqual(overview.reports.map(r=>r.id).sort(),Object.keys(reports).sort())
  results.equivalence = {...overview.equivalence,artifact_sha256:hash(raw)}
  const selected = lab(p).locator('[data-aeternum-report][aria-selected="true"]')
  const first = await selected.getAttribute('data-aeternum-report')
  assert.ok(Object.hasOwn(reports,first))
  const assertText = async expected => p.waitForFunction(expected=>{
    const rendered=document.querySelector('#ae-report pre')?.textContent ?? document.querySelector('#ae-report')?.textContent
    return rendered?.trim().replace(/\r\n/g,'\n') === expected.trim().replace(/\r\n/g,'\n')
  },expected)
  await assertText(await read(reports[first]))
  const visible = await lab(p).innerText()
  assert.match(visible,/Saved evidence, not live telemetry/i)
  assert.match(visible,/separate from replicated SQL/i)
  assert.match(visible,/does not manage the SQL cluster/i)
  for(const [k,suffix] of [['cases','cases'],['comparisons','comparisons'],['negative_controls','negative controls']]) {
    assert.ok(visible.includes(oracle[k].toLocaleString('en-US')+' '+suffix))
  }
  await inspect(p,'desktop')
  for(const id of [...Object.keys(reports).filter(id=>id!==first),first]) {
    const tab=lab(p).locator('[data-aeternum-report="'+id+'"]')
    const [report]=await observe(p,api+'report?id='+id,()=>tab.click())
    const expected=await read(reports[id])
    assert.equal(report.text,expected,reports[id])
    await assertText(expected)
    assert.equal(await tab.getAttribute('aria-selected'),'true')
    results.reports[id]={file:reports[id],text_sha256:hash(expected),tab:await tab.innerText()}
  }
  const firstTab=lab(p).locator('[data-aeternum-report="'+first+'"]')
  await firstTab.focus()
  await observe(p,api+'report?id=durability',()=>p.keyboard.press('End'))
  await assertText(await read(reports.durability))
  await observe(p,api+'report?id='+first,()=>p.keyboard.press('Home'))
  await assertText(await read(reports[first]))
  await observe(p,api+'report?id='+first,()=>p.getByRole('button',{name:'Refresh Aeternum and reports'}).click())
  await assertText(await read(reports[first]))
  console.log('Verified exact report files and finite equivalence summary:',Object.keys(results.reports))
}

async function navigate(p,id) {
  await p.locator('nav a[href="#'+id+'"]').click()
  await route(p,id)
}
async function legacy(p) {
  for(const [id,selector] of Object.entries({
    cluster:'.topology .node.leader',sql:'.monaco-editor',storage:'.branch',
    transactions:'h2:text-is("Transaction history")',consensus:'h2:text-is("Log entries")',
    performance:'.chart-area',chaos:'.links',replay:'button:text-is("Generate trace")',
    leviathan:'[data-job="migration"]',aeternum:'[data-op="status"]',
  })) {
    await navigate(p,id)
    await p.locator('main .content '+selector).first().waitFor()
    if(id==='cluster') assert.equal(await p.locator('.topology .node.follower').count(),4)
  }
  await p.keyboard.press('Alt+9')
  await route(p,'leviathan')
  await p.keyboard.press('Alt+0')
  await route(p,'aeternum')
  await p.keyboard.press('Alt+1')
  await route(p,'cluster')
  await p.keyboard.press('Control+k')
  await p.getByLabel('Find a command').fill('Aeternum')
  await p.keyboard.press('Enter')
  await route(p,'aeternum')
  await action(p,'correct').waitFor()
  console.log('Verified sidebar, keyboard, palette and nine earlier workspaces, without executing SQL')
}

await mkdir(output,{recursive:true})
const browser = await chromium.launch({headless:true,executablePath:chromium.executablePath()})
results.browser=browser.version()
let current
try {
  const p = current = await newPage(browser,1536,1000)
  const [overview] = await observe(p,api+'overview',()=>p.goto(url))
  await route(p,'aeternum')
  await p.locator('footer [role="status"]:text-is("Connected")').waitFor()
  await checkReports(p,overview)
  const {old,now} = await temporal(p)
  await scenario(p)
  await scheduler(p)
  await legacy(p)
  await p.setViewportSize({width:820,height:1180})
  await inspect(p,'tablet')
  const mobile = current = await newPage(browser,390,844,true)
  await mobile.goto(base.href+'#cluster')
  await mobile.locator('.topology .node.leader').waitFor()
  await mobile.getByRole('button',{name:'Navigation',exact:true}).click()
  await navigate(mobile,'aeternum')
  await action(mobile,'query').waitFor()
  assert.equal(await mobile.evaluate(()=>innerWidth),390)
  await inspect(mobile,'mobile')
  await lookup(mobile,5,null,now)
  await lookup(mobile,5,old.revision,old)
  await resultFor(mobile,'query').scrollIntoViewIfNeeded()
  await inspect(mobile,'mobile-query')
  await mobile.setViewportSize({width:320,height:720})
  await resultFor(mobile,'query').scrollIntoViewIfNeeded()
  await inspect(mobile,'compact')
  await resultFor(mobile,'query').locator('details summary').click()
  assert.ok(await resultFor(mobile,'query').locator('details pre').isVisible())
  const reportButton=lab(mobile).locator('[data-aeternum-report="protocol"]')
  const [protocol]=await observe(mobile,api+'report?id=protocol',()=>reportButton.tap())
  assert.equal(protocol.text,await read(reports.protocol))
  await mobile.locator('#ae-report pre').waitFor()
  await mobile.locator('#ae-report pre').scrollIntoViewIfNeeded()
  await inspect(mobile,'compact-report')
  assert.deepEqual(results.errors,[])
  results.passed=true
  console.log('Independent mobile context and compact layouts passed; zero HTTP, console or page errors')
} catch(error) {
  results.failure=error.message
  if(current) await current.screenshot({path:path.join(output,'failure.png'),animations:'disabled'})
  console.error(results.errors)
  throw error
} finally {
  results.finished=new Date().toISOString()
  await browser.close()
  await writeFile(path.join(output,'verification.json'),JSON.stringify(results,null,2)+'\n')
}
