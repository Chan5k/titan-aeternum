// From console/: node tests/leviathan.mjs. Requires the complete local release.
// Sends SELECT 1 using the no-receipt quorum path only. Leaves one unique key
// in the unrelated record sandbox. Runs the three disposable native lab jobs.
import assert from 'node:assert/strict'
import {createHash, randomUUID} from 'node:crypto'
import {mkdir, readFile, writeFile} from 'node:fs/promises'
import path from 'node:path'
import {chromium} from 'playwright'

const base = new URL(process.env.TITAN_CONSOLE_URL || 'http://127.0.0.1:3094/')
assert.match(base.href, /^http:\/\/(?:127\.0\.0\.1|localhost):[0-9]+\/$/, 'Local console only')
const api = base.href + 'leviathan-api/'
const root = path.resolve(import.meta.dirname, '../..')
const output = path.join(root, 'evidence', 'phase5-legacy-browser-regression')
const read = async file => (await readFile(path.join(root, file), 'utf8')).replace(/^\uFEFF/, '')
const lines = text => text.trim().split(/\r?\n/).map(line => JSON.parse(line))
const sha = text => createHash('sha256').update(text).digest('hex')
const key = 'qa-' + randomUUID()
const value = 'Record \u2192 lab \u00b7 \u2713 ' + randomUUID()
const sources = {
  storage: 'docs/phase4-storage.md',
  compatibility: 'docs/phase4-compatibility.md',
  migration: 'evidence/phase4-migrate-live.json',
  tenants: 'docs/phase4-tenants.md',
  qualification: 'docs/phase4-results.md',
}
const results = {
  started: new Date().toISOString(), url: base.href + '#leviathan',
  routes: [], reports: {}, jobs: {}, records: [], layouts: {}, errors: [],
}
const button = (page, name) => page.getByRole('button', {name, exact:true})
const active = (p,id) => p.locator('nav a[aria-current="page"][href="#' + id + '"]').waitFor({state:'attached'})
const select = async (p,id) => {
  await p.locator('nav a[href="#' + id + '"]').click()
  await active(p,id)
  assert.equal(new URL(p.url()).hash, '#' + id)
  await p.locator('.tablist a[aria-current="page"][href="#' + id + '"]').waitFor()
}

async function observe(p, url, action, status = 200) {
  const [response] = await Promise.all([
    p.waitForResponse(url), action(),
  ])
  assert.equal(response.status(), status, url)
  const data = await response.json()
  assert.equal(data.ok, true, data.error)
  return data
}

async function rendered(p, label, expected) {
  const selector = 'pre[aria-label="' + label + '"]'
  await p.locator(selector).waitFor()
  await p.waitForFunction(([selector, expected]) => {
    const text = document.querySelector(selector)?.textContent
    return text?.trim().replace(/\r\n/g,'\n') === expected.trim().replace(/\r\n/g,'\n')
  }, [selector, expected])
}

async function fresh(browser, viewport, touch = false) {
  const p = await browser.newPage({viewport, isMobile:touch, hasTouch:touch})
  p.setDefaultTimeout(20000)
  p.on('pageerror', e => results.errors.push(e.message))
  p.on('console', m => { if(m.type() === 'error') results.errors.push(m.text()) })
  p.on('response', r => { if(r.status() >= 400) results.errors.push(r.status() + ' ' + r.url()) })
  await p.route(base.href + 'command', route => {
    const req = route.request().postDataJSON()
    if(req?.type === 'query' && req.sql === 'SELECT 1;') return route.continue()
    results.errors.push('Unexpected SQL cluster command blocked')
    return route.abort()
  })
  return p
}

async function capture(p, name) {
  await p.evaluate(() => document.fonts.ready)
  const layout = await p.evaluate(() => {
    const el = document.querySelector('main .content')
    return {width:innerWidth, height:innerHeight,
      pageOverflow:document.documentElement.scrollWidth - innerWidth,
      contentOverflow:el.scrollWidth - el.clientWidth}
  })
  results.layouts[name] = layout
  await p.screenshot({path:path.join(output, name + '.png'), animations:'disabled'})
  assert.ok(layout.pageOverflow <= 1 && layout.contentOverflow <= 1, name + ' overflow ' + JSON.stringify(layout))
}

async function checkReports(p, data) {
  assert.equal(data.record_available, true)
  assert.deepEqual(data.reports.map(r => r.id).sort(), Object.keys(sources).sort())
  assert.deepEqual(data.jobs.map(j => j.id).sort(), ['benchmark','migration','qualification'])
  const rawScale = lines(await read('evidence/phase4-record-wsl.jsonl')).filter(row => row.rows)
  const summary = data.summary
  assert.ok(rawScale.length > 0)
  assert.deepEqual(summary.records, rawScale.map(row => ({
    records:row.verified_rows_after_reopen, wal_bytes_per_mutation:row.wal_bytes_added / row.mutations,
    p50_ms:row.mutation_p50_us / 1000, p99_ms:row.mutation_p99_us / 1000,
  })))
  assert.equal(summary.migrated_rows, JSON.parse(await read(sources.migration)).verified_rows)
  assert.equal(summary.qualification_passed, lines(await read('evidence/phase4-qualification-final.jsonl')).at(-1).passed)
  assert.equal(summary.tenant_history_count, Object.keys(JSON.parse(await read('evidence/phase4-tenants.json')).history).length)
  const failed = lines(await read('evidence/phase4-pgclients.jsonl')).filter(r => r.check === 'driver' && r.outcome === 'failed')
  assert.ok(failed.length > 0)
  for(const driver of failed) {
    const entry = summary.clients.find(c => c.name === driver.name)
    assert.match(entry?.status, /unsupported|failed/i)
  }
  results.overview = summary
  await p.locator('[data-report][aria-selected="true"]').waitFor()
  const initial = await p.locator('[data-report][aria-selected="true"]').getAttribute('data-report')
  await rendered(p, 'Report text', await read(sources[initial]))
  const number = n => n.toLocaleString('en-US')
  const expectedMetrics = [Math.max(...summary.records.map(r=>r.records)),summary.migrated_rows,
    summary.tenant_history_count,summary.qualification_passed].map(number)
  assert.deepEqual(await p.locator('.lv .metric-value').allTextContents(),expectedMetrics)
  await capture(p, 'desktop')
  // Revisit even the initial tab, checking fresh HTTP text and DOM against the files.
  for(const id of [...Object.keys(sources).filter(id => id !== initial), initial]) {
    const tab = p.locator('[role="tab"][data-report="' + id + '"]')
    const report = await observe(p, api + 'report?id=' + id, () => tab.click())
    const expected = await read(sources[id])
    assert.equal(report.text, expected, sources[id])
    await rendered(p, 'Report text', expected)
    assert.equal(await tab.getAttribute('aria-selected'), 'true')
    if(id === 'compatibility') {
      for(const driver of failed) {
        const row = p.locator('.lv-drivers > div').filter({has:p.getByText(driver.name,{exact:true})})
        assert.match(await row.innerText(), /unsupported|failed/i)
      }
    }
    if(id === 'storage') {
      const ms = n => n.toLocaleString('en-US',{minimumFractionDigits:3, maximumFractionDigits:3})
      const cells = await p.locator('.lv-storage tbody td').allTextContents()
      assert.deepEqual(cells,summary.records.flatMap(row=>[number(row.records),number(row.wal_bytes_per_mutation)+' B',ms(row.p50_ms),ms(row.p99_ms)]))
    }
    results.reports[id] = {file:sources[id], sha256:sha(expected)}
  }
  await observe(p,api+'report?id='+initial,()=>button(p,'Refresh lab and reports').click())
  await rendered(p,'Report text',await read(sources[initial]))
  console.log('Verified source-backed overview and five exact report texts, including refresh')
}

async function records(p, op, expectedValue) {
  const body = op === 'stats' ? {op} : op === 'put' ? {op,key,value} : {op,key}
  if(op !== 'stats') await p.getByLabel('Record key',{exact:true}).fill(key)
  if(op === 'put') await p.getByLabel('Record value',{exact:true}).fill(value)
  const [response] = await Promise.all([
    p.waitForResponse(r => r.url() === api + 'record' && r.request().postDataJSON().op === op),
    button(p, op[0].toUpperCase()+op.slice(1)).click(),
  ])
  assert.deepEqual(response.request().postDataJSON(), body)
  const {result,ok,error} = await response.json()
  assert.equal(ok, true, error)
  assert.ok(Number.isInteger(result.sequence) && Number.isInteger(result.records))
  if(op !== 'stats') {
    assert.equal(result.key, key)
    assert.equal(result.exists, expectedValue !== null)
    assert.equal(result.value, expectedValue)
  }
  await rendered(p,'Record result',JSON.stringify(result,null,2))
  results.records.push({op, viewport:p.viewportSize().width, result})
  return result
}

// Recompute the signed-key migration witness directly from the documented fixture.
// This is independent of the Python checker and the server's bundled witness.
function witness() {
  const digest = createHash('sha256')
  for(let n=-512; n<=512; ++n) {
    const row = Buffer.from(JSON.stringify([n, n%7 ? 'item-'+n : null, n%2 === 0, n*29]))
    const head = Buffer.alloc(16)
    head.writeBigUInt64BE((1n<<63n) + BigInt(n))
    head.writeBigUInt64BE(BigInt(row.length),8)
    digest.update(head).update(row)
  }
  return digest.digest('hex')
}

async function runJob(p,preset) {
  const run = p.locator('button[data-job="' + preset + '"]')
  const {job} = await observe(p,api+'jobs',()=>run.click(),202)
  assert.equal(job.preset,preset)
  assert.match(job.id,/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/)
  assert.equal(job.state,'running')
  const url = api+'job?id='+job.id
  let polls=0
  await p.locator('[data-job-state="running"]').waitFor()
  assert.equal(await p.locator('button[data-job]:disabled').count(),3)
  if(preset === 'qualification') {
    // The pending UUID should survive a refresh, without starting a second job.
    await p.reload()
    await active(p,'leviathan')
    await p.locator('[data-job-state="running"]').waitFor()
    results.resumedQualification = job.id
  }
  const response = await p.waitForResponse(async response => {
    if(response.url() !== url) return false
    polls++
    if(!response.ok()) return true
    return (await response.json()).job.state !== 'running'
  },{timeout:380000})
  assert.equal(response.status(),200)
  const {job:end} = await response.json()
  assert.equal(end.id,job.id)
  assert.equal(end.preset,preset)
  assert.equal(end.state,'completed',end.output)
  assert.equal(end.started_at,job.started_at)
  assert.ok(Date.parse(end.finished_at) > Date.parse(job.started_at))
  await p.locator('[data-job-state="completed"]').waitFor()
  await rendered(p,'Job output',end.output)
  const evidence = {id:job.id, state:end.state, started:job.started_at, finished:end.finished_at, polls, output:end.output}
  if(preset === 'migration') {
    const migrated=JSON.parse(end.output)
    assert.equal(migrated.verified_rows,1025)
    assert.equal(migrated.witness_sha256,witness())
    assert.equal(migrated.then_rejected_existing_destination,true)
    evidence.independentWitness = witness()
  } else if(preset === 'benchmark') {
    const benchmark = lines(end.output).at(-1)
    assert.equal(benchmark.rows,10000)
    assert.equal(benchmark.verified_rows_after_reopen,benchmark.rows)
    assert.ok(benchmark.mutation_p99_us >= benchmark.mutation_p50_us && benchmark.mutation_p50_us > 0)
  } else {
    const journal = await read('.titan-local/browser-runs/' + job.id + '.jsonl')
    const entries = lines(journal), checks = entries.filter(row => row.kind === 'test')
    assert.equal(checks.length,5)
    assert.equal(entries.at(-1).passed,checks.length)
    for(const check of checks) {
      assert.equal(check.status_code,0)
      assert.ok(end.output.includes('Verified '+check.name),check.name)
    }
    evidence.journalSHA256 = sha(journal)
    evidence.checks = checks.map(({name,status_code,seconds}) => ({name,status_code,seconds}))
  }
  results.jobs[preset] = evidence
  console.log('Verified native ' + preset,job.id,polls + ' status requests')
}

async function routes(p) {
  for(const [id,selector] of Object.entries({
    cluster:'.topology .node.leader', sql:'.monaco-editor', storage:'.branch',
    transactions:'h2:text-is("Transaction history")', consensus:'h2:text-is("Log entries")',
    performance:'.chart-area', chaos:'.links', replay:'button:text-is("Generate trace")',
    leviathan:'[data-job="migration"]',
  })) {
    await select(p,id)
    await p.locator('main .content '+selector).first().waitFor()
    if(id==='cluster') assert.equal(await p.locator('.topology .node.follower').count(),4)
    if(id==='sql') {
      await p.selectOption('select[aria-label="Execution path"]','query')
      await p.locator('.monaco-editor .view-lines').first().click()
      await p.keyboard.press('Control+a')
      await p.keyboard.insertText('SELECT 1;')
      const reply=await observe(p,base.href+'command',()=>p.keyboard.press('Control+Enter'))
      assert.equal(reply.read_path,'quorum')
      const cell=p.locator('.results td').first()
      await cell.waitFor()
      assert.equal((await cell.textContent()).trim(),'1')
      results.sql={path:reply.read_path,value:reply.result.rows[0][0]}
    }
    results.routes.push(id)
  }
  await p.keyboard.press('Alt+1')
  await active(p,'cluster')
  await p.keyboard.press('Alt+9')
  await active(p,'leviathan')
  await p.keyboard.press('Alt+1')
  await active(p,'cluster')
  await p.keyboard.press('Control+k')
  await p.getByLabel('Find a command').fill('Leviathan')
  await p.keyboard.press('Enter')
  await active(p,'leviathan')
  await p.locator('button[data-job="migration"]').waitFor()
  console.log('Verified all legacy workspaces, quorum SQL, sidebar and command palette')
}

await mkdir(output,{recursive:true})
const browser = await chromium.launch({headless:true,executablePath:chromium.executablePath()})
results.browser = browser.version()
let current
try {
  const desktop = current = await fresh(browser,{width:1536,height:1000})
  const data = await observe(desktop,api+'overview',()=>desktop.goto(results.url))
  await active(desktop,'leviathan')
  await desktop.locator('footer [role="status"]:text-is("Connected")').waitFor()
  await checkReports(desktop,data)
  const recordKey = desktop.getByLabel('Record key',{exact:true})
  const recordValue = desktop.getByLabel('Record value',{exact:true})
  assert.ok(await button(desktop,'Get').isDisabled())
  await recordKey.fill('\u00e9'.repeat(49))
  assert.ok(await button(desktop,'Get').isDisabled())
  assert.ok(await button(desktop,'Put').isDisabled())
  await recordKey.fill('\u00e9'.repeat(48))
  assert.ok(await button(desktop,'Get').isEnabled())
  await recordValue.fill('\u00e9'.repeat(2048))
  assert.ok(await button(desktop,'Put').isEnabled())
  await recordValue.fill('\u00e9'.repeat(2049))
  assert.ok(await button(desktop,'Put').isDisabled())
  await recordValue.fill('')
  await recordKey.fill('')
  results.checkedUtf8Limits = true
  const initial = await records(desktop,'stats')
  const miss = await records(desktop,'get',null)
  assert.equal(miss.sequence,initial.sequence)
  const put = await records(desktop,'put',value)
  assert.ok(put.sequence > initial.sequence && put.records > initial.records)
  await desktop.reload()
  await active(desktop,'leviathan')
  assert.equal((await records(desktop,'get',value)).sequence,put.sequence)
  await capture(desktop,'reopened')
  for(const id of ['migration','benchmark','qualification']) await runJob(desktop,id)
  await desktop.locator('pre[aria-label="Job output"]').scrollIntoViewIfNeeded()
  await capture(desktop,'qualification')
  await routes(desktop)
  const mobile = current = await fresh(browser,{width:390,height:844},true)
  await mobile.goto(base.href+'#cluster')
  await mobile.locator('.topology .node.leader').waitFor()
  await button(mobile,'Navigation').click()
  await select(mobile,'leviathan')
  await mobile.locator('pre[aria-label="Report text"]').waitFor()
  assert.equal(await mobile.evaluate(() => innerWidth),390)
  await capture(mobile,'mobile')
  const readback=await records(mobile,'get',value)
  assert.ok(readback.sequence >= put.sequence)
  await mobile.locator('pre[aria-label="Record result"]').scrollIntoViewIfNeeded()
  await capture(mobile,'mobile-record')
  const compat = mobile.locator('button[data-report="compatibility"]')
  await compat.click()
  await rendered(mobile,'Report text',await read(sources.compatibility))
  await capture(mobile,'mobile-report')
  await mobile.setViewportSize({width:320,height:720})
  await capture(mobile,'compact')
  await desktop.setViewportSize({width:820,height:1180})
  await capture(desktop,'tablet')
  assert.deepEqual(results.errors,[])
  results.passed = true
  console.log('Verified record miss, write, reload and independent mobile context; no runtime or HTTP errors')
} catch(error) {
  results.passed = false
  results.failure = error.message
  if(current) await current.screenshot({path:path.join(output,'failure.png'),animations:'disabled'})
  console.error(results.errors)
  throw error
} finally {
  results.finished = new Date().toISOString()
  await browser.close()
  await writeFile(path.join(output,'verification.json'),JSON.stringify(results,null,2)+'\n')
}
