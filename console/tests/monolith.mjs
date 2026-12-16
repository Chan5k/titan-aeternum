import {chromium} from 'playwright'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import path from 'node:path'

const dir=path.resolve('../evidence/phase3-console/after')
const url='http://127.0.0.1:3094/'
const widths=[[1920,1080],[2560,1440],[3840,2160],[1440,900],[1024,768],[390,844]]
const report={url,started:new Date().toISOString(),screen:[],events:[],warnings:[]}
const browser=await chromium.launch({headless:true,executablePath:chromium.executablePath()})
report.browser=browser.version()
try{
 const page=await browser.newPage({viewport:{width:1920,height:1080}})
 await fs.mkdir(dir,{recursive:true})
 page.setDefaultTimeout(12500)
 page.on('pageerror',e=>report.warnings.push(e.message))
 page.on('console',m=>{if(m.type()==='error') report.warnings.push(m.text())})
 page.on('response',r=>{if(r.status()>=400)report.warnings.push(r.url()+' '+r.status())})
 const btn=name=>page.getByRole('button',{name,exact:true})
 const click=name=>btn(name).click()
 const key=k=>page.keyboard.press(k)
 const nav=view=>page.locator('nav a[href="#'+view+'"]').click()
 const snap=async(name,width=1920,height=1080)=>{
  await page.setViewportSize({width,height})
  await page.waitForTimeout(300)
  await page.screenshot({path:path.join(dir,name+'.png'),animations:'disabled'})
  const size=await page.evaluate(()=>{
    const x=document.querySelector('.content')
    return {width:innerWidth,height:innerHeight,documentWidth:document.documentElement.scrollWidth,
      contentWidth:x.clientWidth,scrollWidth:x.scrollWidth,contentHeight:x.clientHeight,scrollHeight:x.scrollHeight}
  })
  report.screen.push({name,...size})
  assert.equal(size.width,size.documentWidth,'Body overflow '+name)
  assert.ok(size.scrollWidth<=size.contentWidth+1,'Workspace overflow '+name)
 }
 const timed=async(label,action)=>{
   const start=await page.evaluate(()=>performance.now())
   await action()
   const end=await page.evaluate(()=>new Promise(res=>requestAnimationFrame(()=>requestAnimationFrame(()=>res(performance.now())))))
   report.events.push({label,ms:Math.round((end-start)*10)/10})
 }
 const clean=await page.goto(url)
 assert.equal(clean.status(),200)
 await page.locator('.topology .node.leader').waitFor()
 report.navigation=await page.evaluate(()=>({leaderObservedMs:performance.now(),domReadyMs:performance.getEntriesByType('navigation')[0].domContentLoadedEventEnd,heap:performance.memory?.usedJSHeapSize}))
 assert.equal(await page.locator('.topology .node').count(),5)
 await page.waitForTimeout(3500)
 for(const [w,h] of widths)await snap('cluster-'+w,w,h)
 await page.setViewportSize({width:1920,height:1080})
 await click('Zoom in')
 await page.getByText('120% · Lag in entries').waitFor()
 await click('Reset viewport')
 await page.getByLabel('Filter links').selectOption('all')
 assert.equal(await page.locator('line.peer, line.replication').count(),10)
 await click('Toggle node inspector')
 await page.locator('.node-detail').waitFor({state:'detached'})
 await page.locator('.node.follower').first().click()
 await page.locator('.node-detail').waitFor()
 await click('Resources')
 await snap('cluster-detail')
 await click('Switch theme')
 await snap('light')
 await click('Toggle density')
 await page.reload()
 await page.locator('.light .topology').waitFor()
 assert.equal(await page.locator('.compact').count(),0)
 await click('Switch theme')
 await click('Toggle density')
 await key('Control+b')
 await page.locator('.rail').waitFor()
 await key('Control+b')
 await key('Control+j')
 await page.getByLabel('Filter events').fill('leader')
 await click('Close events')
 await timed('open command palette',async()=>{await key('Control+k');await page.locator('.palette').waitFor()})
 await page.getByRole('combobox',{name:'Find a command'}).fill('SQL workspace')
 await snap('palette')
 await timed('SQL workspace to ready Monaco',async()=>{await key('Enter');await page.locator('.monaco-editor').first().waitFor()})
 await page.getByLabel('Execution path').selectOption('query')
 await page.locator('.monaco-editor .view-lines').first().click()
 await key('Control+a');await page.keyboard.insertText('SELECT 4;\nSELECT 23;')
 await key('End');await key('Shift+Home')
 await timed('quorum SELECT response + render',async()=>{
   await key('Control+Enter')
   await page.locator('.results .summary').waitFor()
 })
 assert.equal((await page.locator('.results td').first().textContent()).trim(),'23')
 assert.match(await page.locator('.summary').innerText(),/quorum read/)
 await page.getByLabel('Select row 1').check()
 for(const fmt of ['JSON','CSV']){
  const download=page.waitForEvent('download')
  await click(fmt)
  const content=await fs.readFile(await (await download).path(),'utf8')
  if(fmt==='JSON')assert.deepEqual(JSON.parse(content).rows,[[23]])
  else assert.match(content,/"23"/)
 }
 await page.getByLabel('Filter results').fill('not found')
 await page.getByText('No matching rows').waitFor()
 await click('Save query')
 await click('New query')
 assert.equal(await page.locator('.query-tab').count(),2)
 await page.reload()
 await page.locator('.query-tab').first().waitFor()
 assert.equal(await page.locator('.query-tab').count(),2)
 await click('Close query 2')
 await page.getByLabel('Execution path').selectOption('sql')
 await click('Begin')
 await click('Rollback')
 await page.getByText('Autocommit').waitFor()
 await page.locator('.catalog summary').first().click()
 await page.locator('.catalog button').first().click()
 await page.locator('.editor-panel button.primary').click()
 await page.locator('.results .table-window').waitFor()
 await snap('sql')
 await click('Explain')
 await page.locator('.operator').first().waitFor()
 await snap('plan')
 for(const id of ['storage','transactions','consensus','performance','chaos','replay']){
   await timed('switch to '+id,async()=>{await nav(id);await page.locator('nav a[aria-current="page"][href="#'+id+'"]').waitFor();await page.locator('.content .panel:visible').first().waitFor()})
   if(id==='performance'){
    await page.getByLabel('Metric time range').selectOption('30')
    await page.locator('.chart-area svg').first().hover()
    await page.locator('.chart-area .crosshair').first().waitFor()
    assert.ok(await page.locator('.chart-area .crosshair').count()>=2,'Crosshair positions synchronized across metric panels')
   }
   if(id==='chaos'){await btn('Partition').first().click();await click('Cancel')}
   if(id==='replay'){await click('Generate trace');await click('Next event')}
   await snap(id)
   await snap(id+'-mobile',390,844)
   await page.setViewportSize({width:1920,height:1080})
 }
 await key('Control+m')
 await page.locator('.focus-mode').waitFor()
 await key('Escape')
 await page.locator('.focus-mode').waitFor({state:'detached'})
 await key('Alt+1')
 await page.locator('.topology .node.follower').first().click({button:'right'})
 await page.locator('.context-menu a').first().click()
 await page.locator('nav a[aria-current=page][href="#consensus"]').waitFor()
 report.end=await page.evaluate(()=>({elapsedMs:performance.now(),heap:performance.memory?.usedJSHeapSize}))
 assert.deepEqual(report.warnings,[])
 report.outcome='pass'
 console.log('Verified',report.screen.length,'views; timings include Playwright and two animation frames.',report.events)
}catch(e){
 report.outcome='failed';report.reason=String(e)
 const p=browser.contexts()[0]?.pages()[0]
 if(p){await p.screenshot({path:path.join(dir,'failed.png')});console.log((await p.locator('body').innerText()).slice(0,1200))}
 console.log(report.warnings);throw e
} finally {
 await fs.writeFile(path.join(dir,'checks.json'),JSON.stringify(report,null,2))
 await browser.close()
}
