// Read-only SQL and replay against the actual running five-node TITAN cluster. No data fixtures.
import assert from 'node:assert/strict'
import {chromium} from 'playwright'
import {mkdir} from 'node:fs/promises'
import path from 'node:path'
const output=path.resolve('screenshots')
await mkdir(output,{recursive:true})
const url=process.env.TITAN_CONSOLE_URL || 'http://127.0.0.1:3094'
const sameHeaders={'Content-Type':'application/json','X-Titan':'console',Origin:url}
for(const headers of [{...sameHeaders,Origin:'http://localhost:3000'},{...sameHeaders,'X-Titan':'other'}]){
  assert.equal((await fetch(url+'/command',{method:'POST',headers,body:'{}'})).status,403)
}
assert.equal((await fetch(url+'/.env')).status,404)
const agent=await chromium.launch({headless:true,executablePath:chromium.executablePath()})
const problems=[]
try{
  const page=await agent.newPage({viewport:{width:1440,height:960}})
  page.setDefaultTimeout(12000)
  page.on('pageerror',e=>problems.push('Runtime: '+e.message))
  page.on('console',m=>{if(m.type()==='error')problems.push(m.location().url+' '+m.text())})
  page.on('response',r=>{if(r.status()>=400)problems.push(r.status()+' '+r.url())})
  const press=label=>page.getByRole('button',{name:label,exact:true}).click()
  const capture=async name=>{
    await page.waitForTimeout(330)
    await page.screenshot({path:path.join(output,name+'.png'),animations:'disabled'})
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false,'Horizontal overflow: '+name)
    console.log('Verified '+name)
  }
  await page.goto(url)
  await page.locator('.topology .node.leader').waitFor()
  assert.equal(await page.locator('.topology .node').count(),5)
  await page.locator('.topology .node.follower').first().click()
  await page.locator('.topology .node.follower[aria-pressed=true]').waitFor()
  await page.selectOption('select[aria-label="Inspect node"]','0')
  const localLab=process.env.TITAN_LAB_SMOKE==='1'
  const followers=await page.locator('.topology .node.follower span').allTextContents()
  const [a,b]=followers.map(s=>s.trim())
  if(localLab)assert.ok(a&&b&&a!==b)
  await page.waitForTimeout(1800)
  await capture('cluster')
  for(const id of ['sql','storage','transactions','consensus','performance','chaos','replay']){
    await page.locator('nav a[href="#'+id+'"]').click()
    await page.locator('nav a[aria-current="page"][href="#'+id+'"]').waitFor()
    if(id==='sql'){
      await page.locator('.monaco-editor').first().waitFor()
      await page.locator('.monaco-editor .view-lines').first().click()
      await page.keyboard.press('Control+a');await page.keyboard.insertText('SELECT 1;')
      await page.keyboard.press('Control+Enter')
      await page.locator('.results .summary').waitFor()
      assert.equal((await page.locator('.results td').first().textContent()).trim(),'1')
      await press('History');await page.locator('.history button').first().click()
      await page.locator('.catalog summary').first().click()
      await page.locator('.catalog button').first().click()
      await page.locator('.editor-panel button.primary').click()
      await page.locator('.results .table-window').waitFor()
      await capture('sql')
      await press('Explain')
      await page.locator('.operator').first().waitFor()
      await page.locator('.operator').last().click()
      await page.locator('.operator[aria-pressed=true]').waitFor()
      await capture('sql-plan')
      continue
    }
    if(id==='storage'){
      if(localLab){
       await page.selectOption('select[aria-label="Inspect node"]',String(Number(a.split('-')[1])))
       await press('Write checkpoint')
       await press('Confirm checkpoint')
       await page.getByText('Checkpoint written through',{exact:false}).waitFor({timeout:20000})
       await page.locator('table tbody tr').first().waitFor()
       console.log('Verified checkpoint on '+a)
      }
      await page.locator('.branch').first().waitFor()
    }
    if(id==='transactions'&&localLab)await page.selectOption('select[aria-label="Inspect node"]','0')
    if(id==='chaos'){await page.getByRole('button',{name:'Partition',exact:true}).first().click();await press('Cancel')}
    if(id==='chaos'&&localLab){
       const row=page.locator('.links tbody tr').filter({hasText:a+' ↔ '+b})
       await row.getByText('Open',{exact:true}).waitFor()
       const liveRows=page.locator('.equal .stack table tbody tr')
       for(const name of [a,b])await liveRows.filter({hasText:name}).getByText('follower',{exact:true}).waitFor()
       let healed=false
       try{
         await row.getByRole('button',{name:'Partition'}).click()
         await press('Confirm')
         await row.getByText('Blocked',{exact:true}).waitFor()
         await capture('partition')
         await row.getByRole('button',{name:'Heal'}).click()
         await press('Confirm')
         await row.getByText('Open',{exact:true}).waitFor()
         healed=true
         console.log('Verified partition and heal: '+a+' / '+b)
       } finally {
         if(!healed){
           const r=await fetch(url+'/command',{method:'POST',headers:sameHeaders,body:JSON.stringify({type:'partition',node:Number(a.slice(-2)),peer:Number(b.slice(-2)),blocked:false,confirm:true})})
           assert.equal((await r.json()).ok,true,'Check the two test endpoints immediately: cleanup was not confirmed')
         }
       }
    }
    if(id==='replay'){
      await press('Generate trace')
      await press('Next event')
      await press('Previous event')
      await press('Play')
      await page.waitForTimeout(700)
      await press('Pause')
      assert.ok(Number(await page.locator('input[type=range]').inputValue())>0)
    }
    await capture(id)
  }
  await page.setViewportSize({width:390,height:844})
  await press('Navigation');await page.locator('nav a[href="#cluster"]').click()
  await page.locator('.topology .node.leader').waitFor()
  await capture('mobile')
  assert.deepEqual(problems,[])
} catch(error) {
 const page=agent.contexts()[0]?.pages()[0]
 if(page){await page.screenshot({path:path.join(output,'failure.png')});console.log((await page.locator('body').innerText()).slice(0,1250))}
 console.log(problems.slice(0,12));throw error
} finally {await agent.close()}