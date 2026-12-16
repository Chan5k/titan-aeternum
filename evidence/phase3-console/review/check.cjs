"use strict";
const path = require('node:path');
const repo=path.resolve(__dirname,'../../..');
const {chromium}=require(path.join(repo,'console/node_modules/playwright'));
const fs=require('node:fs/promises');
const {createHash}=require('node:crypto');
const name=process.argv[2]||'local';
if(!/^[a-zA-Z0-9][a-zA-Z0-9_-]*$/.test(name))throw new Error('Choose a simple run identifier.');
const output=path.join(__dirname,name);
const base='http://127.0.0.1:3092/';
const report={time:new Date().toISOString(),base,alerts:[],errors:[],actions:[],requests:[]};
async function capture(page,file){
  await page.screenshot({path:path.join(output,file+'.png'),animations:'disabled'});
}
const pause=ms=>new Promise(r=>setTimeout(r,ms));
async function go(){
  await fs.mkdir(output,{recursive:true});
  const browser=await chromium.launch({headless:true,executablePath:chromium.executablePath()});
  try {
    report.browser=browser.version();
    for(const url of ['healthz','readyz']){
      const r=await fetch(base+url,{signal:AbortSignal.timeout(6000)});
      report[url]={status:r.status,...await r.json()};
    }
    const p=await browser.newPage({viewport:{width:1440,height:960},reducedMotion:'reduce'});
    p.setDefaultTimeout(5000);
    p.on('response',x=>{if(x.status()>=400)report.errors.push([x.status(),x.url()])});
    p.on('pageerror',e=>report.errors.push(e.message));
    p.on('console',m=>{if(m.type()==='error') report.errors.push(m.text())});
    p.on('request',req=>{if(req.method()!=='GET')report.requests.push([req.method(),req.url()])});
    const elem=(name)=>p.getByRole('button',{name,exact:true});
    const focus=()=>p.evaluate(()=>{let a=document.activeElement;return {tag:a.tagName,aria:a.getAttribute('aria-label'),name:(a.innerText||'').slice(0,20)}});
    const measure=()=>p.evaluate(()=>{
       let page=document.documentElement;
       return {viewport:[innerWidth,innerHeight],route:location.hash,
       workspace:document.querySelector('.worktab.current a')?.innerText,
       rootOverflow:page.scrollWidth-innerWidth,
       clippedControls:[...document.querySelectorAll('button,a,summary,select')].filter(e=>{
       const b=e.getBoundingClientRect(),c=getComputedStyle(e);
       return b.width && b.height && c.visibility!=='hidden' && (b.right>innerWidth+1||b.left<-1) && !e.closest('[hidden]');
       }).map(e=>[e.getAttribute('aria-label')||e.innerText,e.className]).slice(0,20),
       clippedParents:[...document.querySelectorAll('header,.panel,.stack,.tabline,.content,.query,.topology,.toolbar,.overview-split')].filter(e=>e.clientWidth>0&&e.scrollWidth-e.clientWidth>1).map(e=>[e.className,e.scrollWidth,e.clientWidth,getComputedStyle(e).overflowX]),
       unlabeled:[...document.querySelectorAll('button, input, select')].filter(e=>e.getBoundingClientRect().width&&!e.getAttribute('aria-label')&&!e.getAttribute('aria-labelledby')&&!e.title&&e.checkVisibility()&&!e.textContent?.trim()&&!e.labels?.length).map(e=>[e.tagName,e.className]).slice(0,15),
       status:document.querySelector('footer [role=status]')?.innerText};
    });
    const check=async(label,action)=>{try{const observation=await action();report.actions.push({label,observation});console.log(label,JSON.stringify(observation).slice(0,400))}catch(e){report.alerts.push({label,error:e.message.slice(0,350)});console.log('FAIL',label,e.message.slice(0,150))}};
    const home=await p.goto(base);
    report.indexSha256=createHash('sha256').update(await home.body()).digest('hex');
    await p.locator('.topology .node.leader').waitFor();
    await p.evaluate(()=>document.fonts.ready);
    await pause(500);
    await capture(p,'overview');
    await check('desktop',measure);
    await check('topology+resources',async()=>{
      const card=p.locator('.topology .node').filter({hasText:/Follower/i}).first();
      await card.click();await elem('Resources').click();await pause(180);const route=p.url(),selected=await p.getByLabel('Inspect node',{exact:true}).inputValue();
      const resources=await elem('Resources').getAttribute('aria-pressed');await capture(p,'node');
      await elem('Properties').click();await p.getByLabel('Inspect node',{exact:true}).selectOption('0');
      return {route,selected,resources,nodes:await p.locator('.topology .node').count()};
    });
    await check('palette',async()=>{
      await elem('Command palette').focus();
      await p.keyboard.press('Control+k');
      await p.locator('dialog[open]').waitFor();
      let initiated=await focus();
      await p.keyboard.insertText('consensus');await pause(100);let match=await p.locator('dialog [role=option]').allInnerTexts();
      await capture(p,'keyboard');await p.keyboard.press('Escape');await p.locator('dialog[open]').waitFor({state:'hidden'});await pause(180);return {initiated,match,returned:await focus()};
    });
    await check('Alt+5',async()=>{await p.keyboard.press('Alt+5');await p.waitForURL(/#consensus$/);return measure()});
    await check('keyboardSize',async()=>{
      const bar=p.getByRole('separator',{name:'Navigation width'});await bar.focus();const before=await bar.getAttribute('aria-valuenow');
      await p.keyboard.press('ArrowRight');await pause(100);const after=await bar.getAttribute('aria-valuenow');return {before,after};
    });
    await check('focus+drawer',async()=>{
      await p.keyboard.press('Control+m'); await pause(150);
      await p.setViewportSize({width:390,height:844});await elem('Navigation').click();
      await pause(250);const drawerFocus=await focus();await capture(p,'drawer');await p.keyboard.press('Escape');await pause(120);let ret=await focus();
      if(await elem('Toggle focus mode').getAttribute('aria-pressed')==='true')await p.keyboard.press('Control+m');return {drawerFocus,ret};
    });
    await check('mobileDrawerAfterRotate',async()=>{
      await elem('Navigation').click();await pause(120);await p.setViewportSize({width:1280,height:800});await pause(200);const inert=await p.locator('main').getAttribute('inert');const headerInert=await p.locator('header').getAttribute('inert');await capture(p,'resize');await p.keyboard.press('Escape');return {inert,headerInert};
    });
    await check('mobile 390',async()=>{
      await p.setViewportSize({width:390,height:844});await elem('Navigation').click();
      await p.locator('nav a[href="#cluster"]').click();await p.locator('.topology .node.leader').waitFor();
      await capture(p,'phone');return measure();
    });
    await check('mobile 320',async()=>{
      await p.setViewportSize({width:320,height:680});await pause(200);await capture(p,'narrow');
      return measure();
    });
    await check('mobile SQL',async()=>{
      await elem('Navigation').click();await p.locator('nav a[href="#sql"]').click();
      await p.locator('.monaco-editor').first().waitFor();await pause(450);await capture(p,'mobile-sql');return measure();
    });
    await check('small laptop SQL',async()=>{
      await p.setViewportSize({width:1024,height:700});await pause(300);await capture(p,'laptop-sql');return measure();
    });
    await check('monaco ctrl+k',async()=>{
      await p.locator('.monaco-editor .view-lines').first().click();const before=await focus();await p.keyboard.press('Control+k');await pause(350);
      const current=await focus();await p.keyboard.press('Escape');await pause(350);return {before,current,returned:await focus(),inEditor:await p.evaluate(()=>!!document.activeElement?.closest('.monaco-editor'))};
    });
    await check('all tabs opened',async()=>{
      await p.setViewportSize({width:1024,height:700});
      for(let i=1;i<=8;i++){await p.keyboard.press('Alt+'+i);await pause(200)}
      await pause(500);await capture(p,'many-tabs'); const active=p.locator('.worktab.current a');
      const current=await active.boundingBox(),parent=await p.locator('.tablist[aria-label="Open workspaces"]').boundingBox();
      return {current,parent,...await measure()};
    });
    await check('open table from navigator',async()=>{
      const t=p.locator('.sources summary').filter({hasText:'Tables'});await t.click();await pause(250);
      const z=p.locator('.sources a[href^="#sql/table/"]');
      const tables=await z.allInnerTexts();
      if(tables.length){await z.first().click();await pause(650);await capture(p,'open-table');return {tables,route:p.url(),...await measure()}}
      return {tables};
    });
    await check('medium tablet SQL',async()=>{
      await p.setViewportSize({width:768,height:900});await pause(300);await capture(p,'tablet-sql');return measure();
    });
    await check('disconnected behavior',async()=>{
      const context=p.context();await context.setOffline(true);
      try{await p.waitForSelector('div.warning[role=alert]',{timeout:8000});let text=await p.locator('div.warning[role=alert]').first().innerText();await capture(p,'disconnect');return {text,runDisabled:await p.locator('.editor-panel button.primary').isDisabled()};}
      finally{await context.setOffline(false)}
    });
    await check('websocket recovered',async()=>{await p.locator('footer [role=status]').filter({hasText:'Connected'}).waitFor({timeout:8000});return measure()});
    report.finalURL=p.url();
    const seen=Object.fromEntries(report.actions.map(x=>[x.label,x.observation]));
    const drawer=seen['mobileDrawerAfterRotate'],tabs=seen['all tabs opened'],top=seen['topology+resources'];
    report.checks={
      readiness:report.healthz.status===200&&report.readyz.status===200,
      topology: !!top&&top.nodes===5&&top.selected!=='0'&&top.route.endsWith('/node/'+top.selected)&&top.resources==='true',
      paletteSearch: seen.palette?.initiated.aria==='Find a command'&&seen.palette.match.some(x=>x.includes('Consensus')),
      paletteReturn: seen.palette?.returned.aria==='Command palette',
      shortcut: seen['Alt+5']?.route==='#consensus',
      splitter: Number(seen.keyboardSize?.after)>Number(seen.keyboardSize?.before),
      mobileFocus:seen['focus+drawer']?.drawerFocus.aria==='Close menu'&&seen['focus+drawer'].ret.aria==='Navigation',
      resizeRelease:!!drawer&&drawer.inert===null&&drawer.headerInert===null,
      editorFocus:seen['monaco ctrl+k']?.inEditor===true&&seen['monaco ctrl+k']?.current.aria==='Find a command',
      activeTab: !!tabs?.current&&!!tabs?.parent&&tabs.current.x>=tabs.parent.x-1&&tabs.current.x+tabs.current.width<=tabs.parent.x+tabs.parent.width+1,
      tableOpened:seen['open table from navigator']?.route?.startsWith('#sql/table/')===true,
      overviewAndSQL:['desktop','mobile 320','mobile 390','mobile SQL','small laptop SQL','medium tablet SQL'].every(label=>seen[label]?.rootOverflow===0),
      visibleControlNames:report.actions.every(x=>!x.observation?.unlabeled?.length),
      offline:seen['disconnected behavior']?.runDisabled===true&&/connection lost/i.test(seen['disconnected behavior'].text),
      recovered:seen['websocket recovered']?.status==='Connected',
      noFailures:!report.alerts.length&&!report.errors.length&&!report.requests.length
    };
    console.log(report.checks);if(!Object.values(report.checks).every(Boolean))process.exitCode=1;
  }finally{await browser.close();await fs.writeFile(path.join(output,'observations.json'),JSON.stringify(report,null,2)+'\n');console.log('alerts',report.alerts.length,'errors',report.errors.length,'non-GET',report.requests)}
}
go().catch(err=>{console.error(err);process.exitCode=1;});
