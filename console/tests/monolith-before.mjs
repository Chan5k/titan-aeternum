import {chromium} from 'playwright';
import fs from 'node:fs/promises'
const where='before',port=3090;
const dir='../evidence/phase3-console/'+where;
await fs.mkdir(dir,{recursive:true});
const browser=await chromium.launch({headless:true,executablePath:chromium.executablePath()});
let errors=[];
try {
 let p=await browser.newPage({viewport:{width:1920,height:1080}});
 p.setDefaultTimeout(7500);
 p.on('pageerror',e=>errors.push(String(e)));
 p.on('console',m=>{if(m.type()==='error')errors.push(m.text())});
 await p.goto('http://127.0.0.1:'+port+'/');
 await p.locator('.topology .node').first().waitFor();
 await p.waitForTimeout(3300);
 for(const id of ['cluster','sql','storage','transactions','consensus','performance','chaos','replay']){
  await p.locator('nav a[href="#'+id+'"]').first().click();
  if(id==="sql")await p.locator('.monaco-editor').first().waitFor();
  await p.waitForTimeout(440);
  await p.screenshot({path:dir+'/'+id+'.png',animations:'disabled'});
  console.log(id,await p.evaluate(()=>[innerWidth,document.documentElement.scrollWidth,document.body.scrollHeight]));
 }
 await p.locator('nav a[href="#cluster"]').click();
 for (const [width,height] of [[2560,1440],[3840,2160],[1440,900],[1024,768],[390,844]]){
   await p.setViewportSize({width,height});await p.waitForTimeout(250);await p.screenshot({path:dir+'/cluster-'+width+'.png',animations:'disabled'});
 }
 console.log(errors)
}finally{await browser.close()}
