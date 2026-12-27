// Measures what a person waits for in the dashboard, in headless Chrome.
//   node dashboard.mjs LABEL URL [LABEL URL ...]
// Works with the current dashboard and the one from commit 551e1b0.
import { spawn } from 'node:child_process';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const chrome=process.env.CHROME_PATH||'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe';
export const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
export const freePort=()=>new Promise(resolve=>{const server=createServer().listen(0,'127.0.0.1',()=>{const {port}=server.address();server.close(()=>resolve(port));});});
const quantile=(values,q)=>[...values].sort((a,b)=>a-b)[Math.floor((values.length-1)*q)];

export class Page {
  static async open(url,{width=1440,height=900}={}){
    const page=new Page();
    page.profile=await mkdtemp(path.join(os.tmpdir(),'dashboard-'));
    page.child=spawn(chrome,['--headless=new','--enable-gpu','--use-angle=d3d11','--no-first-run','--no-default-browser-check',
      '--disable-background-timer-throttling','--disable-renderer-backgrounding',`--window-size=${width},${height}`,
      '--remote-debugging-port=0','--user-data-dir='+page.profile,'about:blank'],{windowsHide:true,stdio:['ignore','ignore','pipe']});
    const address=await new Promise((resolve,reject)=>{let text='';
      page.child.stderr.on('data',chunk=>{text+=chunk;const found=text.match(/ws:\/\/\S+/);if(found)resolve(found[0]);});
      page.child.once('exit',()=>reject(Error('Chrome exited')));});
    await page.attach(new URL(address).host);
    await page.call('Emulation.setDeviceMetricsOverride',{width,height,deviceScaleFactor:1,mobile:false});
    page.started=Date.now();await page.call('Page.navigate',{url});
    return page;
  }
  /** Controls the first page of a browser or Electron app that is running. */
  async attach(host){
    const page=this;
    const tabs=await(await fetch(`http://${host}/json/list`)).json();
    page.socket=new WebSocket(tabs.find(tab=>tab.type==='page').webSocketDebuggerUrl);
    page.pending=new Map();page.id=0;page.problems=[];
    page.socket.onmessage=event=>{
      const message=JSON.parse(event.data),wait=page.pending.get(message.id);
      if(wait){page.pending.delete(message.id);message.error?wait.reject(Error(message.error.message)):wait.resolve(message.result);}
      else if(message.method==='Runtime.exceptionThrown')page.problems.push(message.params.exceptionDetails.exception?.description||message.params.exceptionDetails.text);
      else if(message.method==='Log.entryAdded'&&message.params.entry.level==='error')page.problems.push(message.params.entry.text);
    };
    const closed=()=>{for(const {reject} of page.pending.values())reject(Error('The page closed its connection'));page.pending.clear();};
    await new Promise((resolve,reject)=>{page.socket.onopen=resolve;page.socket.onclose=page.socket.onerror=()=>{closed();reject(Error('Cannot attach to the page'));};});
    for(const domain of ['Runtime','Log','Page'])await page.call(domain+'.enable');
    return page;
  }
  call(method,params={}){const id=++this.id;return new Promise((resolve,reject)=>{
    if(this.socket.readyState!==1){reject(Error('Not connected to the page'));return;}
    this.pending.set(id,{resolve,reject});this.socket.send(JSON.stringify({id,method,params}));});}
  async eval(expression){
    const result=await this.call('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});
    if(result.exceptionDetails)throw Error(result.exceptionDetails.exception?.description||result.exceptionDetails.text);
    return result.result.value;
  }
  async until(expression,timeout=12000){
    const end=Date.now()+timeout;
    while(Date.now()<end){try{const value=await this.eval(expression);if(value)return value;}catch{}await sleep(10);}
    throw Error('Timed out waiting for '+expression+'\n'+this.problems.join('\n'));
  }
  async screenshot(file){await writeFile(file,Buffer.from((await this.call('Page.captureScreenshot',{format:'png'})).data,'base64'));}
  async close(){
    try{await Promise.race([this.call('Browser.close'),sleep(1000)]);}catch{}
    this.child.kill();await sleep(200);
    await rm(this.profile,{recursive:true,force:true,maxRetries:10,retryDelay:200}).catch(()=>{});
  }
}

// Runs inside the page. "Done" means the title shows the instrument, the
// controls accept input, and a frame has been drawn since the action.
const helpers=`(()=>{
  window.pane=()=>workspaces.values().next().value;
  const role=name=>document.querySelector('[data-role="'+name+'"]');
  const frame=()=>new Promise(requestAnimationFrame);
  window.act=async(action,ready)=>{
    const p=pane(),draws=p.renderMetrics.gpuDraws,began=performance.now();action();
    for(;;){await frame();if(p.renderMetrics.gpuDraws>draws&&!role('run').disabled&&!role('chart-symbol').disabled&&ready())return performance.now()-began;
      if(performance.now()-began>15000)throw Error('Action timed out');}
  };
  window.show=symbol=>act(()=>{const s=role('chart-symbol');s.value=symbol;s.dispatchEvent(new Event('change',{bubbles:true}));},()=>role('title').textContent===symbol);
  window.range=days=>act(()=>document.querySelector('[data-days="'+days+'"]').click(),()=>document.querySelector('[data-days="'+days+'"]').classList.contains('active'));
  window.runAll=()=>act(()=>{role('symbol').value='ALL';role('run').click();},()=>pane().result?.instrument_count===100);
  // CPU time to handle a view change and submit its frame.
  window.pan=async(count,frames)=>{
    const p=pane(),n=p.totalRows,times=[],gaps=[];let last=await frame();
    const first=Math.max(0,n-count-3000);p.setViewport(first,count);
    for(let i=0;i<300&&p.renderedStart!==first;i++)await frame();
    p.startTrace();
    for(let i=0;i<frames;i++){p.setViewport(first+(i%50)*Math.max(1,count>>7),count);const now=await frame();gaps.push(now-last);last=now;}
    await frame();
    return {draw:p.stopTrace(),gaps:gaps.slice(1)};
  };
})()`;

async function measure(url){
  const page=await Page.open(url);
  try{
    await page.until(`document.querySelector('#status')?.className.includes('connected')&&workspaces.values().next().value.renderMetrics.gpuDraws>0&&!document.querySelector('[data-role="run"]').disabled`);
    const out={open_ms:Date.now()-page.started};
    await page.eval(helpers);
    await page.eval('runAll()');
    const symbols=['ETHUSDT','BNBUSDT','SOLUSDT','XRPUSDT','DOGEUSDT','ADAUSDT'];
    const first=[],again=[];
    for(const symbol of symbols)first.push(await page.eval(`show('${symbol}')`));
    for(const symbol of symbols)again.push(await page.eval(`show('${symbol}')`));
    out.switch_new_ms=quantile(first,.5);out.switch_back_ms=quantile(again,.5);
    out.range_ms=quantile([await page.eval('range(30)'),await page.eval('range(1)'),await page.eval('range(7)')],.5);
    await page.eval('range(91)');
    for(const count of [220,2000,20000,120000]){
      const {draw,gaps}=await page.eval(`pan(${count},${count>50000?12:count>5000?40:120})`);
      out[`pan_${count}_cpu_ms`]=quantile(draw,.5);out[`pan_${count}_frame_p95_ms`]=quantile(gaps,.95);
    }
    out.heap_mib=(await page.call('Runtime.getHeapUsage')).usedSize/1048576;
    if(page.problems.length)out.problems=page.problems;
    return out;
  }finally{await page.close();}
}

if(process.argv[1]===fileURLToPath(import.meta.url)){
  const targets=[];for(let i=2;i<process.argv.length;i+=2)targets.push([process.argv[i],process.argv[i+1]]);
  const rows={};
  for(let round=0;round<3;round++)for(const [label,url] of round%2?[...targets].reverse():targets){
    const began=Date.now(), row=await measure(url);
    (rows[label]??=[]).push(row);console.log(label,((Date.now()-began)/1000).toFixed(1)+' s',JSON.stringify(row));
  }
  const medians={};
  for(const [label,runs] of Object.entries(rows)){
    medians[label]=Object.fromEntries(Object.keys(runs[0]).filter(key=>key!=='problems').map(key=>[key,+quantile(runs.map(run=>run[key]),.5).toFixed(2)]));
    const problems=runs.flatMap(run=>run.problems||[]);if(problems.length)medians[label].problems=[...new Set(problems)];
  }
  console.table(medians);console.log(JSON.stringify(medians));
  if(targets.length>1)await writeFile(new URL('./dashboard-windows.json',import.meta.url),JSON.stringify({medians,trials:rows},null,2)+'\n');
}
