import { spawn } from 'node:child_process';
import { mkdtemp, readFile, writeFile, mkdir, realpath, rm } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';

const root=path.dirname(fileURLToPath(import.meta.url));
const label=process.argv[2]||'webgl';
const electron=label.startsWith('electron');
const local=label.endsWith('-local');
let url=process.env.BACKTEST_URL||'http://127.0.0.1:18765/';
const chrome=process.env.CHROME_PATH||'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe';
const port=19318;
const tempRoot=path.join(root,'renderer-data');
await mkdir(tempRoot,{recursive:true});
const profile=await mkdtemp(path.join(tempRoot,'dashboard-profile-'));
const launchedAt=Date.now();
let localBackend;
if(local&&!electron){
  const {LocalBackend}=createRequire(import.meta.url)('../desktop/backend.cjs');
  localBackend=new LocalBackend({resources:path.join(root,'../desktop/release/Backtest Engine/resources'),
    dataDirectory:path.join(profile,'native')});
  url=await localBackend.start();
}
const child=electron
  ?spawn(path.join(root,'../desktop/release/Backtest Engine/Backtest Engine.exe'),[],
    {windowsHide:true,stdio:'ignore',env:{...process.env,BACKTEST_BENCHMARK_PORT:String(port),BACKTEST_BENCHMARK_DATA:profile}})
  :spawn(chrome,['--headless=new','--enable-gpu','--use-angle=d3d11','--disable-background-timer-throttling',
  '--disable-renderer-backgrounding','--no-first-run','--no-default-browser-check','--window-size=1440,900',
  '--remote-debugging-port='+port,'--user-data-dir='+profile,url],{windowsHide:true,stdio:'ignore'});
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
async function startCounters(ids){
  const sampler=spawn(process.env.RENDER_BENCH_PWSH||'pwsh.exe',['-NoProfile','-File',
    path.join(root,'renderer-counters.ps1'),'-ProcessIds',ids.join(',')],{windowsHide:true});
  const samples=[];let partial='';
  sampler.stdout.on('data',chunk=>{partial+=chunk.toString();const lines=partial.split(/\r?\n/);partial=lines.pop();
    for(const line of lines){try{samples.push(JSON.parse(line));}catch{}}});
  sampler.on('error',error=>samples.push({error:error.message}));
  for(let waited=0;waited<15000&&!samples.length;waited+=250)await sleep(250);
  return {samples,stop(){sampler.kill();}};
}
async function until(fn,timeout=60000){
  const end=Date.now()+timeout;
  while(Date.now()<end){try{const result=await fn();if(result)return result;}catch{}await sleep(100);}
  throw Error('Dashboard condition timed out');
}
class CDP{
  constructor(address){this.ws=new WebSocket(address);this.id=0;this.pending=new Map();
    this.ready=new Promise((resolve,reject)=>{this.ws.addEventListener('open',resolve,{once:true});this.ws.addEventListener('error',reject,{once:true});});
    this.ws.addEventListener('message',e=>{const m=JSON.parse(e.data),p=this.pending.get(m.id);if(p){this.pending.delete(m.id);clearTimeout(p.timer);m.error?p.reject(Error(m.error.message)):p.resolve(m.result);}});
    this.ws.addEventListener('close',()=>{for(const p of this.pending.values()){clearTimeout(p.timer);p.reject(Error('Debugger disconnected'));}this.pending.clear();});
  }
  async call(method,params={}){await this.ready;const id=++this.id;return new Promise((resolve,reject)=>{
    const timer=setTimeout(()=>{this.pending.delete(id);reject(Error(method+" timed out"));},60000);
    this.pending.set(id,{resolve,reject,timer});this.ws.send(JSON.stringify({id,method,params}));
  });}
  async eval(expression){const r=await this.call('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(r.exceptionDetails)throw Error(r.exceptionDetails.exception?.description||r.exceptionDetails.text);return r.result.value;}
}
let browser,page,monitor;
try{
  const v=await until(async()=>await (await fetch('http://127.0.0.1:'+port+'/json/version')).json());
  browser=new CDP(v.webSocketDebuggerUrl);
  const tabs=await until(async()=>{const items=await(await fetch('http://127.0.0.1:'+port+'/json/list')).json();return items.some(t=>t.type==='page')?items:null;});
  page=new CDP(tabs.find(t=>t.url===url)?.webSocketDebuggerUrl||tabs[0].webSocketDebuggerUrl);
  await page.call('Emulation.setDeviceMetricsOverride',{width:1440,height:900,deviceScaleFactor:1,mobile:false});
  await until(()=>page.eval(`document.getElementById("status")?.className.includes("connected")&&!document.querySelector('[data-role="run"]')?.disabled&&workspaceMetrics()[0]?.gpuDraws>0`));
  const startupMs=Date.now()-launchedAt;
  const startup=await page.eval(`performance.getEntriesByType("resource").filter(r=>r.name.includes("/api/")).map(r=>({url:r.name,bytes:r.encodedBodySize,ms:r.duration}))`);
  await page.eval(`window.measureAction=async action=>{
    performance.clearResourceTimings();const started=performance.now();
    const button=document.querySelector('[data-role="run"]');
    await new Promise((resolve,reject)=>{const observer=new MutationObserver(()=>{if(!button.disabled){observer.disconnect();resolve();}});
      observer.observe(button,{attributes:true,attributeFilter:["disabled"]});action();
      setTimeout(()=>{observer.disconnect();reject(Error("Dashboard operation timeout"));},60000);});
    await new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)));
    const requests=performance.getEntriesByType("resource").filter(r=>r.name.includes("/api/chart?")).map(r=>({url:r.name,bytes:r.encodedBodySize,ms:r.duration}));
    return {ms:performance.now()-started,bytes:requests.reduce((s,r)=>s+r.bytes,0),requests,status:document.getElementById("status").textContent};
  }`);
  const all=await page.eval(`measureAction(()=>{const el=document.querySelector('[data-role="symbol"]');el.value="ALL";el.dispatchEvent(new Event("change"));document.querySelector('[data-role="run"]').click()})`);
  const full=await page.eval(`measureAction(()=>document.querySelector('[data-days="91"]').click())`);
  const switched=await page.eval(`measureAction(()=>{const el=document.querySelector('[data-role="chart-symbol"]');el.value="ETHUSDT";el.dispatchEvent(new Event("change"))})`);
  if(!switched.status.includes('connected'))throw Error(JSON.stringify(switched));
  const processes=(await browser.call('SystemInfo.getProcessInfo')).processInfo;
  monitor=await startCounters(processes.map(p=>p.id));
  const cpuBefore=(await browser.call('SystemInfo.getProcessInfo')).processInfo;
  const measuredStart=Date.now();
  const warm=await page.eval(`(async()=>{
    const pane=workspaces.values().next().value,n=pane.totalRows;
    pane.setViewport(n-1500,900);
    await new Promise(r=>setTimeout(r,2500));
    const frames=[];pane.startTrace();
    let first=await new Promise(requestAnimationFrame),prev=first,last=first;
    const before={...pane.renderMetrics};
    performance.clearResourceTimings();
    while(last-first<6500){
      last=await new Promise(requestAnimationFrame);frames.push(last-prev);prev=last;
      const p=(last-first)*Math.PI/1000;
      const visible=Math.round(550+320*Math.sin(p));pane.setViewport(Math.round(n-1000-visible/2+140*Math.cos(p)),visible);
    }
    const samples=pane.stopTrace();
    const q=(a,f)=>a.sort((a,b)=>a-b)[Math.floor((a.length-1)*f)];
    const incremental=before?Object.fromEntries(Object.entries(pane.renderMetrics).map(([key,value])=>[key,value-before[key]])):null;
    return {fps:frames.length/((last-first)/1000),drawMedianMs:q(samples,.5),drawP95Ms:q(samples,.95),
      frameP95Ms:q(frames,.95),drawCalls:samples.length,requests:performance.getEntriesByType("resource").filter(r=>r.name.includes("/api/chart?")).length,incremental};
  })()`);
  const measuredEnd=Date.now();
  const cpuAfter=(await browser.call('SystemInfo.getProcessInfo')).processInfo;
  const initialCPU=new Map(cpuBefore.map(p=>[p.id,p.cpuTime]));
  const cpuSeconds=cpuAfter.reduce((sum,p)=>sum+Math.max(0,p.cpuTime-(initialCPU.get(p.id)??p.cpuTime)),0);
  const samples=monitor.samples.filter(s=>s.timestamp>=measuredStart+2500&&s.timestamp<=measuredEnd&&Number.isFinite(s.gpuBusiestEnginePct));
  const mean=values=>values.length?values.reduce((a,b)=>a+b,0)/values.length:null;
  warm.cpuCores=cpuSeconds/((measuredEnd-measuredStart)/1000);
  warm.gpuBusiestEngineMeanPct=mean(samples.map(s=>s.gpuBusiestEnginePct));
  warm.workingSetMiB=mean(samples.map(s=>s.workingSetBytes/1048576));
  warm.privateMiB=mean(samples.map(s=>s.privateBytes/1048576));
  warm.resourceSamples=samples;
  const paging=await page.eval(`(async()=>{
    const pane=workspaces.values().next().value;
    if(!pane.renderMetrics)return null;
    const frame=()=>new Promise(requestAnimationFrame);
    const before={...pane.renderMetrics};
    const began=performance.now();performance.clearResourceTimings();
    pane.setViewport(10540,220);
    for(let i=0;i<600&&pane.renderedStart!==10540;i++)await frame();
    if(pane.renderedStart!==10540)throw Error("Requested page never rendered");
    const cold={ms:performance.now()-began,requests:pane.renderMetrics.pageRequests-before.pageRequests,
      uploads:pane.renderMetrics.gpuUploads-before.gpuUploads,
      bytes:performance.getEntriesByType("resource").filter(r=>r.name.includes("/api/chart?")).reduce((s,r)=>s+r.encodedBodySize,0)};
    const cachedBefore={...pane.renderMetrics};pane.setViewport(10560,220);await frame();await frame();
    const cached={requests:pane.renderMetrics.pageRequests-cachedBefore.pageRequests,
      uploads:pane.renderMetrics.gpuUploads-cachedBefore.gpuUploads};
    const hoverBefore={...pane.renderMetrics};
    for(let i=0;i<60;i++){pane.setHover(100+i*2,100);await frame();}
    const hoverOnly={gpuDraws:pane.renderMetrics.gpuDraws-hoverBefore.gpuDraws,
      gpuUploads:pane.renderMetrics.gpuUploads-hoverBefore.gpuUploads,
      hoverDraws:pane.renderMetrics.hoverDraws-hoverBefore.hoverDraws};
    return {cold,cached,hoverOnly};
  })()`);
  const state=await page.eval(`({equity:document.querySelector('[data-role="equity-value"]').textContent,compute:document.querySelector('[data-role="compute-time"]').textContent,
     bars:document.querySelector('[data-role="total-bars"]').textContent,title:document.querySelector('[data-role="title"]').textContent,renderer:workspaces.values().next().value.renderer})`);
  if(label!=="canvas"&&(state.renderer!=="WebGL 2"||!paging?.cold.requests||paging.cached.requests||paging.cached.uploads||paging.hoverOnly.gpuDraws)){
    throw Error("Viewport or incremental renderer verification failed: "+JSON.stringify({state,paging}));
  }
  const gpu=(await browser.call('SystemInfo.getInfo')).gpu.auxAttributes?.glRenderer;
  const result={label,gpu,startupMs,startup,all,full,switched,warm,paging,state};
  const output=path.join(root,'dashboard-render-results.json');
  let report={};try{report=JSON.parse(await readFile(output,'utf8'));}catch{}
  report[label]=result;await writeFile(output,JSON.stringify(report,null,2));
  const screenshot=await page.call('Page.captureScreenshot',{format:'png'});
  await writeFile(path.join(tempRoot,'dashboard-'+label+'.png'),Buffer.from(screenshot.data,'base64'));
  console.log(JSON.stringify(result,null,2));
}finally{
  if(monitor)monitor.stop();
  if(page&&electron){try{await Promise.race([page.call('Page.close'),sleep(2000)]);}catch{}}
  if(page)page.ws.close();
  if(browser){try{await Promise.race([browser.call('Browser.close'),sleep(1500)]);}catch{}browser.ws.close();}else child.kill();
  for(let waited=0;waited<3000&&child.exitCode===null&&child.signalCode===null;waited+=100)await sleep(100);
  if(child.exitCode===null&&child.signalCode===null)child.kill();
  if(localBackend)localBackend.stop();
  try{const resolved=await realpath(profile),parent=await realpath(tempRoot);
    if(path.dirname(resolved)===parent&&path.basename(resolved).startsWith('dashboard-profile-'))
      await rm(resolved,{recursive:true,force:true,maxRetries:5,retryDelay:250});
  }catch(error){console.warn('Profile cleanup:',error.message);}
}
