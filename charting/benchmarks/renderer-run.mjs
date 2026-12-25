import { createServer } from 'node:http';
import { createReadStream } from 'node:fs';
import { stat, writeFile, mkdtemp, readFile, realpath, rm } from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { fileURLToPath } from 'node:url';
import { spawn } from 'node:child_process';
import { performance } from 'node:perf_hooks';

const root=path.dirname(fileURLToPath(import.meta.url));
const chrome=process.env.CHROME_PATH || 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe';
const modes=process.argv.slice(2).length?process.argv.slice(2):['canvas','webgl','webgpu'];
const duration=Number(process.env.RENDER_BENCH_MS || 6500);
const repetitions=Number(process.env.RENDER_BENCH_ROUNDS || 2);
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const server=createServer(async(req,res)=>{
  try {
    const file=path.resolve(root,'.'+decodeURIComponent(new URL(req.url,'http://localhost').pathname));
    if(!file.startsWith(root+path.sep))throw Error('Invalid file');
    const info=await stat(file);
    const types={'.html':'text/html','.mjs':'text/javascript','.json':'application/json','.f64':'application/octet-stream'};
    res.writeHead(200,{'Content-Type':types[path.extname(file)]||'application/octet-stream','Content-Length':info.size});
    createReadStream(file).pipe(res);
  } catch {res.writeHead(404).end();}
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const pageURL='http://127.0.0.1:'+server.address().port+'/renderer.html';
class CDP{
  constructor(url){this.ws=new WebSocket(url);this.seq=0;this.pending=new Map();
    this.ready=new Promise((resolve,reject)=>{this.ws.addEventListener('open',resolve,{once:true});this.ws.addEventListener('error',reject,{once:true});});
    this.ws.addEventListener('message',e=>{const m=JSON.parse(e.data);const pending=this.pending.get(m.id);
      if(pending){this.pending.delete(m.id);m.error?pending.reject(Error(m.error.message)):pending.resolve(m.result);}});
  }
  async call(method,params={}){await this.ready;const id=++this.seq;return new Promise((resolve,reject)=>{
    this.pending.set(id,{resolve,reject});this.ws.send(JSON.stringify({id,method,params}));});}
  async evaluate(expression){const r=await this.call('Runtime.evaluate',{expression,awaitPromise:true,returnByValue:true});
    if(r.exceptionDetails)throw Error(r.exceptionDetails.exception?.description||r.exceptionDetails.text);return r.result.value;}
  close(){this.ws.close();}
}
async function endpoint(port,route){
  for(let attempt=0;attempt<120;attempt++){
    try{const r=await fetch('http://127.0.0.1:'+port+route);if(r.ok)return await r.json();}catch{}
    await sleep(100);
  }
  throw Error('Chrome debugging endpoint unavailable');
}
async function counters(ids) {
  const sampler=spawn(process.env.RENDER_BENCH_PWSH || 'pwsh.exe',['-NoProfile','-ExecutionPolicy','Bypass','-File',
    path.join(root,'renderer-counters.ps1'),'-ProcessIds',ids.join(',')],{windowsHide:true});
  const samples=[];let partial='',errors='';
  sampler.stdout.on('data',chunk=>{partial+=chunk.toString();const lines=partial.split(/\r?\n/);partial=lines.pop();
    for(const line of lines){try{samples.push(JSON.parse(line));}catch{}}});
  sampler.stderr.on('data',chunk=>errors+=chunk.toString());
  sampler.on('error',error=>samples.push({error:error.message}));
  return {samples,stop(){sampler.kill();return errors;}};
}
const med=a=>{const sorted=[...a].sort((x,y)=>x-y);return sorted.length?sorted[Math.floor(sorted.length/2)]:null;};
const mean=a=>a.length?a.reduce((sum,v)=>sum+v,0)/a.length:null;
const output={dataset:JSON.parse(await readFile(path.join(root,'renderer-data','manifest.json'),'utf8')),
  hardware:{cpu:os.cpus()[0].model,logicalCpus:os.cpus().length,ramBytes:os.totalmem()},durationMs:duration,repetitions,results:[]};
for(let mi=0;mi<modes.length;mi++){
  const mode=modes[mi],port=19300+mi;
  const profile=await mkdtemp(path.join(os.tmpdir(),'chart-render-bench-'));
  const child=spawn(chrome,['--headless=new','--enable-gpu','--use-angle=d3d11','--enable-unsafe-webgpu',
    '--disable-background-timer-throttling','--disable-renderer-backgrounding','--disable-backgrounding-occluded-windows',
    '--no-first-run','--no-default-browser-check','--window-size=1440,900','--remote-debugging-port='+port,
    '--user-data-dir='+profile,pageURL],{windowsHide:true,stdio:'ignore'});
  let browser,page,monitor;
  try{
    const version=await endpoint(port,'/json/version');
    browser=new CDP(version.webSocketDebuggerUrl);
    const tabs=await endpoint(port,'/json/list');page=new CDP(tabs.find(t=>t.url===pageURL)?.webSocketDebuggerUrl||tabs[0].webSocketDebuggerUrl);
    await page.call('Emulation.setDeviceMetricsOverride',{width:1440,height:900,deviceScaleFactor:1,mobile:false});
    for(let i=0;i<200&&!await page.evaluate('typeof initialize==="function"');i++)await sleep(50);
    const load=await page.evaluate('initialize('+JSON.stringify(mode)+')');
    const gpu=(await browser.call('SystemInfo.getInfo')).gpu;
    const processes=(await browser.call('SystemInfo.getProcessInfo')).processInfo;
    monitor=await counters(processes.map(p=>p.id));
    for(let waited=0;waited<15000&&!monitor.samples.length;waited+=250)await sleep(250);
    console.log(mode,JSON.stringify({load,gpu:gpu.auxAttributes?.glRenderer,features:gpu.featureStatus}));
    const result={mode,load,gpu,workloads:[]};
    for(const workload of ['single','overview']){
      for(let round=0;round<repetitions;round++){
        await page.evaluate('warmUp('+JSON.stringify(workload)+')');
        const before=(await browser.call('SystemInfo.getProcessInfo')).processInfo;
        const started=Date.now(), t=performance.now();
        const render=await page.evaluate('benchmark('+JSON.stringify(workload)+','+duration+')');
        const wall=(performance.now()-t)/1000,ended=Date.now();
        const after=(await browser.call('SystemInfo.getProcessInfo')).processInfo;
        const initial=new Map(before.map(p=>[p.id,p.cpuTime]));
        const cpuSeconds=after.reduce((sum,p)=>sum+Math.max(0,p.cpuTime-(initial.get(p.id)??p.cpuTime)),0);
        const samples=monitor.samples.filter(s=>s.timestamp>=started&&s.timestamp<=ended&&Number.isFinite(s.gpuBusiestEnginePct));
        const row={workload,round:round+1,...render,cpuCores:cpuSeconds/wall,
          cpuMachinePct:cpuSeconds/wall/os.cpus().length*100,
          gpuBusiestEngineMeanPct:mean(samples.map(s=>s.gpuBusiestEnginePct)),
          gpuBusiestEnginePeakPct:samples.length?Math.max(...samples.map(s=>s.gpuBusiestEnginePct)):null,
          privateRamMedianMiB:samples.length?med(samples.map(s=>s.privateBytes))/1048576:null,
          workingSetMedianMiB:samples.length?med(samples.map(s=>s.workingSetBytes))/1048576:null,
          sampleCount:samples.length,samples};
        result.workloads.push(row);
        console.log(mode,workload,round+1,JSON.stringify({...row,samples:undefined}));
      }
    }
    result.counterErrors=monitor.samples.filter(s=>s.error);
    output.results.push(result);
  }catch(error){output.results.push({mode,error:error.message});console.error(mode,error.message);}
  finally{
    if(monitor)monitor.stop();
    if(page)page.close();
    if(browser){try{await browser.call('Browser.close');}catch{}browser.close();}else child.kill();
    // Each run owns a unique profile. Wait for Chrome to release its files
    // and verify the resolved directory before removing that profile.
    try{
      const resolved=await realpath(profile),tempRoot=await realpath(os.tmpdir());
      if(path.dirname(resolved)===tempRoot&&path.basename(resolved).startsWith('chart-render-bench-')){
        await rm(resolved,{recursive:true,force:true,maxRetries:5,retryDelay:250});
      }
    }catch(error){console.warn('Temporary profile cleanup:',error.message);}
  }
  await writeFile(path.join(root,'renderer-results.json'),JSON.stringify(output,null,2));
}
server.close();
