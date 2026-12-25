import { spawn } from 'node:child_process';
import { mkdtemp, mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
const root=path.dirname(fileURLToPath(import.meta.url));
const port=19319;
const profiles=path.join(root,'renderer-data');
await mkdir(profiles,{recursive:true});
const profile=await mkdtemp(path.join(profiles,'mux-ui-'));
const app=spawn(path.join(root,'../desktop/release/Backtest Engine/Backtest Engine.exe'),[],{
  stdio:'ignore',env:{...process.env,BACKTEST_BENCHMARK_PORT:String(port),BACKTEST_BENCHMARK_DATA:profile}
});
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
async function until(fn,timeout=60000){
  const end=Date.now()+timeout;
  while(Date.now()<end){try{const result=await fn();if(result)return result;}catch{}await sleep(100);}
  throw Error('Workspace condition timed out');
}
class CDP{
  constructor(address){this.ws=new WebSocket(address);this.id=0;this.pending=new Map();
    this.ready=new Promise((resolve,reject)=>{this.ws.addEventListener('open',resolve,{once:true});this.ws.addEventListener('error',reject,{once:true});});
    this.ws.addEventListener('message',e=>{const m=JSON.parse(e.data),p=this.pending.get(m.id);if(p){this.pending.delete(m.id);clearTimeout(p.timer);m.error?p.reject(Error(m.error.message)):p.resolve(m.result);}});
  }
  async call(method,params={}){await this.ready;const id=++this.id;return new Promise((resolve,reject)=>{
    const timer=setTimeout(()=>{this.pending.delete(id);reject(Error(method+" timed out"));},60000);
    this.pending.set(id,{resolve,reject,timer});this.ws.send(JSON.stringify({id,method,params}));
  });}
  async eval(expression){const r=await this.call('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(r.exceptionDetails)throw Error(r.exceptionDetails.exception?.description||r.exceptionDetails.text);return r.result.value;}
}
let page;
try{
  const tabs=await until(async()=>{const items=await(await fetch('http://127.0.0.1:'+port+'/json/list')).json();return items.find(t=>t.type==='page');});
  page=new CDP(tabs.webSocketDebuggerUrl);
  await page.call('Emulation.setDeviceMetricsOverride',{width:1600,height:900,deviceScaleFactor:1,mobile:false});
  await until(()=>page.eval('window.workspaceMetrics?.()[0]?.gpuDraws>0'));
  await page.eval(`document.querySelector('[data-role="symbol"]').value="ALL";document.querySelector('[data-role="run"]').click()`);
  await until(()=>page.eval(`document.querySelector('[data-role="total-bars"]').textContent==="13,104,000"&&!document.querySelector('[data-role="run"]').disabled`));
  await page.eval('document.getElementById("new-chart").click()');
  await until(()=>page.eval('window.workspaceMetrics().length===2&&window.workspaceMetrics().every(m=>m.gpuDraws>0)'));
  await page.eval(`const c=document.querySelectorAll('[data-role="chart-symbol"]')[1];c.value="ETHUSDT";c.dispatchEvent(new Event("change"))`);
  await until(()=>page.eval(`document.querySelectorAll('[data-role="title"]')[1].textContent==="ETHUSDT"`));
  await page.eval(`document.getElementById("new-strategy").click();document.getElementById("new-strategy").click();
    const panes=[...document.querySelectorAll(".workspace")];
    panes[2].querySelector('[data-role="fast"]').value=12;
    panes[2].querySelector('[data-role="slow"]').value=26;
    panes[3].querySelector('[data-role="fast"]').value=21;
    panes[3].querySelector('[data-role="slow"]').value=55;
    window.started=performance.now();
    panes[2].querySelector('[data-role="run"]').click();
    panes[3].querySelector('[data-role="run"]').click();`);
  const interaction=await page.eval(`(async()=>{
    const p=document.querySelector(".workspace"), canvas=p.querySelector('[data-role="chart"]');
    const before=workspaceMetrics()[0].gpuDraws, start=performance.now();
    p.querySelector('[data-role="plus"]').click();
    await new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)));
    return {elapsed_ms:performance.now()-start,draws:workspaceMetrics()[0].gpuDraws-before,
      strategies_running:[...document.querySelectorAll('[data-role="instance-status"]')].filter(e=>e.textContent==="Running").length};
  })()`);
  await until(()=>page.eval('window.workspaceMetrics().length===4&&window.workspaceMetrics().every(m=>m.gpuDraws>0)'));
  const result=await page.eval(`({elapsed_ms:performance.now()-window.started,
    workspaces:workspaceMetrics(),timers:[...document.querySelectorAll('[data-role="compute-time"]')].map(e=>e.textContent),
    titles:[...document.querySelectorAll('[data-role="title"]')].map(e=>e.textContent),
    bars:[...document.querySelectorAll('[data-role="total-bars"]')].map(e=>e.textContent)})`);
  if(result.bars.some(n=>n!=="13,104,000") || result.titles[1]!=="ETHUSDT" || interaction.strategies_running!==2 || interaction.draws<1)throw Error("Concurrent UI verification failed: "+JSON.stringify({result,interaction}));
  const report={interaction,...result};
  await writeFile(path.join(root,'multiplex-electron-results.json'),JSON.stringify(report,null,2));
  const screen=await page.call('Page.captureScreenshot',{format:'png'});
  await writeFile(path.join(root,'multiplex-desktop.png'),Buffer.from(screen.data,'base64'));
  console.log(JSON.stringify(report,null,2));
}finally{
  if(page){try{await Promise.race([page.call("Page.close"),sleep(2000)]);}catch{}page.ws.close();}
  for(let n=0;n<20&&app.exitCode===null&&app.signalCode===null;n++)await sleep(100);
  if(app.exitCode===null&&app.signalCode===null)app.kill();
}
