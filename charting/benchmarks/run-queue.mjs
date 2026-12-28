// Starts many full runs of all instruments from the dashboard at once, and
// measures what the rest of the page notices, in headless Chrome.
//   node run-queue.mjs PROGRAM DATA_FOLDER [RUNS]
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtemp,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {Page,freePort} from './dashboard.mjs';

const [program,data,count=14]=process.argv.slice(2), root=path.join(path.dirname(fileURLToPath(import.meta.url)),'../..');
const folder=await mkdtemp(path.join(os.tmpdir(),'run-queue-')), address='127.0.0.1:'+await freePort();
const settings=[`app.listen="${address}"`,`data.folder='${path.resolve(data)}'`,`data.runs_folder='${folder}'`];
const engine=spawn(path.resolve(program),[path.join(root,'backtest.toml'),...settings.flatMap(setting=>['--set',setting])],{stdio:['ignore','pipe','ignore'],windowsHide:true});
let page;
try{
  await Promise.race([once(engine.stdout,'data'),once(engine,'exit').then(()=>{throw Error('The engine stopped');})]);
  page=await Page.open('http://'+address);
  await page.until("workspaces.size&&workspaces.values().next().value.shown&&!workspaces.values().next().value.busy");
  const result=await page.eval(`(async()=>{
    const status=document.querySelector('#status'),charts=[],gone=[];let offline=0,since=0;
    new MutationObserver(()=>{const now=performance.now();if(status.className.includes('offline'))since||=now;else if(since){offline+=now-since;since=0;}}).observe(status,{attributes:true});
    for(let i=0;i<${Number(count)};i++)document.querySelector('#new-strategy').click();
    const all=[...workspaces.values()],runs=all.slice(1),began=performance.now();
    runs.forEach((one,i)=>{one.parts.symbol.value='ALL';one.parts.fast.value=10+i;one.start();});
    // Loads a page of the latest finished run, the way a chart does.
    while(runs.some(one=>one.running)){
      const run=[...runs].reverse().find(one=>one.result)??all[0],from=performance.now();
      const reply=await fetch('/api/chart?'+new URLSearchParams({run_id:run.result.run_id,symbol:run.result.symbols[0],days:7,rows:1024,offset:1024*(charts.length%100)}));
      await reply.arrayBuffer();
      (reply.ok?charts:gone).push(performance.now()-from);
      await new Promise(resolve=>setTimeout(resolve,50));
    }
    if(since)offline+=performance.now()-since;
    const at=q=>charts.sort((a,b)=>a-b)[Math.floor((charts.length-1)*q)];
    return {total_ms:performance.now()-began,offline_ms:offline,charts:charts.length,no_longer_in_memory:gone.length,chart_p50_ms:at(.5),chart_p95_ms:at(.95),chart_max_ms:at(1),
      finished:runs.filter(one=>one.result).length,problems:runs.map(one=>one.parts.problem).filter(p=>!p.hidden).map(p=>p.textContent),
      run_ms:runs.map(one=>Math.round(one.result?.compute_ms)),wait_ms:runs.map(one=>Math.round(one.result?.wait_ms))};})()`);
  console.log(JSON.stringify(result));
}finally{
  await page?.close();
  if(engine.exitCode===null){engine.kill();await once(engine,'exit');}
  await rm(folder,{recursive:true,force:true,maxRetries:10,retryDelay:200});
}
