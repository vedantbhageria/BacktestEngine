// Opens the packaged Windows app, breaks parts of it, and checks that it recovers.
//   node check.mjs
import {execFileSync,spawn} from 'node:child_process';
import {mkdtempSync,readFileSync,rmSync,writeFileSync} from 'node:fs';
import {createServer} from 'node:net';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {Page,sleep} from '../benchmarks/dashboard.mjs';

const root=path.dirname(fileURLToPath(import.meta.url)), release=path.join(root,'release','Backtest Engine');
const folder=mkdtempSync(path.join(os.tmpdir(),'backtest-check-')), panel=path.join(folder,'backtest.toml');
const data=path.join(release,'resources/data/crypto_1m_2026-09-21_to_2026-12-21').replaceAll('\\','/');
const settings=readFileSync(path.join(root,'../../backtest.toml'),'utf8').replace(/^folder = ".*?"/m,`folder = "${data}"`);
const port=await new Promise(resolve=>{const server=createServer().listen(0,'127.0.0.1',()=>{const {port}=server.address();server.close(()=>resolve(port));});});
const processes=parent=>JSON.parse(execFileSync('powershell.exe',['-NoProfile','-Command',
  `ConvertTo-Json @(Get-CimInstance Win32_Process -Filter "Name='backtest_chart_server.exe' AND ParentProcessId=${parent}" | ForEach-Object ProcessId)`],{encoding:'utf8'})||'[]');
const alive=pid=>{try{process.kill(pid,0);return true;}catch{return false;}};

async function launch(){
  const began=Date.now();
  const app=spawn(path.join(release,'Backtest Engine.exe'),[],{stdio:'ignore',env:{...process.env,
    BACKTEST_BENCHMARK_PORT:String(port),BACKTEST_BENCHMARK_DATA:path.join(folder,'data'),BACKTEST_BENCHMARK_PANEL:panel}});
  return {app,began,page:await attach()};
}
async function attach(){
  const end=Date.now()+10000;
  while(Date.now()<end){try{return await new Page().attach('127.0.0.1:'+port);}catch{await sleep(50);}}
  throw Error('The app window did not open');
}
const drawn="workspaces.size&&workspaces.values().next().value.renderedStart!==undefined&&!workspaces.values().next().value.busy";
const shown=(text,on='#status')=>`document.querySelector(${JSON.stringify(on)})?.textContent.includes(${JSON.stringify(text)})`;
const passed=text=>console.log('ok  '+text);
let running;
try{
  writeFileSync(panel,settings.replace(/^fast = 20/m,'fast = 90'));
  running=await launch();
  let {app,page}=running;
  await page.until(shown('fast < slow','pre'));
  passed('A wrong setting is explained in the window');
  if(process.argv[2])await page.screenshot(process.argv[2]+'-failure.png');
  writeFileSync(panel,settings);
  await page.eval("document.querySelector('a').click()");
  await sleep(300);
  page=await attach();
  await page.until(drawn);
  passed('Try again starts the engine after the setting is fixed');
  app.kill();await new Promise(resolve=>app.exitCode!==null||app.signalCode?resolve():app.once('exit',resolve));

  await sleep(500);
  running=await launch();({app,page}=running);
  await page.until(drawn);
  passed(`First chart ${Date.now()-running.began} ms after launch`);
  if(process.argv[2])await page.screenshot(process.argv[2]+'-app.png');

  const [engine]=processes(app.pid), address=await page.eval('window.untouched=true,location.href');
  const problem=text=>shown(text,'[data-role=problem]');
  await page.eval("document.querySelector('[data-role=symbol]').value='ALL',document.querySelector('[data-role=run]').click()");
  await sleep(1500);
  process.kill(engine); // during a run over every instrument
  const stopped=Date.now();
  await page.until(shown('offline')+'&&'+problem('engine is not running'));
  const pan=await page.eval("(()=>{const w=workspaces.values().next().value;w.chart.pan(-.1);return new Promise(r=>setTimeout(()=>r(w.renderedStart!==undefined),50));})()");
  if(!pan)throw Error('The chart stopped working without the engine');
  await page.until(shown('connected'));
  if(!await page.eval(`window.untouched&&location.href===${JSON.stringify(address)}`))throw Error('The page was reloaded');
  passed(`Engine killed during a run: chart kept working, reconnected ${Date.now()-stopped} ms later without a reload`);
  await page.eval("document.querySelector('[data-role=symbol]').value='BTCUSDT'");
  await page.eval("document.querySelector('[data-role=run]').click()");
  await page.until(drawn+"&&document.querySelector('[data-role=problem]').hidden");
  passed('A new run works after the restart');
  const [second]=processes(app.pid);
  process.kill(second);
  while(processes(app.pid).length===0||processes(app.pid)[0]===second)await sleep(50);
  await page.eval("workspaces.values().next().value.open('BTCUSDT',30)");
  await page.until(problem('run the strategy again'));
  passed('Charts from before a restart say that the strategy must run again');

  page.call('Page.crash').catch(()=>{});
  await sleep(1500);
  page=await attach();
  await page.until(drawn);
  passed('The dashboard returns after its process crashes');

  const [last]=processes(app.pid);
  process.kill(app.pid);
  for(let i=0;i<40&&alive(last);i++)await sleep(100);
  if(alive(last))throw Error('The engine outlived the app');
  passed('The engine exits when the app is killed');
}finally{
  running?.app.kill();await sleep(300);
  rmSync(folder,{recursive:true,force:true,maxRetries:10,retryDelay:200});
}
process.exit();
