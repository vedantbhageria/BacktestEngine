// Checks dashboard behavior in headless Chrome. It starts the release build
// itself, with the settings in backtest.toml and a temporary folder for saved
// runs. Settings can be changed as in the app:
//   node dashboard-check.mjs [sandbox.execution.fill_at='"same_close"' ...]
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtemp,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {Page,freePort} from './dashboard.mjs';

const root=path.join(path.dirname(fileURLToPath(import.meta.url)),'../..'), folder=await mkdtemp(path.join(os.tmpdir(),'dashboard-check-'));
const address='127.0.0.1:'+await freePort(), changes=[`app.listen="${address}"`,`data.runs_folder='${folder}'`,...process.argv.slice(2)];
let engine, page;
async function startEngine(){
  engine=spawn(path.join(root,'charting/target/release/backtest_chart_server.exe'),[path.join(root,'backtest.toml'),...changes.flatMap(change=>['--set',change])],
    {stdio:['ignore','pipe','ignore'],windowsHide:true});
  await Promise.race([once(engine.stdout,'data'),once(engine,'exit').then(()=>{throw Error('The engine stopped. Is the release build there, and are the settings right?');})]);
}
async function stopEngine(){
  if(!engine||engine.exitCode!==null||engine.signalCode)return;
  engine.kill();await once(engine,'exit');
}

// Inside a check, w is the first workspace and c is its chart.
const inPage=expression=>page.eval(`(async()=>{const w=workspaces.values().next().value,c=w.chart,frame=()=>new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)));
  const answered=async()=>{do await frame();while(w.parts['look-back'].ariaBusy==='true');};${expression}})()`);
const check=async(name,expression)=>{
  const result=await inPage(expression);
  if(result!==true)throw Error(name+': '+JSON.stringify(result));
  console.log('ok  '+name);
};
/** Moves the mouse to a share of an element's width and height, then presses or releases its button there. */
let held=0;
const mouse=async(element,x,y,...types)=>{
  const at=await inPage(`const r=${element}.getBoundingClientRect();return {x:r.left+r.width*${x},y:r.top+r.height*${y}};`);
  for(const type of ['mouseMoved',...types]){
    const button=held||type!=='mouseMoved'?'left':'none';
    if(type!=='mouseMoved')held=type==='mousePressed'?1:0;
    await page.call('Input.dispatchMouseEvent',{type,...at,button,buttons:held,clickCount:type==='mouseMoved'?0:1});
  }
};
const click=(element,x,y)=>mouse(element,x,y,'mousePressed','mouseReleased');
const drawn="workspaces.size&&workspaces.values().next().value.renderedStart!==undefined&&!workspaces.values().next().value.busy";
const colored=canvas=>`(()=>{const copy=document.createElement('canvas');copy.width=300;copy.height=150;const x=copy.getContext('2d');
  x.drawImage(${canvas},0,0,300,150);return x.getImageData(0,0,300,150).data.some(Boolean);})()`;
// What the account panel shows, and what it has to show for a candle.
const panel=`(()=>{const text=name=>w.parts[name].textContent;return JSON.stringify([w.parts.moment.value,text('moment-equity'),text('moment-cash'),text('moment-rest-label'),text('moment-rest'),
  [...w.parts.holdings.rows].map(row=>[...row.cells].map(cell=>cell.textContent))]);})()`;
const expected=candle=>`(async row=>{const {number}=await import('/format.js'),run=w.result,a=await(await fetch('/api/account?run_id='+run.run_id+'&candle='+row)).json();
  return JSON.stringify([new Date(run.first_open_ms+row*60000).toISOString().slice(0,16),number(a.equity),number(a.cash),
    run.sandbox.account.margin==='cash'?'In positions':'Open profit',number(a.equity-a.cash),
    a.holdings.sort((x,y)=>y.value-x.value).map(h=>[h.symbol,number(h.quantity,3),number(h.value)])]);})(${candle})`;

try{
  await startEngine();
  page=await Page.open('about:blank');
  await page.call('Page.navigate',{url:'http://'+address});
  await page.until(drawn);
  await page.eval("workspaces.values().next().value.parts.symbol.value='ALL',workspaces.values().next().value.start()");

  await check('Every loaded candle, average, signal, fill and equity value equals the engine\'s data',`
    await w.open('ETHUSDT',91);c.fit();await frame();
    while(!c.view.complete)await frame();
    const h=c.history,q=new URLSearchParams({run_id:w.result.run_id,symbol:'ETHUSDT',days:91});
    const table=Arrow.tableFromIPC(await(await fetch('/api/chart?'+q)).arrayBuffer()),meta=JSON.parse(table.schema.metadata.get('chart'));
    if(table.numRows!==h.rows)return 'rows';
    for(const name of ['open','high','low','close','volume','ema_fast','ema_slow','equity']){
      const column=table.getChild(name);
      for(let i=0;i<h.rows;i++){const mine=h.pages[i>>10].level(0)[name][i&1023],real=column.get(i);if(real===null?mine===mine:mine!==real)return [name,i,mine,real];}
    }
    const signal=table.getChild('signal'),time=table.getChild('time');
    for(let i=0;i<h.rows;i++){
      if(h.pages[i>>10].level(0).marks[i&1023]!==(signal.get(i)===-1?2:signal.get(i)))return ['signal',i];
      if(Number(time.get(i))!==h.time(i))return ['time',i];
    }
    const fills=h.pages.flatMap(p=>p.fills),ended=w.result.sandbox.execution.fill_at==='next_open'?0:60000;
    if(fills.length!==meta.fills.length||!fills.every((f,i)=>f.price===meta.fills[i].price&&h.time(f.row)+ended===meta.fills[i].time&&f.buy===(meta.fills[i].side==='buy')))return 'fills';
    return true;`);
  await check('Merged candles keep the open, high, low, close, volume and equity of their minutes',`
    for(const level of [1,4,10])for(const p of c.history.pages){
      const base=p.level(0),bars=p.level(level),span=1<<level;
      for(let i=0;i<bars.count;i++){
        const cut=name=>[...base[name].subarray(i*span,(i+1)*span)];
        if(bars.open[i]!==cut('open')[0]||bars.close[i]!==cut('close').at(-1)||bars.high[i]!==Math.max(...cut('high'))||bars.low[i]!==Math.min(...cut('low'))
          ||bars.volume[i]!==cut('volume').reduce((a,b)=>a+b,0)||bars.equity[i]!==cut('equity').at(-1))return [level,i];
      }
    }
    return true;`);
  await check('After rapid switching, the last choice is shown everywhere',`
    const names=w.result.symbols.slice(20,60);
    for(const name of names)w.open(name,[1,7,30][name.length%3]);
    const last=w.open('XRPUSDT',7);await last;await new Promise(r=>setTimeout(r,500));
    return w.shown==='XRPUSDT'&&c.history.symbol==='XRPUSDT'&&w.parts.title.textContent==='XRPUSDT'&&w.parts['chart-symbol'].value==='XRPUSDT'
      &&c.days===7&&document.querySelector('#watchlist .active').textContent==='XRPUSDT'&&!w.root.classList.contains('is-loading');`);
  await check('The view stays inside the range and the zoom limits',`
    c.setView(-1e9,1);const small=c.visible===15&&c.start===c.rangeStart;c.setView(1e9,1e9);
    return small&&c.visible===c.rangeRows&&c.start===c.rangeStart;`);
  await check('Moving the pointer redraws only the crosshair',`
    c.latest();do await frame();while(c.history.pending.size);await frame();const before={...c.metrics};
    for(let i=0;i<20;i++){w.setHover(200+i*10,150);await frame();}
    return c.metrics.gpuDraws===before.gpuDraws&&c.metrics.equityDraws===before.equityDraws&&c.metrics.hoverDraws>=before.hoverDraws+20;`);

  await click('w.parts.chart',.4,.5);
  await check('Clicking a candle shows the account at its end',`
    await answered();
    const width=c.box.w,row=Math.floor(c.start+(width*.4-8)/(width-82)*c.visible),mine=${panel};
    if(c.picked!==row)return [c.picked,row];
    const history=c.history,inRun=history.pages[row>>10].level(0).equity[row&1023];
    if(w.parts['moment-equity'].textContent!==(await import('/format.js')).number(inRun))return 'not the equity of the candle';
    return mine===await ${expected('row')}&&w.parts.holdings.rows.length>5||mine;`);
  const [before,start]=await inPage('return [c.picked,c.start];');
  // A dragged candle follows the pointer, so start on another one than the picked candle.
  await mouse('w.parts.chart',.5,.5,'mousePressed');await mouse('w.parts.chart',.7,.5,'mouseReleased');
  await check('Dragging moves the chart and picks nothing',`await frame();return c.picked===${before}&&c.start<${start};`);
  await inPage('await w.open(w.shown,91);c.fit();do await frame();while(!c.view.complete);c.quiet={...c.metrics};');
  await click('w.parts.chart',.3,.5);
  await check('On merged candles, a click picks the last minute of a candle',`
    await answered();const span=c.view.span;
    return span>1&&(c.picked+1)%span===0&&Math.abs(c.picked-(c.box.w*.3-8)/(c.box.w-82)*c.rangeRows)<=span&&${panel}===await ${expected('c.picked')};`);
  await inPage('await w.open(w.shown,30);do await frame();while(!c.view.complete);c.quiet={...c.metrics};');
  await mouse('w.parts.equity',.7,.5);
  await check('Pointing at the equity curve reads its nearest point and redraws no chart',`
    await frame();const {number,stamp}=await import('/format.js'),at=(c.equityBox.w*.7-8)/(c.equityBox.w-82)*(c.rangeRows-1);
    const [row,value]=c.history.overviews.get(30).equity.slice().sort((a,b)=>Math.abs(a[0]-at)-Math.abs(b[0]-at))[0];
    if(w.parts['equity-range'].textContent!==number(value)+' at '+stamp(c.history.time(c.rangeStart+row)))return w.parts['equity-range'].textContent;
    return c.metrics.gpuDraws===c.quiet.gpuDraws&&c.metrics.equityDraws===c.quiet.equityDraws&&!w.parts['equity-cursor'].hidden;`);
  await click('w.parts.equity',.2,.5);
  await check('Clicking the equity curve moves the candles there',`
    await answered();do await frame();while(!c.view.complete);
    if(Math.abs(w.parts['equity-pick'].getBoundingClientRect().left-w.parts.equity.getBoundingClientRect().left-c.equityBox.w*.2)>6)return 'the mark is elsewhere';
    return c.rangeStart>0&&Math.abs((c.picked-c.rangeStart)/c.rangeRows-(c.equityBox.w*.2-8)/(c.equityBox.w-82))<.01&&c.picked>=c.start&&c.picked<c.start+c.visible&&${panel}===await ${expected('c.picked')};`);
  await check('A time can be entered, and one outside the run is explained',`
    const enter=async value=>{w.parts.moment.value=value;w.parts.moment.dispatchEvent(new Event('change'));await answered();return [c.picked,w.parts['moment-account'].hidden];};
    const run=w.result,last=(run.last_open_ms-run.first_open_ms)/60000,time=row=>new Date(run.first_open_ms+row*60000).toISOString().slice(0,16);
    const seen=[await enter(time(12345)),await enter(''),await enter(time(-1)),w.parts.moment.value===time(-1)&&!w.parts['moment-hint'].hidden,await enter(time(last+1)),await enter(time(0)),await enter(time(last))];
    if(JSON.stringify(seen)!==JSON.stringify([[12345,false],[12345,false],[12345,true],true,[12345,true],[0,false],[last,false]]))return seen;
    const {number}=await import('/format.js');
    return w.parts['moment-equity'].textContent===number(run.summary.final_equity)&&w.parts['moment-cash'].textContent===number(run.summary.cash)
      &&w.parts.holdings.rows.length===run.summary.open_positions;`);
  await check('After several quick picks, the last one is shown, even if it is answered first',`
    const real=window.fetch;let left=12;
    window.fetch=async(...a)=>{const wait=left--*20,answer=await real(...a);await new Promise(r=>setTimeout(r,wait));return answer;};
    for(let row=20028;row<20040;row++)w.lookBack(row);
    window.fetch=real;await answered();await new Promise(r=>setTimeout(r,500));
    const last=${panel}===await ${expected('20039')};
    w.lookBack(7);w.parts.moment.value='2001-01-01T00:00';w.parts.moment.dispatchEvent(new Event('change'));await new Promise(r=>setTimeout(r,300));
    const none=w.parts['moment-account'].hidden&&w.parts.moment.value==='2001-01-01T00:00';
    w.lookBack(20039);await answered();return last&&none||[last,none];`);
  await check('Another instrument or range keeps the picked time',`
    const mine=${panel};await w.open('ADAUSDT',30);await answered();return c.picked===20039&&mine===${panel};`);

  await check('A lost graphics context falls back, then recovers',`
    const lose=c.renderer.gl.getExtension('WEBGL_lose_context');lose.loseContext();await new Promise(r=>setTimeout(r,200));await frame();
    const fallback=c.renderer.name==='Canvas'&&${colored("c.parts.marks")};
    lose.restoreContext();await new Promise(r=>setTimeout(r,300));await frame();
    const draws=c.metrics.gpuDraws;c.invalidate();await frame();
    return fallback&&c.renderer.name==='WebGL 2'&&c.metrics.gpuDraws>draws;`);
  await check('Closing a chart that shares a run leaves the other one working',`
    await w.open('XRPUSDT',7);document.querySelector('#new-chart').click();await new Promise(r=>setTimeout(r,200));
    const second=[...workspaces.values()][1];const ready=second.shown==='XRPUSDT';second.parts.close.click();
    await w.open('BTCUSDT',7);await frame();
    return ready&&workspaces.size===1&&w.shown==='BTCUSDT'&&c.view.complete;`);
  await check('A run that could not be saved says so and still shows everything',`
    await w.accept({...w.result,save_error:'No space left'},'BTCUSDT');do await frame();while(!c.view?.complete);
    const said=!w.parts.problem.hidden&&w.parts.problem.textContent==='This run is not saved. No space left';
    await w.accept({...w.result,save_error:null},'BTCUSDT');return said&&w.parts.problem.hidden&&c.picked===null&&w.parts['moment-account'].hidden;`);

  // Two runs are saved by now: BTCUSDT when the page opened, and all instruments.
  const openSaved=`document.querySelector('#saved').click();const list=document.querySelector('#saved-runs tbody');
    for(let i=0;i<200&&!list.rows.length;i++)await frame();`;
  await check('The latest saved run comes first',`${openSaved}const lines=[...list.rows].map(row=>row.cells[1].textContent).join();return lines==='100 instruments,BTCUSDT'||lines;`);
  const second="document.querySelector('#saved-runs tbody').rows[1]";
  await click(second,.5,.5);await click(second,.5,.5);
  await check('A double click opens a saved run once, with its charts and settings',`
    let opened;do{await frame();opened=[...workspaces.values()][1];}while(!opened?.shown||!opened.chart.view?.complete);
    await new Promise(r=>setTimeout(r,300));
    const {parts}=opened,right=workspaces.size===2&&!document.querySelector('#saved-runs').open&&opened.shown==='BTCUSDT'&&parts.symbol.value==='BTCUSDT'&&parts.fast.value==='20'
      &&parts['start-date'].value===new Date(w.result.first_open_ms).toISOString().slice(0,10)&&parts['compute-time'].textContent==='';
    parts.close.click();return right;`);

  await inPage('w.lookBack(54321);await answered();');
  const remembered=await inPage(`return ${panel};`);
  await stopEngine();await page.until("document.querySelector('#status').textContent.includes('offline')");
  await startEngine();await page.until("document.querySelector('#status').textContent.includes('connected')");
  page.problems=page.problems.filter(text=>!text.includes('ERR_CONNECTION_REFUSED'));
  await check('After a restart, an open window still looks back, with the same numbers',`
    w.lookBack(5);await answered();w.lookBack(54321);await answered();return ${panel}===${JSON.stringify(remembered)};`);
  await check('A saved run opens after a restart with its totals, equity curve and account',`
    ${openSaved}list.rows[0].click();
    let opened;do{await frame();opened=[...workspaces.values()][1];}while(!opened||opened.parts['moment-account'].hidden);
    const {parts,chart}=opened,{number}=await import('/format.js'),final=w.result.summary.final_equity,curve=chart.history.overviews.get(Infinity).equity;
    window.reopened=opened;opened.root.scrollIntoView();await frame();
    const shown=name=>parts[name].getClientRects().length>0;
    const seen=[parts['equity-value'].textContent===number(final),parts['moment-equity'].textContent===number(final),chart.picked===chart.history.rows-1,
      curve[0][0]===0&&curve.at(-1)[1]===final,JSON.stringify(opened.result.summary)===JSON.stringify(w.result.summary),
      shown('equity')&&!shown('chart')&&!shown('fills')&&!shown('title'),!shown('equity-window')&&shown('equity-pick'),${colored('parts.equity')},parts.symbol.value==='ALL'];
    return seen.every(Boolean)||seen;`);
  if(process.env.SHOTS)await page.screenshot(path.join(process.env.SHOTS,'reopened.png'));
  await check('Its whole equity curve can be picked, and only Run brings the charts back',`
    const {parts,chart}=reopened,area=parts.equity.getBoundingClientRect(),old=c.picked;
    parts.equity.dispatchEvent(new MouseEvent('click',{clientX:area.left+area.width*.5,clientY:area.top+50,bubbles:true}));
    do await frame();while(parts['look-back'].ariaBusy==='true');
    const {number}=await import('/format.js'),a=await(await fetch('/api/account?run_id='+w.result.run_id+'&candle='+chart.picked)).json();
    if(Math.abs(chart.picked/chart.history.rows-(area.width*.5-8)/(area.width-82))>.01||parts['moment-cash'].textContent!==number(a.cash)||c.picked!==old)return 'pick';
    document.querySelector('#new-chart').click();reopened.step(1);await frame();
    if(workspaces.size!==2||reopened.shown)return 'charts without data';
    reopened.start();do await frame();while(reopened.running||!chart.view?.complete);
    return reopened.shown===w.result.symbols[0]&&parts.chart.getClientRects().length>0&&!reopened.root.classList.contains('account-only')&&reopened.result.run_id===w.result.run_id
      &&(await(await fetch('/api/runs')).json()).runs.length===2;`);
  await check('Once the engine is back, its old messages go away',`
    reopened.parts.close.click();await w.accept({...w.result,run_id:null,summary_only:true});
    w.fail(Error('The engine is not running.'));const said=!w.parts.problem.hidden;w.resume();return said&&w.parts.problem.hidden;`);
  await check('Four runs are sent at a time, the rest wait, and a closed one is never sent',`
    const real=window.fetch;let now=0,most=0,sent=0;
    window.fetch=async(...a)=>{if(!String(a[0]).startsWith('/api/backtest'))return real(...a);
      sent++;most=Math.max(most,++now);try{return await real(...a);}finally{now--;}};
    const before=new Set(workspaces.keys());
    for(let i=0;i<10;i++)document.querySelector('#new-strategy').click();
    const added=[...workspaces.values()].filter(one=>!before.has(one.id));
    for(const one of added){one.parts.symbol.value='ALL';one.parts.capture.value='summary';one.start();}
    const states=added.map(one=>one.parts['instance-status'].textContent+one.parts.run.textContent).join();
    added[8].parts.close.click();
    while(added.some(one=>one.running))await frame();
    window.fetch=real;
    const left=added.filter(one=>!one.closed),done=left.every(one=>one.result.summary.fills>0&&one.parts['instance-status'].textContent==='Summary ready'&&one.parts.run.textContent==='Run');
    for(const one of left)one.parts.close.click();
    return states===[...Array(4).fill('RunningRunning'),...Array(6).fill('WaitingWaiting')].join()&&most===4&&sent===9&&done||[states,most,sent,done];`);
  if(page.problems.length)throw Error('Console errors: '+page.problems.join('\n'));
  console.log('ok  No console errors');
}finally{
  await page?.close();await stopEngine();
  await rm(folder,{recursive:true,force:true,maxRetries:10,retryDelay:200});
}
