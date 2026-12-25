// Checks dashboard behavior in headless Chrome against a running engine.
//   node dashboard-check.mjs http://127.0.0.1:18765/
import {Page} from './dashboard.mjs';

const url=process.argv[2]||'http://127.0.0.1:18765/';
const drawn="workspaces.size&&workspaces.values().next().value.renderedStart!==undefined&&!workspaces.values().next().value.busy";
const page=await Page.open('about:blank');
const check=async(name,expression)=>{
  const result=await page.eval(`(async()=>{const w=workspaces.values().next().value,c=w.chart,frame=()=>new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)));${expression}})()`);
  if(result!==true)throw Error(name+': '+JSON.stringify(result));
  console.log('ok  '+name);
};
const colored=canvas=>`(()=>{const copy=document.createElement('canvas');copy.width=300;copy.height=150;const x=copy.getContext('2d');
  x.drawImage(${canvas},0,0,300,150);return x.getImageData(0,0,300,150).data.some(Boolean);})()`;
try{
  await page.call('Page.navigate',{url});
  await page.until(drawn);
  await page.eval("workspaces.values().next().value.parts.symbol.value='ALL',workspaces.values().next().value.start()");

  await check('Every loaded candle, average, signal and fill equals the engine\'s data',`
    await w.open('ETHUSDT',91);c.fit();await frame();
    while(!c.view.complete)await frame();
    const h=c.history,q=new URLSearchParams({run_id:w.result.run_id,symbol:'ETHUSDT',days:91});
    const table=Arrow.tableFromIPC(await(await fetch('/api/chart?'+q)).arrayBuffer()),meta=JSON.parse(table.schema.metadata.get('chart'));
    if(table.numRows!==h.rows)return 'rows';
    for(const name of ['open','high','low','close','volume','ema_fast','ema_slow']){
      const column=table.getChild(name);
      for(let i=0;i<h.rows;i++){const mine=h.pages[i>>10].level(0)[name][i&1023],real=column.get(i);if(real===null?mine===mine:mine!==real)return [name,i,mine,real];}
    }
    const signal=table.getChild('signal'),time=table.getChild('time');
    for(let i=0;i<h.rows;i++){
      if(h.pages[i>>10].level(0).marks[i&1023]!==(signal.get(i)===-1?2:signal.get(i)))return ['signal',i];
      if(Number(time.get(i))!==h.time(i))return ['time',i];
    }
    const fills=h.pages.flatMap(p=>p.fills);
    if(fills.length!==meta.fills.length||!fills.every((f,i)=>f.price===meta.fills[i].price&&h.time(f.row)===meta.fills[i].time&&f.buy===(meta.fills[i].side==='buy')))return 'fills';
    return true;`);
  await check('Merged candles keep the open, high, low, close and volume of their minutes',`
    for(const level of [1,4,10])for(const p of c.history.pages){
      const base=p.level(0),bars=p.level(level),span=1<<level;
      for(let i=0;i<bars.count;i++){
        const cut=name=>[...base[name].subarray(i*span,(i+1)*span)];
        if(bars.open[i]!==cut('open')[0]||bars.close[i]!==cut('close').at(-1)||bars.high[i]!==Math.max(...cut('high'))||bars.low[i]!==Math.min(...cut('low'))
          ||bars.volume[i]!==cut('volume').reduce((a,b)=>a+b,0))return [level,i];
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
  await check('A lost graphics context falls back, then recovers',`
    const lose=c.renderer.gl.getExtension('WEBGL_lose_context');lose.loseContext();await new Promise(r=>setTimeout(r,200));await frame();
    const fallback=c.renderer.name==='Canvas'&&${colored("c.parts.marks")};
    lose.restoreContext();await new Promise(r=>setTimeout(r,300));await frame();
    const draws=c.metrics.gpuDraws;c.invalidate();await frame();
    return fallback&&c.renderer.name==='WebGL 2'&&c.metrics.gpuDraws>draws;`);
  await check('Closing a chart that shares a run leaves the other one working',`
    document.querySelector('#new-chart').click();await new Promise(r=>setTimeout(r,200));
    const second=[...workspaces.values()][1];const ready=second.shown==='XRPUSDT';second.parts.close.click();
    await w.open('BTCUSDT',7);await frame();
    return ready&&workspaces.size===1&&w.shown==='BTCUSDT'&&c.view.complete;`);
  if(page.problems.length)throw Error('Console errors: '+page.problems.join('\n'));
  console.log('ok  No console errors');
}finally{await page.close();}
