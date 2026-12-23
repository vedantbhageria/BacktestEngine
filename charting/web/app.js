"use strict";
const $ = id => document.getElementById(id);
const chart = $("chart"), equity = $("equity");
const colors = { grid:"#263347", text:"#8b9ab0", up:"#42d4a2", down:"#f17884", fast:"#f5b959", slow:"#7c9fff" };
const fmt = (n, digits = 2) => Number(n).toLocaleString("en-US", {minimumFractionDigits:digits, maximumFractionDigits:digits});
const price = n => fmt(n, Math.abs(n) < 1 ? 6 : Math.abs(n) < 100 ? 4 : 2);
const stamp = t => new Date(t).toISOString().slice(5,16).replace("T"," ");
let data, runResult, days = 7, start = 0, visible = 220, hover = null, drag = null, scheduled = false, busy = false;
function resize(canvas) {
  const rect = canvas.getBoundingClientRect(), dpr = window.devicePixelRatio || 1;
  const w = Math.max(1, Math.round(rect.width * dpr)), h = Math.max(1, Math.round(rect.height * dpr));
  if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr,0,0,dpr,0,0); ctx.clearRect(0,0,rect.width,rect.height);
  ctx.font = "11px Segoe UI, sans-serif";
  return { ctx, w:rect.width, h:rect.height };
}
function redraw() {
  if (scheduled) return;
  scheduled = true;
  requestAnimationFrame(() => { scheduled = false; drawChart(); drawEquity(); });
}
function clampView() {
  if (!data) return;
  visible = Math.min(data.points.length, Math.max(15, Math.round(visible)));
  start = Math.min(data.points.length-visible, Math.max(0, Math.round(start)));
}
function latest() { if (!data) return; visible=Math.min(220,data.points.length); start=data.points.length-visible; hover=null; redraw(); }
function line(ctx,x1,y1,x2,y2,color,width=1) {
  ctx.strokeStyle=color; ctx.lineWidth=width; ctx.beginPath(); ctx.moveTo(x1,y1); ctx.lineTo(x2,y2); ctx.stroke();
}
function series(ctx, points, x, y, column, color) {
  ctx.beginPath(); ctx.strokeStyle=color; ctx.lineWidth=1.5;
  let begun=false;
  for (let i=0;i<points.length;i++) {
    const value=points[i][column];
    if (value===null) { begun=false; continue; }
    if (begun) ctx.lineTo(x(i),y(value)); else { ctx.moveTo(x(i),y(value)); begun=true; }
  }
  ctx.stroke();
}
function triangle(ctx,x,y,up) {
  ctx.strokeStyle=up?colors.up:colors.down;ctx.lineWidth=1.5;ctx.beginPath();
  ctx.moveTo(x,y+(up?-4:4));ctx.lineTo(x-4,y+(up?4:-4));ctx.lineTo(x+4,y+(up?4:-4));ctx.closePath();ctx.stroke();
}
function chartBounds(w,h) { return {left:12,right:w-80,top:18,bottom:h-Math.max(84,h*.20),volBottom:h-25}; }
function drawChart() {
  const {ctx,w,h}=resize(chart); if(!data || !data.points.length)return;
  clampView();
  const p=data.points.slice(start,start+visible), b=chartBounds(w,h);
  const step=(b.right-b.left)/p.length, x=i=>b.left+(i+.5)*step;
  let lo=Infinity,hi=-Infinity,maxVol=0;
  for(const r of p){lo=Math.min(lo,r[3],r[6]??Infinity,r[7]??Infinity);hi=Math.max(hi,r[2],r[6]??-Infinity,r[7]??-Infinity);maxVol=Math.max(maxVol,r[5]);}
  const span=Math.max(hi-lo, Math.abs(hi)*.00002, .00000001);
  lo-=span*.13;hi+=span*.13;
  const y=v=>b.bottom-(v-lo)/(hi-lo)*(b.bottom-b.top);
  const volTop=b.bottom+12, vy=v=>b.volBottom-v/Math.max(maxVol,1e-20)*(b.volBottom-volTop);
  ctx.fillStyle=colors.text;
  for(let i=0;i<=5;i++){
    const val=lo+(hi-lo)*i/5, py=y(val);line(ctx,b.left,py,b.right,py,colors.grid);ctx.fillText(price(val),b.right+6,py+4);
  }
  const ticks=Math.max(2,Math.floor((b.right-b.left)/110));
  for(let i=0;i<=ticks;i++){
    const index=Math.min(p.length-1,Math.floor(i*(p.length-1)/ticks)),px=x(index);
    line(ctx,px,b.top,px,b.volBottom,colors.grid);ctx.fillStyle=colors.text;
    ctx.fillText(stamp(p[index][0]),Math.max(b.left,Math.min(b.right-70,px-35)),h-7);
  }
  line(ctx,b.left,b.bottom+6,b.right,b.bottom+6,colors.grid);
  ctx.save();ctx.beginPath();ctx.rect(b.left,b.top,b.right-b.left,b.volBottom-b.top);ctx.clip();
  const candleWidth=Math.max(.6,Math.min(12,step*.7));
  for(let i=0;i<p.length;i++){
    const r=p[i],px=x(i),up=r[4]>=r[1],color=up?colors.up:colors.down;
    line(ctx,px,y(r[2]),px,y(r[3]),color);
    ctx.fillStyle=color;ctx.fillRect(px-candleWidth/2,Math.min(y(r[1]),y(r[4])),candleWidth,Math.max(1,Math.abs(y(r[1])-y(r[4]))));
    ctx.globalAlpha=.35;ctx.fillRect(px-candleWidth/2,vy(r[5]),candleWidth,b.volBottom-vy(r[5]));ctx.globalAlpha=1;
  }
  series(ctx,p,x,y,6,colors.fast);series(ctx,p,x,y,7,colors.slow);
  for(let i=0;i<p.length;i++){if(p[i][8])triangle(ctx,x(i),p[i][8]>0?y(p[i][3])+10:y(p[i][2])-10,p[i][8]>0);}
  const first=p[0][0],last=p[p.length-1][0];
  for(const f of data.fills){if(f.time<first||f.time>last)continue;const i=Math.round((f.time-first)/data.interval_ms);if(p[i]?.[0]!==f.time)continue;
    ctx.beginPath();ctx.arc(x(i),Math.min(b.bottom-4,Math.max(b.top+4,y(f.price))),4,0,Math.PI*2);
    ctx.fillStyle=f.side==="buy"?colors.up:colors.down;ctx.fill();ctx.strokeStyle="#e8eef6";ctx.lineWidth=1;ctx.stroke();
  }
  ctx.restore();
  let idx=p.length-1;
  if(hover&&hover.x>=b.left&&hover.x<=b.right&&hover.y>=b.top&&hover.y<=b.volBottom){
    idx=Math.min(p.length-1,Math.max(0,Math.floor((hover.x-b.left)/step)));
    ctx.setLineDash([3,4]);line(ctx,x(idx),b.top,x(idx),b.volBottom,"#9dabc0");
    if(hover.y<b.bottom){line(ctx,b.left,hover.y,b.right,hover.y,"#9dabc0");ctx.fillStyle="#34445b";ctx.fillRect(b.right,hover.y-10,80,20);ctx.fillStyle="#fff";ctx.fillText(price(hi-(hover.y-b.top)/(b.bottom-b.top)*(hi-lo)),b.right+5,hover.y+4);}
    ctx.setLineDash([]);
  }
  const r=p[idx];$("readout").textContent=stamp(r[0])+" UTC   O "+price(r[1])+"   H "+price(r[2])+"   L "+price(r[3])+"   C "+price(r[4])+"   EMA "+(r[6]===null?"—":price(r[6]))+" / "+(r[7]===null?"—":price(r[7]))+"   Vol "+fmt(r[5]);
  $("window").textContent=stamp(first)+" — "+stamp(last)+" · "+p.length.toLocaleString()+" bars · Drag / scroll";
}
function drawEquity(){
  const {ctx,w,h}=resize(equity);if(!data||!data.points.length)return;
  const p=data.points,left=12,right=w-80,top=12,bottom=h-19;
  let lo=Infinity,hi=-Infinity;
  for(const r of p){lo=Math.min(lo,r[9]);hi=Math.max(hi,r[9]);}
  if(hi===lo){hi+=1;lo-=1;}
  const x=i=>left+i/Math.max(1,p.length-1)*(right-left),y=v=>bottom-(v-lo)/(hi-lo)*(bottom-top);
  ctx.fillStyle=colors.text;
  for(let i=0;i<3;i++){const v=lo+(hi-lo)*i/2;line(ctx,left,y(v),right,y(v),colors.grid);ctx.fillText(fmt(v,0),right+6,y(v)+4);}
  const bucket=Math.max(1,Math.floor(p.length/Math.max(1,right-left)));
  ctx.beginPath();ctx.strokeStyle=colors.up;ctx.lineWidth=1.3;
  for(let i=0;i<p.length;i+=bucket){if(i===0)ctx.moveTo(x(i),y(p[i][9]));else ctx.lineTo(x(i),y(p[i][9]));}
  ctx.lineTo(x(p.length-1),y(p[p.length-1][9]));ctx.stroke();
  ctx.fillStyle="#7c9fff20";ctx.fillRect(x(start),top,Math.max(2,x(start+visible-1)-x(start)),bottom-top);
  ctx.fillStyle=colors.text;ctx.fillText(stamp(p[0][0]),left,h-4);ctx.fillText(stamp(p[p.length-1][0]),right-70,h-4);
}
function zoom(factor,anchor=.5){
  if(!data)return;const index=start+visible*anchor;visible=Math.round(visible*factor);visible=Math.min(data.points.length,Math.max(15,visible));start=index-visible*anchor;clampView();redraw();
}
chart.addEventListener("wheel",e=>{if(!data)return;e.preventDefault();const b=chartBounds(chart.clientWidth,chart.clientHeight);zoom(e.deltaY>0?1.25:.8,Math.max(0,Math.min(1,(e.offsetX-b.left)/(b.right-b.left))));},{passive:false});
chart.addEventListener("pointerdown",e=>{if(!data)return;chart.setPointerCapture(e.pointerId);drag={x:e.clientX,start};chart.style.cursor="grabbing";});
chart.addEventListener("pointermove",e=>{hover={x:e.offsetX,y:e.offsetY};if(drag){const b=chartBounds(chart.clientWidth,chart.clientHeight);start=drag.start+(drag.x-e.clientX)*visible/(b.right-b.left);clampView();}redraw();});
function endDrag(){drag=null;chart.style.cursor="crosshair";}
chart.addEventListener("pointerup",endDrag);chart.addEventListener("pointercancel",endDrag);chart.addEventListener("pointerleave",()=>{hover=null;redraw();});
chart.addEventListener("dblclick",latest);
$("minus").onclick=()=>zoom(1.5);$("plus").onclick=()=>zoom(.67);$("latest").onclick=latest;
new ResizeObserver(redraw).observe(chart);new ResizeObserver(redraw).observe(equity);
function showResults(){
  const s=data.summary,net=s.final_equity-s.initial_equity;
  $("title").textContent=data.symbol;$("fast-label").textContent=data.fast;$("slow-label").textContent=data.slow;
  $("scope-label").textContent=data.instrument_count===1?"Full dataset":data.instrument_count+" instruments";
  $("fills-title").textContent=data.symbol+" fills";
  $("equity-value").textContent=fmt(s.final_equity);$("return").textContent=(net>=0?"+":"")+fmt(net)+" USDT ("+(net>=0?"+":"")+fmt(net/s.initial_equity*100)+"%)";
  $("return").className=net>=0?"positive":"negative";
  for(const [id,val] of Object.entries({"total-bars":data.total_bars.toLocaleString(),"open-positions":s.open_positions,initial:fmt(s.initial_equity),cash:fmt(s.cash),position:fmt(s.position,3),signals:s.signals.toLocaleString(),orders:s.orders+" / "+s.fills,rejected:s.rejected_orders,fees:fmt(s.fees),slippage:fmt(data.slippage_percent,2)+"%", "fill-count":data.fills.length.toLocaleString()+" in range","equity-range":data.points.length.toLocaleString()+" candles"}))$(id).textContent=val;
  const rows=data.fills.slice(-12).reverse().map(f=>{const tr=document.createElement("tr");for(const [i,v] of [stamp(f.time),f.side.toUpperCase(),price(f.price),fmt(f.quantity,3)].entries()){const td=document.createElement("td");td.textContent=v;if(i===1)td.className=f.side;tr.append(td);}return tr;});
  $("fills").replaceChildren(...rows);latest();
}
function setBusy(value){
  busy=value;
  for(const id of ["run","clear-schedule","symbol","chart-symbol","fast","slow","quantity"])$(id).disabled=value;
  for(const button of $("ranges").children)button.disabled=value;
}
function selectedChart(){
  return runResult.symbols.includes($("chart-symbol").value) ? $("chart-symbol").value : runResult.symbols[0];
}
async function loadChart(){
  const symbol=selectedChart();
  const query=new URLSearchParams({run_id:runResult.run_id,symbol,days});
  $("loading").hidden=false;$("loading").textContent="Loading chart…";
  const response=await fetch("/api/chart?"+query);
  if(!response.ok){const result=await response.json();throw new Error(result.error||"Chart loading failed");}
  const table=Arrow.tableFromIPC(await response.arrayBuffer());
  const meta=JSON.parse(table.schema.metadata.get("chart"));
  const columns=["time","open","high","low","close","volume","ema_fast","ema_slow","signal","equity"].map(name=>table.getChild(name));
  const points=new Array(table.numRows);
  for(let i=0;i<points.length;i++){
    points[i]=[Number(columns[0].get(i)),columns[1].get(i),columns[2].get(i),columns[3].get(i),
      columns[4].get(i),columns[5].get(i),columns[6].get(i),columns[7].get(i),columns[8].get(i),columns[9].get(i)];
  }
  data={...runResult,...meta,summary:{...runResult.summary,position:meta.position},points};
  showResults();
  $("status").textContent="● VM connected";$("status").className="status connected";$("loading").hidden=true;
}
async function refreshChart(){
  if(busy||!runResult)return;
  setBusy(true);
  try{await loadChart();}
  catch(error){$("status").textContent="Chart error";$("status").className="status error";$("loading").textContent=error.message;}
  finally{setBusy(false);}
}
async function run(){
  if(busy)return;
  const fast=Number($("fast").value),slow=Number($("slow").value),lots=Math.round(Number($("quantity").value)*1000);
  if(fast>=slow){$("status").textContent="Fast EMA must be shorter than slow EMA";$("status").className="status error";return;}
  setBusy(true);$("compute-time").textContent="Running…";$("loading").hidden=false;$("loading").textContent="Running strategy on the VM…";
  try{
    const query=new URLSearchParams({symbol:$("symbol").value,fast,slow,lots});
    const response=await fetch("/api/backtest?"+query,{method:"POST",headers:{"X-Backtest-Request":"run"}});
    const result=await response.json();if(!response.ok)throw new Error(result.error||"Replay failed");
    runResult=result;
    $("compute-time").textContent=fmt(result.compute_ms,2)+" ms";
    await loadChart();
  }catch(error){$("status").textContent="Replay error";$("status").className="status error";$("loading").textContent=error.message;$("compute-time").textContent="—";}
  finally{setBusy(false);}
}
$("clear-schedule").addEventListener("click",async()=>{
  if(busy)return;setBusy(true);
  $("status").textContent="Clearing replay index…";$("status").className="status";
  try{
    const response=await fetch("/api/schedule/clear",{method:"POST",headers:{"X-Chart-Cache":"clear"}});
    const result=await response.json();
    if(!response.ok)throw new Error(result.error||"Replay index clear failed");
    $("status").textContent=result.cleared?"Replay index cleared":"Replay index is already clear";
    $("status").className="status connected";
  }catch(error){$("status").textContent=error.message;$("status").className="status error";}
  finally{setBusy(false);}
});
$("controls").addEventListener("submit",e=>{e.preventDefault();run();});
$("symbol").addEventListener("change",()=>{ $("chart-control").hidden=$("symbol").value!=="ALL"; });
$("chart-symbol").addEventListener("change",()=>{if(runResult?.symbols.includes($("chart-symbol").value))refreshChart();});
$("ranges").addEventListener("click",e=>{const button=e.target.closest("button");if(!button||busy)return;days=Number(button.dataset.days);for(const b of $("ranges").children)b.classList.toggle("active",b===button);refreshChart();});
async function init(){
  try{const response=await fetch("/api/symbols");const symbols=await response.json();if(!response.ok)throw new Error("Cannot list instruments");$("symbol").replaceChildren(new Option("All instruments","ALL"),...symbols.map(s=>new Option(s,s)));$("chart-symbol").replaceChildren(...symbols.map(s=>new Option(s,s)));$("symbol").value=symbols.includes("BTCUSDT")?"BTCUSDT":symbols[0];$("chart-symbol").value=$("symbol").value;await run();}
  catch(error){$("loading").textContent=error.message;$("status").textContent="Connection failed";$("status").className="status error";}
}
init();
