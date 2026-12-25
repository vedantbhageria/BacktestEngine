"use strict";
const byId = id => document.getElementById(id);
const workspaces = new Map();
let symbols=[], backendLocation="VM", active=null, serial=0;
function connectedStatus(){
  byId("status").textContent=backendLocation+" connected";
  byId("status").className="status connected";
}
function createWorkspace({source=null,symbol=null}={}){
  const root=byId("workspace-template").content.firstElementChild.cloneNode(true);
  const id=++serial, chartOnly=!!source, name=(chartOnly?"Chart ":"Strategy ")+id;
  const $=role=>root.querySelector('[data-role="'+role+'"]');
  const tab=document.createElement("button");
  tab.textContent=name;
  byId("instances").append(tab);byId("workspaces").append(root);
  $("instance-name").textContent=chartOnly?name+" · "+source.name:name;
  function select(){active=id;for(const item of workspaces.values()){item.root.classList.toggle("selected",item.id===id);item.tab.classList.toggle("active",item.id===id);}}
  tab.onclick=()=>{select();root.scrollIntoView({block:"nearest"});};
  root.addEventListener("pointerdown",select);
  function setStatus(message,error=false){$("instance-status").textContent=message;$("instance-status").className=error?"negative":"muted";}
  let closed=false;

const chart = $("chart"), equity = $("equity"), grid = $("chart-grid"), annotations = $("chart-annotations"), gpuCanvas = $("chart-gpu");
const colors = { grid:"#263347", text:"#8b9ab0", up:"#42d4a2", down:"#f17884", fast:"#f5b959", slow:"#7c9fff" };
const fmt = (n, digits = 2) => Number(n).toLocaleString("en-US", {minimumFractionDigits:digits, maximumFractionDigits:digits});
const price = n => fmt(n, Math.abs(n) < 1 ? 6 : Math.abs(n) < 100 ? 4 : 2);
const utcDate=ms=>new Date(ms).toISOString().slice(0,10);
const stamp = t => new Date(t).toISOString().slice(5,16).replace("T"," ");
const PAGE_SIZE = 1024;
let data, runResult, days = 7, start = 0, visible = 220, hover = null, drag = null, scheduled = false, busy = false;
let needsBase = false, currentView = null, trace = null;
const renderMetrics = { gpuDraws: 0, gpuUploads: 0, uploadedBytes: 0, hoverDraws: 0, pageRequests: 0 };


class CandleRenderer {
  constructor(canvas) {
    const gl = canvas.getContext("webgl2", {alpha:true, antialias:false, premultipliedAlpha:true});
    if (!gl) throw new Error("WebGL 2 unavailable");
    this.gl = gl;
    const compile = (kind, source) => {
      const shader = gl.createShader(kind);
      gl.shaderSource(shader, source);
      gl.compileShader(shader);
      if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) throw new Error(gl.getShaderInfoLog(shader));
      return shader;
    };
    const vertex = compile(gl.VERTEX_SHADER, `#version 300 es
      layout(location=0) in vec4 ohlc;
      layout(location=1) in float volume;
      uniform vec2 size;
      uniform vec3 horizontal;
      uniform vec4 priceScale;
      uniform vec3 volumeScale;
      uniform float first;
      out vec4 color;
      const vec2 corners[6]=vec2[6](vec2(0,0),vec2(1,0),vec2(0,1),vec2(0,1),vec2(1,0),vec2(1,1));
      float y(float price){ return priceScale.x-(price-priceScale.z)/priceScale.w*(priceScale.x-priceScale.y); }
      void main(){
        int shape=gl_VertexID/6;
        vec2 corner=corners[gl_VertexID%6];
        float x=horizontal.x+(first+float(gl_InstanceID)+0.5)*horizontal.y;
        float width=shape==0?1.:horizontal.z;
        float top=shape==0?y(ohlc.y):shape==1?y(max(ohlc.x,ohlc.w)):volumeScale.x-volume/volumeScale.z*(volumeScale.x-volumeScale.y);
        float bottom=shape==0?y(ohlc.z):shape==1?y(min(ohlc.x,ohlc.w)):volumeScale.x;
        vec2 p=vec2(x-width/2.+corner.x*width, top+corner.y*max(shape==2?0.:1.,bottom-top));
        gl_Position=vec4(p.x/size.x*2.-1.,1.-p.y/size.y*2.,0.,1.);
        color=ohlc.w>=ohlc.x?vec4(66./255.,212./255.,162./255.,1.):vec4(241./255.,120./255.,132./255.,1.);
        if(shape==2)color.a=.35;
      }`);
    const fragment = compile(gl.FRAGMENT_SHADER, `#version 300 es
      precision mediump float;
      in vec4 color; out vec4 pixel;
      void main(){pixel=vec4(color.rgb*color.a,color.a);}`);
    const program = gl.createProgram();
    gl.attachShader(program, vertex); gl.attachShader(program, fragment); gl.linkProgram(program);
    if (!gl.getProgramParameter(program, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(program));
    gl.deleteShader(vertex); gl.deleteShader(fragment);
    this.program = program;
    this.uniforms = Object.fromEntries(["size","horizontal","priceScale","volumeScale","first"].map(name=>[name,gl.getUniformLocation(program,name)]));
    this.buffers = new Map();
    gl.useProgram(program);
    gl.enable(gl.BLEND); gl.blendFunc(gl.ONE,gl.ONE_MINUS_SRC_ALPHA);
    for(let i=0;i<2;i++){gl.enableVertexAttribArray(i);gl.vertexAttribDivisor(i,1);}
  }
  reset() {
    for(const buffer of this.buffers.values()) this.gl.deleteBuffer(buffer);
    this.buffers.clear();
  }
  upload(page, origin) {
    if(this.buffers.has(page))return this.buffers.get(page);
    const gl=this.gl, values=new Float32Array(page.points.length*5);
    for(let i=0;i<page.points.length;i++){
      const p=page.points[i], at=i*5;
      values[at]=p[1]-origin; values[at+1]=p[2]-origin;
      values[at+2]=p[3]-origin; values[at+3]=p[4]-origin; values[at+4]=p[5];
    }
    const buffer=gl.createBuffer();gl.bindBuffer(gl.ARRAY_BUFFER,buffer);
    gl.bufferData(gl.ARRAY_BUFFER,values,gl.STATIC_DRAW);
    this.buffers.set(page,buffer);
    renderMetrics.gpuUploads++;renderMetrics.uploadedBytes+=values.byteLength;
    return buffer;
  }
  draw(view) {
    const gl=this.gl, {w,h,b,step,candleWidth,lo,hi,maxVol,volTop,segments}=view;
    const dpr=window.devicePixelRatio||1, width=Math.max(1,Math.round(w*dpr)),height=Math.max(1,Math.round(h*dpr));
    if(gpuCanvas.width!==width||gpuCanvas.height!==height){gpuCanvas.width=width;gpuCanvas.height=height;}
    gl.viewport(0,0,width,height);gl.disable(gl.SCISSOR_TEST);
    gl.clearColor(0,0,0,0);gl.clear(gl.COLOR_BUFFER_BIT);
    gl.enable(gl.SCISSOR_TEST);
    gl.scissor(Math.round(b.left*dpr),Math.round((h-b.volBottom)*dpr),
      Math.max(0,Math.round((b.right-b.left)*dpr)),Math.max(0,Math.round((b.volBottom-b.top)*dpr)));
    gl.useProgram(this.program);
    const u=this.uniforms;
    gl.uniform2f(u.size,w,h);gl.uniform3f(u.horizontal,b.left,step,candleWidth);
    gl.uniform4f(u.priceScale,b.bottom,b.top,lo-data.origin,hi-lo);
    gl.uniform3f(u.volumeScale,b.volBottom,volTop,Math.max(maxVol,1e-20));
    for(const segment of segments){
      gl.bindBuffer(gl.ARRAY_BUFFER,this.upload(segment.page,data.origin));
      gl.vertexAttribPointer(0,4,gl.FLOAT,false,20,segment.offset*20);
      gl.vertexAttribPointer(1,1,gl.FLOAT,false,20,segment.offset*20+16);
      gl.uniform1f(u.first,segment.index);
      gl.drawArraysInstanced(gl.TRIANGLES,0,18,segment.count);
    }
    renderMetrics.gpuDraws++;
  }
}
let gpu;
function initializeGPU(){
  try{gpu=new CandleRenderer(gpuCanvas);gpuCanvas.hidden=false;}
  catch(error){gpu=null;gpuCanvas.hidden=true;console.warn("WebGL candle rendering unavailable",error);}
}
initializeGPU();
gpuCanvas.addEventListener("webglcontextlost",event=>{event.preventDefault();gpu=null;gpuCanvas.hidden=true;redraw();});
gpuCanvas.addEventListener("webglcontextrestored",()=>{initializeGPU();redraw();});
function resize(canvas) {
  const rect = canvas.getBoundingClientRect(), dpr = window.devicePixelRatio || 1;
  const w = Math.max(1, Math.round(rect.width * dpr)), h = Math.max(1, Math.round(rect.height * dpr));
  if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr,0,0,dpr,0,0); ctx.clearRect(0,0,rect.width,rect.height);
  ctx.font = "11px Segoe UI, sans-serif";
  return { ctx, w:rect.width, h:rect.height };
}
function redraw(full=true) {
  needsBase ||= full;
  if (closed||scheduled) return;
  scheduled = true;
  requestAnimationFrame(() => {
    scheduled = false;
    if(needsBase){needsBase=false;const began=trace?performance.now():0;drawChart();if(trace)trace.push(performance.now()-began);drawEquity();}
    drawHover();
  });
}
function clampView() {
  if (!data) return;
  visible = Math.min(data.totalRows, Math.max(15, Math.round(visible)));
  start = Math.min(data.totalRows-visible, Math.max(0, Math.round(start)));
}
function latest() { if (!data) return; visible=Math.min(220,data.totalRows); start=data.totalRows-visible; hover=null; redraw(); }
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
function installPages(state, payload) {
  const relative = payload.meta.offset-state.rangeStart;
  for(let i=0;i<payload.points.length;i+=PAGE_SIZE){
    const points=payload.points.slice(i,i+PAGE_SIZE);
    const first=points[0][0],last=points[points.length-1][0];
    const key=(relative+i)/PAGE_SIZE;
    state.pages.set(key,{points,fills:payload.meta.fills.filter(fill=>fill.time>=first&&fill.time<=last)});
  }
}
async function fetchChartSlice(runId,symbol,offset,rows,overviewDays=0){
  const query=new URLSearchParams({run_id:runId,symbol,offset,rows,days:overviewDays});
  renderMetrics.pageRequests++;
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
  return {meta,points};
}
function requestPages(state, first, last, required=true){
  let page=first;
  while(page<=last){
    if(state.pages.has(page)||state.pending.has(page)){page++;continue;}
    const from=page;
    while(page<=last&&!state.pages.has(page)&&!state.pending.has(page))page++;
    const to=page, count=Math.min(state.totalRows-from*PAGE_SIZE,(to-from)*PAGE_SIZE);
    const job=fetchChartSlice(state.run_id,state.symbol,state.rangeStart+from*PAGE_SIZE,count).then(payload=>{
      if(!closed&&data===state){
        installPages(state,payload);
        connectedStatus();
        redraw();
      }
    }).catch(error=>{
      if(!closed&&data===state&&required){$("loading").hidden=false;$("loading").textContent=error.message;
        setStatus("Chart error",true);}
    }).finally(()=>{for(let n=from;n<to;n++)state.pending.delete(n);});
    for(let n=from;n<to;n++)state.pending.set(n,job);
  }
}
function visibleSegments(){
  const end=start+visible,first=Math.floor(start/PAGE_SIZE),last=Math.floor((end-1)/PAGE_SIZE);
  const segments=[],p=[];
  for(let key=first;key<=last;key++){
    const page=data.pages.get(key);
    if(!page){
      $("loading").hidden=false;$("loading").textContent="Loading requested candles…";
      requestPages(data,first,last);
      return null;
    }
    const offset=Math.max(start-key*PAGE_SIZE,0),count=Math.min(page.points.length,end-key*PAGE_SIZE)-offset;
    segments.push({page,offset,count,index:p.length});
    for(let i=offset;i<offset+count;i++)p.push(page.points[i]);
  }
  // Fetch only the neighboring page when approaching a loaded boundary.
  if(start-first*PAGE_SIZE<128&&first>0)requestPages(data,first-1,first-1,false);
  if((last+1)*PAGE_SIZE-end<128&&(last+1)*PAGE_SIZE<data.totalRows)requestPages(data,last+1,last+1,false);
  return {p,segments};
}
function drawChart() {
  if(!data)return;
  clampView();
  const view=visibleSegments(); if(!view)return;
  const {p,segments}=view,{ctx,w,h}=resize(grid), b=chartBounds(w,h);
  const annotation=resize(annotations).ctx;
  if(w<100||h<100||!p.length)return;
  $("loading").hidden=true;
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
  const candleWidth=Math.max(.6,Math.min(12,step*.7));
  annotation.save();annotation.beginPath();annotation.rect(b.left,b.top,b.right-b.left,b.volBottom-b.top);annotation.clip();
  if(gpu)gpu.draw({w,h,b,step,candleWidth,lo,hi,maxVol,volTop,segments});
  else {
    for(let i=0;i<p.length;i++){
      const r=p[i],px=x(i),color=r[4]>=r[1]?colors.up:colors.down;
      line(annotation,px,y(r[2]),px,y(r[3]),color);
      annotation.fillStyle=color;annotation.fillRect(px-candleWidth/2,Math.min(y(r[1]),y(r[4])),candleWidth,Math.max(1,Math.abs(y(r[1])-y(r[4]))));
      annotation.globalAlpha=.35;annotation.fillRect(px-candleWidth/2,vy(r[5]),candleWidth,b.volBottom-vy(r[5]));annotation.globalAlpha=1;
    }
  }
  series(annotation,p,x,y,6,colors.fast);series(annotation,p,x,y,7,colors.slow);
  for(let i=0;i<p.length;i++){if(p[i][8])triangle(annotation,x(i),p[i][8]>0?y(p[i][3])+10:y(p[i][2])-10,p[i][8]>0);}
  const first=p[0][0],last=p[p.length-1][0];
  for(const segment of segments)for(const f of segment.page.fills){
    if(f.time<first||f.time>last)continue;const i=Math.round((f.time-first)/data.interval_ms);if(p[i]?.[0]!==f.time)continue;
    annotation.beginPath();annotation.arc(x(i),Math.min(b.bottom-4,Math.max(b.top+4,y(f.price))),4,0,Math.PI*2);
    annotation.fillStyle=f.side==="buy"?colors.up:colors.down;annotation.fill();annotation.strokeStyle="#e8eef6";annotation.lineWidth=1;annotation.stroke();
  }
  annotation.restore();
  currentView={p,b,step,x,lo,hi,start,visible};
  $("window").textContent=stamp(first)+" — "+stamp(last)+" · "+p.length.toLocaleString()+" bars · Drag / scroll";
}
function drawHover(){
  const {ctx}=resize(chart);
  if(!currentView||currentView.start!==start||currentView.visible!==visible)return;
  const {p,b,step,x,lo,hi}=currentView;
  renderMetrics.hoverDraws++;
  let idx=p.length-1;
  if(hover&&hover.x>=b.left&&hover.x<=b.right&&hover.y>=b.top&&hover.y<=b.volBottom){
    idx=Math.min(p.length-1,Math.max(0,Math.floor((hover.x-b.left)/step)));
    ctx.setLineDash([3,4]);line(ctx,x(idx),b.top,x(idx),b.volBottom,"#9dabc0");
    if(hover.y<b.bottom){line(ctx,b.left,hover.y,b.right,hover.y,"#9dabc0");ctx.fillStyle="#34445b";ctx.fillRect(b.right,hover.y-10,80,20);ctx.fillStyle="#fff";ctx.fillText(price(hi-(hover.y-b.top)/(b.bottom-b.top)*(hi-lo)),b.right+5,hover.y+4);}
    ctx.setLineDash([]);
  }
  const r=p[idx];$("readout").textContent=stamp(r[0])+" UTC   O "+price(r[1])+"   H "+price(r[2])+"   L "+price(r[3])+"   C "+price(r[4])+"   EMA "+(r[6]===null?"—":price(r[6]))+" / "+(r[7]===null?"—":price(r[7]))+"   Vol "+fmt(r[5]);
}
function drawEquity(){
  const {ctx,w,h}=resize(equity);if(!data||!data.overview.equity.length)return;
  const p=data.overview.equity,left=12,right=w-80,top=12,bottom=h-19;
  let lo=Infinity,hi=-Infinity;
  for(const r of p){lo=Math.min(lo,r[1]);hi=Math.max(hi,r[1]);}
  if(hi===lo){hi+=1;lo-=1;}
  const x=i=>left+i/Math.max(1,data.totalRows-1)*(right-left),y=v=>bottom-(v-lo)/(hi-lo)*(bottom-top);
  ctx.fillStyle=colors.text;
  for(let i=0;i<3;i++){const v=lo+(hi-lo)*i/2;line(ctx,left,y(v),right,y(v),colors.grid);ctx.fillText(fmt(v,0),right+6,y(v)+4);}
  ctx.beginPath();ctx.strokeStyle=colors.up;ctx.lineWidth=1.3;
  for(let i=0;i<p.length;i++){if(i===0)ctx.moveTo(x(p[i][0]),y(p[i][1]));else ctx.lineTo(x(p[i][0]),y(p[i][1]));}
  ctx.stroke();
  ctx.fillStyle="#7c9fff20";ctx.fillRect(x(start),top,Math.max(2,x(start+visible-1)-x(start)),bottom-top);
  ctx.fillStyle=colors.text;ctx.fillText(stamp(data.overview.first_time),left,h-4);ctx.fillText(stamp(data.overview.last_time),right-70,h-4);
}
function zoom(factor,anchor=.5){
  if(!data)return;const index=start+visible*anchor;visible=Math.round(visible*factor);visible=Math.min(data.totalRows,Math.max(15,visible));start=index-visible*anchor;clampView();redraw();
}
chart.addEventListener("wheel",e=>{if(!data)return;e.preventDefault();const b=chartBounds(chart.clientWidth,chart.clientHeight);zoom(e.deltaY>0?1.25:.8,Math.max(0,Math.min(1,(e.offsetX-b.left)/(b.right-b.left))));},{passive:false});
chart.addEventListener("pointerdown",e=>{if(!data)return;chart.setPointerCapture(e.pointerId);drag={x:e.clientX,start};chart.style.cursor="grabbing";});
chart.addEventListener("pointermove",e=>{hover={x:e.offsetX,y:e.offsetY};if(drag){const b=chartBounds(chart.clientWidth,chart.clientHeight);start=drag.start+(drag.x-e.clientX)*visible/(b.right-b.left);clampView();}redraw(!!drag);});
function endDrag(){drag=null;chart.style.cursor="crosshair";}
chart.addEventListener("pointerup",endDrag);chart.addEventListener("pointercancel",endDrag);chart.addEventListener("pointerleave",()=>{hover=null;redraw(false);});
chart.addEventListener("dblclick",latest);
$("minus").onclick=()=>zoom(1.5);$("plus").onclick=()=>zoom(.67);$("latest").onclick=latest;
const observer=new ResizeObserver(()=>redraw());observer.observe(chart);observer.observe(equity);
function showResults(data){
  const s=data.summary,net=s.final_equity-s.initial_equity;
  $("title").textContent=data.symbol;$("fast-label").textContent=data.fast;$("slow-label").textContent=data.slow;
  const from=utcDate(data.first_open_ms),through=utcDate(data.last_open_ms);
  $("scope-label").textContent=from===through?from:from+" – "+through;
  $("fills-title").textContent=data.symbol+" fills";
  $("equity-value").textContent=fmt(s.final_equity);$("return").textContent=(net>=0?"+":"")+fmt(net)+" USDT ("+(net>=0?"+":"")+fmt(net/s.initial_equity*100)+"%)";
  $("return").className=net>=0?"positive":"negative";
  for(const [id,val] of Object.entries({"total-bars":data.total_bars.toLocaleString(),"open-positions":s.open_positions,initial:fmt(s.initial_equity),cash:fmt(s.cash),signals:s.signals.toLocaleString(),orders:s.orders+" / "+s.fills,rejected:s.rejected_orders,fees:fmt(s.fees),slippage:fmt(data.slippage_percent,2)+"%"}))$(id).textContent=val;
  if(data.summary_only)return;
  $("position").textContent=fmt(s.position,3);
  for(const [id,val] of Object.entries({"fill-count":data.overview.fill_count.toLocaleString()+" in range","equity-range":data.totalRows.toLocaleString()+" candles"}))$(id).textContent=val;
  const rows=data.overview.recent_fills.slice().reverse().map(f=>{const tr=document.createElement("tr");for(const [i,v] of [stamp(f.time),f.side.toUpperCase(),price(f.price),fmt(f.quantity,3)].entries()){const td=document.createElement("td");td.textContent=v;if(i===1)td.className=f.side;tr.append(td);}return tr;});
  $("fills").replaceChildren(...rows);latest();
}
function setBusy(value){
  busy=value;
  for(const id of ["run","symbol","chart-symbol","fast","slow","quantity","start-date","end-date","capture","close"])$(id).disabled=value;
  for(const button of $("ranges").children)button.disabled=value;
}
function selectedChart(){
  return runResult.symbols.includes($("chart-symbol").value) ? $("chart-symbol").value : runResult.symbols[0];
}
async function loadChart(){
  const symbol=selectedChart();
  $("loading").hidden=false;$("loading").textContent="Loading chart…";
  const historyRows=runResult.total_bars/runResult.instrument_count;
  const rangeStart=Math.max(0,historyRows-days*1440),rangeRows=historyRows-rangeStart;
  const firstPage=Math.floor(Math.max(0,rangeRows-220)/PAGE_SIZE);
  const offset=rangeStart+firstPage*PAGE_SIZE;
  const payload=await fetchChartSlice(runResult.run_id,symbol,offset,historyRows-offset,days);
  const meta=payload.meta;
  if(!meta.overview)throw new Error("Chart gateway must support viewport overview metadata");
  root.classList.remove("summary-only");
  if(gpu)gpu.reset();
  currentView=null;
  data={...runResult,...meta,summary:{...runResult.summary,position:meta.position},
    totalRows:meta.overview.rows,rangeStart:meta.overview.range_start,
    origin:payload.points[payload.points.length-1][4],pages:new Map(),pending:new Map()};
  installPages(data,payload);
  showResults(data);
  setStatus("Ready");$("loading").hidden=true;
}
async function refreshChart(){
  if(busy||!runResult?.run_id)return;
  setBusy(true);
  try{await loadChart();}
  catch(error){setStatus("Chart error",true);$("loading").textContent=error.message;}
  finally{setBusy(false);}
}
async function run(){
  if(busy)return;
  const fast=Number($("fast").value),slow=Number($("slow").value),lots=Math.round(Number($("quantity").value)*1000);
  const startDate=$("start-date").value,endDate=$("end-date").value;
  if(startDate&&endDate&&startDate>endDate){setStatus("Start date must be on or before end date",true);return;}
  if(fast>=slow){setStatus("Fast EMA must be shorter than slow EMA",true);return;}
  setBusy(true);setStatus("Running");$("compute-time").textContent="Running…";$("loading").hidden=false;$("loading").textContent="Running strategy…";
  try{
    const query=new URLSearchParams({symbol:$("symbol").value,fast,slow,lots});
    if($("capture").value==="summary")query.set("summary_only","true");
    if(startDate)query.set("start_date",startDate);
    if(endDate)query.set("end_date",endDate);
    const response=await fetch("/api/backtest?"+query,{method:"POST",headers:{"X-Backtest-Request":"run"}});
    const result=await response.json();if(!response.ok)throw new Error(result.error||"Replay failed");
    if($("capture").value==="summary"&&!result.summary_only)throw new Error("Update the local backtest service to enable Summary only");
    runResult=result;
    $("compute-time").textContent=fmt(result.compute_ms,2)+" ms";
    if(result.summary_only){
      root.classList.add("summary-only");
      data=null;currentView=null;
      if(gpu)gpu.reset();
      $("loading").hidden=true;
      const holdings=result.symbols.map((symbol,index)=>[symbol,result.positions[index]]);
      holdings.sort((a,b)=>Math.abs(b[1])-Math.abs(a[1]));
      $("position-count").textContent=result.summary.open_positions+" open / "+holdings.length;
      $("positions").replaceChildren(...holdings.map(([symbol,quantity])=>{
        const tr=document.createElement("tr");
        tr.insertCell().textContent=symbol;
        tr.insertCell().textContent=fmt(quantity,3);
        return tr;
      }));
      showResults(result);
      setStatus("Summary ready");
      return;
    }
    const preferred=$("chart-symbol").value;
    $("chart-symbol").replaceChildren(...result.symbols.map(s=>new Option(s,s)));
    $("chart-symbol").value=result.symbols.includes(preferred)?preferred:result.symbols[0];
    await loadChart();
  }catch(error){setStatus("Replay error",true);$("loading").textContent=error.message;$("compute-time").textContent="—";}
  finally{setBusy(false);}
}
$("controls").addEventListener("submit",e=>{e.preventDefault();run();});

$("chart-symbol").addEventListener("change",()=>{if(runResult?.symbols.includes($("chart-symbol").value))refreshChart();});
$("ranges").addEventListener("click",e=>{const button=e.target.closest("button");if(!button||busy)return;days=Number(button.dataset.days);for(const b of $("ranges").children)b.classList.toggle("active",b===button);refreshChart();});
$("symbol").replaceChildren(new Option("All instruments","ALL"),...symbols.map(s=>new Option(s,s)));
$("symbol").value=symbol||"ALL";
$("chart-symbol").replaceChildren(...symbols.map(s=>new Option(s,s)));
$("chart-symbol").value=symbols.includes(symbol)?symbol:symbols.includes("BTCUSDT")?"BTCUSDT":symbols[0];
$("chart-control").hidden=false;
const item={id,name,root,tab,renderMetrics,get result(){return runResult;},get busy(){return busy;},select,
  get totalRows(){return data?.totalRows;},get renderedStart(){return currentView?.start;},get renderer(){return gpu?"WebGL 2":"Canvas";},
  setViewport(first,count){start=first;visible=count;clampView();redraw();},
  setHover(x,y){hover={x,y};redraw(false);},
  startTrace(){trace=[];},stopTrace(){const samples=trace;trace=null;return samples;},
  openSymbol(value){if(runResult?.run_id&&runResult.symbols.includes(value)&&!busy){$("chart-symbol").value=value;refreshChart();}
    else if(!busy&&!chartOnly){$("symbol").replaceChildren(new Option("All instruments","ALL"),...symbols.map(s=>new Option(s,s)));$("symbol").value=value;run();}}};
workspaces.set(id,item);select();
$("close").onclick=()=>{if(busy)return;closed=true;observer.disconnect();if(gpu){gpu.reset();gpu.gl.getExtension("WEBGL_lose_context")?.loseContext();}root.remove();tab.remove();workspaces.delete(id);if(active===id){active=null;[...workspaces.values()].at(-1)?.select();}};
if(chartOnly){
  runResult=source.result;
  $("start-date").value=utcDate(runResult.first_open_ms);
  $("end-date").value=utcDate(runResult.last_open_ms);
  $("controls").classList.add("chart-only");
  $("chart-symbol").replaceChildren(...runResult.symbols.map(s=>new Option(s,s)));
  $("compute-time").textContent=fmt(runResult.compute_ms,2)+" ms";
  refreshChart();
}else if(symbol){run();}
else {$("loading").textContent="Configure the strategy and press Run strategy";}
return item;
}
function drawWatchlist(){
  const search=byId("search-symbol").value.toUpperCase();
  byId("watchlist").replaceChildren(...symbols.filter(s=>s.includes(search)).map(symbol=>{
    const button=document.createElement("button");button.textContent=symbol;
    button.onclick=()=>{const current=workspaces.get(active);if(current)current.openSymbol(symbol);else createWorkspace({symbol});};return button;
  }));
}
byId("search-symbol").oninput=drawWatchlist;
byId("new-strategy").onclick=()=>createWorkspace();
byId("new-chart").onclick=()=>{const source=workspaces.get(active);if(source?.result?.run_id)createWorkspace({source});else if(source?.result?.summary_only)byId("status").textContent="Run with Full charts to open a chart";else byId("status").textContent="Complete a strategy first to open a chart";};
byId("tile").onclick=()=>byId("workspaces").classList.toggle("stacked");
byId("clear-schedule").onclick=async()=>{
  const button=byId("clear-schedule");button.disabled=true;
  try{const response=await fetch("/api/schedule/clear",{method:"POST",headers:{"X-Chart-Cache":"clear"}});const result=await response.json();if(!response.ok)throw Error(result.error);byId("status").textContent=result.cleared?"Replay index cleared":"Replay index already clear";}
  catch(error){byId("status").textContent=error.message;}
  finally{button.disabled=false;}
};
window.workspaceMetrics=()=>[...workspaces.values()].map(w=>({id:w.id,...w.renderMetrics}));
async function init(){
  try{const response=await fetch("/api/symbols");symbols=await response.json();if(!response.ok)throw Error("Cannot list instruments");backendLocation=response.headers.get("X-Backtest-Location")||"VM";connectedStatus();drawWatchlist();createWorkspace({symbol:symbols.includes("BTCUSDT")?"BTCUSDT":symbols[0]});}
  catch(error){byId("status").textContent=error.message;byId("status").className="status error";}
}
init();
