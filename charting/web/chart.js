// The candle chart and its equity curve. State changes only mark a layer as
// stale, and one animation frame redraws whatever is stale:
//   candles   grid, candles, averages and markers, when the view or data changes
//   pointer   crosshair, picked candle and readout, also when the pointer moves
//   equity    curve, only when the range, data or size changes
import {PAGE_SIZE,MAX_LEVEL,BUY,SELL} from "./candles.js";
import {CandleRenderer,FIELDS} from "./renderer.js";
import {clock,number,price,stamp,whole} from "./format.js";

const colors={grid:"#1b2636",text:"#8b99ae",strong:"#e2e8f1",up:"#22ab94",down:"#ef5350",fast:"#c98500",slow:"#5b82e8",equity:"#b9c5d6",label:"#33425a"};
const FONT='11px "Segoe UI Variable Text","Segoe UI",system-ui,sans-serif';
const AXIS=74, START_BARS=220, MIN_BARS=15, DAY=1440;
const MARKER_LEVEL=2; // signals and fills would overlap when zoomed out further
const TIME_STEPS=[1,2,5,10,15,30,60,120,240,480,720,DAY,2*DAY,5*DAY,10*DAY,30*DAY];

export class Chart{
  /** `parts` are the page elements. `events` has onLoading, onError, onView and onPick. */
  constructor(parts,events){
    this.parts=parts;this.events=events;
    this.metrics={gpuDraws:0,uploadedBytes:0,hoverDraws:0,equityDraws:0};
    this.history=null;this.days=7;this.start=0;this.visible=START_BARS;
    this.hover=null;this.equityHover=null;this.picked=null;this.drag=null;this.view=null;this.stale={};this.frame=0;this.trace=null;
    this.scratch=new Float32Array(0);
    this.layers=Object.fromEntries(["grid","marks","pointer","equity"].map(name=>[name,{canvas:parts[name],context:parts[name].getContext("2d")}]));
    this.box={w:0,h:0};this.equityBox={w:0,h:0};
    this.renderer=new CandleRenderer(parts.gpu,colors,this.metrics,()=>this.invalidate());
    this.observer=new ResizeObserver(entries=>{
      for(const {target,contentRect:{width:w,height:h}} of entries){
        if(target===parts.pointer)this.box={w,h};else this.equityBox={w,h};
      }
      this.invalidate("candles","equity");
    });
    this.observer.observe(parts.pointer);this.observer.observe(parts.equity);
    this.listen(parts.pointer);this.listenEquity(parts.equity);
  }

  get rangeStart(){return Math.max(0,this.history.rows-this.days*DAY);}
  get rangeRows(){return this.history.rows-this.rangeStart;}

  /** Pages needed for the latest candles of a history. */
  static latestPages(history,days){
    const rows=Math.min(history.rows,days*DAY,START_BARS);
    return [Math.floor((history.rows-rows)/PAGE_SIZE),Math.floor((history.rows-1)/PAGE_SIZE)];
  }
  show(history,days){
    this.history=history;this.days=days;this.drag=null;
    this.latest();this.invalidate("equity");
  }
  clear(){this.history=null;this.view=null;this.invalidate("candles","equity");}
  latest(){this.setView(Infinity,START_BARS);}
  fit(){this.setView(0,Infinity);}
  setView(start,visible){
    if(!this.history)return;
    this.visible=Math.min(this.rangeRows,Math.max(MIN_BARS,visible));
    this.start=Math.min(this.history.rows-this.visible,Math.max(this.rangeStart,start));
    this.invalidate();
  }
  /** Marks a candle on both charts and moves to it. `null` removes the mark. */
  mark(row){
    this.picked=row;
    if(row!==null&&row>=this.rangeStart&&(row<this.start||row>=this.start+this.visible))this.setView(row-this.visible/2,this.visible);
    this.invalidate("pointer");
  }
  /** Moves by a share of the visible width. */
  pan(share){this.setView(this.start+share*this.visible,this.visible);}
  zoom(factor,anchor=.5){
    const at=this.start+this.visible*anchor, visible=Math.min(this.rangeRows,Math.max(MIN_BARS,this.visible*factor));
    this.setView(at-visible*anchor,visible);
  }

  invalidate(...layers){
    for(const layer of layers.length?layers:["candles"])this.stale[layer]=true;
    this.frame||=requestAnimationFrame(()=>{
      const stale=this.stale;
      this.frame=0;this.stale={};
      if(stale.candles){
        const began=this.trace&&performance.now();
        this.drawCandles();
        this.trace?.push(performance.now()-began);
      }
      if(stale.equity)this.drawEquity();
      this.drawPointer();
      this.placeMarks();
    });
  }
  prepare(layer,{w,h}){
    const {canvas,context}=this.layers[layer], dpr=this.sizeCanvas(canvas,w,h);
    context.setTransform(dpr,0,0,dpr,0,0);context.clearRect(0,0,w,h);
    context.font=FONT;
    return context;
  }
  sizeCanvas(canvas,w,h){
    const dpr=window.devicePixelRatio||1, width=Math.max(1,Math.round(w*dpr)), height=Math.max(1,Math.round(h*dpr));
    if(canvas.width!==width)canvas.width=width;
    if(canvas.height!==height)canvas.height=height;
    return dpr;
  }

  drawCandles(){
    const {w,h}=this.box, history=this.history;
    if(w<120||h<120)return; // hidden or collapsed
    const grid=this.prepare("grid",this.box), marks=this.prepare("marks",this.box);
    const dpr=this.sizeCanvas(this.parts.gpu,w,h);
    const plot={left:8,right:w-AXIS,top:26,bottom:h-Math.max(56,h*.18),floor:h-20};
    // A saved run without its charts has no instrument.
    if(!history?.symbol){this.view=null;this.renderer.draw(marks,{w,h,dpr},plot,0,this.scratch,0);return;}

    // Merge candles until each is at least a pixel wide, so the work per frame
    // depends on the screen and not on the length of the history.
    const {start,visible}=this, end=start+visible, step=(plot.right-plot.left)/visible;
    let level=0;
    while(level<MAX_LEVEL&&step*(1<<level)<1)level++;
    const span=1<<level, firstBar=Math.floor(start/span), lastBar=Math.min(Math.ceil(end/span),Math.ceil(history.rows/span))-1;
    const perPage=PAGE_SIZE/span, firstPage=Math.floor(firstBar/perPage), lastPage=Math.floor(lastBar/perPage);
    this.fetch(firstPage,lastPage);

    let lo=Infinity, hi=-Infinity, most=0;
    const each=visit=>{
      for(let n=firstPage;n<=lastPage;n++){
        const bars=history.pages[n]?.level(level), base=n*perPage;
        if(!bars)continue;
        for(let i=Math.max(0,firstBar-base),stop=Math.min(bars.count,lastBar-base+1);i<stop;i++)visit(bars,i,base+i);
      }
    };
    each((bars,i)=>{
      const fast=bars.ema_fast[i], slow=bars.ema_slow[i];
      if(bars.low[i]<lo)lo=bars.low[i];
      if(bars.high[i]>hi)hi=bars.high[i];
      if(fast<lo)lo=fast;if(fast>hi)hi=fast;if(slow<lo)lo=slow;if(slow>hi)hi=slow;
      if(bars.volume[i]>most)most=bars.volume[i];
    });
    const complete=history.hasPages(firstPage,lastPage);
    if(hi<lo){this.view=null;this.renderer.draw(marks,{w,h,dpr},plot,0,this.scratch,0);return;}
    const room=Math.max(hi-lo,Math.abs(hi)*.00002,1e-8)*.13;
    lo-=room;hi+=room;
    const scale=(plot.bottom-plot.top)/(hi-lo), y=value=>plot.bottom-(value-lo)*scale;
    const volumeScale=(plot.floor-plot.bottom-12)/Math.max(most,1e-20);
    const x=row=>plot.left+(row-start)*step;
    this.drawGrid(grid,plot,lo,hi,y,x,step);

    const total=lastBar-firstBar+1;
    if(this.scratch.length<total*FIELDS)this.scratch=new Float32Array(total*FIELDS*2);
    const out=this.scratch;
    let count=0;
    each((bars,i,bar)=>{
      const at=count++*FIELDS;
      out[at]=x((bar+.5)*span);out[at+1]=y(bars.high[i]);out[at+2]=y(bars.low[i]);
      out[at+3]=y(bars.open[i]);out[at+4]=y(bars.close[i]);out[at+5]=plot.floor-bars.volume[i]*volumeScale;
    });
    const width=Math.max(.6,Math.min(12,step*span*.7));
    marks.save();marks.beginPath();marks.rect(plot.left,plot.top,plot.right-plot.left,plot.floor-plot.top);marks.clip();
    this.renderer.draw(marks,{w,h,dpr},plot,width,out,count);
    marks.lineWidth=1.5;marks.lineJoin="round";
    for(const [name,period,color] of [["ema_fast",history.run.fast,colors.fast],["ema_slow",history.run.slow,colors.slow]]){
      if(period*step<4)continue; // it would only trace the candles
      let previous=-2;
      marks.beginPath();
      each((bars,i,bar)=>{
        const value=bars[name][i];
        if(value!==value)return;
        if(previous===bar-1)marks.lineTo(x((bar+.5)*span),y(value));else marks.moveTo(x((bar+.5)*span),y(value));
        previous=bar;
      });
      marks.strokeStyle=color;marks.stroke();
    }
    if(level<=MARKER_LEVEL){
      this.drawSignals(marks,each,x,y,span);
      this.drawFills(marks,plot,history,firstPage,lastPage,x,y);
    }
    marks.restore();
    this.view={history,start,visible,plot,step,span,level,firstBar,lastBar,lo,hi,complete};
    this.events.onView(this.describe());
  }
  describe(){
    const {history,start,visible,span,level}=this.view, first=Math.floor(start), last=Math.min(history.rows,Math.ceil(start+visible))-1;
    return stamp(history.time(first))+" to "+stamp(history.time(last))+", "+whole(last-first+1)+" candles"+
      (span>1?", drawn as "+span+"-minute candles":"")+(level>MARKER_LEVEL?". Zoom in for signals and fills":"");
  }
  drawGrid(context,plot,lo,hi,y,x,step){
    context.strokeStyle=colors.grid;context.fillStyle=colors.text;context.lineWidth=1;context.beginPath();
    const rough=(hi-lo)/Math.max(2,(plot.bottom-plot.top)/64), power=10**Math.floor(Math.log10(rough));
    const tick=[1,2,5,10].find(size=>size*power>=rough)*power;
    for(let value=Math.ceil(lo/tick)*tick;value<=hi;value+=tick){
      const at=Math.round(y(value))+.5;
      context.moveTo(plot.left,at);context.lineTo(plot.right,at);context.fillText(price(value),plot.right+7,at+4);
    }
    const history=this.history, minutes=TIME_STEPS.find(size=>size*step>=92)??30*DAY, size=minutes*60000;
    const origin=history.run.first_open_ms, from=origin+this.start*60000, to=from+this.visible*60000;
    context.textAlign="center";
    for(let time=Math.ceil(from/size)*size;time<to;time+=size){
      const at=Math.round(x((time-origin)/60000))+.5;
      context.moveTo(at,plot.top);context.lineTo(at,plot.floor);
      if(at>plot.left+16&&at<plot.right-10)context.fillText(time%(DAY*60000)?clock(time):stamp(time).slice(0,5),at,plot.floor+14);
    }
    context.textAlign="left";
    context.moveTo(plot.left,plot.bottom+6.5);context.lineTo(plot.right,plot.bottom+6.5);
    context.stroke();
  }
  drawSignals(context,each,x,y,span){
    for(const [mark,color,way] of [[BUY,colors.up,1],[SELL,colors.down,-1]]){
      context.beginPath();
      each((bars,i,bar)=>{
        if(!(bars.marks[i]&mark))return;
        const cx=x((bar+.5)*span), cy=way>0?y(bars.low[i])+10:y(bars.high[i])-10;
        context.moveTo(cx,cy-4*way);context.lineTo(cx-4,cy+4*way);context.lineTo(cx+4,cy+4*way);context.closePath();
      });
      context.strokeStyle=color;context.stroke();
    }
  }
  drawFills(context,plot,history,firstPage,lastPage,x,y){
    for(const buy of [true,false]){
      context.beginPath();
      for(let n=firstPage;n<=lastPage;n++)for(const fill of history.pages[n]?.fills??[]){
        const cx=x(fill.row+.5), cy=Math.min(plot.bottom-4,Math.max(plot.top+4,y(fill.price)));
        if(fill.buy!==buy||cx<plot.left-4||cx>plot.right+4)continue;
        context.moveTo(cx+4,cy);context.arc(cx,cy,4,0,Math.PI*2);
      }
      context.fillStyle=buy?colors.up:colors.down;context.fill();
      context.strokeStyle=colors.strong;context.lineWidth=1;context.stroke();
    }
  }
  /** Requests what the view lacks, plus the pages next to it. */
  fetch(first,last){
    const history=this.history, end=history.pages.length-1;
    if(!history.hasPages(first,last)){
      this.events.onLoading(true);
      history.load(first,last).then(()=>{
        if(this.history!==history)return;
        this.events.onLoading(false);this.invalidate();
      },error=>{if(this.history===history){this.events.onLoading(false);this.events.onError(error);}});
      return;
    }
    const near=Math.min(4,last-first+1), before=Math.max(Math.floor(this.rangeStart/PAGE_SIZE),first-near), after=Math.min(end,last+near);
    // A failed early request is repeated, and reported, once it is needed.
    if(before<first&&!history.hasPages(before,first-1))history.load(before,first-1).catch(()=>{});
    if(after>last&&!history.hasPages(last+1,after))history.load(last+1,after).catch(()=>{});
  }

  drawPointer(){
    const {w,h}=this.box, view=this.view, readout=this.parts.readout;
    if(w<120||h<120)return;
    const context=this.prepare("pointer",this.box);
    if(!view){readout.textContent="";return;}
    this.metrics.hoverDraws++;
    const {plot,history,span,level}=view, hover=this.hover, x=bar=>plot.left+((bar+.5)*span-view.start)*view.step;
    const label=(text,left,top,width)=>{
      context.fillStyle=colors.label;context.fillRect(left,top,width,18);
      context.fillStyle=colors.strong;context.fillText(text,left+6,top+13);
    };
    const timeLabel=(row,at)=>label(stamp(history.time(row)),Math.min(plot.right-78,Math.max(plot.left,at-39)),plot.floor+2,78);
    const picked=this.picked===null?NaN:x(Math.floor(this.picked/span));
    if(picked>=plot.left&&picked<=plot.right){
      context.strokeStyle=colors.strong;context.beginPath();context.moveTo(picked,plot.top);context.lineTo(picked,plot.floor);context.stroke();
      timeLabel(this.picked,picked);
    }
    let bar=view.lastBar;
    if(hover&&this.inPlot(hover)){
      bar=this.barAt(hover.x);
      const at=x(bar);
      context.strokeStyle=colors.text;context.setLineDash([3,4]);context.beginPath();
      context.moveTo(at,plot.top);context.lineTo(at,plot.floor);
      if(hover.y<plot.bottom){context.moveTo(plot.left,hover.y);context.lineTo(plot.right,hover.y);}
      context.stroke();context.setLineDash([]);
      if(hover.y<plot.bottom)label(price(view.hi-(hover.y-plot.top)/(plot.bottom-plot.top)*(view.hi-view.lo)),plot.right+1,hover.y-9,AXIS-1);
      timeLabel(bar*span,at);
    }
    const perPage=PAGE_SIZE/span, page=history.pages[Math.floor(bar/perPage)];
    if(!page){readout.textContent="";return;}
    const bars=page.level(level), i=bar%perPage, average=value=>value===value?price(value):"not ready";
    readout.textContent=stamp(history.time(bar*span))+"   O "+price(bars.open[i])+"   H "+price(bars.high[i])+"   L "+price(bars.low[i])+
      "   C "+price(bars.close[i])+"   EMA "+average(bars.ema_fast[i])+" / "+average(bars.ema_slow[i])+"   Equity "+number(bars.equity[i])+"   Vol "+number(bars.volume[i]);
  }
  inPlot({x,y}){const {plot}=this.view;return x>=plot.left&&x<=plot.right&&y>=plot.top&&y<=plot.floor;}
  /** The drawn candle under a position. Zoomed out, it covers several minutes. */
  barAt(x){
    const {plot,start,step,span,firstBar,lastBar}=this.view;
    return Math.min(lastBar,Math.max(firstBar,Math.floor((start+(x-plot.left)/step)/span)));
  }

  drawEquity(){
    const {w,h}=this.equityBox;
    if(w<120||h<40)return;
    const context=this.prepare("equity",this.equityBox), overview=this.history?.overviews.get(this.days);
    if(!overview?.equity.length)return;
    this.metrics.equityDraws++;
    const left=8, right=w-AXIS, top=22, bottom=h-8, points=overview.equity;
    let lo=Infinity, hi=-Infinity;
    for(const [,value] of points){if(value<lo)lo=value;if(value>hi)hi=value;}
    if(hi===lo){hi+=1;lo-=1;}
    const y=value=>bottom-(value-lo)/(hi-lo)*(bottom-top);
    context.fillStyle=colors.text;context.strokeStyle=colors.grid;context.beginPath();
    for(const value of h<90?[lo,hi]:[lo,(lo+hi)/2,hi]){
      const at=Math.round(y(value))+.5;
      context.moveTo(left,at);context.lineTo(right,at);context.fillText(whole(value),right+7,at+4);
    }
    context.stroke();context.beginPath();
    for(const [row,value] of points)context.lineTo(left+row/Math.max(1,overview.rows-1)*(right-left),y(value));
    context.strokeStyle=colors.equity;context.lineWidth=1.3;context.stroke();
  }
  /** Marks the visible candles, the picked one and the pointer on the equity curve without redrawing it. */
  placeMarks(){
    const {window:visible,pick,cursor,note}=this.parts, {history}=this, width=this.equityBox.w-AXIS-8;
    const point=this.equityHover===null?null:this.equityPoint(this.equityHover);
    const rows=history?.overviews.get(this.days)?.rows;
    const text=point?number(point[1])+" at "+stamp(history.time(this.rangeStart+point[0])):rows?whole(rows)+" candles":"";
    if(note.textContent!==text)note.textContent=text;
    visible.hidden=!history?.symbol||width<20;
    if(!visible.hidden){
      const share=width/this.rangeRows;
      visible.style.transform="translateX("+(8+(this.start-this.rangeStart)*share)+"px) scaleX("+Math.max(2,this.visible*share)+")";
    }
    for(const [line,row] of [[pick,history&&this.picked!==null?this.picked-this.rangeStart:-1],[cursor,point?point[0]:-1]]){
      line.hidden=row<0||width<20;
      if(!line.hidden)line.style.transform="translateX("+(8+row/Math.max(1,this.rangeRows-1)*width)+"px)";
    }
  }
  /** The drawn point of the equity curve nearest to a position, as row in range and value. */
  equityPoint(x){
    const points=this.history?.overviews.get(this.days)?.equity, width=this.equityBox.w-AXIS-8;
    if(!points?.length||width<20)return null;
    const row=(x-8)/width*(this.rangeRows-1);
    return points.reduce((best,point)=>Math.abs(point[0]-row)<Math.abs(best[0]-row)?point:best);
  }

  listen(area){
    const anchor=x=>Math.min(1,Math.max(0,(x-8)/(this.box.w-AXIS-8)));
    area.addEventListener("wheel",event=>{
      if(!this.history)return;
      event.preventDefault();
      const unit=event.deltaMode===1?33:event.deltaMode===2?400:1;
      const sideways=event.shiftKey?event.deltaX||event.deltaY:Math.abs(event.deltaX)>Math.abs(event.deltaY)?event.deltaX:0;
      if(sideways)this.pan(sideways*unit/this.box.w);
      else this.zoom(Math.exp(Math.max(-300,Math.min(300,event.deltaY*unit))*.0022),anchor(event.offsetX));
    },{passive:false});
    area.addEventListener("pointerdown",event=>{
      if(!this.history||event.button!==0)return;
      area.setPointerCapture(event.pointerId);
      this.drag={x:event.clientX,start:this.start,moved:false};
    });
    area.addEventListener("pointermove",event=>{
      const {drag}=this;
      this.hover={x:event.offsetX,y:event.offsetY};
      if(drag&&Math.abs(event.clientX-drag.x)>3){drag.moved=true;area.classList.add("dragging");}
      if(drag?.moved)this.setView(drag.start+(drag.x-event.clientX)*this.visible/(this.box.w-AXIS-8),this.visible);
      else this.invalidate("pointer");
    });
    const release=()=>{this.drag=null;area.classList.remove("dragging");};
    area.addEventListener("pointerup",event=>{
      const at={x:event.offsetX,y:event.offsetY}, clicked=this.drag&&!this.drag.moved;
      release();
      // A merged candle ends with its last minute.
      if(clicked&&this.view&&this.inPlot(at))this.events.onPick(Math.min(this.history.rows,(this.barAt(at.x)+1)*this.view.span)-1);
    });
    area.addEventListener("pointercancel",release);area.addEventListener("lostpointercapture",release);
    area.addEventListener("pointerleave",()=>{this.hover=null;this.invalidate("pointer");});
    area.addEventListener("dblclick",()=>this.latest());
  }
  /** Pointing at the curve reads its nearest point. Clicking picks that candle. */
  listenEquity(area){
    const hover=x=>{this.equityHover=x;this.invalidate("pointer");};
    area.addEventListener("pointermove",event=>hover(event.offsetX));
    area.addEventListener("pointerleave",()=>hover(null));
    area.addEventListener("click",event=>{
      const point=this.equityPoint(event.offsetX);
      if(point)this.events.onPick(this.rangeStart+point[0]);
    });
  }
  destroy(){
    this.observer.disconnect();
    if(this.frame)cancelAnimationFrame(this.frame);
    this.renderer.destroy();this.history=null;
  }
}
