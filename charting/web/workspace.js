// One strategy or chart window: its controls, its latest run and its chart.
import {engine,runBacktest} from "./engine.js";
import {historyOf} from "./candles.js";
import {Chart} from "./chart.js";
import {date,number,percent,price,signed,stamp,whole} from "./format.js";

const RUN_FIELDS=["run","symbol","fast","slow","quantity","start-date","end-date","capture"];
const FILL_AT={next_open:"Next candle open",next_close:"Next candle close"};
let serial=0;

const options=names=>names.map(name=>new Option(name,name));
function row(cells){
  const tr=document.createElement("tr");
  for(const cell of cells)tr.insertCell().textContent=cell;
  return tr;
}

export class Workspace{
  /** `source` opens another chart of a finished run. Call `begin` once the page holds it. */
  constructor({source=null,symbol=null}={},onChange){
    this.id=++serial;this.onChange=onChange;
    this.chartOnly=!!source;this.name=(source?"Chart ":"Strategy ")+this.id;
    this.root=document.getElementById("workspace-template").content.firstElementChild.cloneNode(true);
    this.parts=Object.fromEntries([...this.root.querySelectorAll("[data-role]")].map(part=>[part.dataset.role,part]));
    this.result=null;this.running=false;this.closed=false;
    this.days=7;this.shown=null;this.request=0;
    const {parts}=this;
    parts["instance-name"].textContent=source?this.name+" of "+source.name:this.name;
    this.chart=new Chart({grid:parts["chart-grid"],gpu:parts["chart-gpu"],marks:parts["chart-annotations"],pointer:parts.chart,
      equity:parts.equity,window:parts["equity-window"],readout:parts.readout},{
      onLoading:value=>this.setLoading(value),onError:error=>this.fail(error),onView:text=>{parts.window.textContent=text;}});
    this.root.classList.toggle("chart-only",this.chartOnly);
    this.applyDefaults(symbol);
    this.listen();
    this.begin=()=>{
      if(source)this.accept(source.result,source.shown);
      else if(symbol)this.start();
      else this.say("Set up the strategy, then press Run.");
    };
  }

  applyDefaults(symbol){
    const {parts}=this, {strategy,sandbox:{instrument}}=engine.settings;
    parts.symbol.replaceChildren(new Option("All instruments","ALL"),...options(engine.symbols));
    parts.symbol.value=symbol||"ALL";
    parts["chart-symbol"].replaceChildren(...options(engine.symbols));
    parts["chart-symbol"].value=engine.symbols.includes(symbol)?symbol:engine.symbols[0];
    parts.fast.value=strategy.fast;parts.slow.value=strategy.slow;
    parts.quantity.step=parts.quantity.min=instrument.quantity_lot;parts.quantity.value=strategy.quantity;
  }
  listen(){
    const {parts,chart}=this;
    parts.controls.addEventListener("submit",event=>{event.preventDefault();this.start();});
    parts["chart-symbol"].addEventListener("change",()=>this.openSymbol(parts["chart-symbol"].value));
    parts.ranges.addEventListener("click",event=>{
      const days=Number(event.target.closest("button")?.dataset.days);
      if(days&&this.shown)this.open(parts["chart-symbol"].value,days);
    });
    parts.minus.onclick=()=>chart.zoom(1.5);parts.plus.onclick=()=>chart.zoom(1/1.5);
    parts.latest.onclick=()=>chart.latest();parts.fit.onclick=()=>chart.fit();
  }

  setStatus(text,error=false){
    this.parts["instance-status"].textContent=text;
    this.parts["instance-status"].classList.toggle("negative",error);
  }
  /** A message in the middle of the chart, for when there is nothing to draw. */
  say(text){this.parts.loading.textContent=text;this.parts.loading.hidden=!text;}
  setLoading(value){this.root.classList.toggle("is-loading",value);}
  fail(error){
    if(this.closed)return;
    const stage=error.stage?"Stopped at "+error.stage+": ":"";
    this.parts.problem.textContent=stage+error.message;this.parts.problem.hidden=false;
    this.setStatus("Needs attention",true);
    if(!this.shown)this.say("");
  }
  succeed(text){this.parts.problem.hidden=true;this.say("");this.setStatus(text);}

  async start(){
    if(this.running||this.chartOnly)return;
    const {parts}=this, lot=engine.settings.sandbox.instrument.quantity_lot;
    const fast=Number(parts.fast.value), slow=Number(parts.slow.value), start_date=parts["start-date"].value, end_date=parts["end-date"].value;
    if(start_date&&end_date&&start_date>end_date){this.fail(Error("The start date must be on or before the end date."));return;}
    if(fast>=slow){this.fail(Error("The fast EMA must be shorter than the slow EMA."));return;}
    const began=performance.now();
    this.running=true;this.setBusy(true);this.setStatus("Running");
    if(!this.shown)this.say("Running the strategy");
    const timer=setInterval(()=>{parts["compute-time"].textContent=number((performance.now()-began)/1000,1)+" s";},100);
    try{
      const result=await runBacktest({symbol:parts.symbol.value,fast,slow,lots:Math.round(Number(parts.quantity.value)/lot),
        summary_only:parts.capture.value==="summary",start_date,end_date});
      if(!this.closed)await this.accept(result,parts["chart-symbol"].value);
    }catch(error){this.fail(error);}
    finally{
      clearInterval(timer);
      this.running=false;this.setBusy(false);
      parts["compute-time"].textContent=this.result?number(this.result.compute_ms)+" ms":"";
      this.onChange();
    }
  }
  setBusy(value){
    for(const name of RUN_FIELDS)this.parts[name].disabled=value;
    this.parts.run.textContent=value?"Running":"Run";
    this.setLoading(value);
  }

  /** Shows a finished run. */
  async accept(result,symbol){
    const {parts}=this;
    this.result=result;this.shown=null;this.request++;
    parts["compute-time"].textContent=number(result.compute_ms)+" ms";
    this.root.classList.toggle("summary-only",result.summary_only);
    this.showSummary();
    if(result.summary_only){
      const holdings=result.symbols.map((name,index)=>[name,result.positions[index]]).sort((a,b)=>Math.abs(b[1])-Math.abs(a[1]));
      parts["position-count"].textContent=result.summary.open_positions+" open of "+holdings.length;
      parts.positions.replaceChildren(...holdings.map(([name,quantity])=>row([name,number(quantity,3)])));
      this.chart.clear();this.succeed("Summary ready");
      return;
    }
    parts["chart-symbol"].replaceChildren(...options(result.symbols));
    if(this.chartOnly){parts["start-date"].value=date(result.first_open_ms);parts["end-date"].value=date(result.last_open_ms);}
    await this.open(result.symbols.includes(symbol)?symbol:result.symbols[0]);
  }

  /** Switches the chart. If several are requested, the last one wins. */
  async open(symbol,days=this.days){
    const request=++this.request, {parts,chart}=this, history=historyOf(this.result,symbol);
    this.choose(symbol,days);
    const [first,last]=Chart.latestPages(history,days);
    if(!history.ready(first,last,days)){
      this.setLoading(true);
      try{await history.load(first,last,days);}
      catch(error){
        if(this.closed||request!==this.request)return;
        this.setLoading(this.running);
        if(this.shown)this.choose(this.shown,this.days);
        this.fail(error);
        return;
      }
      if(this.closed||request!==this.request)return;
    }
    this.setLoading(false);
    this.shown=symbol;this.days=days;
    chart.show(history,days);
    parts.title.textContent=symbol;
    parts.position.textContent=number(history.position,3);
    const overview=history.overviews.get(days);
    parts["fill-count"].textContent=whole(overview.fill_count)+" in range";
    parts["equity-range"].textContent=whole(overview.rows)+" candles";
    parts.fills.replaceChildren(...overview.recent_fills.toReversed().map(fill=>{
      const line=row([stamp(fill.time),fill.side==="buy"?"Buy":"Sell",price(fill.price),number(fill.quantity,3)]);
      line.cells[1].className=fill.side;
      return line;
    }));
    this.succeed("Ready");
    this.onChange();
  }
  choose(symbol,days){
    this.parts["chart-symbol"].value=symbol;
    for(const button of this.parts.ranges.children)button.classList.toggle("active",Number(button.dataset.days)===days);
  }
  /** Shows an instrument of this run, or runs the strategy on a new one. */
  openSymbol(symbol){
    if(this.result?.run_id&&this.result.symbols.includes(symbol))this.open(symbol);
    else if(this.chartOnly)this.setStatus(symbol+" is not in this run",true);
    else if(!this.running){this.parts.symbol.value=symbol;this.parts["chart-symbol"].value=symbol;this.start();}
  }
  /** The next instrument of this run, for the up and down keys. */
  step(by){
    const symbols=this.result?.run_id?this.result.symbols:[], at=symbols.indexOf(this.parts["chart-symbol"].value);
    if(symbols[at+by])this.open(symbols[at+by]);
  }

  showSummary(){
    const {parts,result}=this, {summary,sandbox:{execution,account}}=result, gain=summary.final_equity-summary.initial_equity;
    parts.title.textContent=result.summary_only?"":parts.title.textContent;
    parts["fast-label"].textContent=result.fast;parts["slow-label"].textContent=result.slow;
    const from=date(result.first_open_ms), through=date(result.last_open_ms);
    parts["scope-label"].textContent=from===through?from:from+" to "+through;
    parts["equity-value"].textContent=number(summary.final_equity);
    parts["equity-label"].textContent="Final equity ("+account.currency+")";
    parts.return.textContent=signed(gain)+" ("+signed(gain/summary.initial_equity*100)+"%)";
    parts.return.className=gain>=0?"positive":"negative";
    const values={"total-bars":whole(result.total_bars),initial:number(summary.initial_equity),cash:number(summary.cash),
      "open-positions":whole(summary.open_positions),signals:whole(summary.signals),orders:whole(summary.orders)+" / "+whole(summary.fills),
      rejected:whole(summary.rejected_orders),fees:number(summary.fees)};
    for(const [name,value] of Object.entries(values))parts[name].textContent=value;
    const sandbox=[["Orders fill at",FILL_AT[execution.fill_at]??execution.fill_at],["Spread",percent(execution.spread_percent)],
      ["Slippage",percent(execution.slippage_percent)],["Commission",percent(account.fee_percent)],
      ["Share of volume",percent(execution.volume_participation_percent)]];
    if(execution.latency_ms)sandbox.push(["Latency",execution.latency_ms+" ms"]);
    if(account.margin!=="cash")sandbox.push(["Margin",percent(account.initial_margin_percent)+" / "+percent(account.maintenance_margin_percent)]);
    parts.sandbox.replaceChildren(...sandbox.flatMap(([name,value])=>{
      const term=document.createElement("dt"), detail=document.createElement("dd");
      term.textContent=name;detail.textContent=value;
      return [term,detail];
    }));
  }

  /** The engine is back. Continue with whatever was missing. */
  resume(){if(this.shown){this.parts.problem.hidden=true;this.setStatus("Ready");}this.chart.invalidate();}
  close(){this.closed=true;this.chart.destroy();this.root.remove();}

  // Used by the benchmarks in charting/benchmarks.
  get busy(){return this.running;}
  get renderMetrics(){return this.chart.metrics;}
  get renderer(){return this.chart.renderer.name;}
  get totalRows(){return this.shown?this.chart.rangeRows:undefined;}
  get renderedStart(){const view=this.chart.view;return view?.complete?view.start-this.chart.rangeStart:undefined;}
  setViewport(first,count){this.chart.setView(this.chart.rangeStart+first,count);}
  setHover(x,y){this.chart.hover={x,y};this.chart.invalidate("pointer");}
  startTrace(){this.chart.trace=[];}
  stopTrace(){const samples=this.chart.trace;this.chart.trace=null;return samples;}
}
