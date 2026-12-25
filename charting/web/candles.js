// Loaded candle history. Pages keep the engine's columns as typed arrays, and
// recently used histories stay in memory so returning to one is immediate.
import {chartPage} from "./engine.js";

export const PAGE_SIZE=1024;
const PAGE_BITS=10;
export const MAX_LEVEL=PAGE_BITS;
export const BUY=1, SELL=2;
const PRICES=["open","high","low","close","volume","ema_fast","ema_slow"];
const MAX_CACHED_ROWS=1_500_000;

export function decodePage(buffer){
  const table=Arrow.tableFromIPC(buffer), columns={};
  for(const name of PRICES){
    const vector=table.getChild(name), values=vector.toArray();
    // A moving average has no value until it has seen enough candles.
    for(let i=0,left=vector.nullCount;left>0;i++)if(!vector.isValid(i)){values[i]=NaN;left--;}
    columns[name]=values;
  }
  return {meta:JSON.parse(table.schema.metadata.get("chart")),rows:table.numRows,columns,signals:table.getChild("signal").toArray()};
}

/** Up to 1,024 consecutive candles, and merged versions for zoomed-out views. */
class Page{
  constructor(decoded,from,count){
    const base={count,marks:new Uint8Array(count)};
    for(const name of PRICES)base[name]=decoded.columns[name].subarray(from,from+count);
    for(let i=0;i<count;i++){const signal=decoded.signals[from+i];base.marks[i]=signal>0?BUY:signal<0?SELL:0;}
    this.levels=[base];
    this.fills=[];
  }
  /** Each candle at `level` merges 2^level minutes. */
  level(level){return this.levels[level]??=merge(this.levels[0],1<<level);}
}

function merge(base,span){
  const count=Math.ceil(base.count/span), out={count,marks:new Uint8Array(count)};
  for(const name of PRICES)out[name]=new Float64Array(count);
  for(let slot=0;slot<count;slot++){
    const first=slot*span, end=Math.min(first+span,base.count);
    let high=-Infinity, low=Infinity, volume=0, marks=0;
    for(let i=first;i<end;i++){
      if(base.high[i]>high)high=base.high[i];
      if(base.low[i]<low)low=base.low[i];
      volume+=base.volume[i];marks|=base.marks[i];
    }
    out.open[slot]=base.open[first];out.close[slot]=base.close[end-1];
    out.high[slot]=high;out.low[slot]=low;out.volume[slot]=volume;out.marks[slot]=marks;
    out.ema_fast[slot]=base.ema_fast[end-1];out.ema_slow[slot]=base.ema_slow[end-1];
  }
  return out;
}

/** One instrument in one run. Rows count minutes from the start of the run. */
export class History{
  constructor(run,symbol){
    this.run=run;this.symbol=symbol;
    this.rows=run.total_bars/run.instrument_count;
    this.pages=new Array(Math.ceil(this.rows/PAGE_SIZE));
    this.pending=new Map();
    this.overviews=new Map();
    this.position=0;
    this.loadedRows=0;
  }
  time(row){return this.run.first_open_ms+row*this.run.interval_ms;}
  hasPages(first,last){for(let page=first;page<=last;page++)if(!this.pages[page])return false;return true;}
  ready(first,last,days){return this.overviews.has(days)&&this.hasPages(first,last);}

  /** Loads missing pages and, when needed, the overview of a `days` range. */
  load(first,last,days=0){
    const jobs=[];
    let overview=days&&!this.overviews.has(days)?days:0;
    for(let page=first;page<=last;page++){
      if(this.pages[page])continue;
      if(this.pending.has(page)){jobs.push(this.pending.get(page));continue;}
      let end=page+1;
      while(end<=last&&!this.pages[end]&&!this.pending.has(end))end++;
      const job=this.fetchPages(page,end,overview);
      overview=0;
      for(let n=page;n<end;n++)this.pending.set(n,job);
      jobs.push(job);
      page=end-1;
    }
    // Every candle is already here, so ask for one row to get the overview.
    if(overview)jobs.push(chartPage(this.run,this.symbol,this.rows-1,1,overview).then(({meta})=>this.describe(meta,overview)));
    return Promise.all(jobs);
  }
  async fetchPages(first,end,days){
    const offset=first*PAGE_SIZE, rows=Math.min(this.rows,end*PAGE_SIZE)-offset;
    try{
      const decoded=await chartPage(this.run,this.symbol,offset,rows,days);
      for(let page=first;page<end;page++){
        const from=(page-first)*PAGE_SIZE;
        this.pages[page]=new Page(decoded,from,Math.min(PAGE_SIZE,rows-from));
      }
      for(const fill of decoded.meta.fills){
        const row=Math.round((fill.time-this.run.first_open_ms)/this.run.interval_ms);
        this.pages[row>>PAGE_BITS]?.fills.push({row,price:fill.price,buy:fill.side==="buy"});
      }
      this.loadedRows+=rows;
      this.describe(decoded.meta,days);
      trim();
    }finally{for(let page=first;page<end;page++)this.pending.delete(page);}
  }
  describe(meta,days){
    this.position=meta.position;
    if(meta.overview)this.overviews.set(days,meta.overview);
  }
}

const cache=new Map();
export function historyOf(run,symbol){
  const key=run.run_id+"|"+symbol;
  const history=cache.get(key)??new History(run,symbol);
  cache.delete(key);cache.set(key,history); // most recent last
  return history;
}
function trim(){
  let rows=0;
  for(const history of cache.values())rows+=history.loadedRows;
  for(const [key,history] of cache){
    if(rows<=MAX_CACHED_ROWS||cache.size===1)return;
    cache.delete(key);rows-=history.loadedRows;
  }
}
