// The account at one picked candle of a run: its equity, cash and positions.
import {accountAt} from "./engine.js";
import {number,tableRow} from "./format.js";

const HINT="Click a candle or the equity curve, or enter a time, to see the cash and positions at the end of that candle.";
const field=ms=>new Date(ms).toISOString().slice(0,16), readable=ms=>field(ms).replace("T"," ");

export class AccountPanel{
  /** `onPick` receives the row that belongs to a time the user entered. */
  constructor(parts,onPick){
    this.parts=parts;this.run=null;this.request=0;
    parts.moment.addEventListener("change",()=>{
      const time=Date.parse(parts.moment.value+"Z"), {run}=this;
      if(time!==time||!run)return;
      if(time>=run.first_open_ms&&time<=run.last_open_ms){onPick(Math.floor((time-run.first_open_ms)/run.interval_ms));return;}
      // Often a date that is still being typed, so the field is left alone.
      this.request++;this.parts["look-back"].ariaBusy=false;this.parts["moment-account"].hidden=true;
      this.say("This run has candles from "+readable(run.first_open_ms)+" to "+readable(run.last_open_ms)+".");
    });
    this.reset(null);
  }
  /** Another run. Nothing is picked yet. */
  reset(run){
    const {parts}=this, {moment}=parts;
    this.run=run;this.request++;
    moment.disabled=!run;moment.value="";
    if(run){moment.min=field(run.first_open_ms);moment.max=field(run.last_open_ms);}
    this.say(HINT);
    parts["moment-account"].hidden=true;parts["look-back"].ariaBusy=false;
  }
  say(text,problem=false){
    this.parts["moment-hint"].textContent=text;this.parts["moment-hint"].hidden=!text;
    this.parts["moment-hint"].classList.toggle("negative",problem);
  }
  /** Rows count candles from the start of the run. If several are asked for, the last one wins. */
  async show(row){
    const request=++this.request, {parts,run}=this;
    parts.moment.value=field(run.first_open_ms+row*run.interval_ms);
    parts["look-back"].ariaBusy=true;
    let account=null, problem="";
    try{account=await accountAt(run,row);}catch(error){problem=error.message;}
    if(request!==this.request)return;
    parts["look-back"].ariaBusy=false;
    parts["moment-account"].hidden=!account;
    if(!account){this.say(problem,true);return;}
    parts["moment-equity"].textContent=number(account.equity);
    parts["moment-cash"].textContent=number(account.cash);
    // On margin, a position only adds its profit to the account.
    parts["moment-rest-label"].textContent=run.sandbox.account.margin==="cash"?"In positions":"Open profit";
    parts["moment-rest"].textContent=number(account.equity-account.cash);
    const holdings=account.holdings.sort((a,b)=>Math.abs(b.value??0)-Math.abs(a.value??0));
    parts.holdings.parentElement.hidden=!holdings.length;
    parts.holdings.replaceChildren(...holdings.map(({symbol,quantity,value})=>tableRow([symbol,number(quantity,3),value===null?"no price":number(value)])));
    this.say(account.unpriced?"No price for "+account.unpriced:holdings.length?"":"No open positions.",!!account.unpriced);
  }
}
