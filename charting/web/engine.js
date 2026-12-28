// The only file that talks to the Rust engine.
import {decodePage} from "./candles.js";

const HEARTBEAT_MS=3000, RETRY_MS=400, REPLY_MS=20000;
// A browser opens six connections to the engine. Two stay free for charts and the engine check.
const RUNS_AT_ONCE=4;

export const engine={state:"connecting",symbols:[],settings:null};
const listeners=new Set();
let wake=()=>{};
export function onEngineState(listener){listeners.add(listener);}

function setState(state){
  if(engine.state===state)return;
  engine.state=state;
  if(state==="offline")wake(); // start reconnecting now
  for(const listener of listeners)listener(state);
}

/** `timeout` 0 waits as long as the engine keeps the connection open. */
async function call(path,{timeout=REPLY_MS,...options}={}){
  let response;
  try{response=await fetch(path,{...options,signal:timeout?AbortSignal.timeout(timeout):undefined});}
  catch(error){
    if(error.name==="TimeoutError")throw Error("The engine took too long to answer. Try again.");
    setState("offline");
    throw Error("The engine is not running. This page reconnects when it is back.");
  }
  if(response.ok)return response;
  const failure=await response.json().catch(()=>({}));
  const message=failure.error||"The engine answered with status "+response.status;
  throw Object.assign(Error(message),{stage:failure.stage});
}

/** Keeps checking the engine, so a stopped or restarted one is noticed. */
export async function connect(){
  for(;;){
    try{
      const symbols=await(await call("/api/symbols",{timeout:5000})).json();
      if(engine.state!=="online"){
        const settings=await(await call("/api/settings",{timeout:5000})).json();
        Object.assign(engine,{symbols,settings});
        setState("online");
      }
    }catch(error){
      if(engine.state!=="offline")console.warn(error.message);
      setState("offline");
    }
    await new Promise(resolve=>{wake=resolve;setTimeout(resolve,engine.state==="online"?HEARTBEAT_MS:RETRY_MS);});
  }
}

let sent=0;
const waiting=[];
/** Runs wait here for a free connection. `onTurn` is called when it is this
    run's turn, and returns false when the run is no longer wanted. */
export async function runBacktest(request,onTurn){
  if(sent<RUNS_AT_ONCE)sent++;
  else await new Promise(resolve=>waiting.push(resolve)); // takes over the place of a finished run
  try{return onTurn()?await sendBacktest(request):null;}
  finally{if(waiting.length)waiting.shift()();else sent--;}
}
async function sendBacktest(request){
  const query=new URLSearchParams(Object.entries(request).filter(([,value])=>value!==""&&value!==false));
  const response=await call("/api/backtest?"+query,{method:"POST",headers:{"X-Backtest-Request":"run"},timeout:0});
  return response.json();
}

const read=async(path,query)=>(await call(path+"?"+new URLSearchParams(query))).json();
/** The account at the end of a candle, counted from the start of the run. */
export const accountAt=(run,candle)=>read("/api/account",{run_id:run.run_id,candle});
export const savedRuns=()=>read("/api/runs");
/** A saved run in the form of its first answer. `curve` is its whole equity curve when its charts are gone. */
export const savedRun=run_id=>read("/api/run",{run_id});

/** Candle rows from `offset`. `days` also asks for that range's overview. */
export async function chartPage(run,symbol,offset,rows,days=0){
  const query=new URLSearchParams({run_id:run.run_id,symbol,offset,rows,days});
  const response=await call("/api/chart?"+query);
  return decodePage(await response.arrayBuffer());
}
