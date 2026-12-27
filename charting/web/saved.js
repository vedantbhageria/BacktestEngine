// The window with the runs that the engine saved on disk.
import {savedRun,savedRuns} from "./engine.js";
import {FILL_AT,date,number,signed,tableRow,whole} from "./format.js";

const dialog=document.getElementById("saved-runs"), note=dialog.querySelector("p"), list=dialog.querySelector("tbody");
dialog.querySelector(".close").onclick=()=>dialog.close();

const when=new Intl.DateTimeFormat(undefined,{dateStyle:"medium",timeStyle:"short"});
function say(text,problem=false){note.textContent=text;note.classList.toggle("negative",problem);}

function describe({folder,runs,bytes,unreadable}){
  if(folder===null)return "Saving is turned off. Name a folder in data.runs_folder in backtest.toml to keep runs.";
  const broken=unreadable?" "+whole(unreadable)+(unreadable===1?" folder there could not be read.":" folders there could not be read."):"";
  if(!runs.length)return "Nothing is saved yet. Runs with full charts are saved in "+folder+"."+broken;
  return whole(runs.length)+(runs.length===1?" run, ":" runs, ")+number(bytes/1e6,1)+" MB in "+folder+". To remove one, delete its folder there."+broken;
}

/** `onOpen` receives the run that the user chose. */
export async function showSavedRuns(onOpen){
  list.replaceChildren();list.inert=false;say("Reading the saved runs");
  if(!dialog.open)dialog.showModal();
  let saved;
  try{saved=await savedRuns();}catch(error){say(error.message,true);return;}
  say(describe(saved));
  list.replaceChildren(...saved.runs.map(run=>{
    const from=date(run.first_open_ms), through=date(run.last_open_ms), gain=(run.final_equity/run.initial_equity-1)*100;
    const line=tableRow(["",run.instrument_count===1?run.symbol:whole(run.instrument_count)+" instruments","EMA "+run.fast+" / "+run.slow,number(run.quantity,3),
      from===through?from:from+" to "+through,FILL_AT[run.fill_at]??run.fill_at,signed(gain)+"%"]);
    const button=document.createElement("button");
    button.type="button";button.textContent=when.format(run.saved_ms);
    line.cells[0].append(button);line.lastChild.className=gain>=0?"positive":"negative";
    line.title=run.run_id;
    line.onclick=async()=>{
      list.inert=true; // a second click would open it twice
      try{const result=await savedRun(run.run_id);dialog.close();onOpen(result);}
      catch(error){say(error.message,true);list.inert=false;}
    };
    return line;
  }));
  list.querySelector("button")?.focus();
}
