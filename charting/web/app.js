// The window around the workspaces: tabs, watchlist, keys and engine status.
import {connect,engine,onEngineState} from "./engine.js";
import {showSavedRuns} from "./saved.js";
import {Workspace} from "./workspace.js";

const byId=id=>document.getElementById(id);
const workspaces=new Map(), tabs=new Map();
let active=null;
window.workspaces=workspaces; // for the benchmarks and the console

function select(id){
  active=workspaces.get(id)??null;
  for(const [key,workspace] of workspaces){
    workspace.root.classList.toggle("selected",workspace===active);
    tabs.get(key).setAttribute("aria-selected",workspace===active);
  }
  markWatchlist();
}
function open(request){
  const workspace=new Workspace(request,()=>{if(workspace===active)markWatchlist();});
  const tab=document.createElement("button");
  tab.type="button";tab.role="tab";tab.textContent=workspace.name;
  tab.onclick=()=>{select(workspace.id);workspace.root.scrollIntoView({block:"nearest"});};
  workspace.root.addEventListener("pointerdown",()=>{if(active!==workspace)select(workspace.id);});
  workspace.parts.close.onclick=()=>close(workspace.id);
  workspaces.set(workspace.id,workspace);tabs.set(workspace.id,tab);
  byId("instances").append(tab);byId("workspaces").append(workspace.root);
  select(workspace.id);workspace.begin();
}
function close(id){
  workspaces.get(id).close();tabs.get(id).remove();
  workspaces.delete(id);tabs.delete(id);
  if(active?.id===id)select([...workspaces.keys()].at(-1));
}

// Watchlist rows are created once. Searching only hides rows.
const rows=new Map();
function fillWatchlist(){
  rows.clear();
  byId("watchlist").replaceChildren(...engine.symbols.map(symbol=>{
    const button=document.createElement("button");
    button.type="button";button.textContent=symbol;rows.set(symbol,button);
    return button;
  }));
  byId("market").textContent=engine.settings.data.market;
  filterWatchlist();
}
function filterWatchlist(){
  const text=byId("search-symbol").value.trim().toUpperCase();
  for(const [symbol,button] of rows)button.hidden=!symbol.includes(text);
}
function markWatchlist(){
  const symbol=active?.shown;
  byId("watchlist").querySelector(".active")?.classList.remove("active");
  const button=rows.get(symbol);
  if(button){button.classList.add("active");button.scrollIntoView({block:"nearest"});}
}
function openSymbol(symbol){if(active)active.openSymbol(symbol);else open({symbol});}
byId("watchlist").onclick=event=>{const button=event.target.closest("button");if(button)openSymbol(button.textContent);};
byId("search-symbol").oninput=filterWatchlist;
byId("search-symbol").onkeydown=event=>{
  if(event.key==="Escape"){event.target.value="";filterWatchlist();event.target.blur();}
  if(event.key!=="Enter")return;
  const first=[...rows].find(([,button])=>!button.hidden);
  if(first){openSymbol(first[0]);event.target.blur();}
};

byId("new-strategy").onclick=()=>open({});
byId("new-chart").onclick=()=>{
  if(active?.chartable)open({source:active});
  else active?.setStatus(active.result?"Run with full charts to open a chart":"Run the strategy to open a chart",true);
};
byId("saved").onclick=()=>showSavedRuns(saved=>open({saved}));
byId("tile").onclick=event=>{
  const single=byId("workspaces").classList.toggle("single");
  event.currentTarget.setAttribute("aria-pressed",!single);
};

const keys={
  ArrowUp:()=>active.step(-1),ArrowDown:()=>active.step(1),
  ArrowLeft:()=>active.chart.pan(-.15),ArrowRight:()=>active.chart.pan(.15),
  PageUp:()=>active.chart.pan(-1),PageDown:()=>active.chart.pan(1),
  "+":()=>active.chart.zoom(.8),"=":()=>active.chart.zoom(.8),"-":()=>active.chart.zoom(1.25),
  End:()=>active.chart.latest(),Home:()=>active.chart.fit(),
};
addEventListener("keydown",event=>{
  if(event.ctrlKey||event.altKey||event.metaKey||event.target.closest("input,select,dialog"))return;
  if(event.key==="/"){event.preventDefault();byId("search-symbol").select();return;}
  if(!active||!Object.hasOwn(keys,event.key))return;
  event.preventDefault();keys[event.key]();
});

const STATUS={connecting:"Starting the engine",online:"Engine connected",offline:"Engine offline, reconnecting"};
onEngineState(state=>{
  byId("status").textContent=STATUS[state];
  byId("status").className="status "+(state==="online"?"connected":state);
  for(const id of ["new-strategy","new-chart","saved"])byId(id).disabled=!engine.settings;
  if(state!=="online")return;
  fillWatchlist();
  if(!workspaces.size){
    const symbol=engine.settings.data.default_symbol;
    open({symbol});
  }else{for(const workspace of workspaces.values())workspace.resume();markWatchlist();}
});
connect();
