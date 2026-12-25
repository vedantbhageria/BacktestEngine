const {app,BrowserWindow,Menu,session,shell}=require('electron');
const fs=require('node:fs');
const path=require('node:path');
const {LocalEngine}=require('./backend.cjs');

const benchmarkPort=process.env.BACKTEST_BENCHMARK_PORT;
const appFolder=path.dirname(process.execPath);
const dataFolder=benchmarkPort?path.resolve(process.env.BACKTEST_BENCHMARK_DATA)
  :process.platform==='win32'?path.join(appFolder,'portable-data'):app.getPath('userData');
const temp=path.join(dataFolder,'temp');
fs.mkdirSync(temp,{recursive:true});
app.setName('Backtest Engine');
app.setPath('userData',dataFolder);app.setPath('sessionData',dataFolder);app.setPath('temp',temp);
process.env.TEMP=process.env.TMP=temp;

if(benchmarkPort){
  for(const [name,value] of Object.entries({'remote-debugging-port':benchmarkPort,'remote-debugging-address':'127.0.0.1',
    'enable-gpu':'','use-angle':'d3d11','disable-background-timer-throttling':'','disable-renderer-backgrounding':'',
    'disable-backgrounding-occluded-windows':''}))app.commandLine.appendSwitch(name,value);
}

const controlPanel=benchmarkPort&&process.env.BACKTEST_BENCHMARK_PANEL||path.join(appFolder,'backtest.toml');
const logFile=path.join(dataFolder,'engine.log');
const engine=new LocalEngine({
  program:path.join(process.resourcesPath,'backend','backtest_chart_server'+(process.platform==='win32'?'.exe':'')),
  controlPanel,logFile,
});
let window, failure=null, crashes=0;

// Without a program for the file type, show the file in its folder instead.
const openFile=file=>shell.openPath(file).then(error=>{if(error)shell.showItemInFolder(file);});

const alive=()=>window&&!window.isDestroyed();
/** Shows the current state. The engine may be ready, or have failed, before the window exists. */
function show(){
  if(!alive())return;
  if(failure)showFailure(failure);
  else if(engine.url)window.loadURL(engine.url).catch(error=>console.error(error.message));
}

/** The engine could not start. Links here are handled in will-navigate. */
function showFailure(message){
  const safe=message.replace(/[&<>]/g,letter=>'&#'+letter.charCodeAt(0)+';');
  const html='<!doctype html><meta charset="utf-8"><title>Backtest Engine</title><style>'+
    'body{margin:0;background:#0f151e;color:#e2e8f1;font:14px/1.5 "Segoe UI",sans-serif;display:grid;place-content:center;min-height:100vh}'+
    'main{width:min(680px,90vw)}h1{font-size:20px}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#1a2433;padding:12px;border-radius:4px}'+
    'a{display:inline-block;margin-right:8px;padding:5px 12px;background:#1a2433;color:inherit;text-decoration:none;border-radius:4px}'+
    'a:first-child{background:#e2e8f1;color:#0f151e;font-weight:600}</style>'+
    '<main><h1>The engine could not start</h1><pre>'+safe+'</pre>'+
    '<p><a href="app:retry">Try again</a><a href="app:settings">Open backtest.toml</a><a href="app:log">Open the log</a></p></main>';
  window.loadURL('data:text/html;charset=utf-8,'+encodeURIComponent(html)).catch(()=>{});
}

engine.on('ready',url=>{
  failure=null;
  // A dashboard that is already open reconnects without reloading.
  if(alive()&&!window.webContents.getURL().startsWith(url))show();
});
engine.on('failed',message=>{console.error(message);failure=message;show();});

function createWindow(){
  window=new BrowserWindow({
    title:'Backtest Engine',width:1440,height:900,minWidth:840,minHeight:580,
    backgroundColor:'#0a0f17',autoHideMenuBar:true,
    webPreferences:{nodeIntegration:false,contextIsolation:true,sandbox:true,spellcheck:false,backgroundThrottling:!benchmarkPort},
  });
  const page=window.webContents;
  page.setWindowOpenHandler(()=>({action:'deny'}));
  page.on('will-navigate',(event,url)=>{
    if(engine.url&&url.startsWith(engine.url))return;
    event.preventDefault();
    if(!page.getURL().startsWith('data:'))return;
    if(url==='app:retry'&&!engine.child)engine.start();
    if(url==='app:settings')openFile(controlPanel);
    if(url==='app:log')openFile(logFile);
  });
  page.on('render-process-gone',(_event,details)=>{
    console.error('Dashboard stopped:',details.reason);
    if(details.reason!=='clean-exit'&&crashes++<5)setTimeout(show,250);
  });
  page.on('did-fail-load',(_event,code,_text,_url,isMainFrame)=>{
    // -3 means a newer navigation replaced this one.
    if(isMainFrame&&code!==-3)setTimeout(show,500);
  });
  window.on('closed',()=>{window=null;});
  show();
}

if(!benchmarkPort&&!app.requestSingleInstanceLock())app.quit();
else{
  engine.start(); // while Electron is still starting
  app.on('second-instance',()=>{
    if(!alive())return;
    if(window.isMinimized())window.restore();
    window.focus();
  });
  app.whenReady().then(()=>{
    Menu.setApplicationMenu(null);
    session.defaultSession.setPermissionRequestHandler((_contents,_permission,callback)=>callback(false));
    session.defaultSession.setPermissionCheckHandler(()=>false);
    createWindow();
  });
  app.on('window-all-closed',()=>app.quit());
  app.on('before-quit',()=>engine.stop());
}
