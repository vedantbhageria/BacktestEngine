const { app, BrowserWindow, Menu, session } = require('electron');
const fs = require('node:fs');
const path = require('node:path');
const { LocalBackend } = require('./backend.cjs');

const benchmarkPort = process.env.BACKTEST_BENCHMARK_PORT;
const benchmark = Boolean(benchmarkPort);
app.setName('Backtest Engine');
const dataDirectory = benchmark
  ? path.resolve(process.env.BACKTEST_BENCHMARK_DATA)
  : process.platform === 'win32'
    ? path.join(path.dirname(process.execPath), 'portable-data')
    : app.getPath('userData');
fs.mkdirSync(dataDirectory, {recursive:true});
const temp = path.join(dataDirectory,'temp');
fs.mkdirSync(temp,{recursive:true});
app.setPath('userData',dataDirectory);
app.setPath('sessionData',dataDirectory);
app.setPath('temp',temp);
process.env.TEMP=temp;
process.env.TMP=temp;

if(benchmark){
  app.commandLine.appendSwitch('remote-debugging-port',benchmarkPort);
  app.commandLine.appendSwitch('remote-debugging-address','127.0.0.1');
  app.commandLine.appendSwitch('enable-gpu');
  app.commandLine.appendSwitch('use-angle','d3d11');
  app.commandLine.appendSwitch('disable-background-timer-throttling');
  app.commandLine.appendSwitch('disable-renderer-backgrounding');
  app.commandLine.appendSwitch('disable-backgrounding-occluded-windows');
}

let window, backend, origin, retryTimer;
let stopping=false,connecting=false;

function splash(message){
  if(!window||window.isDestroyed())return;
  const html='<!doctype html><meta charset="utf-8"><title>Backtest Engine</title>'+
    '<style>body{margin:0;background:#0c111b;color:#e4eaf3;font:16px Segoe UI,sans-serif;display:grid;place-content:center;height:100vh;text-align:center}'+
    'b{font-size:28px;color:#42d4a2}p{color:#8b9ab0}</style>'+
    '<b>Backtest Engine</b><p>'+message+'</p><small>Local Rust and Go processes</small>';
  window.loadURL('data:text/html;charset=utf-8,'+encodeURIComponent(html)).catch(()=>{});
}

function retry(){
  if(stopping||retryTimer)return;
  retryTimer=setTimeout(()=>{retryTimer=null;connect();},1500);
}

async function connect(){
  if(stopping||connecting)return;
  connecting=true;
  const local=new LocalBackend({
    resources:process.resourcesPath,
    dataDirectory,
    onExit(){
      if(stopping||backend!==local)return;
      local.stop();backend=null;
      splash('The local backend stopped. Restarting…');
      retry();
    }
  });
  backend=local;
  try{
    splash('Starting the local backtest engine…');
    const url=await local.start();
    if(stopping||backend!==local)return;
    origin=new URL(url).origin;
    await window.loadURL(url);
  }catch(error){
    console.error(error.message);
    local.stop();
    if(backend===local)backend=null;
    splash('Local backend unavailable. Retrying automatically…');
    retry();
  }finally{connecting=false;}
}

function createWindow(){
  window=new BrowserWindow({
    title:'Backtest Engine',width:1440,height:900,minWidth:840,minHeight:580,
    show:true,backgroundColor:'#0c111b',autoHideMenuBar:true,
    webPreferences:{nodeIntegration:false,contextIsolation:true,sandbox:true,
      backgroundThrottling:!benchmark,webviewTag:false}
  });
  window.webContents.setWindowOpenHandler(()=>({action:'deny'}));
  window.webContents.on('will-navigate',(event,url)=>{
    if(!origin||new URL(url).origin!==origin)event.preventDefault();
  });
  window.on('closed',()=>{window=null;});
  connect();
}

if(!benchmark&&!app.requestSingleInstanceLock()){
  app.quit();
}else{
  app.on('second-instance',()=>{
    if(window){if(window.isMinimized())window.restore();window.focus();}
  });
  app.whenReady().then(()=>{
    Menu.setApplicationMenu(null);
    session.defaultSession.setPermissionRequestHandler((_contents,_permission,callback)=>callback(false));
    session.defaultSession.setPermissionCheckHandler(()=>false);
    createWindow();
  });
  app.on('window-all-closed',()=>app.quit());
  app.on('before-quit',()=>{
    stopping=true;
    if(retryTimer)clearTimeout(retryTimer);
    if(backend)backend.stop();
  });
}
