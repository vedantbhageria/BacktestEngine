const { LocalBackend } = require('./backend.cjs');
const { spawn } = require('node:child_process');
const path = require('node:path');
const fs = require('node:fs');

async function main(){
  const build=path.join(__dirname,'.build');
  const resources=path.join(build,'mux-resources');
  for(const dir of ['backend','backend/web','data'])fs.mkdirSync(path.join(resources,dir),{recursive:true});
  for(const name of ['backtest_chart_server','scheduler_benchmark'])fs.copyFileSync(path.join(build,'rust-target','release',name+'.exe'),path.join(resources,'backend',name+'.exe'));
  fs.copyFileSync(path.join(build,'backtest_gateway.exe'),path.join(resources,'backend','backtest_gateway.exe'));
  const dataset='crypto_1m_2026-09-21_to_2026-12-21';
  const destination=path.join(resources,'data',dataset);
  fs.mkdirSync(destination,{recursive:true});
  for(const name of fs.readdirSync(path.join(__dirname,'data',dataset))) {
    const dest=path.join(destination,name);
    if(!fs.existsSync(dest))fs.linkSync(path.join(__dirname,'data',dataset,name),dest);
  }
  const bench=path.join(__dirname,'..','benchmarks');
  for(const mode of ['serial','multiplex']){
    const backend=new LocalBackend({resources,dataDirectory:path.join(build,'mux-'+mode),ipcMode:mode});
    try{
      const url=await backend.start();
      const code=await new Promise((resolve,reject)=>{
        const child=spawn('python',[path.join(bench,'multiplex.py'),'--url',url,'--mode',mode,'--rounds','3','--output',path.join(bench,'multiplex-windows-'+mode+'.json')],{stdio:'inherit',windowsHide:true});
        child.once('error',reject);child.once('exit',resolve);
      });
      if(code!==0)throw Error('Benchmark failed for '+mode);
    }finally{backend.stop();}
  }
}
main().catch(e=>{console.error(e);process.exitCode=1;});
