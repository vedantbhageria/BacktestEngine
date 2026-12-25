const { LocalBackend } = require('./backend.cjs');
const { spawn } = require('node:child_process');
const path = require('node:path');
const fs = require('node:fs');

async function main(){
  const resource = path.join(__dirname,'release','Backtest Engine','resources');
  const build = path.join(__dirname,'.build');
  fs.mkdirSync(build,{recursive:true});
  const backend=new LocalBackend({resources:resource,dataDirectory:path.join(build,'bench-native')});
  try {
    const url=await backend.start();
    const program=path.join(__dirname,'..','benchmarks','transfer.py');
    const report=path.join(__dirname,'..','benchmarks','transfer-windows-results.json');
    const code=await new Promise((resolve,reject)=>{
      const child=spawn('python',[program,'--url',url,'--rounds','5','--output',report],
        {stdio:'inherit',windowsHide:true});
      child.once('error',reject);child.once('exit',resolve);
    });
    if(code!==0)throw Error('Transfer benchmark failed with exit code '+code);
  } finally {backend.stop();}
}

main().catch(error=>{console.error(error);process.exitCode=1;});
