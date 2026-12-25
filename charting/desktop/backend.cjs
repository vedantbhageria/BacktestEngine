// Starts the Rust engine and restarts it on the same address after a crash.
const {spawn}=require('node:child_process');
const {EventEmitter}=require('node:events');
const fs=require('node:fs');
const path=require('node:path');

const FIRST_START_MS=30000, RESTART_MS=[250,1000,3000,5000];
const MAX_LOG_BYTES=5*1024*1024;

/** Emits `ready` with the engine's URL, and `failed` with an explanation. */
class LocalEngine extends EventEmitter{
  constructor({program,controlPanel,logFile,settings=[]}){
    super();
    Object.assign(this,{program,controlPanel,logFile,settings});
    this.url=null;this.child=null;this.stopping=false;this.failures=0;
  }

  start(){
    this.stopping=false;
    // Port 0 lets the system choose. A restart keeps the address, so an open
    // dashboard reconnects without reloading.
    const listen=this.url?new URL(this.url).host:'127.0.0.1:0';
    const args=[this.controlPanel,'--set','app.listen="'+listen+'"','--exit-with-parent'];
    for(const setting of this.settings)args.push('--set',setting);
    const log=this.openLog(), recent=[];
    // The engine stops when this input pipe closes, even if the app crashes.
    const child=spawn(this.program,args,{windowsHide:true,stdio:['pipe','pipe','pipe']});
    this.child=child;
    child.stdin.on('error',()=>{});
    let ready=false, ended=false, output='';
    const slow=setTimeout(()=>{recent.push('The engine did not become ready within '+FIRST_START_MS/1000+' seconds.');child.kill();},FIRST_START_MS);
    const keep=chunk=>{log.write(chunk);recent.push(String(chunk));while(recent.length>40)recent.shift();};
    child.stderr.on('data',keep);
    child.stdout.on('data',chunk=>{
      keep(chunk);
      if(ready)return;
      output+=chunk;
      const found=output.match(/ready at (http:\/\/\S+)\r?\n/);
      if(!found)return;
      ready=true;clearTimeout(slow);
      this.url=found[1];this.readyAt=Date.now();
      this.emit('ready',this.url);
    });
    const end=reason=>{
      if(ended)return;
      ended=true;clearTimeout(slow);
      log.end(new Date().toISOString()+' '+reason+'\n');
      if(this.child===child)this.child=null;
      if(this.stopping)return;
      if(ready&&Date.now()-this.readyAt>60000)this.failures=0;
      // Before it was ever ready, the cause is a setting or a missing file.
      // Repeating that start cannot help, so explain it instead.
      if(!this.url){this.emit('failed',explain(recent.join(''),reason));return;}
      const wait=RESTART_MS[Math.min(this.failures++,RESTART_MS.length-1)];
      this.timer=setTimeout(()=>this.start(),wait);
    };
    child.once('error',error=>end('could not start: '+error.message));
    child.once('close',code=>end('exited with code '+code));
  }

  openLog(){
    fs.mkdirSync(path.dirname(this.logFile),{recursive:true});
    try{if(fs.statSync(this.logFile).size>MAX_LOG_BYTES)fs.renameSync(this.logFile,this.logFile+'.old');}catch{}
    const log=fs.createWriteStream(this.logFile,{flags:'a'});
    log.on('error',()=>{});
    log.write('\n'+new Date().toISOString()+' starting\n');
    return log;
  }

  stop(){
    this.stopping=true;clearTimeout(this.timer);
    this.child?.kill();this.child=null;
  }
}

function explain(output,reason){
  const at=output.lastIndexOf('Error:');
  return at>=0?output.slice(at+6).trim():'The engine '+reason+'.\n'+output.trim().split('\n').slice(-5).join('\n');
}

module.exports={LocalEngine};
