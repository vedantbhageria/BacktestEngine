const { spawn } = require('node:child_process');
const fs = require('node:fs');
const http = require('node:http');
const net = require('node:net');
const path = require('node:path');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

function choosePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      server.close(error => error ? reject(error) : resolve(port));
    });
  });
}

function probe(port) {
  return new Promise(resolve => {
    const request = http.get({host:'127.0.0.1',port,path:'/api/symbols',timeout:2000}, response => {
      let body = '';
      response.setEncoding('utf8');
      response.on('data', chunk => { body += chunk; });
      response.on('end', () => {
        try { resolve(response.statusCode === 200 && Array.isArray(JSON.parse(body))); }
        catch { resolve(false); }
      });
      response.on('error', () => resolve(false));
    });
    request.on('timeout', () => request.destroy());
    request.on('error', () => resolve(false));
  });
}

class LocalBackend {
  constructor({resources, dataDirectory, ipcMode = "multiplex", onExit = () => {}}) {
    this.resources = resources;
    this.ipcMode = ipcMode;
    this.dataDirectory = dataDirectory;
    this.onExit = onExit;
    this.children = [];
    this.stopping = false;
    this.failed = false;
  }
  launch(name, args) {
    const suffix = process.platform === 'win32' ? '.exe' : '';
    const binary = path.join(this.resources, 'backend', name + suffix);
    const child = spawn(binary, args, {windowsHide:true,stdio:['ignore','pipe','pipe']});
    const log = path.join(this.dataDirectory, name + '.log');
    const output = fs.createWriteStream(log, {flags:'a'});
    child.stdout.pipe(output, {end:false});
    child.stderr.pipe(output, {end:false});
    const fail = error => {
      if (error) output.write(String(error) + '\n');
      if (!this.stopping && !this.failed) {
        this.failed = true;
        this.onExit(name);
      }
    };
    child.once('error', fail);
    child.once('close', code => {
      fail(code === 0 ? null : name + ' exited with code ' + code);
      output.end();
    });
    this.children.push(child);
  }
  async start() {
    fs.mkdirSync(this.dataDirectory, {recursive:true});
    const dataset = path.join(this.resources, 'data', 'crypto_1m_2026-09-21_to_2026-12-21');
    const files = fs.readdirSync(dataset).filter(name => name.endsWith('.parquet'));
    if (files.length !== 100) throw Error('The bundled 100-instrument dataset is incomplete');
    const backend = path.join(this.resources, 'backend');
    const suffix = process.platform === 'win32' ? '.exe' : '';
    const schedules = path.join(this.dataDirectory, 'schedules');
    fs.mkdirSync(schedules, {recursive:true});
    this.runtime = fs.mkdtempSync(path.join(this.dataDirectory, 'ipc-'));
    const socket = path.join(this.runtime, 'e.sock');
    const transfer = path.join(this.runtime, 'arrow');
    fs.mkdirSync(transfer, {recursive:true,mode:0o700});
    this.port = await choosePort();
    if (this.stopping) throw Error('Backend startup cancelled');
    this.launch('backtest_chart_server', [
      dataset, socket, transfer, path.join(backend,'scheduler_benchmark'+suffix), schedules
    ]);
    this.launch('backtest_gateway', [
      '-listen','127.0.0.1:'+this.port,'-socket',socket,
      '-ipc-mode',this.ipcMode,'-transfer-dir',transfer,'-web',path.join(backend,'web'),'-location','Local engine'
    ]);
    const deadline = Date.now()+30000;
    while (!this.stopping && !this.failed && Date.now()<deadline) {
      if (await probe(this.port)) return 'http://127.0.0.1:'+this.port+'/';
      await sleep(100);
    }
    throw Error('Local Rust/Go backend did not become ready. See the backend logs.');
  }
  stop() {
    this.stopping = true;
    for (const child of this.children) {
      if (child.exitCode === null && child.signalCode === null) child.kill();
    }
  }
}

module.exports = {LocalBackend};
