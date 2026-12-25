import { writeFile, mkdir } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { performance } from 'node:perf_hooks';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const { tableFromIPC } = require('../web/arrow.js');
const base = process.env.BACKTEST_URL || 'http://127.0.0.1:18765';
const target = path.join(root, 'renderer-data');
await mkdir(target, { recursive: true });
const started = performance.now();
const runResponse = await fetch(base + '/api/backtest?symbol=ALL&fast=20&slow=50&lots=50', {
  method: 'POST', headers: { 'X-Backtest-Request': 'run' }
});
const run = await runResponse.json();
if (!runResponse.ok || run.symbols.length !== 100) throw Error(JSON.stringify(run));
const jobs = run.symbols.map(symbol => ({symbol, days: 7}));
jobs.push({symbol: 'BTCUSDT', days: 91});
const manifest = [];
let next = 0;
async function worker() {
  while (next < jobs.length) {
    const {symbol, days} = jobs[next++];
    const query = new URLSearchParams({run_id: run.run_id, symbol, days});
    const response = await fetch(base + '/api/chart?' + query);
    if (!response.ok) throw Error(await response.text());
    const bytes = await response.arrayBuffer();
    const table = tableFromIPC(bytes);
    const columns = ['open', 'high', 'low', 'close'].map(name => table.getChild(name));
    const values = new Float64Array(table.numRows * 4);
    for (let i = 0; i < table.numRows; i++) {
      for (let c = 0; c < 4; c++) values[i * 4 + c] = columns[c].get(i);
    }
    const file = symbol + '-' + days + '.f64';
    await writeFile(path.join(target, file), Buffer.from(values.buffer));
    manifest.push({symbol, days, rows: table.numRows, file, arrowBytes: bytes.byteLength});
    if (manifest.length % 10 === 0) console.log('Downloaded', manifest.length, '/', jobs.length);
  }
}
await Promise.all(Array.from({length: 6}, worker));
manifest.sort((a,b) => a.days - b.days || a.symbol.localeCompare(b.symbol));
await writeFile(path.join(target, 'manifest.json'), JSON.stringify({
  runId: run.run_id, datasetBars: run.total_bars, instruments: run.symbols.length,
  elapsedMs: performance.now() - started, charts: manifest
}, null, 2));
console.log('Dataset ready', manifest.length, 'series');
