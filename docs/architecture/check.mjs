// Checks the architecture reference against the source.
//   node docs/architecture/check.mjs [--mermaid FOLDER]
// Links, file paths and code names must exist. FOLDER has mermaid and jsdom
// installed; every diagram is then parsed too. Source files that changed after
// the last commit to this folder are listed, but are not an error.
import {execFileSync} from 'node:child_process';
import {existsSync,readFileSync,readdirSync} from 'node:fs';
import {createRequire} from 'node:module';
import path from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';

const here=path.dirname(fileURLToPath(import.meta.url)), root=path.resolve(here,'../..');
const git=(...args)=>execFileSync('git',args,{cwd:root,encoding:'utf8',maxBuffer:1<<26}).split('\n').filter(Boolean);
const SOURCE=/\.(rs|toml|js|mjs|cjs|html|css|ps1|py|c|json)$/, NOT_SOURCE=/(^docs\/architecture\/|arrow\.js$|\.build\/|^benchmarks\/.*\.json$|^charting\/benchmarks\/.*\.json$)/;
const tracked=git('ls-files','--cached','--others','--exclude-standard'), sources=tracked.filter(file=>SOURCE.test(file)&&!NOT_SOURCE.test(file)&&existsSync(path.join(root,file)));
const words=new Set(sources.flatMap(file=>readFileSync(path.join(root,file),'utf8').match(/[A-Za-z_][A-Za-z0-9_]*/g)??[]));
// AGENTS.md is not in git, so other checkouts do not have it.
const names=new Set(['AGENTS.md',...tracked.map(file=>path.basename(file))]);
// snake_case or CamelCase: these can only be names from the code.
const NAME=/\b(?:[a-z0-9]+(?:_[a-z0-9]+)+|[A-Z][a-z0-9]+(?:[A-Z][a-z0-9]*)+)\b/g;
const FILE=/[\w./-]*\w\.(?:rs|js|mjs|cjs|ps1|py|toml|html|md|c)\b/g;
// Names of other products and of things this reference says are gone.
const OTHER=new Set(['AmiBroker','NautilusTrader','JavaScript','BinaryHeap','HashMap','BTreeMap','KiB','MiB']);

const problems=[], diagrams=[];
for(const doc of readdirSync(here).filter(name=>name.endsWith('.md'))){
  const text=readFileSync(path.join(here,doc),'utf8').replaceAll('\r\n','\n');
  const say=(at,message)=>problems.push(`${doc}:${text.slice(0,at).split('\n').length} ${message}`);
  for(const link of text.matchAll(/\]\((?!https?:)([^)#]+)/g))
    if(!existsSync(path.join(here,link[1])))say(link.index,'broken link '+link[1]);
  for(const block of text.matchAll(/^```mermaid\n([\s\S]*?)^```$/gm))diagrams.push({doc,at:block.index,say,code:block[1]});
  const code=[...text.matchAll(/^```\w*\n[\s\S]*?^```$/gm),...text.matchAll(/`[^`\n]+`/g)];
  for(const part of code){
    for(const found of part[0].matchAll(FILE)){
      const file=found[0];
      if(/[A-Z]{4}-|YYYY/.test(file))continue;
      if(!existsSync(path.join(root,file))&&!names.has(path.basename(file)))say(part.index+found.index,'no file '+file);
    }
    for(const found of part[0].replace(FILE,file=>' '.repeat(file.length)).matchAll(NAME))
      if(!words.has(found[0])&&!OTHER.has(found[0]))say(part.index+found.index,'not in the source: '+found[0]);
  }
}

const at=process.argv.indexOf('--mermaid');
if(at>0){
  const load=createRequire(path.resolve(process.argv[at+1],'package.json'));
  const {window}=new (load('jsdom').JSDOM)('');
  Object.assign(globalThis,{window,document:window.document});
  const entry=path.join(path.dirname(load.resolve('mermaid')),'mermaid.core.mjs');
  const {default:mermaid}=await import(pathToFileURL(entry));
  for(const {at,say,code} of diagrams)await mermaid.parse(code).catch(error=>say(at,'diagram: '+error.message));
}

const last=git('log','-1','--format=%H','--',path.relative(root,here))[0];
if(last){
  const changed=[...new Set([...git('diff','--name-only',last),...git('ls-files','--others','--exclude-standard')])].filter(file=>SOURCE.test(file)&&!NOT_SOURCE.test(file));
  if(changed.length)console.log('Changed since the last commit to docs/architecture. Check that the text still fits:\n  '+changed.join('\n  '));
}
console.log(problems.length?problems.join('\n'):`ok: ${diagrams.length} diagrams${at>0?' parsed':' found, not parsed (use --mermaid)'}, links, paths and names exist`);
process.exitCode=problems.length?1:0;
