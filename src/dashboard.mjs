import {createServer} from 'node:http';
import {readFileSync,existsSync,mkdirSync,openSync,closeSync} from 'node:fs';
import {spawn} from 'node:child_process';
import {resolve,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomBytes,timingSafeEqual} from 'node:crypto';
import {config,assert,reason} from './core.mjs';
import {loadConfig,savePools,locked,view} from './dashboard-core.mjs';
import {initConfig,rpcEndpoint,validateEndpoint,writeEndpoint,writeEnvVar,fallbackEndpoints,fallbackStatus,settingsUpdate,startCheck} from './setup.mjs';
import {atomicJson,clearStaleLocks} from './runtime.mjs';
import {supervisorIdentity,requestStop} from './control.mjs';
import {storageStatus,pruneSyncedArchives,cleanCaches,resetStudy} from './cleanup.mjs';
const supervisorScript=fileURLToPath(new URL('./supervisor.mjs',import.meta.url));
const exportScript=fileURLToPath(new URL('../archive/export.py',import.meta.url));
const syncScript=fileURLToPath(new URL('../archive/sync.py',import.meta.url));
const cfg=resolve(process.argv[2]??'config.json'),port=Number(process.env.DASHBOARD_PORT??8791);
assert(Number.isInteger(port)&&port>=1024&&port<=65535,'PORT');
const host='127.0.0.1:'+port,origin='http://'+host,token=randomBytes(32).toString('hex');
initConfig(cfg);
let child=null,lastExit=null,closing=false,startError=null;
function readiness(c){
 try{startCheck(c,rpcEndpoint());return {ready:true,rpcConfigured:true,error:null,fallbacks:fallbackStatus(c)}}
 catch(e){return {ready:false,rpcConfigured:!!rpcEndpoint(),error:reason(e),fallbacks:fallbackStatus(c)}}
}
function startCollector(){
 assert(!child,'COLLECTOR_RUNNING');const c=loadConfig(cfg);assert(!locked(c),'COLLECTOR_LOCKED');
 const endpoint=rpcEndpoint();startCheck(c,endpoint);
 const extraEnv=Object.fromEntries(fallbackEndpoints(c).map(p=>[p.envVar,p.endpoint]));
 mkdirSync(dirname(c.db),{recursive:true,mode:0o700});
 const fd=openSync(c.db+'.supervisor.log','a',0o600);
 try{child=spawn(process.execPath,[supervisorScript,cfg],{detached:true,stdio:['ignore',fd,fd],env:{...process.env,SOLANA_RPC_URL:endpoint,...extraEnv}})}finally{closeSync(fd)}
 child.unref();
 const running=child;lastExit=null;startError=null;
 running.once('error',()=>{if(child===running)child=null;lastExit={code:1,reason:'SPAWN_FAILED'}});
 running.once('exit',(code,signal)=>{if(child===running)child=null;lastExit={code,signal}});
}
const staticFiles={'/':['index.html','text/html; charset=utf-8'],'/settings':['index.html','text/html; charset=utf-8'],'/app.js':['app.js','text/javascript; charset=utf-8'],'/style.css':['style.css','text/css; charset=utf-8']};
function json(res,status,body){res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});res.end(JSON.stringify(body))}
async function payload(req){
 assert(req.headers['content-type']==='application/json','JSON_REQUIRED');
 let b='';for await(const chunk of req){b+=chunk;assert(b.length<=65536,'BODY_LIMIT')}
 return JSON.parse(b);
}
function runPy(pythonBin,script,args){
 return new Promise((resolveDone,reject)=>{
  const p=spawn(pythonBin,[script,...args],{stdio:['ignore','pipe','pipe']});
  let out='',err='';
  p.stdout.on('data',d=>{out+=d});p.stderr.on('data',d=>{err+=d});
  p.once('error',()=>reject(Error('ARCHIVE_PYTHON_FAILED')));
  p.once('close',code=>{
   if(code!==0){
    try{const parsed=JSON.parse(out.trim().split('\n').pop());if(parsed?.reason){reject(Error(parsed.reason));return}}catch{}
    reject(Error('ARCHIVE_SYNC_FAILED'));return;
   }
   try{resolveDone(JSON.parse(out.trim().split('\n').pop()))}catch{resolveDone({status:'OK'})}
  });
 });
}
const server=createServer(async(req,res)=>{
 res.setHeader('X-Content-Type-Options','nosniff');res.setHeader('X-Frame-Options','DENY');res.setHeader('Referrer-Policy','no-referrer');
 res.setHeader('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
 if(req.headers.host!==host){json(res,403,{error:'LOCAL_HOST_REQUIRED'});return}
 const path=req.url;
 try{
  if(req.method==='GET'&&Object.hasOwn(staticFiles,path)){
   const [file,type]=staticFiles[path];res.writeHead(200,{'Content-Type':type,'Cache-Control':'no-store'});res.end(readFileSync(new URL('../web/'+file,import.meta.url)));return;
  }
  if(req.method==='GET'&&path==='/api/state'){const c=loadConfig(cfg);json(res,200,{...view(c),setup:readiness(c),storage:storageStatus(c),token,ownedRunning:!!child||!!supervisorIdentity(c.db),lastExit,startError});return}
  if(req.method==='GET'&&path==='/api/report'){
   const r=view(loadConfig(cfg)).report;assert(r,'REPORT_NOT_AVAILABLE');
   res.setHeader('Content-Disposition','attachment; filename="collector-acceptance.json"');json(res,200,r);return;
  }
  if(req.method==='POST'){
   const t=req.headers['x-collector-token'];
   assert(req.headers.origin===origin&&typeof t==='string'&&t.length===token.length&&timingSafeEqual(Buffer.from(t),Buffer.from(token)),'LOCAL_ACTION_DENIED');
   const body=await payload(req);
   if(path==='/api/pools'){assert(!child,'COLLECTOR_RUNNING');json(res,200,savePools(cfg,body.pools));return}
   if(path==='/api/settings'){
    const c=loadConfig(cfg);assert(!child&&!locked(c),'COLLECTOR_RUNNING');
    const next=settingsUpdate(c,body,{frozen:existsSync(c.db)});
    if(body.rpcUrl){validateEndpoint(body.rpcUrl);writeEndpoint(resolve('.env'),body.rpcUrl)}
    if(body.fallbackUrls&&typeof body.fallbackUrls==='object'){
     const allowed=new Set((next.fallbackProviders??[]).map(p=>p.envVar));
     for(const [k,v] of Object.entries(body.fallbackUrls))if(v){assert(allowed.has(k),'FALLBACK_PROVIDER_ENV');writeEnvVar(resolve('.env'),k,v)}
    }
    atomicJson(cfg,next);startError=null;json(res,200,{status:'CONFIG_SAVED'});return;
   }
   if(path==='/api/start'){
    assert(body.confirm===true,'CONFIRM_REQUIRED');startCollector();
    json(res,202,{status:'START_REQUESTED'});return;
   }
   if(path==='/api/stop'){assert(body.confirm===true,'CONFIRM_REQUIRED');json(res,202,requestStop(loadConfig(cfg).db));return}
   if(path==='/api/sync'){
    assert(body.confirm===true,'CONFIRM_REQUIRED');
    const c=loadConfig(cfg);assert(c.archiveEnabled,'ARCHIVE_NOT_ENABLED');
    const exp=await runPy(c.archivePython??'python3',exportScript,['--config',cfg]);
    const syn=c.driveSyncEnabled?await runPy(c.archivePython??'python3',syncScript,['--config',cfg]):null;
    json(res,200,{status:syn?.status??'ARCHIVE_EXPORTED',export:exp,sync:syn});return;
   }
   if(path==='/api/cleanup'){
    assert(body.confirm===true,'CONFIRM_REQUIRED');
    const c=loadConfig(cfg);
    if(body.action==='prune_synced'){json(res,200,pruneSyncedArchives(c));return}
    if(body.action==='clean_caches'){json(res,200,cleanCaches(c));return}
    if(body.action==='reset_study'){assert(!child&&!locked(c),'COLLECTOR_RUNNING');json(res,200,resetStudy(c));return}
    throw Error('CLEANUP_ACTION_INVALID');
   }
  }
  json(res,404,{error:'NOT_FOUND'});
 }catch(e){json(res,400,{error:reason(e)})}
});
function shutdown(){if(closing)return;closing=true;server.close()}
process.on('SIGINT',shutdown);process.on('SIGTERM',shutdown);
server.on('error',e=>{console.error(e.code==='EADDRINUSE'?'DASHBOARD_PORT_IN_USE: '+port:'DASHBOARD_LISTEN_FAILED');process.exitCode=1});
server.listen(port,'127.0.0.1',()=>{
 console.log('Collector dashboard: '+origin);
 if(process.env.COLLECTOR_AUTOSTART==='1'){
  const c=loadConfig(cfg);
  const cleared=clearStaleLocks(c.db);
  if(cleared.length)console.log('Cleared stale locks: '+cleared.join(', '));
  if(!locked(c)&&readiness(c).ready){try{startCollector()}catch(e){startError=reason(e);console.error(startError)}}
 }
});
