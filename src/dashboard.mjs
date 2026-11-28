import {createServer} from 'node:http';
import {readFileSync,existsSync,mkdirSync,openSync,closeSync} from 'node:fs';
import {spawn} from 'node:child_process';
import {resolve,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomBytes,timingSafeEqual} from 'node:crypto';
import {config,assert,reason} from './core.mjs';
import {loadConfig,savePools,locked,view} from './dashboard-core.mjs';
import {initConfig,rpcEndpoint,validateEndpoint,writeEndpoint,settingsUpdate,startCheck} from './setup.mjs';
import {atomicJson} from './runtime.mjs';
import {supervisorIdentity,requestStop} from './control.mjs';
const supervisorScript=fileURLToPath(new URL('./supervisor.mjs',import.meta.url));
const cfg=resolve(process.argv[2]??'config.json'),port=Number(process.env.DASHBOARD_PORT??8791);
assert(Number.isInteger(port)&&port>=1024&&port<=65535,'PORT');
const host='127.0.0.1:'+port,origin='http://'+host,token=randomBytes(32).toString('hex');
initConfig(cfg);
let child=null,lastExit=null,closing=false,startError=null;
function readiness(c){
 try{startCheck(c,rpcEndpoint());return {ready:true,rpcConfigured:true,error:null}}
 catch(e){return {ready:false,rpcConfigured:!!rpcEndpoint(),error:reason(e)}}
}
function startCollector(){
 assert(!child,'COLLECTOR_RUNNING');const c=loadConfig(cfg);assert(!locked(c),'COLLECTOR_LOCKED');
 const endpoint=rpcEndpoint();startCheck(c,endpoint);
 mkdirSync(dirname(c.db),{recursive:true,mode:0o700});
 const fd=openSync(c.db+'.supervisor.log','a',0o600);
 try{child=spawn(process.execPath,[supervisorScript,cfg],{detached:true,stdio:['ignore',fd,fd],env:{...process.env,SOLANA_RPC_URL:endpoint}})}finally{closeSync(fd)}
 child.unref();
 const running=child;lastExit=null;startError=null;
 running.once('error',()=>{if(child===running)child=null;lastExit={code:1,reason:'SPAWN_FAILED'}});
 running.once('exit',(code,signal)=>{if(child===running)child=null;lastExit={code,signal}});
}
const staticFiles={'/':['index.html','text/html; charset=utf-8'],'/settings':['index.html','text/html; charset=utf-8'],'/app.js':['app.js','text/javascript; charset=utf-8'],'/style.css':['style.css','text/css; charset=utf-8']};
function json(res,status,body){res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});res.end(JSON.stringify(body))}
async function payload(req){
 assert(req.headers['content-type']==='application/json','JSON_REQUIRED');
 let b='';for await(const chunk of req){b+=chunk;assert(b.length<=8192,'BODY_LIMIT')}
 return JSON.parse(b);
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
  if(req.method==='GET'&&path==='/api/state'){json(res,200,{...view(loadConfig(cfg)),setup:readiness(loadConfig(cfg)),token,ownedRunning:!!child||!!supervisorIdentity(loadConfig(cfg).db),lastExit,startError});return}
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
    atomicJson(cfg,next);startError=null;json(res,200,{status:'CONFIG_SAVED'});return;
   }
   if(path==='/api/start'){
    assert(body.confirm===true,'CONFIRM_REQUIRED');startCollector();
    json(res,202,{status:'START_REQUESTED'});return;
   }
   if(path==='/api/stop'){assert(body.confirm===true,'CONFIRM_REQUIRED');json(res,202,requestStop(loadConfig(cfg).db));return}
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
  if(!locked(c)&&readiness(c).ready){try{startCollector()}catch(e){startError=reason(e);console.error(startError)}}
 }
});
