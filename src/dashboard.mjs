import {createServer} from 'node:http';
import {readFileSync} from 'node:fs';
import {spawn} from 'node:child_process';
import {resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomBytes,timingSafeEqual} from 'node:crypto';
import {config,assert,reason} from './core.mjs';
import {loadConfig,savePools,locked,view} from './dashboard-core.mjs';
const supervisorScript=fileURLToPath(new URL('./supervisor.mjs',import.meta.url));
const cfg=resolve(process.argv[2]??'config.json'),port=Number(process.env.DASHBOARD_PORT??8790);
assert(Number.isInteger(port)&&port>=1024&&port<=65535,'PORT');
const host='127.0.0.1:'+port,origin='http://'+host,token=randomBytes(32).toString('hex');
let child=null,lastExit=null,closing=false;
const staticFiles={'/':['index.html','text/html; charset=utf-8'],'/app.js':['app.js','text/javascript; charset=utf-8'],'/style.css':['style.css','text/css; charset=utf-8']};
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
  if(req.method==='GET'&&path==='/api/state'){json(res,200,{...view(loadConfig(cfg)),token,ownedRunning:!!child,lastExit});return}
  if(req.method==='GET'&&path==='/api/report'){
   const r=view(loadConfig(cfg)).report;assert(r,'REPORT_NOT_AVAILABLE');
   res.setHeader('Content-Disposition','attachment; filename="collector-acceptance.json"');json(res,200,r);return;
  }
  if(req.method==='POST'){
   const t=req.headers['x-collector-token'];
   assert(req.headers.origin===origin&&typeof t==='string'&&t.length===token.length&&timingSafeEqual(Buffer.from(t),Buffer.from(token)),'LOCAL_ACTION_DENIED');
   const body=await payload(req);
   if(path==='/api/pools'){assert(!child,'COLLECTOR_RUNNING');json(res,200,savePools(cfg,body.pools));return}
   if(path==='/api/start'){
    assert(!child,'COLLECTOR_RUNNING');const c=config(loadConfig(cfg));assert(!locked(c),'COLLECTOR_LOCKED');
    assert(body.confirm===true,'CONFIRM_REQUIRED');
    child=spawn(process.execPath,[supervisorScript,cfg],{stdio:'inherit',env:process.env});
    const running=child;lastExit=null;
    running.once('error',()=>{if(child===running)child=null;lastExit={code:1,reason:'SPAWN_FAILED'}});
    running.once('exit',(code,signal)=>{if(child===running)child=null;lastExit={code,signal}});
    json(res,202,{status:'START_REQUESTED'});return;
   }
   if(path==='/api/stop'){assert(child&&body.confirm===true,'NO_OWNED_PROCESS_OR_CONFIRMATION');child.kill('SIGTERM');json(res,202,{status:'STOP_REQUESTED'});return}
  }
  json(res,404,{error:'NOT_FOUND'});
 }catch(e){json(res,400,{error:reason(e)})}
});
function shutdown(){if(closing)return;closing=true;server.close();child?.kill('SIGTERM')}
process.on('SIGINT',shutdown);process.on('SIGTERM',shutdown);
server.listen(port,'127.0.0.1',()=>console.log('Collector dashboard: '+origin));
