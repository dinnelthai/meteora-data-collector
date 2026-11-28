import {existsSync,readFileSync,writeFileSync,renameSync,unlinkSync,statSync} from 'node:fs';
import {resolve,isAbsolute,join} from 'node:path';
import {randomUUID} from 'node:crypto';
import {parseEnv} from 'node:util';
import {config,assert} from './core.mjs';
import {atomicJson} from './runtime.mjs';
import {discoveryConfig} from './pool-discovery.mjs';

export function initConfig(path,example='config.example.json'){
 if(!existsSync(path)){atomicJson(path,JSON.parse(readFileSync(example,'utf8')));return}
 // Upgrade only the unusable empty fixed configuration; never change an existing study.
 const c=JSON.parse(readFileSync(path,'utf8'));
 if(c.dynamicPools!==true&&Array.isArray(c.pools)&&c.pools.length===0&&!existsSync(c.db)&&!existsSync(c.db+'.collector.lock')&&!existsSync(c.db+'.supervisor.lock')){
  c.dynamicPools=true;c.discovery??={};atomicJson(path,c);
 }
}
export function envValue(name,path='.env',env=process.env){
 assert(/^[A-Z][A-Z0-9_]{0,60}$/.test(name),'ENV_NAME_INVALID');
 const local=existsSync(path)?parseEnv(readFileSync(path,'utf8'))[name]:undefined;
 return local||env[name]||'';
}
export function rpcEndpoint(path='.env',env=process.env){return envValue('SOLANA_RPC_URL',path,env)}
export function validateEndpoint(value){
 let url;try{url=new URL(value)}catch{throw Error('RPC_URL_INVALID')}
 assert(typeof value==='string'&&value.length<=4096&&!/[\s"'\\#]/.test(value)&&url.protocol==='https:'&&!!url.hostname,'RPC_HTTPS_REQUIRED');
 return value;
}
export function writeEnvVar(path,name,value){
 assert(/^[A-Z][A-Z0-9_]{0,60}$/.test(name),'ENV_NAME_INVALID');
 validateEndpoint(value);
 const original=existsSync(path)?readFileSync(path,'utf8'):'';
 // Append a final assignment, retaining unrelated environment variables; collapse
 // existing ordinary one-line assignments. Node's dotenv uses the last value.
 const re=new RegExp('^\\s*(?:export\\s+)?'+name+'\\s*=');
 const clean=original.split(/\r?\n/).filter(line=>!re.test(line)).join('\n');
 const tmp=path+'.'+randomUUID()+'.tmp';
 try{writeFileSync(tmp,clean.trimEnd()+'\n'+name+'="'+value+'"\n',{flag:'wx',mode:0o600});renameSync(tmp,path)}
 finally{if(existsSync(tmp))unlinkSync(tmp)}
}
export function writeEndpoint(path,value){writeEnvVar(path,'SOLANA_RPC_URL',value)}
export function fallbackEndpoints(c,path='.env',env=process.env){
 const out=[];
 for(const p of c.fallbackProviders??[]){
  const endpoint=envValue(p.envVar,path,env);
  if(!endpoint)continue;
  validateEndpoint(endpoint);
  out.push({...p,transactionMode:c.transactionMode??'standard',endpoint});
 }
 return out;
}
export function fallbackStatus(c,path='.env',env=process.env){
 return (c.fallbackProviders??[]).map(p=>({id:p.id,provider:p.provider,envVar:p.envVar,configured:!!envValue(p.envVar,path,env),quotaDaily:p.quotaDaily,quotaTotal:p.quotaTotal,spacingMs:p.spacingMs}));
}
export function settingsUpdate(c,body,{frozen=false}={}){
 assert(body&&typeof body==='object','CONFIG_BODY');
 const next={...c,discovery:{...c.discovery},costs:{...c.costs},fallbackProviders:Array.isArray(c.fallbackProviders)?c.fallbackProviders.map(p=>({...p,costs:{...p.costs}})):[]};
 for(const k of ['quotaDaily','quotaTotal','archiveEnabled','archivePython','driveSyncEnabled','driveRoot'])if(Object.hasOwn(body,k))next[k]=body[k];
 if(Object.hasOwn(body,'fallbackProviders'))next.fallbackProviders=body.fallbackProviders;
 if(!frozen){
  for(const k of ['dynamicPools','pools','provider','transactionMode'])if(Object.hasOwn(body,k))next[k]=body[k];
  if(Object.hasOwn(body,'maxActive'))next.discovery.maxActive=body.maxActive;
  if(Object.hasOwn(body,'costs'))next.costs={...next.costs,...body.costs};
 }else{
  for(const k of ['dynamicPools','pools','provider','transactionMode'])if(Object.hasOwn(body,k))assert(JSON.stringify(body[k])===JSON.stringify(c[k]),'STUDY_CONFIG_FROZEN');
  if(Object.hasOwn(body,'maxActive'))assert(body.maxActive===discoveryConfig(c).maxActive,'STUDY_CONFIG_FROZEN');
  if(Object.hasOwn(body,'costs'))assert(JSON.stringify({...c.costs,...body.costs})===JSON.stringify(c.costs),'STUDY_CONFIG_FROZEN');
 }
 config(next);if(next.dynamicPools)discoveryConfig(next);
 if(next.driveSyncEnabled){
  assert(isAbsolute(next.driveRoot)&&existsSync(next.driveRoot)&&statSync(next.driveRoot).isDirectory(),'DRIVE_DIRECTORY_REQUIRED');
  const marker=join(next.driveRoot,'.meteora-collector-sync');
  assert(existsSync(marker)&&readFileSync(marker,'utf8').trim()==='ALLOW_PARQUET_ONLY','DRIVE_OPT_IN_REQUIRED');
 }
 return next;
}
export function startCheck(c,endpoint){
 config(c);if(c.dynamicPools)discoveryConfig(c);
 assert(endpoint,'RPC_URL_REQUIRED');validateEndpoint(endpoint);
 return true;
}
