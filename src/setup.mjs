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
export function rpcEndpoint(path='.env',env=process.env){
 const local=existsSync(path)?parseEnv(readFileSync(path,'utf8')).SOLANA_RPC_URL:undefined;
 return local||env.SOLANA_RPC_URL||'';
}
export function validateEndpoint(value){
 let url;try{url=new URL(value)}catch{throw Error('RPC_URL_INVALID')}
 assert(typeof value==='string'&&value.length<=4096&&!/[\s"'\\#]/.test(value)&&url.protocol==='https:'&&!!url.hostname,'RPC_HTTPS_REQUIRED');
 return value;
}
export function writeEndpoint(path,value){
 validateEndpoint(value);
 const original=existsSync(path)?readFileSync(path,'utf8'):'';
 // Append a final assignment, retaining unrelated environment variables; collapse
 // existing ordinary one-line RPC assignments. Node's dotenv uses the last value.
 const clean=original.split(/\r?\n/).filter(line=>!/^\s*(?:export\s+)?SOLANA_RPC_URL\s*=/.test(line)).join('\n');
 const tmp=path+'.'+randomUUID()+'.tmp';
 try{writeFileSync(tmp,clean.trimEnd()+'\nSOLANA_RPC_URL="'+value+'"\n',{flag:'wx',mode:0o600});renameSync(tmp,path)}
 finally{if(existsSync(tmp))unlinkSync(tmp)}
}
export function settingsUpdate(c,body,{frozen=false}={}){
 assert(body&&typeof body==='object','CONFIG_BODY');
 const next={...c,discovery:{...c.discovery},costs:{...c.costs}};
 for(const k of ['quotaDaily','quotaTotal','archiveEnabled','archivePython','driveSyncEnabled','driveRoot'])if(Object.hasOwn(body,k))next[k]=body[k];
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
