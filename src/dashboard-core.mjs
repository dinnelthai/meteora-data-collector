import {readFileSync,existsSync} from 'node:fs';
import {DatabaseSync} from 'node:sqlite';
import {join,dirname} from 'node:path';
import {config,assert} from './core.mjs';
import {readStatus,atomicJson,reportDir} from './runtime.mjs';
export function loadConfig(path){return JSON.parse(readFileSync(existsSync(path)?path:'config.example.json','utf8'))}
export function publicConfig(c){const {pools,provider,transactionMode,snapshotSeconds,transactionSeconds,indexSeconds,runDays,quotaDaily,quotaTotal,archiveEnabled,archivePython,driveSyncEnabled,driveRoot,db,dynamicPools,discovery,costs,fallbackProviders}=c;return {dynamicPools,pools,provider,transactionMode,snapshotSeconds,transactionSeconds,indexSeconds,runDays,quotaDaily,quotaTotal,archiveEnabled,archivePython,driveSyncEnabled,driveRoot,db,maxActive:discovery?.maxActive??5,costs,fallbackProviders:Array.isArray(fallbackProviders)?fallbackProviders.map(({id,provider:type,envVar,quotaDaily:qd,quotaTotal:qt,spacingMs,costs:fc})=>({id,provider:type,envVar,quotaDaily:qd,quotaTotal:qt,spacingMs,costs:fc})):[]}}
export function locked(c){return existsSync(c.db+'.collector.lock')||existsSync(c.db+'.supervisor.lock')}
export function savePools(path,pools){
 const c=loadConfig(path);
 assert(!locked(c)&&!existsSync(c.db),'CONFIG_FROZEN');
 const next=config({...c,pools});atomicJson(path,next);return publicConfig(next);
}
export function view(c,now=Date.now()){
 const runtime=readStatus(c.db+'.status.json'),supervisor=readStatus(c.db+'.supervisor.json');
 const report=readStatus(join(reportDir(c.db),'latest.json'));
 // Heartbeat status is not proof the process is alive; stale heartbeats are explicit.
 const heartbeatAgeMs=Number.isSafeInteger(runtime?.at)?Math.max(0,now-runtime.at):null;

 let live=null,dbError=null;
 if(existsSync(c.db)){
  let db;
  try{
   db=new DatabaseSync(c.db,{readOnly:true});db.exec('PRAGMA busy_timeout=1000; BEGIN');
   const q=(sql,...args)=>db.prepare(sql).all(...args);
   const meta=Object.fromEntries(q("SELECT k,v FROM meta WHERE k IN ('startedMs','endsMs')").map(r=>[r.k,Number(r.v)]));
   live={...meta,pools:q('SELECT * FROM pool_state'),snapshots:q('SELECT pool,count(*) AS n,sum(decoded*70) AS bins,max(observed_ms) AS lastMs FROM snapshots GROUP BY pool'),transactions:q('SELECT pool,count(*) AS n FROM transactions GROUP BY pool'),decoded:q('SELECT pool,status,count(*) AS n,sum(swap_count) AS swaps,sum(liquidity_count) AS liquidity FROM decoded_transactions GROUP BY pool,status'),usage:q('SELECT day,method,n,cost FROM rpc_usage ORDER BY day,method'),logs:q('SELECT at,pool,lane,status,detail FROM logs ORDER BY id DESC LIMIT 100')};
   if(c.dynamicPools&&db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pool_intervals'").get())live.poolIntervals=q('SELECT * FROM pool_intervals ORDER BY id');
   if(db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='provider_rpc_usage'").get())live.providerUsage=q('SELECT provider_id,day,method,n,cost FROM provider_rpc_usage ORDER BY provider_id,day,method');
   db.exec('COMMIT');
  }catch{dbError='DB_READ_FAILED'}finally{db?.close()}
 }
 const reportMatches=live&&Number.isSafeInteger(live.startedMs)&&report?.startedMs===live.startedMs&&report.provider===c.provider&&Array.isArray(report.pools)&&(c.dynamicPools?report.dynamicPools===true&&report.pools.every(p=>live.pools.some(x=>x.pool===p.pool&&x.anchor===p.anchor)):report.pools.every(p=>c.pools.includes(p.pool)))&&report.transactionMode===(c.transactionMode??'standard');
 return {at:now,config:publicConfig(c),configured:!!c.pools?.length||c.dynamicPools===true,locked:locked(c),hasDb:existsSync(c.db),runtime,supervisor,heartbeatAgeMs,heartbeatStale:heartbeatAgeMs!==null&&heartbeatAgeMs>30000&&runtime?.state!=='STOPPED',report:reportMatches?report:null,live,dbError};
}
