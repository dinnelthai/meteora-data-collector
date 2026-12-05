import {mkdirSync} from 'node:fs';
import {dirname} from 'node:path';
import {DatabaseSync} from 'node:sqlite';
import {gzipSync} from 'node:zlib';
import {createHash,randomUUID} from 'node:crypto';
export const assert=(v,m)=>{if(!v)throw Error(m)};
export const utcDay=()=>new Date().toISOString().slice(0,10);
export const pack=v=>gzipSync(Buffer.from(JSON.stringify(v)));
export const hash=b=>createHash('sha256').update(b).digest('hex');
export const pause=ms=>new Promise(r=>setTimeout(r,ms));
export const addr=v=>typeof v==='string'&&/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(v);
export const METHODS=['getSlot','getMultipleAccounts','getSignaturesForAddress','getTransaction','getBlock'];
export const BATCH_METHOD='getTransactionsForAddress';
export function config(c){
 c.dynamicPools??=false;assert(typeof c.dynamicPools==='boolean','DYNAMIC_CONFIG');
 assert(Array.isArray(c.pools)&&c.pools.length>=(c.dynamicPools?0:1)&&c.pools.length<=5&&new Set(c.pools).size===c.pools.length&&c.pools.every(addr),'POOL_CONFIG');
 assert(['alchemy','zan','custom','public'].includes(c.provider),'PROVIDER');
 for(const k of ['snapshotSeconds','transactionSeconds','indexSeconds','runDays','quotaTotal','quotaDaily','spacingMs','maxPages','maxTransactions'])assert(Number.isSafeInteger(c[k])&&c[k]>0,'CONFIG_'+k);
 assert(c.snapshotSeconds>=10&&c.transactionSeconds>=15&&c.indexSeconds>=30&&c.runDays<=30&&c.spacingMs>=50&&c.maxPages<=100&&c.maxTransactions<=10000,'CONFIG_BOUNDS');
 assert(METHODS.every(k=>Number.isSafeInteger(c.costs?.[k])&&c.costs[k]>0),'COST_CONFIG');
 assert(typeof c.db==='string'&&/^data\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_-]+\.sqlite$/.test(c.db),'DB_PATH');
 c.transactionMode??='standard';
 assert(['standard','alchemy-batch'].includes(c.transactionMode),'TRANSACTION_MODE');
 if(c.transactionMode==='alchemy-batch'){
  assert(c.provider==='alchemy'&&Number.isSafeInteger(c.costs[BATCH_METHOD])&&c.costs[BATCH_METHOD]>0,'BATCH_COST_OR_PROVIDER');
  c.batchLagSlots??=64;assert(Number.isSafeInteger(c.batchLagSlots)&&c.batchLagSlots>=0&&c.batchLagSlots<=2048,'BATCH_LAG');
 }
 c.minFreeBytes??=2*1024**3;c.watchdogSeconds??=180;
 assert(Number.isSafeInteger(c.minFreeBytes)&&c.minFreeBytes>=64*1024**2&&Number.isInteger(c.watchdogSeconds)&&c.watchdogSeconds>=60&&c.watchdogSeconds<=3600,'RUNTIME_CONFIG');
 c.archiveEnabled??=false;c.archivePython??='python3';
 assert(typeof c.archiveEnabled==='boolean'&&typeof c.archivePython==='string'&&c.archivePython.length>0,'ARCHIVE_CONFIG');
 c.driveSyncEnabled??=false;c.driveRoot??='';
 assert(typeof c.driveSyncEnabled==='boolean'&&typeof c.driveRoot==='string'&&(!c.driveSyncEnabled||c.archiveEnabled&&c.driveRoot.length>0),'DRIVE_SYNC_CONFIG');
 c.storeRpcEvidence??=true;
 assert(typeof c.storeRpcEvidence==='boolean','RPC_EVIDENCE_CONFIG');
 c.pruneDecodedBlocks??=false;
 assert(typeof c.pruneDecodedBlocks==='boolean','PRUNE_BLOCKS_CONFIG');
 c.rcloneRemote??='';
 assert(typeof c.rcloneRemote==='string'&&!/[\r\n]/.test(c.rcloneRemote)&&(!c.rcloneRemote||c.driveSyncEnabled),'RCLONE_REMOTE_CONFIG');
 c.fallbackProviders??=[];
 assert(Array.isArray(c.fallbackProviders)&&c.fallbackProviders.length<=32,'FALLBACK_PROVIDERS_CONFIG');
 const fbIds=new Set(),fbVars=new Set();
 for(const p of c.fallbackProviders){
  assert(p&&typeof p==='object'&&typeof p.id==='string'&&/^[a-z0-9][a-z0-9_-]{0,31}$/.test(p.id)&&p.id!=='primary'&&!fbIds.has(p.id),'FALLBACK_PROVIDER_ID');
  assert(typeof p.provider==='string'&&/^[a-z0-9][a-z0-9_-]{0,31}$/.test(p.provider),'FALLBACK_PROVIDER_TYPE');
  assert(typeof p.envVar==='string'&&/^SOLANA_RPC_URL_[A-Z0-9_]{1,40}$/.test(p.envVar)&&!fbVars.has(p.envVar),'FALLBACK_PROVIDER_ENV');
  for(const k of ['quotaDaily','quotaTotal','spacingMs'])assert(Number.isSafeInteger(p[k])&&p[k]>0,'FALLBACK_PROVIDER_'+k);
  assert(p.spacingMs>=50,'FALLBACK_PROVIDER_SPACING');
  assert(METHODS.every(k=>Number.isSafeInteger(p.costs?.[k])&&p.costs[k]>0),'FALLBACK_PROVIDER_COSTS');
  if(p.costs?.[BATCH_METHOD]!=null)assert(p.provider==='alchemy'&&Number.isSafeInteger(p.costs[BATCH_METHOD])&&p.costs[BATCH_METHOD]>0,'FALLBACK_PROVIDER_BATCH_COST');
  fbIds.add(p.id);fbVars.add(p.envVar);
 }
 return c;
}
export function openDb(path){
 mkdirSync(dirname(path),{recursive:true,mode:0o700});
 const db=new DatabaseSync(path);
 db.exec('PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000;');
 db.exec(`CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS pool_state(pool TEXT PRIMARY KEY,anchor INTEGER NOT NULL,watermark INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS pool_intervals(id INTEGER PRIMARY KEY,pool TEXT NOT NULL,entered_ms INTEGER NOT NULL,anchor INTEGER NOT NULL,exit_ms INTEGER,exit_watermark INTEGER,enter_reason TEXT NOT NULL,exit_reason TEXT,cold_streak INTEGER NOT NULL DEFAULT 0,last_observed_ms INTEGER);
 CREATE UNIQUE INDEX IF NOT EXISTS pool_interval_open ON pool_intervals(pool) WHERE exit_ms IS NULL;
 CREATE INDEX IF NOT EXISTS pool_interval_history ON pool_intervals(pool,entered_ms);
 CREATE TABLE IF NOT EXISTS budget_history(id INTEGER PRIMARY KEY,at INTEGER NOT NULL,old_total INTEGER,old_daily INTEGER,new_total INTEGER NOT NULL,new_daily INTEGER NOT NULL,used_total INTEGER NOT NULL,used_today INTEGER NOT NULL,day TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS rpc_usage(day TEXT,method TEXT,n INTEGER NOT NULL,cost INTEGER NOT NULL,PRIMARY KEY(day,method));
 CREATE TABLE IF NOT EXISTS provider_rpc_usage(provider_id TEXT NOT NULL,day TEXT NOT NULL,method TEXT NOT NULL,n INTEGER NOT NULL,cost INTEGER NOT NULL,PRIMARY KEY(provider_id,day,method));
 CREATE TABLE IF NOT EXISTS rpc_evidence(id INTEGER PRIMARY KEY,method TEXT NOT NULL,received_ms INTEGER NOT NULL,request_json TEXT NOT NULL,body_gzip BLOB NOT NULL,body_sha TEXT NOT NULL,body_bytes INTEGER NOT NULL);
 CREATE INDEX IF NOT EXISTS rpc_evidence_method ON rpc_evidence(method);
 CREATE TABLE IF NOT EXISTS rpc_evidence_links(kind TEXT NOT NULL,pool TEXT NOT NULL,object_key TEXT NOT NULL,evidence_id INTEGER NOT NULL REFERENCES rpc_evidence(id),PRIMARY KEY(kind,pool,object_key));
 CREATE INDEX IF NOT EXISTS rpc_evidence_link_id ON rpc_evidence_links(evidence_id);
 CREATE TABLE IF NOT EXISTS snapshots(pool TEXT,slot INTEGER,observed_ms INTEGER,expected INTEGER,decoded INTEGER,raw BLOB,decoded_json BLOB,sha TEXT,PRIMARY KEY(pool,slot));
 CREATE TABLE IF NOT EXISTS snapshot_metrics(pool TEXT,slot INTEGER,observed_ms INTEGER,active_id INTEGER,bin_step INTEGER,mint_x TEXT,mint_y TEXT,fee_present INTEGER,active_present INTEGER,occupied_bins INTEGER,inventory_x TEXT,inventory_y TEXT,PRIMARY KEY(pool,slot));
 CREATE INDEX IF NOT EXISTS metrics_time ON snapshot_metrics(pool,observed_ms);
 CREATE INDEX IF NOT EXISTS snapshots_time ON snapshots(pool,observed_ms);
 CREATE TABLE IF NOT EXISTS tx_metrics(pool TEXT,signature TEXT,slot INTEGER,block_time INTEGER,summary TEXT,PRIMARY KEY(pool,signature));
 CREATE INDEX IF NOT EXISTS tx_metrics_time ON tx_metrics(pool,block_time);
 CREATE TABLE IF NOT EXISTS transactions(pool TEXT,signature TEXT,slot INTEGER,block_time INTEGER,raw BLOB,sha TEXT,PRIMARY KEY(pool,signature));
 CREATE TABLE IF NOT EXISTS blocks(slot INTEGER PRIMARY KEY,raw BLOB,sha TEXT);
 CREATE INDEX IF NOT EXISTS transactions_slot ON transactions(pool,slot);
 CREATE TABLE IF NOT EXISTS standard_windows(pool TEXT,lower_slot INTEGER,upper_slot INTEGER,cursor TEXT,last_slot INTEGER,pages INTEGER NOT NULL,total INTEGER NOT NULL,processed INTEGER NOT NULL,status TEXT NOT NULL,PRIMARY KEY(pool,lower_slot));
 CREATE UNIQUE INDEX IF NOT EXISTS standard_one_pending ON standard_windows(pool) WHERE status!='COMPLETE';
 CREATE TABLE IF NOT EXISTS standard_signatures(pool TEXT,lower_slot INTEGER,signature TEXT,slot INTEGER NOT NULL,block_time INTEGER,err_json TEXT NOT NULL,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(pool,lower_slot,signature));
 CREATE INDEX IF NOT EXISTS standard_work ON standard_signatures(pool,lower_slot,done,slot,signature);
 CREATE TABLE IF NOT EXISTS standard_cursors(pool TEXT,lower_slot INTEGER,cursor TEXT,PRIMARY KEY(pool,lower_slot,cursor));
 CREATE TABLE IF NOT EXISTS batch_windows(pool TEXT,lower_slot INTEGER,upper_slot INTEGER,token TEXT,pages INTEGER,total INTEGER,last_slot INTEGER,last_index INTEGER,status TEXT,PRIMARY KEY(pool,lower_slot));
 CREATE TABLE IF NOT EXISTS batch_pages(pool TEXT,lower_slot INTEGER,page INTEGER,raw BLOB,sha TEXT,PRIMARY KEY(pool,lower_slot,page));
 CREATE TABLE IF NOT EXISTS batch_order(pool TEXT,signature TEXT,slot INTEGER,tx_index INTEGER,lower_slot INTEGER,page INTEGER,PRIMARY KEY(pool,signature),UNIQUE(pool,slot,tx_index));
 CREATE TABLE IF NOT EXISTS decoded_transactions(pool TEXT,signature TEXT,slot INTEGER,tx_index INTEGER,status TEXT,swap_count INTEGER,liquidity_count INTEGER,gaps TEXT,raw_sha TEXT,report BLOB,PRIMARY KEY(pool,signature));
 CREATE TABLE IF NOT EXISTS decode_revisions(id INTEGER PRIMARY KEY,pool TEXT NOT NULL,signature TEXT NOT NULL,at INTEGER NOT NULL,old_status TEXT NOT NULL,old_report BLOB NOT NULL,old_report_sha TEXT NOT NULL,old_metrics TEXT,new_status TEXT NOT NULL,new_report_sha TEXT NOT NULL,decoder_version TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS decode_revision_tx ON decode_revisions(pool,signature);
 CREATE INDEX IF NOT EXISTS decoded_slot ON decoded_transactions(pool,slot);
 CREATE TABLE IF NOT EXISTS indexed(pool TEXT,observed_ms INTEGER,raw BLOB,sha TEXT,PRIMARY KEY(pool,observed_ms));
 CREATE INDEX IF NOT EXISTS indexed_time ON indexed(pool,observed_ms);
 CREATE TABLE IF NOT EXISTS logs(id INTEGER PRIMARY KEY,at INTEGER,pool TEXT,lane TEXT,status TEXT,detail TEXT);
 CREATE INDEX IF NOT EXISTS logs_time ON logs(at);
 `);
 installArchiveTracking(db);
 return db;
}
export function atomic(db,fn){db.exec('BEGIN IMMEDIATE');try{const r=fn();db.exec('COMMIT');return r}catch(e){db.exec('ROLLBACK');throw e}}
export function reserve(db,c,method,day=utcDay()){
 assert(METHODS.includes(method)||(method===BATCH_METHOD&&c.provider==='alchemy'&&c.transactionMode==='alchemy-batch'),'READ_ONLY_METHOD');
 const cost=c.costs[method];assert(Number.isSafeInteger(cost)&&cost>0,'RPC_COST_INVALID');
 return atomic(db,()=>{
  const active=db.prepare("SELECT v FROM meta WHERE k='activeBudget'").get();
  if(active){const b=JSON.parse(active.v);assert(b.quotaTotal===c.quotaTotal&&b.quotaDaily===c.quotaDaily,'BUDGET_CONFIG_MISMATCH')}
  const total=db.prepare('SELECT coalesce(sum(cost),0) AS n FROM rpc_usage').get().n;
  const today=db.prepare('SELECT coalesce(sum(cost),0) AS n FROM rpc_usage WHERE day=?').get(day).n;
  assert(total+cost<=c.quotaTotal,'QUOTA_EXHAUSTED_TOTAL');
  assert(today+cost<=c.quotaDaily,'QUOTA_EXHAUSTED_DAILY');
  db.prepare('INSERT INTO rpc_usage VALUES(?,?,1,?) ON CONFLICT(day,method) DO UPDATE SET n=n+1,cost=cost+excluded.cost').run(day,method,cost);
  return {total:total+cost,today:today+cost};
 });
}
export function reserveForProvider(db,p,method,day=utcDay()){
 if(!p.id||p.id==='primary')return reserve(db,p,method,day);
 assert(METHODS.includes(method)||(method===BATCH_METHOD&&p.provider==='alchemy'&&p.transactionMode==='alchemy-batch'&&Number.isSafeInteger(p.costs?.[BATCH_METHOD])&&p.costs[BATCH_METHOD]>0),'READ_ONLY_METHOD');
 const cost=p.costs[method];assert(Number.isSafeInteger(cost)&&cost>0,'RPC_COST_INVALID');
 return atomic(db,()=>{
  const total=db.prepare('SELECT coalesce(sum(cost),0) AS n FROM provider_rpc_usage WHERE provider_id=?').get(p.id).n;
  const today=db.prepare('SELECT coalesce(sum(cost),0) AS n FROM provider_rpc_usage WHERE provider_id=? AND day=?').get(p.id,day).n;
  assert(total+cost<=p.quotaTotal,'QUOTA_EXHAUSTED_TOTAL');
  assert(today+cost<=p.quotaDaily,'QUOTA_EXHAUSTED_DAILY');
  db.prepare('INSERT INTO provider_rpc_usage VALUES(?,?,?,1,?) ON CONFLICT(provider_id,day,method) DO UPDATE SET n=n+1,cost=cost+excluded.cost').run(p.id,day,method,cost);
  return {total:total+cost,today:today+cost};
 });
}
export function log(db,pool,lane,status,detail={}){
 db.prepare('INSERT INTO logs(at,pool,lane,status,detail) VALUES(?,?,?,?,?)').run(Date.now(),pool,lane,status,JSON.stringify(detail));
}
export function reason(e){const m=e?.message;return typeof m==='string'&&/^[A-Z][A-Z0-9_]{1,100}$/.test(m)?m:'UNCLASSIFIED_FAILURE'}
export function txPage(rows,upper,lower){
 assert(Array.isArray(rows)&&rows.length<=1000,'SIGNATURE_PAGE');
 let prev=Infinity;const selected=[];
 for(const r of rows){assert(typeof r.signature==='string'&&Number.isSafeInteger(r.slot)&&r.slot>=0&&r.slot<=prev,'SIGNATURE_ORDER');prev=r.slot;if(r.slot>lower&&r.slot<=upper)selected.push(r)}
 return {selected,reached:rows.some(r=>r.slot<=lower),before:rows.at(-1)?.signature??null};
}

export function installArchiveTracking(db){
 const bump=(pool,day)=>"INSERT INTO archive_generations(pool,day,generation) SELECT "+pool+","+day+",1 WHERE "+pool+" IS NOT NULL ON CONFLICT(pool,day) DO UPDATE SET generation=generation+1;";
 db.exec("CREATE TABLE IF NOT EXISTS archive_generations(pool TEXT NOT NULL,day TEXT NOT NULL,generation INTEGER NOT NULL,PRIMARY KEY(pool,day)); CREATE INDEX IF NOT EXISTS transactions_time ON transactions(pool,block_time,slot);");
 const specs={
  snapshots:r=>[r+'.pool',"coalesce(date("+r+".observed_ms/1000,'unixepoch'),'*')"],
  indexed:r=>[r+'.pool',"coalesce(date("+r+".observed_ms/1000,'unixepoch'),'*')"],
  transactions:r=>[r+'.pool',"coalesce(date("+r+".block_time,'unixepoch'),'*')"],
  decoded_transactions:r=>[r+'.pool',"coalesce((SELECT date(block_time,'unixepoch') FROM transactions WHERE pool="+r+".pool AND signature="+r+".signature),'*')"]
 };
 for(const [table,fields] of Object.entries(specs))for(const [action,rows] of [['INSERT',['NEW']],['UPDATE',['OLD','NEW']],['DELETE',['OLD']]]){
  const body=rows.map(r=>bump(...fields(r))).join(' ');
  db.exec("CREATE TRIGGER IF NOT EXISTS archive_track_"+table+"_"+action.toLowerCase()+" AFTER "+action+" ON "+table+" BEGIN "+body+" END;");
 }
 db.prepare("INSERT OR IGNORE INTO meta VALUES('archiveTrackingEpoch',?)").run(randomUUID());
}

export function recordBudget(db,c,day=utcDay()){
 assert(Number.isSafeInteger(c.quotaTotal)&&c.quotaTotal>0&&Number.isSafeInteger(c.quotaDaily)&&c.quotaDaily>0,'BUDGET_CONFIG');
 return atomic(db,()=>{
  const prior=db.prepare("SELECT v FROM meta WHERE k='activeBudget'").get();
  const old=prior?JSON.parse(prior.v):null;
  const next={quotaTotal:c.quotaTotal,quotaDaily:c.quotaDaily};
  if(old?.quotaTotal===next.quotaTotal&&old?.quotaDaily===next.quotaDaily)return false;
  const total=db.prepare('SELECT coalesce(sum(cost),0) n FROM rpc_usage').get().n;
  const today=db.prepare('SELECT coalesce(sum(cost),0) n FROM rpc_usage WHERE day=?').get(day).n;
  db.prepare('INSERT INTO budget_history(at,old_total,old_daily,new_total,new_daily,used_total,used_today,day) VALUES(?,?,?,?,?,?,?,?)').run(Date.now(),old?.quotaTotal??null,old?.quotaDaily??null,next.quotaTotal,next.quotaDaily,total,today,day);
  db.prepare("INSERT INTO meta VALUES('activeBudget',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").run(JSON.stringify(next));
  return true;
 });
}

export function pruneDecodedBlocks(db,keepSlots=500){
 const maxSlot=db.prepare('SELECT max(slot) AS m FROM blocks').get()?.m;
 if(!Number.isSafeInteger(maxSlot)||maxSlot<=keepSlots)return 0;
 const cutoff=maxSlot-keepSlots;
 const deleted=atomic(db,()=>{
  const r=db.prepare(`DELETE FROM blocks WHERE slot<?
   AND NOT EXISTS (SELECT 1 FROM transactions t LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature WHERE t.slot=blocks.slot AND d.signature IS NULL)
   AND NOT EXISTS (SELECT 1 FROM standard_signatures s WHERE s.slot=blocks.slot AND s.done=0)
   AND NOT EXISTS (SELECT 1 FROM standard_windows w WHERE w.status!='COMPLETE' AND blocks.slot>w.lower_slot AND blocks.slot<=w.upper_slot)`).run(cutoff);
  return Number(r.changes??0);
 });
 if(deleted>0){try{db.exec('PRAGMA incremental_vacuum(512);')}catch{}}
 return deleted;
}
