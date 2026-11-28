import {existsSync,statSync,readdirSync,readFileSync,rmSync,truncateSync} from 'node:fs';
import {join,resolve} from 'node:path';
import {createHash} from 'node:crypto';
import {DatabaseSync} from 'node:sqlite';
import {assert} from './core.mjs';
import {atomicJson,studyRoot} from './runtime.mjs';
import {locked} from './dashboard-core.mjs';

function fileSize(p){try{return statSync(p).size}catch{return 0}}
function dirSize(dir){
 if(!existsSync(dir))return 0;
 let total=0;
 for(const entry of readdirSync(dir,{withFileTypes:true})){
  const p=join(dir,entry.name);
  if(entry.isDirectory())total+=dirSize(p);
  else if(entry.isFile())total+=fileSize(p);
 }
 return total;
}
function fileSha256(p){return createHash('sha256').update(readFileSync(p)).digest('hex')}
function canonical(v){
 if(v===null||typeof v!=='object')return JSON.stringify(v);
 if(Array.isArray(v))return '['+v.map(canonical).join(',')+']';
 return '{'+Object.keys(v).sort().map(k=>JSON.stringify(k)+':'+canonical(v[k])).join(',')+'}';
}

export function studyName(dbPath){
 if(!existsSync(dbPath))return null;
 let db;
 try{
  db=new DatabaseSync(dbPath,{readOnly:true});
  const start=db.prepare("SELECT v FROM meta WHERE k='startedMs'").get()?.v;
  if(!start)return null;
  const dynamic=db.prepare("SELECT v FROM meta WHERE k='dynamicPools'").get()?.v;
  let identity;
  if(dynamic){
   const epoch=db.prepare("SELECT v FROM meta WHERE k='archiveTrackingEpoch'").get()?.v;
   if(!epoch)return null;
   identity={dynamicEpoch:epoch};
  }else{
   const pools=Object.fromEntries(db.prepare('SELECT pool,anchor FROM pool_state ORDER BY pool').all().map(r=>[r.pool,r.anchor]));
   if(!Object.keys(pools).length)return null;
   identity=pools;
  }
  const h=createHash('sha256').update(canonical(identity)).digest('hex').slice(0,16);
  return 'study-'+start+'-'+h;
 }catch{return null}finally{db?.close()}
}

function verifiedDriveRevisions(c,fullHash=false){
 if(!c.driveSyncEnabled||!c.driveRoot)return [];
 const name=studyName(c.db);
 if(!name)return [];
 const studyDir=join(c.driveRoot,'datasets',name);
 const catalogPath=join(studyDir,'catalog.json');
 if(!existsSync(catalogPath))return [];
 let catalog;
 try{catalog=JSON.parse(readFileSync(catalogPath,'utf8'))}catch{return []}
 if(catalog?.kind!=='FORWARD_DATASET_CATALOG'||catalog.study!==name||!Array.isArray(catalog.revisions))return [];
 const archiveRoot=join(studyRoot(c.db),'archive');
 const out=[];
 for(const entry of catalog.revisions){
  if(typeof entry?.pool!=='string'||!/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(entry.pool))continue;
  if(typeof entry?.day!=='string'||!/^\d{4}-\d{2}-\d{2}$/.test(entry.day))continue;
  if(typeof entry?.revision!=='string'||!/^revision-[a-f0-9]{64}$/.test(entry.revision))continue;
  const localRev=join(archiveRoot,entry.pool,entry.day,entry.revision);
  const driveRev=join(studyDir,entry.pool,entry.day,entry.revision);
  if(!existsSync(localRev)||!existsSync(join(driveRev,'manifest.json')))continue;
  if(!Array.isArray(entry.files)||!entry.files.length)continue;
  let ok=true;
  if(fullHash&&fileSha256(join(driveRev,'manifest.json'))!==entry.manifestSha256)ok=false;
  for(const f of entry.files){
   if(typeof f?.path!=='string'||!/^[a-z_]+\.parquet$/.test(f.path)){ok=false;break}
   const dp=join(driveRev,f.path);
   if(!existsSync(dp)||fileSize(dp)!==f.bytes){ok=false;break}
   if(fullHash&&fileSha256(dp)!==f.sha256){ok=false;break}
  }
  if(ok)out.push({key:entry.pool+'/'+entry.day+'/'+entry.revision,pool:entry.pool,day:entry.day,revision:entry.revision,localPath:localRev,bytes:dirSize(localRev)});
 }
 return out;
}

export function storageStatus(c){
 const dbPath=resolve(c.db);
 const root=studyRoot(c.db);
 const dbBytes=fileSize(dbPath)+fileSize(dbPath+'-wal')+fileSize(dbPath+'-shm');
 const archiveBytes=dirSize(join(root,'archive'));
 const cacheFiles=[dbPath+'.archive-cache.json',dbPath+'.sync-cache.json',dbPath+'.supervisor.log'];
 const cacheBytes=cacheFiles.reduce((n,p)=>n+fileSize(p),0);
 const prunable=verifiedDriveRevisions(c,false);
 return {
  dbBytes,
  archiveBytes,
  cacheBytes,
  prunableCount:prunable.length,
  prunableBytes:prunable.reduce((n,x)=>n+x.bytes,0),
  prunable:prunable.map(({pool,day,revision,bytes})=>({pool,day,revision,bytes})),
  canResetStudy:!locked(c)&&existsSync(dbPath)
 };
}

export function pruneSyncedArchives(c){
 assert(c.driveSyncEnabled&&c.driveRoot,'DRIVE_SYNC_NOT_ENABLED');
 const verified=verifiedDriveRevisions(c,true);
 if(!verified.length)return {status:'NOTHING_TO_PRUNE',prunedCount:0,freedBytes:0};
 const ledgerPath=resolve(c.db)+'.pruned-archives.json';
 let existing=[];
 if(existsSync(ledgerPath)){try{existing=JSON.parse(readFileSync(ledgerPath,'utf8')).pruned??[]}catch{existing=[]}}
 const merged=[...new Set([...existing,...verified.map(v=>v.key)])].sort();
 atomicJson(ledgerPath,{schemaVersion:1,updatedAt:new Date().toISOString(),pruned:merged});
 let freedBytes=0;
 const archiveRoot=join(studyRoot(c.db),'archive');
 for(const v of verified){
  freedBytes+=v.bytes;
  rmSync(v.localPath,{recursive:true,force:true});
  const dayDir=join(archiveRoot,v.pool,v.day);
  try{if(existsSync(dayDir)&&readdirSync(dayDir).length===0)rmSync(dayDir,{recursive:true,force:true})}catch{}
 }
 return {status:'PRUNED_SYNCED_ARCHIVES',prunedCount:verified.length,freedBytes};
}

export function cleanCaches(c){
 const dbPath=resolve(c.db);
 let freedBytes=0;
 for(const p of [dbPath+'.archive-cache.json',dbPath+'.sync-cache.json']){
  if(existsSync(p)){freedBytes+=fileSize(p);rmSync(p,{force:true})}
 }
 const supLog=dbPath+'.supervisor.log';
 if(existsSync(supLog)){freedBytes+=fileSize(supLog);try{truncateSync(supLog,0)}catch{}}
 return {status:'CACHES_CLEANED',freedBytes};
}

export function resetStudy(c){
 assert(!locked(c),'COLLECTOR_RUNNING');
 const dbPath=resolve(c.db);
 const root=studyRoot(c.db);
 let freedBytes=0;
 const files=['','-wal','-shm','.status.json','.supervisor.json','.run-config.json','.archive-cache.json','.sync-cache.json','.pruned-archives.json','.supervisor.log'].map(s=>dbPath+s);
 for(const p of files){if(existsSync(p)){freedBytes+=fileSize(p);rmSync(p,{force:true})}}
 for(const sub of ['reports','archive']){
  const dir=join(root,sub);
  if(existsSync(dir)){freedBytes+=dirSize(dir);rmSync(dir,{recursive:true,force:true})}
 }
 return {status:'STUDY_RESET',freedBytes};
}
