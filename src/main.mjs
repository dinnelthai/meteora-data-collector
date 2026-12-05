import {readFileSync,closeSync,unlinkSync,mkdirSync} from 'node:fs';
import {dirname,join} from 'node:path';
import {config,openDb,assert,log,reason,pause,recordBudget,pruneDecodedBlocks} from './core.mjs';
import {rpcClient} from './rpc.mjs';
import {snapshot,transactions,indexed} from './collector.mjs';
import {decodePending} from './decode-lane.mjs';
import {batchTransactions} from './alchemy-batch.mjs';
import {acquireLock,atomicJson,freeBytes,requireDisk,remainingDayMs,retryDelay,actionFor,reportDir} from './runtime.mjs';
import {buildReport} from './report-core.mjs';
import {reportJob} from './report-lane.mjs';
import {finalizeStudy} from './finalize.mjs';
import {archiveJob} from './archive-lane.mjs';
import {discoveryConfig} from './pool-discovery.mjs';
import {rotatePools,finishIntervals} from './pool-rotation.mjs';
import {fallbackEndpoints} from './setup.mjs';
const configPath=process.argv[2]??'config.json';
const c=config(JSON.parse(readFileSync(configPath,'utf8')));
if(c.dynamicPools)discoveryConfig(c);
mkdirSync(dirname(c.db),{recursive:true,mode:0o700});
const lock=c.db+'.collector.lock',statusPath=c.db+'.status.json';
let cancelled=false;
let fd,db,runConfigPath,stop=false,stopReason='REQUESTED',ends=Infinity,rpcPausedUntil=0,heartbeatAt=0;
let activeRpcProvider={id:'primary',provider:c.provider};
const owner=process.env.COLLECTOR_RUN_OWNER??'direct',health={};
function stopNow(r){stop=true;stopReason=r}
function signal(){cancelled=true;stopNow('SIGNAL')}
process.on('SIGINT',signal);
process.on('SIGTERM',signal);
function guard(){assert(!stop&&Date.now()<ends,'STOP_REQUESTED');requireDisk(c);assert(Date.now()>=rpcPausedUntil,'QUOTA_EXHAUSTED_DAILY')}
function handle(r){
 const action=actionFor(r);
 if(action==='PAUSE_DAILY'){rpcPausedUntil=Date.now()+remainingDayMs();return rpcPausedUntil}
 if(action==='STOP_TOTAL'||action==='STOP_DISK')stopNow(r);
 return 0;
}
function status(state){
 const at=Date.now(),s={schemaVersion:1,pid:process.pid,at,state,reason:stop?stopReason:null,endsMs:Number.isFinite(ends)?ends:null,rpcPausedUntil,freeBytes:freeBytes(c.db),activeRpcProvider,lanes:health};
 atomicJson(statusPath,s);
 if(db)db.prepare("INSERT INTO meta VALUES('runtime',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").run(JSON.stringify(s));
 heartbeatAt=at;
}
try{
 fd=acquireLock(lock,owner);
 requireDisk(c);
 db=openDb(c.db);
 const identity=JSON.stringify({pools:[...c.pools].sort(),provider:c.provider,costs:c.costs,...(c.dynamicPools?{dynamicPools:true,discovery:discoveryConfig({...c,pools:[...c.pools].sort()})}:{})});
 const prior=db.prepare('SELECT v FROM meta WHERE k=?').get('identity');
 if(prior)assert(prior.v===identity,'STUDY_IDENTITY_CHANGED');
 else db.prepare('INSERT INTO meta VALUES(?,?)').run('identity',identity);
 if(c.dynamicPools){
  const old=db.prepare("SELECT v FROM meta WHERE k='dynamicPools'").get();
  assert(old||!db.prepare('SELECT 1 FROM pool_state LIMIT 1').get(),'DYNAMIC_NEW_DB_REQUIRED');
  db.prepare("INSERT OR IGNORE INTO meta VALUES('dynamicPools','1')").run();
 }
 const mode=db.prepare('SELECT v FROM meta WHERE k=?').get('transactionMode');
 if(mode)assert(mode.v===c.transactionMode,'STUDY_TRANSACTION_MODE_CHANGED');
 else {assert(c.transactionMode==='standard'||!db.prepare('SELECT 1 FROM transactions LIMIT 1').get(),'NEW_DB_REQUIRED_FOR_BATCH');db.prepare('INSERT INTO meta VALUES(?,?)').run('transactionMode',c.transactionMode)}
 let start=db.prepare('SELECT v FROM meta WHERE k=?').get('startedMs');
 if(!start){assert(process.env.SOLANA_RPC_URL,'RPC_URL_REQUIRED');db.prepare('INSERT INTO meta VALUES(?,?)').run('startedMs',String(Date.now()));start=db.prepare('SELECT v FROM meta WHERE k=?').get('startedMs')}
 const cadence=JSON.stringify({snapshotSeconds:c.snapshotSeconds,indexSeconds:c.indexSeconds});
 const oldCadence=db.prepare("SELECT v FROM meta WHERE k='qualityCadence'").get();
 if(oldCadence)assert(oldCadence.v===cadence,'STUDY_CADENCE_CHANGED');else db.prepare('INSERT INTO meta VALUES(?,?)').run('qualityCadence',cadence);
 const savedEnd=db.prepare('SELECT v FROM meta WHERE k=?').get('endsMs');
 ends=savedEnd?Number(savedEnd.v):Number(start.v)+c.runDays*86400000;
 if(!savedEnd)db.prepare('INSERT INTO meta VALUES(?,?)').run('endsMs',String(ends));
 recordBudget(db,c);
 // Snapshot the validated operational settings so editing config.json during a run cannot redirect archive/sync.
 runConfigPath=c.db+'.run-config.json';atomicJson(runConfigPath,Object.fromEntries(['pools','provider','db','snapshotSeconds','transactionSeconds','indexSeconds','runDays','quotaTotal','quotaDaily','spacingMs','maxPages','maxTransactions','costs','transactionMode','batchLagSlots','minFreeBytes','watchdogSeconds','archiveEnabled','archivePython','driveSyncEnabled','driveRoot','storeRpcEvidence','pruneDecodedBlocks','rcloneRemote','dynamicPools','discovery','fallbackProviders'].filter(k=>Object.hasOwn(c,k)).map(k=>[k,c[k]])));
 if(Date.now()>=ends)stopNow('STUDY_PERIOD_ENDED');
 status(stop?'FINALIZING':'STARTING');
 if(!stop)assert(process.env.SOLANA_RPC_URL,'RPC_URL_REQUIRED');
 const fallbacks=stop?[]:fallbackEndpoints(c);
 const rpc=stop?null:rpcClient(db,c,process.env.SOLANA_RPC_URL,fetch,guard,{fallbacks,onActiveProvider:p=>{activeRpcProvider=p}});
 const observationGuard=()=>assert(!stop&&Date.now()<ends,'STOP_REQUESTED');
 async function maintenance(){
  let nextReport=0,nextArchive=0,nextPrune=Date.now()+1800000,archiveTask=null,reportTask=null,lastDaily=db.prepare("SELECT v FROM meta WHERE k='lastDailyReport'").get()?.v??null;
  const beat=()=>{if(Date.now()-heartbeatAt>=10000)status(rpcPausedUntil>Date.now()?'RPC_PAUSED_DAILY':'RUNNING')};
  while(!stop&&Date.now()<ends){
   try{
    requireDisk(c);
    beat();
    if(c.pruneDecodedBlocks&&Date.now()>=nextPrune){
     nextPrune=Date.now()+1800000;
     const pruned=pruneDecodedBlocks(db);
     if(pruned>0)log(db,null,'maintenance','PRUNED_BLOCKS',{deleted:pruned});
    }
    if(c.archiveEnabled&&!archiveTask&&Date.now()>=nextArchive){nextArchive=Date.now()+3600000;archiveTask=archiveJob(db,c,runConfigPath,{cancelled:()=>cancelled||stop,heartbeat:beat}).finally(()=>{archiveTask=null});}
    if(!reportTask&&Date.now()>=nextReport){
     const day=new Date().toISOString().slice(0,10);
     const dir=reportDir(c.db),latest=join(dir,'latest.json'),checkpoint=lastDaily!==day?join(dir,'checkpoint-'+day+'.json'):null;
     nextReport=Date.now()+3600000;
     reportTask=reportJob(runConfigPath,latest,checkpoint,{cancelled:()=>cancelled||stop,heartbeat:beat}).then(r=>{
      if(r.ok){
       if(checkpoint){db.prepare("INSERT INTO meta VALUES('lastDailyReport',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").run(day);lastDaily=day}
      }else if(r.reason!=='REPORT_CANCELLED'){console.error('maintenance',r.reason);nextReport=Date.now()+60000}
     }).finally(()=>{reportTask=null});
    }
   }catch(e){const r=reason(e);if(r==='DISK_LOW')stopNow(r);else{console.error('maintenance',r);nextReport=Date.now()+60000}}
   await pause(1000);
  }
  if(reportTask)await reportTask;
  if(archiveTask)await archiveTask;
 }
 const maintenanceJob=maintenance();
 try{
  if(!c.dynamicPools)for(const pool of c.pools){
   let failures=0;
   while(!stop&&Date.now()<ends&&!db.prepare('SELECT 1 FROM pool_state WHERE pool=?').get(pool)){
    try{
     const slot=await rpc('getSlot',[{commitment:'finalized'}]);assert(Number.isSafeInteger(slot),'BASELINE_SLOT');
     db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,slot,slot);log(db,pool,'study','START',{anchorExclusive:slot});
    }catch(e){const r=reason(e);log(db,pool,'study','FAILED',{reason:r});const until=handle(r)||Date.now()+retryDelay(++failures);while(!stop&&Date.now()<Math.min(until,ends))await pause(1000)}
   }
  }
  const hints=new Map(),makeLanes=(pool,{snapshotOnly=false}={})=>[
   {pool,name:'snapshot',every:c.snapshotSeconds,paid:true,fn:()=>snapshot(db,rpc,pool,hints,observationGuard)},
   {pool,name:'indexed',every:c.indexSeconds,paid:false,fn:()=>indexed(db,pool,observationGuard)},
   ...(snapshotOnly?[]:[
    {pool,name:'transactions',every:c.transactionSeconds,paid:true,fn:()=>c.transactionMode==='alchemy-batch'?batchTransactions(db,rpc,pool,c):transactions(db,rpc,pool,c)},
    {pool,name:'decode',every:10,paid:false,fn:()=>decodePending(db,pool,100)}
   ])
  ].map(x=>({...x,next:0,failures:0}));
  async function lane(l,active=()=>true){
   const k=l.pool+':'+l.name;health[k]={state:'IDLE',failures:0,lastSuccessAt:null,lastAttemptAt:null};
   while(!stop&&Date.now()<ends&&active()){
    const wait=Math.max(l.next,l.paid?rpcPausedUntil:0)-Date.now();
    if(wait>0){await pause(Math.min(wait,1000));continue}
    l.next=Date.now()+l.every*1000;
    const h=health[k];h.state='RUNNING';h.lastAttemptAt=Date.now();
    try{requireDisk(c);await l.fn();l.failures=0;Object.assign(h,{state:'IDLE',failures:0,lastSuccessAt:Date.now(),lastError:null})}
    catch(e){const r=reason(e);l.failures++;Object.assign(h,{state:'FAILED',failures:l.failures,lastError:r});
     log(db,l.pool,l.name,'FAILED',{reason:r});console.error(l.name,r);
     const until=handle(r);l.next=Math.max(l.next,until,Date.now()+retryDelay(l.failures));
    }
   }
   health[k].state='STOPPED';
  }
  if(!stop&&c.dynamicPools){
   const jobs=new Map(),running=()=>!stop&&Date.now()<ends;
   const startPool=(pool,opts={})=>{
    assert(!jobs.has(pool),'POOL_ALREADY_RUNNING');
    const job={active:true,promise:null};
    jobs.set(pool,job);job.promise=Promise.all(makeLanes(pool,opts).map(l=>lane(l,()=>job.active)));
   };
   const stopPool=async pool=>{
    const job=jobs.get(pool);if(!job)return;
    job.active=false;await job.promise;jobs.delete(pool);hints.delete(pool);
   };
   health['system:rotation']={state:'IDLE',failures:0,lastSuccessAt:null,lastAttemptAt:null,lastError:null};
   const onRotationState=patch=>{const h=health['system:rotation'];if(patch.state==='FAILED')h.failures=(h.failures??0)+1;Object.assign(h,patch)};
   try{await rotatePools({db,c,rpc,startPool,stopPool,running,handle,onState:onRotationState})}
   finally{await Promise.all([...jobs.keys()].map(stopPool))}
  }else if(!stop)await Promise.all(c.pools.flatMap(makeLanes).map(l=>lane(l)));
  if(!stop)stopNow('STUDY_PERIOD_ENDED');
 }finally{if(!stop)stopNow('WORKER_EXIT');await maintenanceJob}
 if(stopReason==='STUDY_PERIOD_ENDED'&&!cancelled){
  if(c.dynamicPools)finishIntervals(db,ends);
  const result=await finalizeStudy(db,c,runConfigPath,{cancelled:()=>cancelled,checkDisk:()=>requireDisk(c),status});
  log(db,null,'finalize',result.phase,{reason:result.reason});
  if(result.phase==='RETRY_REQUIRED'&&!cancelled)process.exitCode=1;
 }
 log(db,null,'study','STOP',{reason:stopReason});
 status('STOPPED');
 if(freeBytes(c.db)>=c.minFreeBytes)atomicJson(join(reportDir(c.db),'latest.json'),buildReport(db,c));
 if(stopReason==='DISK_LOW')process.exitCode=20;
 if(stopReason==='QUOTA_EXHAUSTED_TOTAL')process.exitCode=21;
}catch(e){const r=reason(e);console.error(r);process.exitCode=r==='DISK_LOW'?20:actionFor(r)==='STOP_TOTAL'?21:1}
finally{db?.close();if(fd!==undefined){if(runConfigPath){try{unlinkSync(runConfigPath)}catch(e){if(e.code!=='ENOENT')console.error('RUN_CONFIG_CLEANUP')}}closeSync(fd);unlinkSync(lock)}}
