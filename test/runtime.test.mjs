import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,closeSync,existsSync,writeFileSync,readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {remainingDayMs,retryDelay,actionFor,acquireLock,releaseExitedChild,clearStaleLocks,heartbeatStale,atomicJson,readStatus,studyRoot,reportDir} from '../src/runtime.mjs';
import {openDb,reserve,recordBudget} from '../src/core.mjs';
import {buildReport} from '../src/report-core.mjs';
import {reportJob} from '../src/report-lane.mjs';
test('daily budget resumes by UTC day while total never resets',()=>{
 const db=openDb(':memory:');const c={quotaTotal:60,quotaDaily:40,costs:{getSlot:20}};
 try{reserve(db,c,'getSlot','2026-11-28');reserve(db,c,'getSlot','2026-11-28');
 assert.throws(()=>reserve(db,c,'getSlot','2026-11-28'),/QUOTA_EXHAUSTED_DAILY/);
 reserve(db,c,'getSlot','2026-11-29');assert.throws(()=>reserve(db,c,'getSlot','2026-11-30'),/QUOTA_EXHAUSTED_TOTAL/);
 assert.equal(remainingDayMs(Date.parse('2026-11-28T23:59:59.000Z')),1000);
 assert.equal(actionFor('QUOTA_EXHAUSTED_DAILY'),'PAUSE_DAILY');assert.equal(actionFor('QUOTA_EXHAUSTED_TOTAL'),'STOP_TOTAL');
 }finally{db.close()}
});
test('owned locks and atomic status publication',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-'));try{
 const path=join(d,'lock'),fd=acquireLock(path,'owner');closeSync(fd);
 assert.throws(()=>acquireLock(path,'other'));assert.equal(releaseExitedChild(path,process.pid,'other'),false);assert.ok(existsSync(path));
 assert.equal(releaseExitedChild(path,process.pid,'owner'),true);
 assert.equal(releaseExitedChild(path,undefined,'owner'),false);
 const out=join(d,'status.json');atomicJson(out,{pid:123,at:2000});assert.equal(readStatus(out).at,2000);
 assert.equal(heartbeatStale(readStatus(out),123,2500,1000,1000),false);
 assert.equal(heartbeatStale(readStatus(out),999,2500,1000,1000),true);
 assert.equal(retryDelay(100),300000);
 }finally{rmSync(d,{recursive:true,force:true})}
});
test('report exports quota and runtime without endpoint',()=>{
 const db=openDb(':memory:');try{
 db.prepare('INSERT INTO meta VALUES(?,?)').run('runtime',JSON.stringify({state:'RPC_PAUSED_DAILY'}));
 const c={provider:'alchemy',quotaTotal:1000,quotaDaily:100,costs:{getSlot:20}};
 reserve(db,c,'getSlot');const r=buildReport(db,c);assert.equal(r.quota.estimatedToday,20);assert.equal(r.runtime.state,'RPC_PAUSED_DAILY');assert.equal(r.exactReplayReady,false);
 }finally{db.close()}
});

test('budget changes are audited without resetting spent units',()=>{
 const db=openDb(':memory:');try{
  const c={quotaTotal:100,quotaDaily:50,costs:{getSlot:20}};
  assert.equal(recordBudget(db,c,'2026-01-01'),true);reserve(db,c,'getSlot','2026-01-01');
  assert.equal(recordBudget(db,c,'2026-01-01'),false);
  const lower={...c,quotaDaily:20};
  recordBudget(db,lower,'2026-01-01');
  assert.throws(()=>reserve(db,lower,'getSlot','2026-01-01'),/QUOTA_EXHAUSTED_DAILY/);
  assert.throws(()=>reserve(db,c,'getSlot','2026-01-01'),/BUDGET_CONFIG_MISMATCH/);
  const rows=db.prepare('SELECT * FROM budget_history ORDER BY id').all();
  assert.equal(rows.length,2);assert.equal(rows[1].old_daily,50);assert.equal(rows[1].used_today,20);
 }finally{db.close()}
});
test('database-specific paths isolate reports and archive',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-path-'));try{
  const a=join(d,'one.sqlite'),b=join(d,'two.sqlite');
  assert.notEqual(studyRoot(a),studyRoot(b));assert.notEqual(reportDir(a),reportDir(b));
  assert.equal(reportDir(a),join(a+'.study','reports'));
 }finally{rmSync(d,{recursive:true,force:true})}
});
test('reportJob publishes latest and checkpoint reports in an isolated read-only child process',async()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-report-'));
 const dbPath='data/test-report-'+process.pid+'-'+Date.now()+'.sqlite';
 try{
  const db=openDb(dbPath);
  db.prepare('INSERT INTO meta VALUES(?,?)').run('startedMs',String(Date.now()-60000));
  db.prepare('INSERT INTO meta VALUES(?,?)').run('endsMs',String(Date.now()+60000));
  db.close();
  const cfgPath=join(d,'config.json'),latest=join(d,'latest.json'),checkpoint=join(d,'checkpoint.json');
  writeFileSync(cfgPath,JSON.stringify({pools:['11111111111111111111111111111111'],provider:'alchemy',snapshotSeconds:15,transactionSeconds:60,indexSeconds:60,runDays:1,quotaTotal:1000,quotaDaily:1000,spacingMs:250,maxPages:1,maxTransactions:10,db:dbPath,costs:{getSlot:1,getMultipleAccounts:1,getSignaturesForAddress:1,getTransaction:1,getBlock:1}}));
  const res=await reportJob(cfgPath,latest,checkpoint);
  assert.equal(res.ok,true);
  assert.equal(JSON.parse(readFileSync(latest,'utf8')).kind,'FORWARD_COLLECTION_ACCEPTANCE');
  assert.equal(JSON.parse(readFileSync(checkpoint,'utf8')).kind,'FORWARD_COLLECTION_ACCEPTANCE');
 }finally{rmSync(d,{recursive:true,force:true});for(const s of ['', '-wal', '-shm'])rmSync(dbPath+s,{force:true})}
});
test('clearStaleLocks removes dead-PID locks while preserving live-PID locks',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-stale-'));try{
  const dbPath=join(d,'collector.sqlite');
  writeFileSync(dbPath+'.supervisor.lock',JSON.stringify({pid:99999999,owner:'dead'})+'\n');
  writeFileSync(dbPath+'.collector.lock',JSON.stringify({pid:process.pid,owner:'alive'})+'\n');
  const removed=clearStaleLocks(dbPath);
  assert.deepEqual(removed,[dbPath+'.supervisor.lock']);
  assert.equal(existsSync(dbPath+'.supervisor.lock'),false);
  assert.equal(existsSync(dbPath+'.collector.lock'),true);
 }finally{rmSync(d,{recursive:true,force:true})}
});
