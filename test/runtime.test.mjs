import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,closeSync,existsSync,mkdirSync,writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {remainingDayMs,retryDelay,actionFor,acquireLock,releaseExitedChild,heartbeatStale,atomicJson,readStatus,studyRoot,reportDir,diskStatus,measureArchive} from '../src/runtime.mjs';
import {openDb,reserve,recordBudget} from '../src/core.mjs';
import {buildReport} from '../src/report-core.mjs';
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
test('database-specific paths isolate reports and archive; disk status counts WAL',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-disk-'));try{
  const a=join(d,'one.sqlite'),b=join(d,'two.sqlite');
  assert.notEqual(studyRoot(a),studyRoot(b));assert.notEqual(reportDir(a),reportDir(b));
  mkdirSync(join(studyRoot(a),'archive'),{recursive:true});writeFileSync(join(studyRoot(a),'archive','a'),Buffer.alloc(20));
  writeFileSync(a,Buffer.alloc(10));writeFileSync(a+'-wal',Buffer.alloc(5));
  const c={db:a,minFreeBytes:1};const s=diskStatus(c,measureArchive(c));
  assert.equal(s.databaseBytes,10);assert.equal(s.walBytes,5);assert.equal(s.archiveBytes,20);assert.equal(s.localDataBytes,35);
  assert.equal(measureArchive({db:b}),0);
 }finally{rmSync(d,{recursive:true,force:true})}
});
