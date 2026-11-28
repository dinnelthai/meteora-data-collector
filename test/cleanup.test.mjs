import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,mkdirSync,writeFileSync,existsSync} from 'node:fs';
import {createHash} from 'node:crypto';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {openDb} from '../src/core.mjs';
import {storageStatus,pruneSyncedArchives,cleanCaches,resetStudy,studyName} from '../src/cleanup.mjs';
import {studyRoot} from '../src/runtime.mjs';

const sha=s=>createHash('sha256').update(s).digest('hex');

test('pruneSyncedArchives verifies Drive catalog + hashes and writes prune ledger',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-clean-'));
 const dbPath=join(d,'study.sqlite'),driveRoot=join(d,'drive');
 try{
  const db=openDb(dbPath);
  db.prepare("INSERT INTO meta VALUES('startedMs','1700000000000')").run();
  db.prepare("INSERT INTO meta VALUES('dynamicPools','1')").run();
  db.close();
  const sName=studyName(dbPath);
  assert.ok(sName.startsWith('study-1700000000000-'));

  const pool='A'.repeat(32),day='2026-11-27',rev='revision-'+'a'.repeat(64);
  const localRev=join(studyRoot(dbPath),'archive',pool,day,rev);
  const driveStudy=join(driveRoot,'datasets',sName);
  const driveRev=join(driveStudy,pool,day,rev);
  mkdirSync(localRev,{recursive:true});mkdirSync(driveRev,{recursive:true});

  const pqBytes=Buffer.from('PAR1test');
  const manifestStr=JSON.stringify({pool,day,files:[{kind:'swaps',path:'swaps.parquet',bytes:pqBytes.length,sha256:sha(pqBytes)}]});
  writeFileSync(join(localRev,'swaps.parquet'),pqBytes);
  writeFileSync(join(localRev,'manifest.json'),manifestStr);
  writeFileSync(join(driveRev,'swaps.parquet'),pqBytes);
  writeFileSync(join(driveRev,'manifest.json'),manifestStr);
  writeFileSync(join(driveStudy,'catalog.json'),JSON.stringify({
   schemaVersion:1,kind:'FORWARD_DATASET_CATALOG',study:sName,
   revisions:[{pool,day,revision:rev,manifestSha256:sha(manifestStr),files:[{kind:'swaps',path:'swaps.parquet',bytes:pqBytes.length,sha256:sha(pqBytes)}]}]
  }));

  const c={db:dbPath,driveSyncEnabled:true,driveRoot};
  const before=storageStatus(c);
  assert.equal(before.prunableCount,1);
  assert.ok(before.prunableBytes>0);

  const res=pruneSyncedArchives(c);
  assert.equal(res.status,'PRUNED_SYNCED_ARCHIVES');
  assert.equal(res.prunedCount,1);
  assert.equal(existsSync(localRev),false);
  assert.equal(existsSync(driveRev),true);
  assert.equal(existsSync(dbPath+'.pruned-archives.json'),true);
  assert.equal(storageStatus(c).prunableCount,0);
 }finally{rmSync(d,{recursive:true,force:true})}
});

test('cleanCaches and resetStudy respect locks and preserve safety',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-reset-'));
 const dbPath=join(d,'study.sqlite');
 try{
  const db=openDb(dbPath);db.close();
  writeFileSync(dbPath+'.archive-cache.json','{}');
  writeFileSync(dbPath+'.supervisor.log','some logs\n');
  writeFileSync(dbPath+'.collector.lock','{"pid":1}');

  const c={db:dbPath,driveSyncEnabled:false,driveRoot:''};
  assert.equal(storageStatus(c).canResetStudy,false);
  assert.throws(()=>resetStudy(c),/COLLECTOR_RUNNING/);

  const cl=cleanCaches(c);
  assert.equal(cl.status,'CACHES_CLEANED');
  assert.equal(existsSync(dbPath+'.archive-cache.json'),false);
  assert.equal(existsSync(dbPath),true);

  rmSync(dbPath+'.collector.lock');
  assert.equal(storageStatus(c).canResetStudy,true);
  const rs=resetStudy(c);
  assert.equal(rs.status,'STUDY_RESET');
  assert.equal(existsSync(dbPath),false);
 }finally{rmSync(d,{recursive:true,force:true})}
});
