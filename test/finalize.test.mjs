import test from 'node:test';
import assert from 'node:assert/strict';
import {openDb,pack,hash} from '../src/core.mjs';
import {finalizeStudy} from '../src/finalize.mjs';
const pool='A'.repeat(32),start=1767225600000,end=start+86400000;
function setup(){
 const db=openDb(':memory:');
 db.prepare('INSERT INTO meta VALUES(?,?)').run('startedMs',String(start));
 db.prepare('INSERT INTO meta VALUES(?,?)').run('endsMs',String(end));
 db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,11);
 return db;
}
const revision='revision-'+'a'.repeat(64),partition={pool,day:'2026-01-01',revision,status:'EXPORTED'};
const cfg={pools:[pool],archiveEnabled:true,driveSyncEnabled:true};
test('finalization drains committed rows and reports uncommitted window and unverified tail',async()=>{
 const db=setup();try{
  const raw=pack({slot:11});
  db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,'committed',11,1,raw,hash(raw));
  db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,'pending-window',12,1,raw,hash(raw));
  db.prepare('INSERT INTO standard_windows VALUES(?,?,?,NULL,NULL,0,1,0,?)').run(pool,11,13,'FETCHING');
  const r=await finalizeStudy(db,cfg,'unused',{now:()=>end,archive:async(_db,_c,_path,o)=>{
   assert.equal(o.final,true);assert.equal(_db.prepare('SELECT count(*) n FROM decoded_transactions').get().n,1);
   o.heartbeat();o.onSync();
   return {ok:true,archive:{ok:true,payload:{results:[partition]}},sync:{ok:true,payload:{verifiedRevisions:[{...partition,manifestSha256:'b'.repeat(64)}]}}};
  }});
  assert.equal(r.phase,'FINALIZED_WITH_UNVERIFIED_TAIL');assert.equal(r.gaps.pools[0].uncommitted,1);
  assert.equal(r.gaps.pools[0].standard.length,1);assert.equal(r.gaps.pools[0].decodeGaps[0].status,'DECODE_FAILED');
  assert.equal(r.gaps.tailVerified,false);assert.equal(r.cloudUploadVerified,false);
 }finally{db.close()}
});
test('early finalize refused, failed archive retryable, missing partition incomplete',async()=>{
 const db=setup();try{
  await assert.rejects(finalizeStudy(db,cfg,'unused',{now:()=>end-1}),/STUDY_NOT_ENDED/);
  const r=await finalizeStudy(db,cfg,'unused',{now:()=>end,archive:async()=>({ok:false,archive:{ok:false,reason:'ARCHIVE_TIMEOUT'}})});
  assert.equal(r.phase,'RETRY_REQUIRED');
  const r2=await finalizeStudy(db,cfg,'unused',{now:()=>end,archive:async()=>({ok:true,archive:{ok:true,payload:{results:[]}}})});
  assert.equal(r2.phase,'INCOMPLETE');
  const wrong=await finalizeStudy(db,cfg,'unused',{now:()=>end,archive:async()=>({ok:true,archive:{ok:true,payload:{results:[{...partition,day:'2026-01-02'}]}}})});
  assert.equal(wrong.phase,'INCOMPLETE');
  const missing=await finalizeStudy(db,cfg,'unused',{now:()=>end,archive:async()=>({ok:true,archive:{ok:true,payload:{results:[partition]}},sync:{ok:true,payload:{verifiedRevisions:[]}}})});
  assert.equal(missing.reason,'FINAL_DRIVE_SELECTION_MISSING');
  const r3=await finalizeStudy(db,{...cfg,archiveEnabled:false},'unused',{now:()=>end});
  assert.equal(r3.reason,'ARCHIVE_DISABLED');
 }finally{db.close()}
});
