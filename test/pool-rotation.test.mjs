import test from 'node:test';
import assert from 'node:assert/strict';
import {openDb,pack,hash} from '../src/core.mjs';
import {applyTransition,activeState,allIntervals,hasPending,finishIntervals,expectedPartitions,rotatePools} from '../src/pool-rotation.mjs';
import {buildQuality} from '../src/quality.mjs';
const A='A'.repeat(32),B='B'.repeat(32),C='C'.repeat(32),start=1767225600000,day=86400000;
const d={pinned:[A],maxActive:2};
const cfg={dynamicPools:true,pools:[A],snapshotSeconds:15,indexSeconds:60};
const action=pool=>({type:'ADD',pool,reason:'ACTIVE_CANDIDATE'});
test('atomic rotation retains old data and admits a returning pool at a new anchor',()=>{
 const db=openDb(':memory:');try{
  applyTransition(db,action(A),10,start,d);applyTransition(db,action(B),10,start,d);
  assert.throws(()=>applyTransition(db,action(C),10,start,d),/POOL_CAPACITY/);
  assert.throws(()=>applyTransition(db,{type:'REPLACE',previousPool:A,pool:C,reason:'COLD'},30,start+day,d),/PINNED_ROTATION/);
  db.prepare('UPDATE pool_state SET watermark=20 WHERE pool=?').run(B);
  const raw=pack({});db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(B,'s',15,start/1000,raw,hash(raw));
  db.prepare('INSERT INTO standard_windows VALUES(?,?,?,NULL,NULL,0,1,0,?)').run(B,20,25,'FETCHING');
  assert.equal(hasPending(db,B),true);
  assert.throws(()=>applyTransition(db,{type:'REPLACE',previousPool:B,pool:C,reason:'COLD'},30,start+day,d),/POOL_PENDING_WINDOW/);
  db.prepare("UPDATE standard_windows SET status='COMPLETE' WHERE pool=?").run(B);
  db.prepare('UPDATE pool_state SET watermark=25 WHERE pool=?').run(B);
  applyTransition(db,{type:'REPLACE',previousPool:B,pool:C,reason:'COLD'},30,start+day,d);
  assert.deepEqual(activeState(db).map(r=>r.pool),[A,C]);
  applyTransition(db,{type:'REPLACE',previousPool:C,pool:B,reason:'COLD'},40,start+2*day,d);
  assert.equal(db.prepare('SELECT anchor FROM pool_state WHERE pool=?').get(B).anchor,10);
  assert.equal(db.prepare('SELECT watermark FROM pool_state WHERE pool=?').get(B).watermark,40);
  assert.equal(db.prepare('SELECT count(*) n FROM transactions WHERE pool=?').get(B).n,1);
  assert.deepEqual(allIntervals(db).filter(r=>r.pool===B).map(r=>[r.anchor,r.exit_watermark]),[[10,25],[40,null]]);
  finishIntervals(db,start+3*day);assert.equal(activeState(db).length,0);
  assert.deepEqual([...expectedPartitions(db,cfg,start,start+3*day)].filter(k=>k.startsWith(B)).sort(),[B+':2026-01-01',B+':2026-01-03']);
 }finally{db.close()}
});
test('quality denominator excludes inactive interval and never bridges market windows',()=>{
 const db=openDb(':memory:');try{
  applyTransition(db,action(A),10,start,d);applyTransition(db,action(B),10,start,d);
  applyTransition(db,{type:'REPLACE',previousPool:B,pool:C,reason:'COLD'},20,start+day,d);
  applyTransition(db,{type:'REPLACE',previousPool:C,pool:B,reason:'COLD'},30,start+2*day,d);
  const q=buildQuality(db,cfg,{startedMs:start,endsMs:start+3*day,dynamicPools:'1'},start+3*day);
  const b=q.pools.find(r=>r.pool===B);
  assert.equal(b.snapshotTime.expectedBuckets,2*day/15000);assert.equal(b.market.nonOverlappingWindows,48);
  assert.ok(b.market.windows.every(w=>w.endMs<=start+day||w.startMs>=start+2*day));
 }finally{db.close()}
});

test('coordinator restores memberships and performs real stop/start transition in order',async()=>{
 const db=openDb(':memory:');try{
  applyTransition(db,action(A),10,start,d);applyTransition(db,action(B),10,start,d);
  const calls=[];let running=true;
  await rotatePools({db,c:{...cfg,discovery:{maxActive:2}},rpc:async(m)=>{assert.equal(m,'getSlot');calls.push('anchor');return 30},
   startPool:p=>{calls.push('start:'+p);if(p===C)running=false},
   stopPool:async p=>{calls.push('stop:'+p)},running:()=>running,handle:r=>{throw Error(r)},clock:()=>start+day,
   discover:async(_c,active)=>({candidates:[{pool:C}],missingActive:[],plan:{observedActive:active,actions:[{type:'REPLACE',pool:C,previousPool:B,reason:'CONFIRMED_COLD_POOL'}]}})});
  assert.deepEqual(calls,['start:'+A,'start:'+B,'stop:'+B,'anchor','start:'+C]);
  assert.deepEqual(activeState(db).map(r=>r.pool),[A,C]);
 }finally{db.close()}
});
