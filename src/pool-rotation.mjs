// Dynamic pool membership, sharing the original collector's DB, RPC limiter and budget.
import { gunzipSync } from 'node:zlib';
import {assert,atomic,log,pause,reason,addr} from './core.mjs';
import {discoverPools,discoveryConfig,pairKey} from './pool-discovery.mjs';
import {decodePending} from './decode-lane.mjs';
import {transactions} from './standard-window.mjs';
import {batchTransactions} from './alchemy-batch.mjs';
export const openIntervals=db=>db.prepare('SELECT * FROM pool_intervals WHERE exit_ms IS NULL ORDER BY id').all();
export const allIntervals=db=>db.prepare('SELECT id,pool,entered_ms,anchor,exit_ms,exit_watermark,enter_reason,exit_reason FROM pool_intervals ORDER BY id').all();
function parseSeat(enterReason){
 const m=typeof enterReason==='string'?/^STRATIFIED_(S[1-6])(?:_SNAPONLY)?$/.exec(enterReason):null;
 return m?m[1]:null;
}
export function isSnapshotOnlyReason(enterReason){
 return typeof enterReason==='string'&&enterReason.endsWith('_SNAPONLY');
}
function seatHoldHours(intervalId,seat,d){
 if(!d)return undefined;
 if(seat==='S1')return d.s1HoldHours>0?d.s1HoldHours:(d.maxHoldHours>0?d.maxHoldHours:undefined);
 if(!(d.maxHoldHours>0))return undefined;
 if(d.maxActive>=3&&d.maxHoldHours>=4&&intervalId<=d.maxActive){
  if(seat==='S2'||intervalId===1)return d.maxHoldHours-1;
  if(seat==='S6')return d.maxHoldHours-0.5;
  if(seat==='S3'||intervalId===2)return d.maxHoldHours;
  if(seat==='S4'||intervalId===3)return d.maxHoldHours+0.5;
  if(seat==='S5')return d.maxHoldHours+1.5;
 }
 return d.maxHoldHours;
}
export function activeState(db,d=null,overheatStreaks=null){
 return openIntervals(db).map(r=>{
  const base={pool:r.pool,enteredMs:r.entered_ms,coldStreak:r.cold_streak,lastObservedMs:r.last_observed_ms};
  if(!d)return base;
  const seat=parseSeat(r.enter_reason);
  if(seat)base.seat=seat;
  const th=seatHoldHours(r.id,seat,d);
  if(th!==undefined)base.targetHoldHours=th;
  if(overheatStreaks?.has(r.pool))base.overheatStreak=overheatStreaks.get(r.pool);
  return base;
 });
}
export function studyHistory(db){
 const visitedPools=new Set(db.prepare('SELECT DISTINCT pool FROM pool_intervals').all().map(r=>r.pool));
 const visitedPairs=new Set();
 const byPoolPair=new Map();
 for(const r of db.prepare('SELECT pool,mint_x,mint_y FROM snapshot_metrics WHERE mint_x IS NOT NULL AND mint_y IS NOT NULL GROUP BY pool').all()){
  if(addr(r.mint_x)&&addr(r.mint_y)){
   const pk=pairKey(r.mint_x,r.mint_y);
   byPoolPair.set(r.pool,pk);visitedPairs.add(pk);
  }
 }
 for(const pool of visitedPools){
  if(byPoolPair.has(pool))continue;
  const idx=db.prepare('SELECT raw FROM indexed WHERE pool=? ORDER BY observed_ms DESC LIMIT 1').get(pool);
  if(!idx?.raw)continue;
  try{
   const parsed=JSON.parse(gunzipSync(idx.raw));
   if(addr(parsed?.token_x?.address)&&addr(parsed?.token_y?.address)){
    const pk=pairKey(parsed.token_x.address,parsed.token_y.address);
    byPoolPair.set(pool,pk);visitedPairs.add(pk);
   }
  }catch{}
 }
 return {visitedPools,visitedPairs,poolPairs:byPoolPair};
}
export function pendingWindow(db,pool){
 if(db.prepare("SELECT 1 FROM standard_windows WHERE pool=? AND status!='COMPLETE' LIMIT 1").get(pool))return 'standard';
 if(db.prepare("SELECT 1 FROM batch_windows WHERE pool=? AND status='PENDING' LIMIT 1").get(pool))return 'alchemy-batch';
 return null;
}
export function hasPending(db,pool){
 return !!(pendingWindow(db,pool)||db.prepare('SELECT 1 FROM transactions t JOIN pool_state p ON p.pool=t.pool WHERE t.pool=? AND t.slot>p.watermark LIMIT 1').get(pool));
}
// The pool's regular lanes are stopped before this call. Resume only an existing
// persisted window, never open a fresh one. Bound the additional work per rotation.
export async function drainExistingWindow(db,rpc,pool,c){
 const mode=pendingWindow(db,pool);
 if(!mode)return false;
 assert(mode===(c.transactionMode??'standard'),'ROTATION_WINDOW_MODE');
 const bounds={...c,maxPages:Math.min(c.maxPages,5),maxTransactions:Math.min(c.maxTransactions,500)};
 await (mode==='alchemy-batch'?batchTransactions:transactions)(db,rpc,pool,bounds);
 return true;
}
export async function drainCommittedDecode(db,pool,running){
 while(running()){
  const n=decodePending(db,pool,100);
  if(n.decoded+n.partial+n.failedChain+n.errors===0)return true;
  await pause(0);
 }
 return false;
}
export function addPool(db,pool,anchor,at,why,maxActive){
 assert(Number.isSafeInteger(anchor)&&anchor>=0&&Number.isSafeInteger(at),'POOL_INTERVAL_ANCHOR');
 assert(openIntervals(db).length<maxActive,'POOL_CAPACITY');
 assert(!openIntervals(db).some(r=>r.pool===pool),'POOL_ALREADY_ACTIVE');
 const state=db.prepare('SELECT * FROM pool_state WHERE pool=?').get(pool);
 if(state){
  const last=db.prepare('SELECT max(slot) AS slot FROM snapshots WHERE pool=?').get(pool).slot;
  assert(!hasPending(db,pool)&&anchor>state.watermark&&(last===null||anchor>=last),'POOL_REENTRY_BOUNDARY');
  // Keep the first-ever anchor for historical decode/archive. A fresh window starts at
  // the new anchor, never requests transactions during the inactive interval.
  db.prepare('UPDATE pool_state SET watermark=? WHERE pool=?').run(anchor,pool);
 }else db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,anchor,anchor);
 db.prepare('INSERT INTO pool_intervals(pool,entered_ms,anchor,enter_reason) VALUES(?,?,?,?)').run(pool,at,anchor,why);
 log(db,pool,'rotation','ENTER',{anchorExclusive:anchor,enteredMs:at,reason:why});
}
export function closePool(db,pool,at,why,allowPending=false){
 const r=db.prepare('SELECT * FROM pool_intervals WHERE pool=? AND exit_ms IS NULL').get(pool);
 assert(r&&at>=r.entered_ms,'POOL_INTERVAL_EXIT');
 if(!allowPending)assert(!hasPending(db,pool),'POOL_PENDING_WINDOW');
 const watermark=db.prepare('SELECT watermark FROM pool_state WHERE pool=?').get(pool).watermark;
 db.prepare('UPDATE pool_intervals SET exit_ms=?,exit_watermark=?,exit_reason=? WHERE id=?').run(at,watermark,why,r.id);
 log(db,pool,'rotation','EXIT',{exitMs:at,watermark,reason:why,terminalSlotVerified:false});
}
export function applyTransition(db,action,anchor,at,d){
 return atomic(db,()=>{
  if(action.type==='REPLACE'){
   assert(!d.pinned.includes(action.previousPool),'PINNED_ROTATION');
   closePool(db,action.previousPool,at,action.reason,action.reason==='SUSTAINED_OVERHEAT_POOL');
  }else assert(action.type==='ADD','POOL_ACTION');
  const enterWhy=action.seat?'STRATIFIED_'+action.seat+(action.snapshotOnly?'_SNAPONLY':''):action.reason;
  addPool(db,action.pool,anchor,at,enterWhy,d.maxActive);
 });
}
export async function rotatePools({db,c,rpc,startPool,stopPool,running,handle,discover=discoverPools,clock=Date.now,drainWindow=drainExistingWindow,onState}){
 const d=discoveryConfig(c);
 const overheatStreaks=new Map();
 const probeCache=new Map();
 // Reattach persisted memberships before discovering replacements.
 for(const p of openIntervals(db))startPool(p.pool,{snapshotOnly:isSnapshotOnlyReason(p.enter_reason)});
 while(running()){
  onState?.({state:'RUNNING',lastAttemptAt:clock()});
  try{
   // Fixed pools are admitted even if the free REST discovery endpoint is unavailable.
   for(const pool of d.pinned)if(running()&&!openIntervals(db).some(p=>p.pool===pool)){
    const anchor=await rpc('getSlot',[{commitment:'finalized'}]);if(!running())break;
    applyTransition(db,{type:'ADD',pool,reason:'PINNED'},anchor,clock(),d);startPool(pool);
   }
   if(!running())break;
   if(d.selectionMode==='stratified'){
    const headSlot=db.prepare('SELECT max(slot) AS slot FROM snapshots').get()?.slot??0;
    for(const open of openIntervals(db)){
     const win=db.prepare("SELECT lower_slot FROM standard_windows WHERE pool=? AND status!='COMPLETE' LIMIT 1").get(open.pool);
     if(win&&headSlot>0&&headSlot-win.lower_slot>18000)overheatStreaks.set(open.pool,(overheatStreaks.get(open.pool)??0)+1);
     else overheatStreaks.set(open.pool,0);
    }
   }
   let report;
   try{
    const curActive=d.selectionMode==='stratified'?activeState(db,d,overheatStreaks):activeState(db);
    const history=d.selectionMode==='stratified'?studyHistory(db):null;
    report=await discover(c,curActive,{now:clock(),rpc:d.selectionMode==='stratified'?rpc:null,history,probeCache});
   }
   catch(e){
    // A failed observation breaks a consecutive-cold sequence.
    db.prepare('UPDATE pool_intervals SET cold_streak=0,last_observed_ms=NULL WHERE exit_ms IS NULL').run();
    throw e;
   }
   if(!running())break;
   atomic(db,()=>{
    for(const p of report.plan.observedActive)db.prepare('UPDATE pool_intervals SET cold_streak=?,last_observed_ms=? WHERE pool=? AND exit_ms IS NULL').run(p.coldStreak,p.lastObservedMs,p.pool);
    log(db,null,'rotation','DISCOVERY',{candidates:report.candidates.length,probed:report.probed?.length??0,missingActive:report.missingActive,actions:report.plan.actions});
   });
   onState?.({state:'IDLE',failures:0,lastSuccessAt:clock(),lastError:null});
   for(const action of report.plan.actions){
    if(!running())break;
    const old=action.previousPool;
    // Quiesce the incumbent first, so it cannot open another window while
    // the coordinator drains the already-persisted one.
    if(old)await stopPool(old);
    let applied=false;
    try{
     if(!running())break;
     if(old&&pendingWindow(db,old))await drainWindow(db,rpc,old,c);
     if(!running())break;
     if(old&&hasPending(db,old)&&action.reason!=='SUSTAINED_OVERHEAT_POOL'){log(db,old,'rotation','DEFERRED',{reason:'POOL_PENDING_WINDOW'});continue}
     // Offline decode: retired pools have no decode lane after the transition.
     if(old&&!await drainCommittedDecode(db,old,running))break;
     const anchor=await rpc('getSlot',[{commitment:'finalized'}]);
     if(!running())break;
     applyTransition(db,action,anchor,clock(),d);applied=true;
     if(old)overheatStreaks.delete(old);
     startPool(action.pool,{snapshotOnly:!!action.snapshotOnly});
    }catch(e){const r=reason(e);onState?.({state:'FAILED',lastError:r});log(db,action.pool,'rotation','FAILED',{reason:r});handle(r)}
    finally{if(old&&!applied&&running())startPool(old)}
   }
  }catch(e){const r=reason(e);onState?.({state:'FAILED',lastError:r});log(db,null,'rotation','FAILED',{reason:r});handle(r)}
  const next=clock()+d.intervalSeconds*1000;
  while(running()&&clock()<next)await pause(Math.min(1000,next-clock()));
 }
 onState?.({state:'STOPPED'});
}
export function finishIntervals(db,end){
 atomic(db,()=>{for(const p of openIntervals(db))closePool(db,p.pool,Math.max(p.entered_ms,end),'STUDY_PERIOD_ENDED',true)});
}
export function studyPools(db,c){return c.dynamicPools?db.prepare('SELECT pool FROM pool_state ORDER BY pool').all().map(r=>r.pool):c.pools}
export function expectedPartitions(db,c,start,end){
 const keys=new Set();
 const intervals=c.dynamicPools?allIntervals(db):c.pools.map(pool=>({pool,entered_ms:start,exit_ms:end}));
 for(const r of intervals){
  const lo=Math.max(start,r.entered_ms),hi=Math.min(end,r.exit_ms??end);
  for(let day=Math.floor(lo/86400000);hi>lo&&day<=Math.floor((hi-1)/86400000);day++)
   keys.add(r.pool+':'+new Date(day*86400000).toISOString().slice(0,10));
 }
 // Block time may precede local admission around midnight. Preserve such
 // committed observations within the study's UTC date range.
 if(c.dynamicPools)for(const r of db.prepare("SELECT DISTINCT t.pool,date(t.block_time,'unixepoch') AS day FROM transactions t JOIN pool_state p ON p.pool=t.pool WHERE t.slot>p.anchor AND t.slot<=p.watermark AND t.block_time>=? AND t.block_time<?").all(Math.floor(start/86400000)*86400,Math.ceil(end/1000)))if(r.day)keys.add(r.pool+':'+r.day);
 return keys;
}
