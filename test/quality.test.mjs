import test from 'node:test';
import assert from 'node:assert/strict';
import {timeCoverage,marketWindows,snapshotMetrics,eventMetrics,buildQuality} from '../src/quality.mjs';
import {openDb} from '../src/core.mjs';
test('coverage counts unique full buckets, leading/trailing gaps, no fabricated data',()=>{
 const r=timeCoverage([1000,1001,3000],0,5500,1000);
 assert.equal(r.expectedBuckets,5);assert.equal(r.observedBuckets,2);assert.equal(r.coveragePct,40);
 assert.equal(r.longestMissingMs,1000);
 assert.equal(timeCoverage([],0,5000,1000).longestMissingMs,5000);
 assert.equal(timeCoverage([],0,500,1000).coveragePct,null);
});
test('hour classification excludes sparse windows and keeps raw inventory changes',()=>{
 const step=60000,rows=Array.from({length:60},(_,i)=>({observed_ms:i*step,active_id:i,bin_step:10,mint_x:'x',mint_y:'y',active_present:1,inventory_x:String(2n**80n+BigInt(i)),inventory_y:'0'}));
 const m=marketWindows(rows,0,7200000,step);
 assert.deepEqual(m.counts,{UP:1,DOWN:0,RANGE:0,INSUFFICIENT:1});
 assert.equal(m.windows[0].inventoryChange.xRaw,'59');
 assert.equal(m.windows[1].returnPct,null);
 assert.equal(m.independenceVerified,false);
});
test('raw inventory and event metrics do not infer missing legacy fee or count partial volume',()=>{
 const m=snapshotMetrics({activeId:1,binStep:10,mintX:'x',mintY:'y',arrays:[{bins:[{binId:1,amountXRaw:String(2n**63n),amountYRaw:'2'}]}]});
 assert.equal(m.inventoryX,String(2n**63n));assert.equal(m.activePresent,1);assert.equal(m.feePresent,0);
 const e={kind:'swap',event:'Swap',direction:'X_TO_Y',amountInRaw:'100',amountOutRaw:'200',startBinId:0,endBinId:1};
 const r=eventMetrics({status:'DECODED_UNVERIFIED',events:[e]});
 assert.equal(r.xIn,'100');assert.equal(r.yOut,'200');assert.equal(r.richFee,0);assert.equal(r.crossBin,1);
 assert.deepEqual(eventMetrics({status:'PARTIAL',events:[e]}),{status:'PARTIAL'});
});
test('report measures empty initialized pool instead of asserting sufficiency',()=>{
 const db=openDb(':memory:');try{
 const start=1767225600000;db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run('p',1,1);
 const q=buildQuality(db,{pools:['p'],snapshotSeconds:15,indexSeconds:60},{startedMs:String(start)},start+3600000);
 assert.equal(q.pools[0].snapshotTime.coveragePct,0);assert.equal(q.pools[0].market.counts.INSUFFICIENT,1);assert.equal(q.statisticalSufficiency,'NOT_ASSESSED');
 }finally{db.close()}
});
