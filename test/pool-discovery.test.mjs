import test from 'node:test';
import assert from 'node:assert/strict';
import {discoveryConfig,rankedCandidates,planPools,discoverPools} from '../src/pool-discovery.mjs';
const now=1795800000000,H=3600000;
const A='A'.repeat(32),B='B'.repeat(32),C='C'.repeat(32),D='D'.repeat(32),X='X'.repeat(32),Y='Y'.repeat(32);
const row=(address,volume=30000,extra={})=>({address,token_x:{address:X},token_y:{address:Y},created_at:Math.floor((now-48*H)/1000),is_blacklisted:false,tvl:30000,volume:{'1h':volume,'24h':200000},fees:{'1h':100},...extra});
const d=discoveryConfig({pools:[A],discovery:{maxActive:2}});
test('rank only valid mature liquid active pools with stable ties',()=>{
 const r=rankedCandidates({data:[row(B,20000),row(C,30000,{created_at:now-48*H}),row(D,40000,{tvl:1000}),row(A,90000,{created_at:now/1000}),{address:'bad'}]},d,now);
 assert.deepEqual(r.candidates.map(x=>x.pool),[C,B]);assert.equal(r.rejected.length,3);
 assert.throws(()=>rankedCandidates({data:[{address:B}]},d,now),/DISCOVERY_NO_VALID_ROWS/);
 assert.throws(()=>rankedCandidates({data:[row(B),row(B)]},d,now),/DISCOVERY_DUPLICATE_POOL/);
});
test('pins and capacity preserved; cold pool needs hold time and three observations',()=>{
 const r=rankedCandidates({data:[row(B,100),row(C,50000)]},d,now);
 const active=[{pool:A,enteredMs:now-8*H},{pool:B,enteredMs:now-8*H,coldStreak:2,lastObservedMs:now-300000}];
 const plan=planPools({...r,active,d,now});
 assert.deepEqual(plan.actions,[{type:'REPLACE',pool:C,previousPool:B,reason:'CONFIRMED_COLD_POOL'}]);
 assert.deepEqual(plan.retain,[A]);
 const early=planPools({...r,active:[active[0],{...active[1],enteredMs:now-H}],d,now});assert.deepEqual(early.actions,[]);
 const repeat=planPools({...r,active:[active[0],{...active[1],lastObservedMs:now-1000}],d,now});assert.deepEqual(repeat.actions,[]);
 const missing=planPools({observed:[],candidates:r.candidates,active,d,now});assert.deepEqual(missing.actions,[]);assert.equal(missing.observedActive[1].coldStreak,0);
 const initial=planPools({...r,active:[],d,now});assert.deepEqual(initial.actions.map(x=>x.pool),[A,C]);
});
test('official REST list query plus direct incumbent check; no RPC',async()=>{
 const calls=[];
 const fetcher=async(url)=>{
  calls.push(url);const u=new URL(url);
  assert.equal(u.hostname,'dlmm.datapi.meteora.ag');
  if(u.pathname==='/pools'){assert.equal(u.searchParams.get('sort_by'),'volume_1h:desc');assert.equal(u.searchParams.get('filter_by'),'is_blacklisted=false');return new Response(JSON.stringify({data:[row(C,50000)]}))}
  assert.equal(u.pathname,'/pools/'+B);return new Response(JSON.stringify(row(B,100)));
 };
 const active=[{pool:A,enteredMs:now-8*H},{pool:B,enteredMs:now-8*H,coldStreak:2,lastObservedMs:now-300000}];
 const result=await discoverPools({pools:[A],discovery:{maxActive:2}},active,{fetcher,now});
 assert.equal(calls.length,2);assert.equal(result.plan.actions[0].previousPool,B);assert.equal(result.plan.scope,'SELECTION_PLAN_ONLY');
 const failed=await discoverPools({pools:[A],discovery:{maxActive:2}},active,{fetcher:async(url)=>url.includes('?')?new Response(JSON.stringify({data:[row(C)]})):new Response('',{status:429}),now});
 assert.deepEqual(failed.missingActive,[B]);assert.deepEqual(failed.plan.actions,[]);
});
