import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {openDb,reserve,txPage} from '../src/core.mjs';
import {rpcClient} from '../src/rpc.mjs';
import {fetchIndexedJson,ACTIVE_POOL_PATH} from '../src/market-api.mjs';
import {bitmapIndexes} from '../src/bitmap.mjs';
import {decodeMarketBin} from '../src/bin-version.mjs';
test('quota persisted before requests and refuses excess',()=>{
 const d=mkdtempSync(join(tmpdir(),'dlmm-'));try{
 let db=openDb(join(d,'x.sqlite'));const c={quotaTotal:60,quotaDaily:40,costs:{getSlot:20}};
 reserve(db,c,'getSlot','2026-01-01');reserve(db,c,'getSlot','2026-01-01');db.close();
 db=openDb(join(d,'x.sqlite'));assert.throws(()=>reserve(db,c,'getSlot','2026-01-01'),/QUOTA_EXHAUSTED/);reserve(db,c,'getSlot','2026-01-02');assert.throws(()=>reserve(db,c,'getSlot','2026-01-02'),/QUOTA_EXHAUSTED/);db.close();
 }finally{rmSync(d,{recursive:true,force:true})}
});
test('forward slot window excludes prior and future signatures',()=>{
 const rows=[11,10,9,8].map(slot=>({slot,signature:'sig'+slot}));
 const p=txPage(rows,10,8);assert.deepEqual(p.selected.map(x=>x.slot),[10,9]);assert.equal(p.reached,true);
});
test('bitmap and raw integer precision',()=>{
 const words=Array(16).fill(0n);words[8]=1n;assert.deepEqual(bitmapIndexes(words,null,null),[0]);
 const b={amount_x:1n,amount_y:2n,price:2n**100n,liquidity_supply:4n,fee_amount_x_per_token_stored:5n,fee_amount_y_per_token_stored:6n};assert.equal(decodeMarketBin(b,0,2).priceQ64Raw,(2n**100n).toString());
});
test('rpc and market api classify stream timeout and network failures',async()=>{
 const db=openDb(':memory:');try{
  const c={quotaTotal:100,quotaDaily:100,spacingMs:1,costs:{getSlot:10}};
  const streamFail=async()=>({ok:true,body:{getReader:()=>({read:async()=>{throw new DOMException('timed out','TimeoutError')},cancel:async()=>{},releaseLock:()=>{}})}});
  const rpc=rpcClient(db,c,'https://example.com',streamFail);
  await assert.rejects(rpc('getSlot',[]),/RPC_NETWORK_OR_TIMEOUT/);
  await assert.rejects(fetchIndexedJson(ACTIVE_POOL_PATH,{fetcher:async()=>{throw new TypeError('fetch failed')}}),/INDEX_NETWORK_OR_TIMEOUT/);
  await assert.rejects(fetchIndexedJson(ACTIVE_POOL_PATH,{fetcher:streamFail}),/INDEX_NETWORK_OR_TIMEOUT/);
 }finally{db.close()}
});
