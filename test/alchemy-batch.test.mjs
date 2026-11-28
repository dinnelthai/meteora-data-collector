import test from 'node:test';
import assert from 'node:assert/strict';
import bs58 from 'bs58';
import {openDb,reserve} from '../src/core.mjs';
import {parsePage,batchTransactions} from '../src/alchemy-batch.mjs';
import {decodePending} from '../src/decode-lane.mjs';
const pool=bs58.encode(Buffer.alloc(32,2));
const sig=n=>bs58.encode(Buffer.alloc(64,n));
const tx=(slot,idx,n)=>({slot,transactionIndex:idx,blockTime:100,version:'legacy',transaction:{signatures:[sig(n)],message:{accountKeys:[pool],instructions:[]}},meta:{err:null,innerInstructions:[],logMessages:[]}});
const config={batchLagSlots:0,maxPages:1,maxTransactions:100,provider:'alchemy',transactionMode:'alchemy-batch',quotaTotal:1000,quotaDaily:1000,costs:{getTransactionsForAddress:100}};
function setup(){const db=openDb(':memory:');db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);return db}
test('fixed window resumes across invocation, not decoded before completion',async()=>{
 const db=setup(),calls=[];
 const rpc=async(method,args)=>{
  calls.push([method,args]);
  if(method==='getSlot')return 13;
  if(method==='getBlock')return {signatures:[sig(8),sig(3)]};
  assert.deepEqual(args[1].filters,{slot:{gte:11,lte:13},status:'any'});
  return args[1].paginationToken?{data:[tx(12,5,4)],paginationToken:null}:{data:[tx(11,1,3)],paginationToken:'next'};
 };
 try{
  await batchTransactions(db,rpc,pool,config);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,10);
  assert.equal(decodePending(db,pool).decoded,0);
  await batchTransactions(db,rpc,pool,config);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,13);
  assert.equal(calls.filter(x=>x[0]==='getSlot').length,1);
  assert.equal(calls.filter(x=>x[0]==='getBlock').length,1);
  assert.equal(decodePending(db,pool).decoded,2);
  assert.equal(db.prepare('SELECT tx_index FROM decoded_transactions WHERE signature=?').get(sig(4)).tx_index,5);
  assert.equal(db.prepare('SELECT count(*) n FROM batch_pages').get().n,2);
 }finally{db.close()}
});
test('malformed or out-of-window provider responses fail closed',()=>{
 const w={lower_slot:10,upper_slot:13,last_slot:10,last_index:-1,token:null};
 assert.throws(()=>parsePage({data:[tx(10,1,3)],paginationToken:null},pool,w),/BATCH_ROW_SCOPE/);
 assert.throws(()=>parsePage({data:[tx(12,2,3),tx(11,1,4)],paginationToken:null},pool,w),/BATCH_ROW_ORDER/);
 assert.throws(()=>parsePage({data:[],paginationToken:'next'},pool,w),/BATCH_TOKEN_STALLED/);
 assert.throws(()=>parsePage({data:[]},pool,w),/BATCH_RESPONSE/);
});
test('sample block mismatch does not publish or advance',async()=>{
 const db=setup();try{
  await assert.rejects(batchTransactions(db,async m=>m==='getSlot'?13:m==='getBlock'?{signatures:[sig(3)]}:{data:[tx(11,1,3)],paginationToken:null},pool,config),/BATCH_BLOCK_ORDER_MISMATCH/);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,10);
  assert.equal(db.prepare('SELECT count(*) n FROM transactions').get().n,0);
 }finally{db.close()}
});
test('batch method quota requires explicit mode',()=>{
 const db=setup();try{
  reserve(db,config,'getTransactionsForAddress','2026-11-28');
  assert.equal(db.prepare('SELECT cost FROM rpc_usage').get().cost,100);
  assert.throws(()=>reserve(db,{...config,transactionMode:'standard'},'getTransactionsForAddress'),/READ_ONLY_METHOD/);
 }finally{db.close()}
});
