import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import bs58 from 'bs58';
import {openDb} from '../src/core.mjs';
import {transactions} from '../src/standard-window.mjs';
import {snapshotSlot} from '../src/collector.mjs';
const pool=bs58.encode(Buffer.alloc(32,4));
const signature=n=>bs58.encode(Buffer.alloc(64,n));
const row=n=>({slot:n,signature:signature(n),err:null,blockTime:100+n});
const c={maxPages:1,maxTransactions:2};
function fixture(){
 const calls=[],history=[16,15,14,13,12,11,10].map(row);
 const rpc=async(method,params)=>{
  calls.push([method,params]);
  if(method==='getSlot')return 15;
  if(method==='getSignaturesForAddress'){
   const {before,limit}=params[1];const from=before?history.findIndex(x=>x.signature===before)+1:0;
   return history.slice(from,from+limit);
  }
  if(method==='getTransaction'){
   const r=history.find(x=>x.signature===params[0]);
   return {slot:r.slot,blockTime:r.blockTime,version:'legacy',transaction:{signatures:[r.signature],message:{accountKeys:[pool],instructions:[]}},meta:{err:null,innerInstructions:[],logMessages:[]}};
  }
  if(method==='getBlock')return {signatures:[signature(params[0])]};
  throw Error('UNEXPECTED_RPC');
 };
 return {calls,rpc};
}
test('fixed window resumes after restart, beyond per-invocation limits, never saves outside scope',async()=>{
 const dir=mkdtempSync(join(tmpdir(),'standard-'));let db;
 try{
  const path=join(dir,'db.sqlite'),{calls,rpc}=fixture();
  db=openDb(path);db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);
  await transactions(db,rpc,pool,c);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,10);
  db.close();db=openDb(path);
  for(let i=0;i<5;i++)await transactions(db,rpc,pool,c);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,15);
  assert.equal(calls.filter(x=>x[0]==='getSlot').length,1);
  assert.equal(calls.filter(x=>x[0]==='getTransaction').length,5);
  assert.deepEqual(db.prepare('SELECT slot FROM transactions ORDER BY slot').all().map(r=>r.slot),[11,12,13,14,15]);
  assert.equal(db.prepare('SELECT status FROM standard_windows').get().status,'COMPLETE');
 }finally{db?.close();rmSync(dir,{recursive:true,force:true})}
});
test('cross-page regression and absent lower boundary do not publish',async()=>{
 const db=openDb(':memory:');try{
  db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);
  await transactions(db,async m=>m==='getSlot'?15:[row(15),row(14)],pool,c);
  await assert.rejects(transactions(db,async()=>[row(15)],pool,c),/SIGNATURE_CROSS_PAGE_ORDER/);
  await assert.rejects(transactions(db,async()=>[],pool,c),/SIGNATURE_BOUNDARY_NOT_REACHED/);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,10);
  assert.equal(db.prepare('SELECT pages FROM standard_windows').get().pages,1);
 }finally{db.close()}
});
test('failed block fetch resumes with stored transaction and checks cached block',async()=>{
 const db=openDb(':memory:');try{
  db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);
  const {rpc,calls}=fixture();
  const fail=async(m,p)=>{if(m==='getBlock')throw Error('NETWORK');return rpc(m,p)};
  const cfg={maxPages:10,maxTransactions:10};
  await assert.rejects(transactions(db,fail,pool,cfg),/NETWORK/);
  assert.equal(db.prepare('SELECT count(*) n FROM transactions').get().n,1);
  await transactions(db,rpc,pool,cfg);
  assert.equal(calls.filter(x=>x[0]==='getTransaction').length,5);
  assert.equal(db.prepare('SELECT watermark FROM pool_state').get().watermark,15);
 }finally{db.close()}
});
test('snapshot boundary is exclusive and no regressions',()=>{
 assert.throws(()=>snapshotSlot(10,null,10),/SNAPSHOT_PRE_ANCHOR/);
 assert.throws(()=>snapshotSlot(10,14,13),/SNAPSHOT_SLOT_REGRESSION/);
 assert.equal(snapshotSlot(10,14,14),'DUPLICATE_SLOT');
 assert.equal(snapshotSlot(10,14,15),'NEW');
});
