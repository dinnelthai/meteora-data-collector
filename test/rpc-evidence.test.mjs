import test from 'node:test';
import assert from 'node:assert/strict';
import bs58 from 'bs58';
import {openDb,atomic,pack,hash} from '../src/core.mjs';
import {rpcClient} from '../src/rpc.mjs';
import {parseRpcJson,readRpcEvidence,evidenceCoverage,linkEvidence} from '../src/rpc-evidence.mjs';
import {transactions} from '../src/standard-window.mjs';
import {batchTransactions} from '../src/alchemy-batch.mjs';
const pool=bs58.encode(Buffer.alloc(32,5));
const sig=bs58.encode(Buffer.alloc(64,6)),old=bs58.encode(Buffer.alloc(64,7));
const config={maxPages:3,maxTransactions:10,spacingMs:0,quotaDaily:1000,quotaTotal:1000,costs:{getSlot:1,getSignaturesForAddress:1,getTransaction:1,getBlock:1,getTransactionsForAddress:1}};
const tx={slot:11,blockTime:123,version:'legacy',transaction:{signatures:[sig],message:{accountKeys:[pool],instructions:[]}},meta:{err:null,innerInstructions:[],logMessages:[],preBalances:[0]}};
const response=(id,result)=>JSON.stringify({jsonrpc:'2.0',id,result}).replace('"preBalances":[0]','"preBalances":[18446744073709551615]');
test('unsafe integers retain exact lexemes and strings are not accidentally rewritten',()=>{
 const b=Buffer.from('{"safe":9007199254740991,"large":9007199254740993,"max":18446744073709551615,"negative":-9007199254740993,"decimal":0.125,"exp":1e30,"literal":"18446744073709551615"}');
 assert.deepEqual(parseRpcJson(b),{safe:9007199254740991,large:'9007199254740993',max:'18446744073709551615',negative:'-9007199254740993',decimal:0.125,exp:'1e30',literal:'18446744073709551615'});
});
test('standard window links exact HTTP bodies, preserves bytes and rejects corruption',async()=>{
 const db=openDb(':memory:');try{
  db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);
  const bodies=[];
  const fetcher=async(_url,opt)=>{
   const {id,method}=JSON.parse(opt.body);let result;
   if(method==='getSlot')result=11;
   else if(method==='getSignaturesForAddress')result=[{slot:11,signature:sig,blockTime:123,err:null},{slot:10,signature:old,blockTime:122,err:null}];
   else if(method==='getTransaction')result=tx;
   else if(method==='getBlock')result={signatures:[sig]};
   else throw Error('UNEXPECTED');
   const body=' \n'+response(id,result)+'\n';bodies.push(body);return new Response(body);
  };
  await transactions(db,rpcClient(db,config,'https://example.invalid/secret',fetcher),pool,config);
  const records=db.prepare('SELECT id FROM rpc_evidence ORDER BY id').all();
  assert.equal(records.length,4);
  for(let i=0;i<records.length;i++)assert.equal(readRpcEvidence(db,records[i].id).bytes.toString(),bodies[i]);
  const link=db.prepare("SELECT evidence_id FROM rpc_evidence_links WHERE kind='transaction'").get();
  assert.equal(readRpcEvidence(db,link.evidence_id).parsed.result.meta.preBalances[0],'18446744073709551615');
  const projected=JSON.parse((await import('node:zlib')).gunzipSync(db.prepare('SELECT raw FROM transactions').get().raw));
  assert.equal(projected.meta.preBalances[0],'18446744073709551615');
  assert.equal(evidenceCoverage(db).records.find(r=>r.kind==='transaction').linked,1);
  assert.equal(db.prepare("SELECT count(*) n FROM rpc_evidence WHERE request_json LIKE '%secret%'").get().n,0);
  db.prepare('UPDATE rpc_evidence SET body_sha=? WHERE id=?').run('bad',link.evidence_id);
  assert.throws(()=>readRpcEvidence(db,link.evidence_id),/RPC_EVIDENCE_HASH/);
 }finally{db.close()}
});
test('batch transactions share page evidence rather than duplicating raw HTTP payload',async()=>{
 const db=openDb(':memory:');try{
  db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);
  const c={...config,provider:'alchemy',transactionMode:'alchemy-batch',batchLagSlots:0};
  const fetcher=async(_url,opt)=>{
   const {id,method}=JSON.parse(opt.body);
   const result=method==='getSlot'?11:method==='getBlock'?{signatures:[sig]}:{data:[{...tx,transactionIndex:0}],paginationToken:null};
   return new Response(response(id,result));
  };
  await batchTransactions(db,rpcClient(db,c,'https://example.invalid',fetcher),pool,c);
  const a=db.prepare("SELECT evidence_id FROM rpc_evidence_links WHERE kind='transaction'").get();
  const b=db.prepare("SELECT evidence_id FROM rpc_evidence_links WHERE kind='batch_page'").get();
  assert.equal(a.evidence_id,b.evidence_id);
  assert.equal(readRpcEvidence(db,a.evidence_id).parsed.result.data[0].meta.preBalances[0],'18446744073709551615');
 }finally{db.close()}
});
test('legacy projected data is explicitly missing original evidence',()=>{
 const db=openDb(':memory:');try{
  const raw=pack(tx);db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,sig,11,123,raw,hash(raw));
  assert.deepEqual(evidenceCoverage(db).records.find(r=>r.kind==='transaction'),{kind:'transaction',total:1,linked:0,missing:1});
  assert.equal(linkEvidence(db,'transaction',pool,sig,tx),false);
 }finally{db.close()}
});
