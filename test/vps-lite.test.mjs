import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {config,openDb,pack,hash,pruneDecodedBlocks} from '../src/core.mjs';
import {rpcClient} from '../src/rpc.mjs';

const baseCfg=(overrides={})=>({
 pools:['11111111111111111111111111111111'],
 provider:'alchemy',
 snapshotSeconds:15,
 transactionSeconds:60,
 indexSeconds:60,
 runDays:3,
 quotaTotal:100000,
 quotaDaily:50000,
 spacingMs:50,
 maxPages:5,
 maxTransactions:100,
 db:'data/test.sqlite',
 costs:{getSlot:1,getMultipleAccounts:1,getSignaturesForAddress:1,getTransaction:1,getBlock:1},
 ...overrides
});

test('storeRpcEvidence=false skips writing rpc_evidence rows',async()=>{
 const dir=mkdtempSync(join(tmpdir(),'vps-lite-'));
 const db=openDb(join(dir,'c.sqlite'));
 try{
  const c=config(baseCfg({storeRpcEvidence:false}));
  const fetcher=async()=>new Response(JSON.stringify({jsonrpc:'2.0',id:1,result:12345}),{status:200});
  const rpc=rpcClient(db,c,'https://rpc.example.com',fetcher);
  const slot=await rpc('getSlot',[{commitment:'finalized'}]);
  assert.equal(slot,12345);
  assert.equal(db.prepare('SELECT count(*) n FROM rpc_evidence').get().n,0);
 }finally{db.close();rmSync(dir,{recursive:true,force:true})}
});

test('pruneDecodedBlocks deletes only old fully-decoded blocks outside pending windows',()=>{
 const dir=mkdtempSync(join(tmpdir(),'vps-prune-'));
 const db=openDb(join(dir,'c.sqlite'));
 try{
  const raw=pack({transactions:[]}),sha=hash(raw);
  const insB=db.prepare('INSERT INTO blocks VALUES(?,?,?)');
  for(const s of [100,200,300,400,1000])insB.run(s,raw,sha);
  // slot 100: decoded tx -> prunable
  db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run('P','s1',100,1000,raw,sha);
  db.prepare('INSERT INTO decoded_transactions VALUES(?,?,?,?,?,?,?,?,?,?)').run('P','s1',100,0,'DECODED_UNVERIFIED',0,0,'[]',sha,raw);
  // slot 200: undecoded tx -> must keep
  db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run('P','s2',200,1000,raw,sha);
  // slot 300: covered by pending standard_window (250, 350] -> must keep
  db.prepare('INSERT INTO standard_windows VALUES(?,?,?,?,?,?,?,?,?)').run('P',250,350,null,null,1,1,0,'FETCHING');
  // slot 400: no undecoded tx, outside window, < 1000-500 -> prunable
  // slot 1000: within keepSlots(500) -> must keep
  const deleted=pruneDecodedBlocks(db,500);
  assert.equal(deleted,2);
  const remaining=db.prepare('SELECT slot FROM blocks ORDER BY slot').all().map(r=>r.slot);
  assert.deepEqual(remaining,[200,300,1000]);
 }finally{db.close();rmSync(dir,{recursive:true,force:true})}
});
