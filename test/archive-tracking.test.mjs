import test from 'node:test';
import assert from 'node:assert/strict';
import {openDb,pack,hash,atomic} from '../src/core.mjs';
test('archive generations follow inserts, same-count updates, decoding, deletion and rollback',()=>{
 const db=openDb(':memory:'),p='A'.repeat(32),ms=1767225600000,raw=pack({});
 const generation=(day='2026-01-01')=>db.prepare('SELECT generation FROM archive_generations WHERE pool=? AND day=?').get(p,day)?.generation??0;
 try{
  db.prepare('INSERT INTO snapshots VALUES(?,?,?,?,?,?,?,?)').run(p,11,ms,1,1,raw,raw,hash(raw));assert.equal(generation(),1);
  db.prepare('UPDATE snapshots SET decoded_json=?').run(pack({changed:true}));assert.equal(generation(),3);
  db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(p,'s',11,ms/1000,raw,hash(raw));assert.equal(generation(),4);
  db.prepare('INSERT INTO decoded_transactions VALUES(?,?,?,?,?,?,?,?,?,?)').run(p,'s',11,0,'PARTIAL',0,0,'[]',hash(raw),raw);assert.equal(generation(),5);
  db.prepare('UPDATE decoded_transactions SET report=?').run(pack({x:1}));assert.equal(generation(),7);
  assert.throws(()=>atomic(db,()=>{db.exec('DELETE FROM snapshots');throw Error('ROLLBACK')}),/ROLLBACK/);assert.equal(generation(),7);
  db.exec('DELETE FROM snapshots');assert.equal(generation(),8);
  db.prepare('UPDATE transactions SET block_time=NULL').run();assert.equal(generation(),9);assert.equal(generation('*'),1);
 }finally{db.close()}
});
