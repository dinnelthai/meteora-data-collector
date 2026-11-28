import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {requestStop,stopRequested,supervisorIdentity} from '../src/control.mjs';
test('stop targets one supervisor instance, including after web restart',()=>{
 const dir=mkdtempSync(join(tmpdir(),'collector-control-')),db=join(dir,'x.sqlite');
 try{
  assert.throws(()=>requestStop(db),/NO_SUPERVISOR/);
  writeFileSync(db+'.supervisor.lock',JSON.stringify({owner:'first',pid:123}));
  assert.equal(supervisorIdentity(db).owner,'first');
  assert.equal(requestStop(db).status,'STOP_REQUESTED');
  assert.equal(stopRequested(db,'first',123),true);
  assert.equal(stopRequested(db,'second',123),false);
  assert.equal(stopRequested(db,'first',124),false);
  writeFileSync(db+'.supervisor.lock',JSON.stringify({owner:'second',pid:123}));
  assert.equal(stopRequested(db,'second',123),false);
  requestStop(db);assert.equal(stopRequested(db,'second',123),true);
 }finally{rmSync(dir,{recursive:true,force:true})}
});
