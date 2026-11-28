import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,writeFileSync,mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {publicConfig,view,savePools} from '../src/dashboard-core.mjs';
test('public config excludes credentials and empty view has no invented statistics',()=>{
 const c={pools:[],provider:'alchemy',db:'data/nonexistent-dashboard-test.sqlite',endpoint:'secret',apiKey:'secret'};
 assert.equal(publicConfig(c).apiKey,undefined);assert.equal(view(c).live,null);assert.equal(view(c).configured,false);
});
test('existing database prevents pool changes',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-ui-'));
 try{const db=join(d,'x.sqlite'),cfg=join(d,'cfg.json');writeFileSync(db,'');writeFileSync(cfg,JSON.stringify({db,pools:[]}));assert.throws(()=>savePools(cfg,['A'.repeat(32)]),/CONFIG_FROZEN/)}
 finally{rmSync(d,{recursive:true,force:true})}
});
