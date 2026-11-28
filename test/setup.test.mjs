import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,writeFileSync,readFileSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {initConfig,settingsUpdate,startCheck,writeEndpoint,rpcEndpoint} from '../src/setup.mjs';
const example=()=>JSON.parse(readFileSync('config.example.json','utf8'));
test('fresh defaults permit discovery; pool count configurable, not hardcoded',()=>{
 const c=example();assert.equal(c.dynamicPools,true);assert.equal(c.discovery.maxActive,2);
 assert.equal(settingsUpdate(c,{maxActive:4}).discovery.maxActive,4);
 assert.throws(()=>settingsUpdate(c,{maxActive:6}),/DISCOVERY_CAPACITY/);
 assert.throws(()=>settingsUpdate(c,{maxActive:4},{frozen:true}),/STUDY_CONFIG_FROZEN/);
 assert.equal(settingsUpdate(c,{quotaDaily:123},{frozen:true}).quotaDaily,123);
 assert.throws(()=>startCheck(c,''),/RPC_URL_REQUIRED/);
 assert.equal(startCheck(c,'https://rpc.example.com/test'),true);
});
test('initializes config and preserves existing research; endpoint remains local',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-setup-'));
 try{
  const path=join(d,'config.json'),env=join(d,'.env');
  initConfig(path);assert.equal(JSON.parse(readFileSync(path)).dynamicPools,true);
  const c={...example(),dynamicPools:false,db:join(d,'old.sqlite')};
  writeFileSync(c.db,'');writeFileSync(path,JSON.stringify(c));initConfig(path);assert.equal(JSON.parse(readFileSync(path)).dynamicPools,false);
  writeFileSync(env,'OTHER=ok\nSOLANA_RPC_URL=https://old.example\n');
  writeEndpoint(env,'https://rpc.example.com/?key=secret');assert.equal(rpcEndpoint(env,{}),'https://rpc.example.com/?key=secret');
  assert.match(readFileSync(env,'utf8'),/OTHER=ok/);
  assert.throws(()=>writeEndpoint(env,'http://example.com'),/RPC_HTTPS_REQUIRED/);
 }finally{rmSync(d,{recursive:true,force:true})}
});
