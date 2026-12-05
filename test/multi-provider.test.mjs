import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {config,openDb,reserveForProvider} from '../src/core.mjs';
import {rpcClient} from '../src/rpc.mjs';
import {writeEnvVar,fallbackEndpoints,fallbackStatus,settingsUpdate} from '../src/setup.mjs';
import {buildReport} from '../src/report-core.mjs';

const baseConfig=()=>config({
 pools:['A'.repeat(32)],
 provider:'alchemy',
 snapshotSeconds:15,
 transactionSeconds:60,
 indexSeconds:60,
 runDays:1,
 quotaTotal:100,
 quotaDaily:40,
 spacingMs:250,
 maxPages:5,
 maxTransactions:100,
 db:'data/test-multi.sqlite',
 costs:{getSlot:40,getMultipleAccounts:20,getSignaturesForAddress:40,getTransaction:40,getBlock:40},
 fallbackProviders:[{
  id:'zan',
  provider:'zan',
  envVar:'SOLANA_RPC_URL_ZAN',
  quotaDaily:60,
  quotaTotal:200,
  spacingMs:250,
  costs:{getSlot:20,getMultipleAccounts:20,getSignaturesForAddress:20,getTransaction:20,getBlock:20}
 }]
});

const okRes=(id,result)=>new Response(JSON.stringify({jsonrpc:'2.0',id,result}),{status:200,headers:{'content-type':'application/json'}});

test('multi-provider failover on daily quota exhaustion with isolated per-provider usage',async()=>{
 const db=openDb(':memory:');
 try{
  const c=baseConfig();
  c.spacingMs=1;c.fallbackProviders[0].spacingMs=1;
  const calls=[];const active=[];
  const fetcher=async(url,init)=>{
   const body=JSON.parse(init.body);
   calls.push({host:url.hostname,method:body.method});
   return okRes(body.id,12345);
  };
  const rpc=rpcClient(db,c,'https://alchemy.example.com',fetcher,()=>{},{
   fallbacks:[{...c.fallbackProviders[0],endpoint:'https://zan.example.com'}],
   onActiveProvider:p=>active.push(p)
  });
  // First call uses primary (40/40 daily quota)
  assert.equal(await rpc('getSlot',[]),12345);
  // Second, third, fourth calls fail over to zan (20, 40, 60 / 60 daily quota)
  assert.equal(await rpc('getSlot',[]),12345);
  assert.equal(await rpc('getSlot',[]),12345);
  assert.equal(await rpc('getSlot',[]),12345);
  // Fifth call exhausts both primary and zan daily quotas
  await assert.rejects(rpc('getSlot',[]),/QUOTA_EXHAUSTED_DAILY/);

  assert.deepEqual(calls.map(x=>x.host),['alchemy.example.com','zan.example.com','zan.example.com','zan.example.com']);
  assert.deepEqual(active,[{id:'primary',provider:'alchemy'},{id:'zan',provider:'zan'}]);

  const primaryUsage=db.prepare('SELECT sum(cost) cost,sum(n) n FROM rpc_usage').get();
  const zanUsage=db.prepare("SELECT sum(cost) cost,sum(n) n FROM provider_rpc_usage WHERE provider_id='zan'").get();
  assert.equal(primaryUsage.cost,40);assert.equal(primaryUsage.n,1);
  assert.equal(zanUsage.cost,60);assert.equal(zanUsage.n,3);

  const report=buildReport(db,c);
  assert.equal(report.providerUsage.length,1);
  assert.equal(report.providerUsage[0].provider_id,'zan');
  assert.equal(report.providerUsage[0].cost,60);
 }finally{db.close()}
});

test('failover on HTTP 429 and cooldown prefers healthy fallback',async()=>{
 const db=openDb(':memory:');
 try{
  const c=baseConfig();
  c.quotaDaily=200;c.quotaTotal=400;c.spacingMs=1;c.fallbackProviders[0].spacingMs=1;
  const hosts=[];
  const fetcher=async(url,init)=>{
   const body=JSON.parse(init.body);
   hosts.push(url.hostname);
   if(url.hostname==='alchemy.example.com')return new Response('rate limited',{status:429});
   return okRes(body.id,999);
  };
  const rpc=rpcClient(db,c,'https://alchemy.example.com',fetcher,()=>{},{
   fallbacks:[{...c.fallbackProviders[0],endpoint:'https://zan.example.com'}],
   cooldownMs:60000
  });
  assert.equal(await rpc('getSlot',[]),999);
  // Next call should go directly to zan because alchemy is in cooldown
  assert.equal(await rpc('getSlot',[]),999);
  assert.deepEqual(hosts,['alchemy.example.com','zan.example.com','zan.example.com']);
  const failLogs=db.prepare("SELECT status FROM logs WHERE lane='rpc'").all().map(r=>r.status);
  assert.ok(failLogs.includes('PROVIDER_FAILOVER'));
 }finally{db.close()}
});

test('fallbackProviders can be added to a frozen study and env vars resolve safely',()=>{
 const d=mkdtempSync(join(tmpdir(),'collector-fb-'));
 try{
  const envPath=join(d,'.env');
  const c=baseConfig();
  writeEnvVar(envPath,'SOLANA_RPC_URL_ZAN','https://api.zan.top/node/v1/solana/mainnet/secret');
  const updated=settingsUpdate({...c,fallbackProviders:[]},{fallbackProviders:c.fallbackProviders},{frozen:true});
  assert.equal(updated.fallbackProviders.length,1);
  const resolved=fallbackEndpoints(updated,envPath,{});
  assert.equal(resolved.length,1);
  assert.equal(resolved[0].id,'zan');
  assert.equal(resolved[0].endpoint,'https://api.zan.top/node/v1/solana/mainnet/secret');
  const status=fallbackStatus(updated,envPath,{});
  assert.equal(status[0].configured,true);
  assert.equal(status[0].endpoint,undefined);
 }finally{rmSync(d,{recursive:true,force:true})}
});

test('reserveForProvider rejects invalid fallback method or batch method on non-alchemy',()=>{
 const db=openDb(':memory:');
 try{
  const fb={id:'zan',provider:'zan',quotaDaily:100,quotaTotal:100,costs:{getSlot:10,getMultipleAccounts:10,getSignaturesForAddress:10,getTransaction:10,getBlock:10}};
  assert.throws(()=>reserveForProvider(db,fb,'getTransactionsForAddress'),/READ_ONLY_METHOD/);
  assert.throws(()=>reserveForProvider(db,fb,'sendTransaction'),/READ_ONLY_METHOD/);
 }finally{db.close()}
});

test('generic RPC pool accepts multiple accounts across ZAN, Helius, Chainstack and Alchemy',()=>{
 const c=baseConfig();
 c.fallbackProviders=[
  {id:'zan-1',provider:'zan',envVar:'SOLANA_RPC_URL_ZAN_1',quotaDaily:100,quotaTotal:500,spacingMs:250,costs:c.costs},
  {id:'zan-2',provider:'zan',envVar:'SOLANA_RPC_URL_ZAN_2',quotaDaily:100,quotaTotal:500,spacingMs:250,costs:c.costs},
  {id:'helius-1',provider:'helius',envVar:'SOLANA_RPC_URL_HELIUS_1',quotaDaily:100,quotaTotal:500,spacingMs:250,costs:c.costs},
  {id:'chainstack-1',provider:'chainstack',envVar:'SOLANA_RPC_URL_CHAINSTACK_1',quotaDaily:100,quotaTotal:500,spacingMs:250,costs:c.costs}
 ];
 assert.equal(config(c).fallbackProviders.length,4);
});

test('failover triggers on HTTP 401/402/403 banned or out-of-credit providers',async()=>{
 for(const status of [401,402,403]){
  const db=openDb(':memory:');
  try{
   const c=baseConfig();
   c.quotaDaily=200;c.quotaTotal=400;c.spacingMs=1;c.fallbackProviders[0].spacingMs=1;
   const hosts=[];
   const fetcher=async(url,init)=>{
    const body=JSON.parse(init.body);
    hosts.push(url.hostname);
    if(url.hostname==='alchemy.example.com')return new Response('forbidden or out of credit',{status});
    return okRes(body.id,777);
   };
   const rpc=rpcClient(db,c,'https://alchemy.example.com',fetcher,()=>{},{
    fallbacks:[{...c.fallbackProviders[0],endpoint:'https://zan.example.com'}],
    hardCooldownMs:600000
   });
   assert.equal(await rpc('getSlot',[]),777);
   assert.equal(await rpc('getSlot',[]),777);
   assert.deepEqual(hosts,['alchemy.example.com','zan.example.com','zan.example.com']);
  }finally{db.close()}
 }
});

test('URL credentials are converted into Basic Authorization header for Chainstack-style endpoints',async()=>{
 const db=openDb(':memory:');
 try{
  const c=baseConfig();c.spacingMs=1;
  let seenUrl='',seenAuth='';
  const fetcher=async(url,init)=>{
   seenUrl=url.toString();seenAuth=init.headers.authorization;
   const body=JSON.parse(init.body);
   return okRes(body.id,555);
  };
  const rpc=rpcClient(db,c,'https://user1:pass2@chainstack.example.com',fetcher);
  assert.equal(await rpc('getSlot',[]),555);
  assert.equal(seenUrl,'https://chainstack.example.com/');
  assert.equal(seenAuth,'Basic '+Buffer.from('user1:pass2').toString('base64'));
 }finally{db.close()}
});

test('stalled response body read times out and fails over without deadlocking queue',async()=>{
 const db=openDb(':memory:');
 try{
  const c=baseConfig();
  c.quotaDaily=200;c.quotaTotal=400;c.spacingMs=1;c.fallbackProviders[0].spacingMs=1;
  const hosts=[];
  const fetcher=async(url,init)=>{
   const body=JSON.parse(init.body);
   hosts.push(url.hostname);
   if(url.hostname==='alchemy.example.com'){
    return {ok:true,status:200,body:{getReader:()=>({read:()=>new Promise(()=>{}),cancel:async()=>{},releaseLock:()=>{}})}};
   }
   return okRes(body.id,888);
  };
  const rpc=rpcClient(db,c,'https://alchemy.example.com',fetcher,()=>{},{
   fallbacks:[{...c.fallbackProviders[0],endpoint:'https://zan.example.com'}],
   timeoutMs:50,bodyTimeoutMs:50,cooldownMs:60000
  });
  assert.equal(await rpc('getSlot',[]),888);
  assert.equal(await rpc('getSlot',[]),888);
  assert.deepEqual(hosts,['alchemy.example.com','zan.example.com','zan.example.com']);
 }finally{db.close()}
});
