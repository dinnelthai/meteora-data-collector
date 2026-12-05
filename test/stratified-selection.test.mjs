import test from 'node:test';
import assert from 'node:assert/strict';
import {openDb} from '../src/core.mjs';
import {rpcClient} from '../src/rpc.mjs';
import {
 SOL_MINT,USDC_MINT,discoveryConfig,rankedCandidates,planPools
} from '../src/pool-discovery.mjs';
import {applyTransition,activeState,studyHistory,openIntervals} from '../src/pool-rotation.mjs';

const now=1796400000000,H=3600000;
const addr=ch=>ch.repeat(32);
const WBTC='3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh';
const RAY=addr('R'),PYTH=addr('P'),DOG1=addr('D'),DOG2=addr('E'),DOG3=addr('F'),MATURE_VOL=addr('V');

function richRow({
 pool,name='POOL',mintX=SOL_MINT,symX='SOL',mcapX=39_000_000_000,holdersX=3_000_000,priceX=100,amtX=5000,
 mintY=USDC_MINT,symY='USDC',mcapY=8_000_000_000,holdersY=5_000_000,priceY=1,amtY=500_000,
 binStep=10,baseFeePct=0.1,dynamicFeePct=0.05,pairType=0,ageHours=240,launchpad='',
 tvl=1_000_000,vol1h=40_000,vol24h=900_000,fees1h=80,fees12h=950,fees24h=1800
}){
 return {
  address:pool,name,launchpad,is_blacklisted:false,created_at:now-ageHours*H,
  token_x:{address:mintX,symbol:symX,market_cap:mcapX,holders:holdersX,price:priceX},
  token_y:{address:mintY,symbol:symY,market_cap:mcapY,holders:holdersY,price:priceY},
  token_x_amount:amtX,token_y_amount:amtY,
  pool_config:{bin_step:binStep,base_fee_pct:baseFeePct,pair_type:pairType},
  dynamic_fee_pct:dynamicFeePct,tvl,
  volume:{'1h':vol1h,'24h':vol24h},
  fees:{'1h':fees1h,'12h':fees12h,'24h':fees24h}
 };
}

const strat5Cfg={
 pools:[],
 discovery:{
  selectionMode:'stratified',
  maxActive:5,minTvl:35000,maxTvl:15000000,minVolume24h:40000,minVolume1h:2000,
  minAgeHours:168,minHoldHours:1.5,maxHoldHours:12,s1HoldHours:24,
  minMemeAgeHours:1.5,maxMemeAgeHours:168,minMemeTvl:8000,minMemeVolume1h:800,minMemeVolume24h:15000,
  onceOnly:true
 }
};

test('stratified hard gates block HFT tight bin_step, permissioned pair_type, wash turnover, and single-sided pools',()=>{
 const d=discoveryConfig(strat5Cfg);
 const payload={data:[
  richRow({pool:addr('1'),name:'SOL-USDC-b4',binStep:4}),
  richRow({pool:addr('2'),name:'PERM-USDC-p1',binStep:20,pairType:1}),
  richRow({pool:addr('3'),name:'WASH-USDC',mintX:RAY,symX:'RAY',mcapX:200_000_000,tvl:100_000,amtX:500,priceX:100,amtY:50_000,vol24h:8_000_000,ageHours:240}),
  richRow({pool:addr('4'),name:'IMBALANCED',mintX:PYTH,symX:'PYTH',mcapX:200_000_000,tvl:200_000,amtX:50,priceX:100,amtY:195_000,ageHours:240}),
  richRow({pool:addr('5'),name:'GOOD-SOL-USDC',binStep:10,pairType:3})
 ]};
 const r=rankedCandidates(payload,d,now);
 assert.deepEqual(r.candidates.map(c=>c.pool),[addr('5')]);
 const reasons=Object.fromEntries(r.rejected.map(x=>[x.name,x.reason]));
 assert.equal(reasons['SOL-USDC-b4'],'BIN_STEP_TOO_TIGHT_HFT');
 assert.equal(reasons['PERM-USDC-p1'],'PERMISSIONED_PAIR_TYPE');
 assert.equal(reasons['WASH-USDC'],'ABNORMAL_TURNOVER_WASH_RISK');
 assert.equal(reasons['IMBALANCED'],'SINGLE_SIDED_IMBALANCE');
});

test('5-seat selector assigns S1(24h), S2/S3(<=7d memes ONLY), S4/S5(>7d mature), and never leaks old coins into S2/S3',()=>{
 const d=discoveryConfig(strat5Cfg);
 const rows=[
  // S1 Major
  richRow({pool:addr('A'),name:'SOL-USDC-10',binStep:10,ageHours:400}),
  richRow({pool:addr('B'),name:'WBTC-USDC',mintX:WBTC,symX:'WBTC',mcapX:1_000_000_000,priceX:60000,amtX:5,tvl:600_000,vol24h:1_200_000,binStep:15,ageHours:400}),
  // S2/S3 Fresh <=7d Memecoins (pump.fun / met-dbc)
  richRow({pool:addr('D'),name:'SUZY-SOL',mintX:DOG1,symX:'SUZY',mcapX:400_000,holdersX:1800,priceX:1,amtX:12_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:120,tvl:24_000,vol1h:25_000,vol24h:150_000,fees1h:500,binStep:100,ageHours:6,launchpad:'pump.fun'}),
  richRow({pool:addr('E'),name:'LEAN-SOL',mintX:DOG2,symX:'LEAN',mcapX:800_000,holdersX:1200,priceX:1,amtX:30_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:300,tvl:60_000,vol1h:5_000,vol24h:90_000,fees1h:80,binStep:100,ageHours:72,launchpad:'met-dbc'}),
  // S4 Mature Ecosystem (>7d)
  richRow({pool:addr('R'),name:'RAY-SOL',mintX:RAY,symX:'RAY',mcapX:90_000_000,priceX:1,amtX:90_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:900,tvl:180_000,vol24h:450_000,binStep:25,ageHours:300}),
  // S5 Mature High-Vol (>7d)
  richRow({pool:addr('V'),name:'ZCAT-SOL',mintX:MATURE_VOL,symX:'ZCAT',mcapX:8_000_000,priceX:1,amtX:80_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:800,tvl:160_000,vol24h:300_000,binStep:80,ageHours:250,dynamicFeePct:0.8})
 ];
 const r=rankedCandidates({data:rows},d,now);
 const p1=planPools({active:[],observed:r.observed,candidates:r.candidates,d,now});
 assert.deepEqual(p1.actions.map(a=>a.seat),['S1','S2','S3','S4','S5']);
 assert.ok([addr('A'),addr('B')].includes(p1.actions[0].pool));
 assert.deepEqual(p1.actions.slice(1).map(a=>[a.seat,a.pool]),[
  ['S2',addr('E')],
  ['S3',addr('D')],
  ['S4',addr('R')],
  ['S5',addr('V')]
 ]);

 // If all <=7d memes are exhausted, seats overflow to unvisited high-vol/mature pools instead of sitting idle!
 const dog1Pair=[DOG1,SOL_MINT].sort().join(':');
 const dog2Pair=[DOG2,SOL_MINT].sort().join(':');
 const pNoMemes=planPools({active:[],observed:r.observed,candidates:r.candidates,d,now,history:{visitedPools:new Set([addr('D'),addr('E')]),visitedPairs:new Set([dog1Pair,dog2Pair])}});
 assert.ok(pNoMemes.actions.length>=3);
 assert.ok(!pNoMemes.actions.some(a=>a.pool===addr('D')||a.pool===addr('E')));
});

test('S1 rotates at 24h while S2-S5 rotate around 12h and preserve seat identity across transitions',()=>{
 const db=openDb(':memory:');
 try{
  const d=discoveryConfig(strat5Cfg);
  applyTransition(db,{type:'ADD',pool:addr('A'),seat:'S1',reason:'STRATIFIED_S1'},10,now,d);
  applyTransition(db,{type:'ADD',pool:addr('D'),seat:'S2',reason:'STRATIFIED_S2'},10,now,d);
  applyTransition(db,{type:'ADD',pool:addr('E'),seat:'S3',reason:'STRATIFIED_S3'},10,now,d);
  applyTransition(db,{type:'ADD',pool:addr('R'),seat:'S4',reason:'STRATIFIED_S4'},10,now,d);
  applyTransition(db,{type:'ADD',pool:addr('V'),seat:'S5',reason:'STRATIFIED_S5'},10,now,d);

  const st=activeState(db,d);
  assert.deepEqual(st.map(x=>[x.seat,x.targetHoldHours]),[
   ['S1',24],['S2',11],['S3',12],['S4',12.5],['S5',13.5]
  ]);

  const rows=[
   richRow({pool:addr('A'),name:'SOL-USDC-10',binStep:10,ageHours:412}),
   richRow({pool:addr('B'),name:'WBTC-USDC',mintX:WBTC,symX:'WBTC',mcapX:1_000_000_000,priceX:60000,amtX:5,tvl:600_000,vol24h:1_200_000,binStep:15,ageHours:412}),
   richRow({pool:addr('D'),name:'SUZY-SOL',mintX:DOG1,symX:'SUZY',mcapX:400_000,holdersX:1800,priceX:1,amtX:12_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:120,tvl:24_000,vol1h:25_000,vol24h:150_000,fees1h:500,binStep:100,ageHours:17,launchpad:'pump.fun'}),
   richRow({pool:addr('E'),name:'LEAN-SOL',mintX:DOG2,symX:'LEAN',mcapX:800_000,holdersX:1200,priceX:1,amtX:30_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:300,tvl:60_000,vol1h:5_000,vol24h:90_000,fees1h:80,binStep:100,ageHours:83,launchpad:'met-dbc'}),
   richRow({pool:addr('G'),name:'JESUS-SOL',mintX:DOG3,symX:'JESUS',mcapX:600_000,holdersX:3000,priceX:1,amtX:15_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:150,tvl:30_000,vol1h:18_000,vol24h:200_000,fees1h:350,binStep:100,ageHours:9,launchpad:'pump.fun'}),
   richRow({pool:addr('R'),name:'RAY-SOL',mintX:RAY,symX:'RAY',mcapX:90_000_000,priceX:1,amtX:90_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:900,tvl:180_000,vol24h:450_000,binStep:25,ageHours:311}),
   richRow({pool:addr('V'),name:'ZCAT-SOL',mintX:MATURE_VOL,symX:'ZCAT',mcapX:8_000_000,priceX:1,amtX:80_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:800,tvl:160_000,vol24h:300_000,binStep:80,ageHours:261})
  ];
  // At +11.5h: ONLY S2 (targetHoldHours=11) rotates to new <=7d meme JESUS-SOL; S1 (24h) stays untouched!
  const r11=rankedCandidates({data:rows},d,now+11.5*H);
  const plan11=planPools({active:st,observed:r11.observed,candidates:r11.candidates,d,now:now+11.5*H,history:studyHistory(db)});
  assert.equal(plan11.actions.length,1);
  assert.deepEqual(plan11.actions[0],{type:'REPLACE',previousPool:addr('D'),pool:addr('G'),seat:'S2',stratum:'S6',score:plan11.actions[0].score,snapshotOnly:false,reason:'SLICE_COMPLETED_12H'});
  applyTransition(db,plan11.actions[0],20,now+11.5*H,d);
  assert.equal(openIntervals(db).find(x=>x.pool===addr('G')).enter_reason,'STRATIFIED_S2');

  // At +24.1h: S1 finally hits 24h and rotates to WBTC-USDC with SLICE_COMPLETED_24H!
  const st24=activeState(db,d);
  const r24=rankedCandidates({data:rows},d,now+24.1*H);
  const plan24=planPools({active:st24,observed:r24.observed,candidates:r24.candidates,d,now:now+24.1*H,history:studyHistory(db)});
  const s1Act=plan24.actions.find(a=>a.previousPool===addr('A'));
  assert.equal(s1Act.pool,addr('B'));
  assert.equal(s1Act.seat,'S1');
  assert.equal(s1Act.reason,'SLICE_COMPLETED_24H');
 }finally{db.close()}
});

test('6-seat selector reserves S6 strictly for <=24h same-day new dogs',()=>{
 const d=discoveryConfig({...strat5Cfg,discovery:{...strat5Cfg.discovery,maxActive:6,minTodayMemeAgeHours:1,maxTodayMemeAgeHours:24,minTodayMemeTvl:6000}});
 const rows=[
  richRow({pool:addr('A'),name:'SOL-USDC-10',binStep:10,ageHours:400}),
  richRow({pool:addr('T'),name:'TODAY-DOG',mintX:DOG3,symX:'TDOG',mcapX:350_000,holdersX:600,priceX:1,amtX:5_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:50,tvl:10_000,vol1h:12_000,vol24h:60_000,fees1h:200,binStep:100,ageHours:5,launchpad:'pump.fun'}),
  richRow({pool:addr('D'),name:'2DAY-DOG',mintX:DOG1,symX:'D2',mcapX:400_000,holdersX:1800,priceX:1,amtX:12_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:120,tvl:24_000,vol1h:25_000,vol24h:150_000,fees1h:500,binStep:100,ageHours:40,launchpad:'pump.fun'}),
  richRow({pool:addr('E'),name:'5DAY-DOG',mintX:DOG2,symX:'D5',mcapX:800_000,holdersX:1200,priceX:1,amtX:30_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:300,tvl:60_000,vol1h:5_000,vol24h:90_000,fees1h:80,binStep:100,ageHours:120,launchpad:'met-dbc'}),
  richRow({pool:addr('R'),name:'RAY-SOL',mintX:RAY,symX:'RAY',mcapX:90_000_000,priceX:1,amtX:90_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:900,tvl:180_000,vol24h:450_000,binStep:25,ageHours:300}),
  richRow({pool:addr('V'),name:'ZCAT-SOL',mintX:MATURE_VOL,symX:'ZCAT',mcapX:8_000_000,priceX:1,amtX:80_000,mintY:SOL_MINT,symY:'SOL',priceY:100,amtY:800,tvl:160_000,vol24h:300_000,binStep:80,ageHours:250})
 ];
 const r=rankedCandidates({data:rows},d,now);
 const p6=planPools({active:[],observed:r.observed,candidates:r.candidates,d,now});
 assert.deepEqual(p6.actions.map(a=>[a.seat,a.pool]),[
  ['S1',addr('A')],['S6',addr('T')],['S2',addr('D')],['S3',addr('E')],['S4',addr('R')],['S5',addr('V')]
 ]);
 // When no <=24h same-day dog exists, S6 NEVER borrows >24h old pools!
 const pNoToday=planPools({active:[],observed:r.observed,candidates:r.candidates,d,now,history:{visitedPools:new Set([addr('T')]),visitedPairs:new Set([[DOG3,SOL_MINT].sort().join(':')])}});
 assert.ok(!pNoToday.actions.some(a=>a.seat==='S6'));
});

test('rpcClient executes priority snapshot calls ahead of queued low-priority calls',async()=>{
 const db=openDb(':memory:');
 try{
  const order=[];
  const c={quotaTotal:1000,quotaDaily:1000,spacingMs:5,costs:{getSlot:1,getMultipleAccounts:1,getTransaction:1}};
  const fetcher=async(_url,init)=>{
   const body=JSON.parse(init.body);
   order.push(body.method+':'+body.params[0]);
   return new Response(JSON.stringify({jsonrpc:'2.0',id:body.id,result:{ok:true}}));
  };
  const rpc=rpcClient(db,c,'https://rpc.example.com',fetcher);
  const p1=rpc('getTransaction',['tx1']);
  const p2=rpc('getTransaction',['tx2']);
  const snap=rpc('getMultipleAccounts',['snap1'],{priority:true});
  await Promise.all([p1,p2,snap]);
  assert.deepEqual(order,['getTransaction:tx1','getMultipleAccounts:snap1','getTransaction:tx2']);
 }finally{db.close()}
});
