// D01/D02 + v2.3 5-Seat Stratified Selector:
// S1 (24h Major Blue-Chip), S2 & S3 (12h <=7d Fresh Memecoins ONLY), S4 & S5 (12h >7d Mature Mid/High-Vol).
import {fetchIndexedJson,ACTIVE_POOL_PATH,DISCOVERY_POOL_PATHS} from './market-api.mjs';
import {bitmapAddress,probePoolBitmap} from './protocol.mjs';
import {assert,addr} from './core.mjs';
const HOUR=3600000;
export const SOL_MINT='So11111111111111111111111111111111111111112';
export const USDC_MINT='EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
export const USDT_MINT='Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB';
export const QUOTE_MINTS=new Set([SOL_MINT,USDC_MINT,USDT_MINT]);
const BLUECHIP_MINTS=new Set([
 SOL_MINT,USDC_MINT,USDT_MINT,
 '3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh', // WBTC
 'cbbtcf3aa214zXHbiAZQwf4122FBYbraNdFqgw4iMij', // cbBTC
 '7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs', // WETH
 '27G8MtK7VtTcCHkpASjSDdkWWYfoqT6ggEuKidVJidD4', // JLP
 'J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn', // JitoSOL
 'mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So', // mSOL
 'JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN'  // JUP
]);
const BLUECHIP_SYMBOLS=new Set(['SOL','WSOL','USDC','USDT','WBTC','CBBTC','TBTC','ZBTC','WETH','ETH','JLP','JITOSOL','MSOL','BSOL','INF','JUP']);
export const pairKey=(mintX,mintY)=>[mintX,mintY].sort().join(':');
const clamp=(v,lo=0,hi=100)=>Math.max(lo,Math.min(hi,v));
const nonnegative=v=>typeof v==='number'&&Number.isFinite(v)&&v>=0;
const optNum=v=>typeof v==='number'&&Number.isFinite(v)&&v>=0?v:null;
const optStr=v=>typeof v==='string'&&v.trim().length>0?v.trim():null;

export function discoveryConfig(c={}){
 const d={
  selectionMode:'legacy',
  maxActive:5,minTvl:20000,maxTvl:15000000,minVolume24h:100000,minVolume1h:10000,
  minAgeHours:24,minHoldHours:6,maxHoldHours:0,s1HoldHours:24,onceOnly:false,
  minTodayMemeAgeHours:0.5,maxTodayMemeAgeHours:24,minTodayMemeTvl:2000,minTodayMemeMarketCap:50000,minTodayMemeHolders:100,
  minMemeAgeHours:1.5,maxMemeAgeHours:168,minMemeTvl:6000,minMemeVolume1h:500,minMemeVolume24h:10000,minMemeMarketCap:120000,minMemeHolders:200,
  minBinStep:8,maxBinStep:400,minMarketCap:2500000,minHolders:1000,minSideShare:0.10,maxTurnover24h:45,
  probeTopN:24,maxPoolSigsPerHour:2400,maxTotalSigsPerHour:9000,maxFailRate:0.72,maxBinArrays:50,
  intervalSeconds:300,coldChecks:3,overheatChecks:6,
  ...c.discovery
 };
 assert(['legacy','stratified'].includes(d.selectionMode),'DISCOVERY_MODE');
 assert(Number.isInteger(d.maxActive)&&d.maxActive>=1&&d.maxActive<=8,'DISCOVERY_CAPACITY');
 for(const k of ['minTvl','maxTvl','minVolume24h','minVolume1h','minAgeHours','minHoldHours','maxPoolSigsPerHour','maxTotalSigsPerHour'])assert(Number.isFinite(d[k])&&d[k]>0,'DISCOVERY_THRESHOLD');
 assert(d.maxTvl>=d.minTvl,'DISCOVERY_TVL_BOUNDS');
 assert(Number.isFinite(d.maxHoldHours)&&d.maxHoldHours>=0&&d.maxHoldHours<=720&&Number.isFinite(d.s1HoldHours)&&d.s1HoldHours>=0&&d.s1HoldHours<=720&&typeof d.onceOnly==='boolean','DISCOVERY_HOLD');
 assert(Number.isInteger(d.intervalSeconds)&&d.intervalSeconds>=60&&d.intervalSeconds<=3600&&Number.isInteger(d.coldChecks)&&d.coldChecks>=2&&d.coldChecks<=12,'DISCOVERY_CADENCE');
 const pinned=c.pools??[];
 assert(Array.isArray(pinned)&&pinned.length<=d.maxActive&&pinned.every(addr)&&new Set(pinned).size===pinned.length,'DISCOVERY_PINNED');
 return {...d,pinned};
}

export function poolObservation(p,now=Date.now()){
 const createdMs=Number.isSafeInteger(p?.created_at)&&p.created_at>0?(p.created_at>=1e12?p.created_at:p.created_at*1000):null;
 if(!addr(p?.address)||!addr(p.token_x?.address)||!addr(p.token_y?.address)||p.token_x.address===p.token_y.address||
    typeof p.is_blacklisted!=='boolean'||createdMs===null||createdMs>now||
    ![p.tvl,p.volume?.['1h'],p.volume?.['24h'],p.fees?.['1h']].every(nonnegative))return null;
 const symbolX=optStr(p.token_x.symbol)?.toUpperCase()??null;
 const symbolY=optStr(p.token_y.symbol)?.toUpperCase()??null;
 const nameX=optStr(p.token_x.name),nameY=optStr(p.token_y.name);
 const amountX=optNum(p.token_x_amount),amountY=optNum(p.token_y_amount);
 const priceX=optNum(p.token_x.price),priceY=optNum(p.token_y.price);
 let minSideShare=null;
 if(amountX!==null&&amountY!==null&&priceX!==null&&priceY!==null){
  const vx=amountX*priceX,vy=amountY*priceY,tot=vx+vy;
  if(tot>0)minSideShare=Math.min(vx,vy)/tot;
 }
 const fees24h=optNum(p.fees?.['24h']),fees12h=optNum(p.fees?.['12h']);
 const binStep=Number.isInteger(p.pool_config?.bin_step)&&p.pool_config.bin_step>0?p.pool_config.bin_step:null;
 const baseFeePct=optNum(p.pool_config?.base_fee_pct);
 const pairType=Number.isInteger(p.pool_config?.pair_type)?p.pool_config.pair_type:null;
 const dynamicFeePct=optNum(p.dynamic_fee_pct);
 const launchpad=optStr(p.launchpad)?.toLowerCase()??null;
 return {
  pool:p.address,
  name:optStr(p.name)??(symbolX&&symbolY?`${symbolX}-${symbolY}`:p.address.slice(0,8)),
  mintX:p.token_x.address,mintY:p.token_y.address,
  pairKey:pairKey(p.token_x.address,p.token_y.address),
  symbolX,symbolY,nameX,nameY,launchpad,
  marketCapX:optNum(p.token_x.market_cap),marketCapY:optNum(p.token_y.market_cap),
  holdersX:optNum(p.token_x.holders),holdersY:optNum(p.token_y.holders),
  createdMs,ageHours:(now-createdMs)/HOUR,blacklisted:p.is_blacklisted,
  tvl:p.tvl,minSideShare,
  turnover24h:p.tvl>0?p.volume['24h']/p.tvl:0,
  dailyFeeYieldPct:p.tvl>0&&fees24h!==null?(fees24h/p.tvl)*100:null,
  binStep,baseFeePct,pairType,dynamicFeePct,
  volume30m:optNum(p.volume?.['30m']),volume1h:p.volume['1h'],volume4h:optNum(p.volume?.['4h']),volume12h:optNum(p.volume?.['12h']),volume24h:p.volume['24h'],
  fees1h:p.fees['1h'],fees12h,fees24h
 };
}

const isBlueChip=(mint,sym,mcap)=>BLUECHIP_MINTS.has(mint)||(sym!==null&&BLUECHIP_SYMBOLS.has(sym))||(mcap!==null&&mcap>=300_000_000);
const isSyntheticStock=p=>{
 const meta=`${p.name??''} ${p.nameX??''} ${p.nameY??''}`;
 return /Securities|xStock|Ondo|Treasury|Gold|XAUt/i.test(meta);
};
export function isFreshMemeCandidate(p,d){
 const xBlue=isBlueChip(p.mintX,p.symbolX,p.marketCapX),yBlue=isBlueChip(p.mintY,p.symbolY,p.marketCapY);
 if(xBlue&&yBlue)return false;
 if(isSyntheticStock(p))return false;
 const minAge=Math.min(d.minTodayMemeAgeHours??1,d.minMemeAgeHours??1.5);
 return p.ageHours>=minAge&&p.ageHours<=d.maxMemeAgeHours;
}

export function gateReason(p,d,now=Date.now()){
 if(!p||p.blacklisted)return 'BLACKLISTED';
 const ageHours=(now-p.createdMs)/HOUR;
 if(d.selectionMode!=='stratified'){
  if(p.tvl<d.minTvl)return 'TVL_TOO_LOW';
  if(p.volume1h<d.minVolume1h||p.volume24h<d.minVolume24h)return 'VOLUME_TOO_LOW';
  if(ageHours<d.minAgeHours)return 'POOL_TOO_NEW';
  return null;
 }
 // IDL PairType: 0=Permissionless, 1=Permission, 2=CustomizablePermissionless, 3=PermissionlessV2
 if(p.pairType!==null&&![0,2,3].includes(p.pairType))return 'PERMISSIONED_PAIR_TYPE';
 if(p.binStep!==null&&(p.binStep<d.minBinStep||p.binStep>d.maxBinStep))return p.binStep<d.minBinStep?'BIN_STEP_TOO_TIGHT_HFT':'BIN_STEP_TOO_WIDE';
 if(!QUOTE_MINTS.has(p.mintX)&&!QUOTE_MINTS.has(p.mintY))return 'NO_CORE_QUOTE_TOKEN';
 if(p.tvl>d.maxTvl)return 'TVL_TOO_HIGH';

 const xBlue=isBlueChip(p.mintX,p.symbolX,p.marketCapX),yBlue=isBlueChip(p.mintY,p.symbolY,p.marketCapY);
 // Branch A1: <=24h Same-Day New Dog ("当日新狗") dedicated gates for S6
 if(!(xBlue&&yBlue)&&!isSyntheticStock(p)&&ageHours<=d.maxTodayMemeAgeHours){
  if(ageHours<d.minTodayMemeAgeHours)return 'TODAY_MEME_TOO_FRESH_UNDER_1H';
  if(p.tvl<d.minTodayMemeTvl)return 'MEME_TVL_TOO_LOW';
  if(p.volume1h<d.minMemeVolume1h&&p.fees1h<15)return 'MEME_VOLUME_TOO_LOW';
  const todaySideOk=(mint,sym,mcap,holders)=>QUOTE_MINTS.has(mint)||isBlueChip(mint,sym,mcap)||((mcap===null||mcap>=d.minTodayMemeMarketCap)&&(holders===null||holders>=d.minTodayMemeHolders));
  if(!todaySideOk(p.mintX,p.symbolX,p.marketCapX,p.holdersX)||!todaySideOk(p.mintY,p.symbolY,p.marketCapY,p.holdersY))return 'MEME_FUNDAMENTALS_LOW';
  if(p.minSideShare!==null&&p.minSideShare<0.06)return 'SINGLE_SIDED_IMBALANCE';
  if(p.turnover24h>400)return 'ABNORMAL_TURNOVER_WASH_RISK';
  return null;
 }
 // Branch A2: 1d..7d Fresh Memecoin ("7天内新狗") dedicated gates for S2 & S3
 if(!(xBlue&&yBlue)&&!isSyntheticStock(p)&&ageHours<=d.maxMemeAgeHours){
  if(ageHours<d.minMemeAgeHours)return 'MEME_TOO_FRESH_UNDER_90M';
  if(p.tvl<d.minMemeTvl)return 'MEME_TVL_TOO_LOW';
  if(p.volume1h<d.minMemeVolume1h||(p.volume24h<d.minMemeVolume24h&&p.fees1h<15))return 'MEME_VOLUME_TOO_LOW';
  const memeSideOk=(mint,sym,mcap,holders)=>QUOTE_MINTS.has(mint)||isBlueChip(mint,sym,mcap)||((mcap===null||mcap>=d.minMemeMarketCap)&&(holders===null||holders>=d.minMemeHolders));
  if(!memeSideOk(p.mintX,p.symbolX,p.marketCapX,p.holdersX)||!memeSideOk(p.mintY,p.symbolY,p.marketCapY,p.holdersY))return 'MEME_FUNDAMENTALS_LOW';
  if(p.minSideShare!==null&&p.minSideShare<0.06)return 'SINGLE_SIDED_IMBALANCE';
  if(p.turnover24h>300)return 'ABNORMAL_TURNOVER_WASH_RISK';
  return null;
 }

 // Branch B: Mature pools (S1 Blue-Chip >=5d, or S4/S5 Mature >7d)
 const reqAge=(xBlue&&yBlue)?Math.min(120,d.minAgeHours):Math.max(d.maxMemeAgeHours,d.minAgeHours);
 if(ageHours<reqAge)return 'POOL_TOO_NEW';
 if(p.tvl<d.minTvl)return 'TVL_TOO_LOW';
 if(p.volume1h<d.minVolume1h||p.volume24h<d.minVolume24h)return 'VOLUME_TOO_LOW';
 const sideOk=(mint,sym,mcap,holders)=>isBlueChip(mint,sym,mcap)||((mcap!==null?mcap>=d.minMarketCap:p.tvl>=500_000&&ageHours>=168)&&(holders===null||holders>=d.minHolders));
 if(!sideOk(p.mintX,p.symbolX,p.marketCapX,p.holdersX)||!sideOk(p.mintY,p.symbolY,p.marketCapY,p.holdersY))return 'TOKEN_FUNDAMENTALS_LOW';
 if(p.minSideShare!==null&&p.minSideShare<d.minSideShare)return 'SINGLE_SIDED_IMBALANCE';
 if(p.turnover24h<0.08||p.turnover24h>d.maxTurnover24h)return p.turnover24h>d.maxTurnover24h?'ABNORMAL_TURNOVER_WASH_RISK':'TURNOVER_TOO_LOW';
 return null;
}

export function eligible(p,d,now=Date.now()){return gateReason(p,d,now)===null}

export function classifyStratum(p,d={minTodayMemeAgeHours:1,maxTodayMemeAgeHours:24,minMemeAgeHours:1.5,maxMemeAgeHours:168}){
 if(isFreshMemeCandidate(p,d)){
  // S6: <=24h same-day new dog; S2: 1d..3d hot dog; S3: 3d..7d emerging dog
  if(p.ageHours<=(d.maxTodayMemeAgeHours??24))return 'S6';
  return p.ageHours<=72?'S2':'S3';
 }
 const xBlue=isBlueChip(p.mintX,p.symbolX,p.marketCapX),yBlue=isBlueChip(p.mintY,p.symbolY,p.marketCapY);
 if(xBlue&&yBlue&&(p.binStep??15)<=30&&p.tvl>=100_000)return 'S1';
 const xMid=xBlue||(p.marketCapX??0)>=15_000_000,yMid=yBlue||(p.marketCapY??0)>=15_000_000;
 if(xMid&&yMid&&(p.binStep??25)<=65&&p.tvl>=50_000)return 'S4';
 return 'S5';
}

export function scoreCandidate(p,d,probe=null){
 const stratum=classifyStratum(p,d);
 const isMeme=stratum==='S6'||stratum==='S2'||stratum==='S3';
 const yieldPct=p.dailyFeeYieldPct??(p.tvl>0?(p.fees1h*24/p.tvl)*100:0);
 const yieldSweet=isMeme
  ?(yieldPct<0.5?30:yieldPct<=60?80+Math.min(20,yieldPct*0.5):clamp(100-(yieldPct-60)*0.3,55,95))
  :(yieldPct<0.05?15:yieldPct<0.25?15+((yieldPct-0.05)/0.20)*70:yieldPct<=5.0?85+Math.min(15,(yieldPct-0.25)*3.2):clamp(100-(yieldPct-5.0)*4,35,95));
 const persist=p.fees24h&&p.fees24h>0&&p.fees12h!==null?clamp(((2*p.fees12h)/p.fees24h)*85,30,100):75;
 const feeScore=0.75*yieldSweet+0.25*persist;

 const dynRatio=p.baseFeePct&&p.baseFeePct>0&&p.dynamicFeePct!==null?p.dynamicFeePct/p.baseFeePct:0;
 const dynPart=dynRatio<=0?35:clamp(45+Math.min(55,dynRatio*70),45,100);
 const pulseRatio=p.volume24h>0?(p.volume1h*24)/p.volume24h:1;
 const pulsePart=pulseRatio>=0.4&&pulseRatio<=6.0?90:pulseRatio<0.4?clamp(pulseRatio*180,20,85):75;
 const dynScore=0.6*dynPart+0.4*pulsePart;

 const balPart=p.minSideShare!==null?clamp((p.minSideShare/(isMeme?0.25:0.35))*100,25,100):70;
 const tvlAgePart=isMeme
  ?clamp(Math.log10(Math.max(1,p.tvl/8000))*55+(p.launchpad?25:10),30,100)
  :clamp(Math.log10(Math.max(1,p.tvl/40000))*45+Math.min(35,p.ageHours/8),20,100);
 const depthScore=0.50*balPart+0.50*tvlAgePart;

 let snrScore=75,effScore=75;
 if(probe&&probe.ok){
  const cleanPart=clamp(((d.maxFailRate-probe.failRate)/Math.max(0.05,d.maxFailRate-0.08))*100,10,100);
  const binPart=clamp(((d.maxBinArrays-probe.expectedBinArrays)/Math.max(1,d.maxBinArrays-8))*100,15,100);
  snrScore=0.65*cleanPart+0.35*binPart;
  const s=probe.sigsPerHour;
  effScore=s<40?clamp(40+(s/40)*50,30,90):s<=1200?100:clamp(100-((s-1200)/Math.max(100,d.maxPoolSigsPerHour-1200))*55,40,100);
 }else{
  snrScore=(p.binStep??15)>=12?82:68;
  effScore=p.volume1h>=5000&&p.volume1h<=350000?88:68;
 }
 const launchBonus=isMeme&&p.launchpad?4:0;
 const score=Math.round(clamp(0.25*feeScore+0.20*dynScore+0.20*depthScore+0.20*snrScore+0.15*effScore+launchBonus,0,100)*100)/100;
 return {
  score,
  stratum,
  breakdown:{
   fee:Math.round(feeScore*10)/10,
   dynamic:Math.round(dynScore*10)/10,
   depth:Math.round(depthScore*10)/10,
   snr:Math.round(snrScore*10)/10,
   efficiency:Math.round(effScore*10)/10
  }
 };
}

export async function probeCandidate(rpc,pool,d,now=Date.now(),{allowSnapshotOnly=false}={}){
 try{
  const rows=await rpc('getSignaturesForAddress',[pool,{limit:1000,commitment:'finalized'}]);
  assert(Array.isArray(rows),'PROBE_SIGNATURES_SHAPE');
  const accRes=await rpc('getMultipleAccounts',[[pool,bitmapAddress(pool)],{encoding:'base64',commitment:'finalized'}]);
  const bm=probePoolBitmap(pool,accRes);
  if(rows.length===0)return {ok:false,reason:'PROBE_NO_RECENT_SIGNATURES',sampleSize:0,sigsPerHour:0,failRate:0,expectedBinArrays:bm.expectedBinArrays,activeId:bm.activeId};
  const times=rows.map(r=>r?.blockTime).filter(t=>Number.isSafeInteger(t)&&t>0);
  const nowSec=Math.floor(now/1000);
  const oldestSec=times.length?Math.min(...times):nowSec-600;
  const spanSec=Math.max(rows.length>=1000?15:60,nowSec-oldestSec);
  const sigsPerHour=Math.round((rows.length/(spanSec/3600))*10)/10;
  const failed=rows.filter(r=>r?.err!==null).length;
  const failRate=Math.round((failed/rows.length)*10000)/10000;
  if(bm.expectedBinArrays<1||bm.expectedBinArrays>d.maxBinArrays)return {ok:false,reason:'PROBE_BIN_ARRAYS_OUT_OF_BOUNDS',sampleSize:rows.length,sigsPerHour,failRate,expectedBinArrays:bm.expectedBinArrays,activeId:bm.activeId};
  if(sigsPerHour>d.maxPoolSigsPerHour){
   // For <=24h ultra-hot golden dogs targeted by MEV read-probe bots (e.g. 40k sigs/h),
   // admit in snapshotOnly mode (15s full Bin snapshots + feePerToken + dynamic fee state, skip tx spam).
   if(allowSnapshotOnly)return {ok:true,snapshotOnly:true,reason:null,sampleSize:rows.length,sigsPerHour,failRate,expectedBinArrays:bm.expectedBinArrays,activeId:bm.activeId,probedAtMs:now};
   return {ok:false,reason:'PROBE_SIG_RATE_TOO_HIGH',sampleSize:rows.length,sigsPerHour,failRate,expectedBinArrays:bm.expectedBinArrays,activeId:bm.activeId};
  }
  if(failRate>d.maxFailRate)return {ok:false,reason:'PROBE_FAIL_RATE_TOO_HIGH',sampleSize:rows.length,sigsPerHour,failRate,expectedBinArrays:bm.expectedBinArrays,activeId:bm.activeId};
  return {ok:true,snapshotOnly:false,reason:null,sampleSize:rows.length,sigsPerHour,failRate,expectedBinArrays:bm.expectedBinArrays,activeId:bm.activeId,probedAtMs:now};
 }catch(e){
  return {ok:false,reason:'PROBE_RPC_FAILED',error:e?.message??'UNKNOWN',sampleSize:0,sigsPerHour:null,failRate:null,expectedBinArrays:null};
 }
}

const legacyRank=(a,b)=>b.volume1h-a.volume1h||b.fees1h-a.fees1h||b.tvl-a.tvl||a.pool.localeCompare(b.pool);
const stratifiedRank=(a,b)=>(b.score??0)-(a.score??0)||b.fees1h-a.fees1h||b.tvl-a.tvl||a.pool.localeCompare(b.pool);

export function rankedCandidates(payload,d,now=Date.now(),{probeMap=null,maxListSize=100}={}){
 assert(Array.isArray(payload?.data)&&payload.data.length<=maxListSize,'DISCOVERY_LIST_SHAPE');
 const seen=new Set(),observed=[],rejected=[];
 for(const raw of payload.data){
  const p=poolObservation(raw,now);
  if(!p){rejected.push({pool:addr(raw?.address)?raw.address:null,reason:'INVALID_FIELDS'});continue}
  assert(!seen.has(p.pool),'DISCOVERY_DUPLICATE_POOL');seen.add(p.pool);
  observed.push(p);
  const why=gateReason(p,d,now);
  if(why){rejected.push({pool:p.pool,name:p.name,binStep:p.binStep,ageHours:Math.round(p.ageHours*10)/10,reason:d.selectionMode==='stratified'?why:'BELOW_ADMISSION_OR_BLACKLISTED'});continue}
  if(d.selectionMode==='stratified'){
   const pr=probeMap?.get(p.pool)??null;
   if(pr&&!pr.ok){rejected.push({pool:p.pool,name:p.name,binStep:p.binStep,ageHours:Math.round(p.ageHours*10)/10,reason:pr.reason,probe:pr});continue}
   const sc=scoreCandidate(p,d,pr);
   Object.assign(p,sc,{probe:pr});
  }
 }
 assert(!payload.data.length||observed.length>0,'DISCOVERY_NO_VALID_ROWS');
 const valid=observed.filter(p=>eligible(p,d,now)&&(!probeMap||!probeMap.has(p.pool)||probeMap.get(p.pool).ok));
 valid.sort(d.selectionMode==='stratified'?stratifiedRank:legacyRank);
 return {observed,candidates:valid,rejected};
}

export function validateActive(active,d,now){
 assert(Array.isArray(active)&&active.length<=d.maxActive&&new Set(active.map(p=>p?.pool)).size===active.length,'DISCOVERY_ACTIVE');
 for(const p of active)assert(addr(p?.pool)&&Number.isSafeInteger(p.enteredMs)&&p.enteredMs<=now&&p.enteredMs>=0&&Number.isInteger(p.coldStreak??0)&&(p.coldStreak??0)>=0&&(p.coldStreak??0)<=d.coldChecks&&
  (p.lastObservedMs==null||Number.isSafeInteger(p.lastObservedMs)&&p.lastObservedMs>=p.enteredMs&&p.lastObservedMs<=now),'DISCOVERY_ACTIVE_ROW');
 assert(new Set([...active.map(p=>p.pool),...d.pinned]).size<=d.maxActive,'DISCOVERY_ACTIVE_CAPACITY');
}

function stratumTargets(maxActive){
 if(maxActive===1)return ['S1'];
 if(maxActive===2)return ['S1','S2'];
 if(maxActive===3)return ['S1','S2','S4'];
 if(maxActive===4)return ['S1','S2','S3','S4'];
 if(maxActive===5)return ['S1','S2','S3','S4','S5'];
 if(maxActive===6)return ['S1','S6','S2','S3','S4','S5'];
 if(maxActive===7)return ['S1','S6','S2','S2','S3','S4','S5'];
 // 8-seat max-utilization layout: 1 Major (24h) + 2 Same-Day Dogs (<=24h) + 3 <=7d Dogs + 2 Mature (>7d)
 return ['S1','S6','S6','S2','S2','S3','S4','S5'];
}

const FALLBACK_ORDER={
 S1:['S1','S4','S5'],
 S6:['S6'], // STRICT RULE: S6 ONLY collects <=24h newly launched golden dogs, NEVER old pools!
 S2:['S2','S6','S3','S5','S4'],
 S3:['S3','S2','S6','S5','S4'],
 S4:['S4','S5','S1','S2'],
 S5:['S5','S4','S6','S2']
};

export function selectStratifiedPortfolio(candidates,neededSeats,{retainedObs=[],visitedPools=new Set(),visitedPairs=new Set(),d}){
 if(!neededSeats.length)return [];
 const usedPools=new Set([...visitedPools,...retainedObs.map(x=>x.pool)]);
 const usedPairs=new Set([...(d.onceOnly?visitedPairs:[]),...retainedObs.map(x=>x.pairKey).filter(Boolean)]);
 let usedSigs=retainedObs.reduce((s,x)=>s+(x.probe?.snapshotOnly?0:(x.probe?.sigsPerHour??300)),0);
 const poolOk=c=>{
  if(usedPools.has(c.pool))return false;
  if(c.pairKey&&usedPairs.has(c.pairKey))return false;
  const sigs=c.probe?.snapshotOnly?0:(c.probe?.sigsPerHour??Math.min(1000,Math.round(c.volume1h/80)));
  if(usedSigs+sigs>d.maxTotalSigsPerHour)return false;
  return true;
 };
 const out=[];
 for(const targetSeat of neededSeats){
  const allowedStrata=FALLBACK_ORDER[targetSeat]??[targetSeat];
  let pick=null;
  for(const st of allowedStrata){
   pick=candidates.find(c=>c.stratum===st&&poolOk(c))??null;
   if(pick)break;
  }
  if(!pick){out.push({seat:targetSeat,candidate:null});continue}
  out.push({seat:targetSeat,candidate:pick});
  usedPools.add(pick.pool);
  if(pick.pairKey)usedPairs.add(pick.pairKey);
  usedSigs+=pick.probe?.snapshotOnly?0:(pick.probe?.sigsPerHour??Math.min(1000,Math.round(pick.volume1h/80)));
 }
 return out;
}

export function defaultSeatHoldHours(seat,d){
 if(seat==='S1')return d.s1HoldHours>0?d.s1HoldHours:d.maxHoldHours;
 return d.maxHoldHours;
}

// A plan is not an applied change. D03 must acknowledge actual slot anchors and transitions.
export function planPools({active=[],observed=[],candidates=[],d,now=Date.now(),history=null}){
 validateActive(active,d,now);
 const byPool=new Map(observed.map(p=>[p.pool,p])),pinned=new Set(d.pinned);
 const current=new Set([...active.map(p=>p.pool),...pinned]);
 const updates=[],rotatable=[];
 for(const p of active){
  const m=byPool.get(p.pool),isPinned=pinned.has(p.pool);
  let streak=p.coldStreak??0,last=p.lastObservedMs??null;
  if(!m){streak=0;last=null}
  else if(last===null||now-last>=d.intervalSeconds*1000){
   const consecutive=last!==null&&now-last<=d.intervalSeconds*2000;
   streak=isPinned||eligible(m,d,now)?0:Math.min(d.coldChecks,(consecutive?streak:0)+1);
   last=now;
  }
  const updated={pool:p.pool,enteredMs:p.enteredMs,coldStreak:streak,lastObservedMs:last};
  updates.push(updated);
  if(isPinned)continue;
  const seat=p.seat??(m?classifyStratum(m,d):'S4');
  const holdHours=Number.isFinite(p.targetHoldHours)&&p.targetHoldHours>0?p.targetHoldHours:defaultSeatHoldHours(seat,d);
  if(holdHours>0&&now-p.enteredMs>=holdHours*HOUR){
   rotatable.push({pool:p.pool,seat,enteredMs:p.enteredMs,obs:m,reason:seat==='S1'?'SLICE_COMPLETED_24H':'SLICE_COMPLETED_12H',priority:1});
   continue;
  }
  if((p.overheatStreak??0)>=(d.overheatChecks??3)&&now-p.enteredMs>=HOUR*0.5){
   rotatable.push({pool:p.pool,seat,enteredMs:p.enteredMs,obs:m,reason:'SUSTAINED_OVERHEAT_POOL',priority:2});
   continue;
  }
  if(m&&!eligible(m,d,now)&&streak>=d.coldChecks&&now-p.enteredMs>=d.minHoldHours*HOUR){
   rotatable.push({pool:p.pool,seat,enteredMs:p.enteredMs,obs:m,reason:'CONFIRMED_COLD_POOL',priority:3});
  }
 }
 const actions=[];
 for(const pool of pinned)if(!active.some(p=>p.pool===pool))actions.push({type:'ADD',pool,reason:'PINNED'});
 const free=d.maxActive-current.size;

 if(d.selectionMode==='stratified'){
  const visitedPools=new Set([...(history?.visitedPools??[]),...current]);
  const visitedPairs=new Set(history?.visitedPairs??[]);
  const retainedActive=active.filter(p=>!rotatable.some(r=>r.pool===p.pool));
  const retainedObs=retainedActive.map(p=>byPool.get(p.pool)??{pool:p.pool,pairKey:history?.poolPairs?.get(p.pool)??null,stratum:p.seat});
  const targetSeats=stratumTargets(d.maxActive);
  const occupiedCounts={S1:0,S2:0,S3:0,S4:0,S5:0,S6:0};
  for(const p of retainedActive){
   const st=p.seat??(byPool.get(p.pool)?classifyStratum(byPool.get(p.pool),d):'S4');
   occupiedCounts[st]=(occupiedCounts[st]??0)+1;
  }
  const wantCounts={S1:0,S2:0,S3:0,S4:0,S5:0,S6:0};
  for(const s of targetSeats)wantCounts[s]++;
  const missingSeats=[];
  for(const s of ['S1','S6','S2','S3','S4','S5']){
   const deficit=Math.max(0,(wantCounts[s]??0)-(occupiedCounts[s]??0));
   for(let k=0;k<deficit;k++)missingSeats.push(s);
  }
  rotatable.sort((a,b)=>a.priority-b.priority||a.enteredMs-b.enteredMs);
  // First fill open `free` seats, then map remaining deficits to `rotatable` pools preserving seat identity!
  const freeSeats=missingSeats.slice(0,free);
  const rotSeats=rotatable.map((r,i)=>r.seat??missingSeats[free+i]??'S4');
  const picks=selectStratifiedPortfolio(candidates,[...freeSeats,...rotSeats],{retainedObs,visitedPools,visitedPairs,d});
  for(let i=0;i<freeSeats.length;i++){
   const pick=picks[i];
   if(!pick?.candidate)continue;
   const c=pick.candidate;
   const snapOnly=!!c.probe?.snapshotOnly;
   actions.push({type:'ADD',pool:c.pool,seat:pick.seat,stratum:c.stratum,score:c.score,snapshotOnly:snapOnly,reason:'STRATIFIED_'+pick.seat+(snapOnly?'_SNAPONLY':'')});
  }
  for(let j=0;j<rotatable.length;j++){
   const pick=picks[freeSeats.length+j];
   if(!pick?.candidate)continue;
   const c=pick.candidate,rot=rotatable[j];
   const snapOnly=!!c.probe?.snapshotOnly;
   actions.push({type:'REPLACE',pool:c.pool,previousPool:rot.pool,seat:pick.seat,stratum:c.stratum,score:c.score,snapshotOnly:snapOnly,reason:rot.reason});
  }
  return {scope:'SELECTION_PLAN_ONLY',actions,observedActive:updates,retain:active.filter(p=>!actions.some(a=>a.previousPool===p.pool)).map(p=>p.pool),maxActive:d.maxActive};
 }

 const available=candidates.filter(p=>!current.has(p.pool)&&eligible(p,d,now)).sort(legacyRank);
 let rem=free;
 while(rem>0&&available.length){const p=available.shift();actions.push({type:'ADD',pool:p.pool,reason:'ACTIVE_CANDIDATE'});rem--}
 const cold=rotatable.filter(r=>r.reason==='CONFIRMED_COLD_POOL'&&r.obs).map(r=>r.obs).sort((a,b)=>legacyRank(b,a));
 for(const p of cold){
  if(!available.length)break;
  const candidate=available[0];
  if(candidate.volume1h<=p.volume1h)continue;
  available.shift();actions.push({type:'REPLACE',pool:candidate.pool,previousPool:p.pool,reason:'CONFIRMED_COLD_POOL'});
 }
 return {scope:'SELECTION_PLAN_ONLY',actions,observedActive:updates,retain:active.filter(p=>!actions.some(a=>a.previousPool===p.pool)).map(p=>p.pool),maxActive:d.maxActive};
}

const defaultProbeCache=new Map();

export async function discoverPools(c,active=[],{fetcher=fetch,now=Date.now(),rpc=null,history=null,probeCache=defaultProbeCache,forceProbe=false}={}){
 const d=discoveryConfig(c);validateActive(active,d,now);
 let mergedRows=[];
 if(d.selectionMode==='stratified'){
  const settled=await Promise.allSettled(DISCOVERY_POOL_PATHS.map(path=>fetchIndexedJson(path,{fetcher,limit:4*1024*1024})));
  const lists=settled.filter(r=>r.status==='fulfilled').map(r=>r.value);
  if(!lists.length)throw settled[0].reason;
  const seenAddr=new Set();
  for(const payload of lists){
   assert(Array.isArray(payload?.data)&&payload.data.length<=100,'DISCOVERY_LIST_SHAPE');
   for(const raw of payload.data){
    const key=addr(raw?.address)?raw.address:Symbol();
    if(seenAddr.has(key))continue;
    seenAddr.add(key);mergedRows.push(raw);
   }
  }
 }else{
  const payload=await fetchIndexedJson(ACTIVE_POOL_PATH,{fetcher,limit:4*1024*1024});
  assert(Array.isArray(payload?.data)&&payload.data.length<=100,'DISCOVERY_LIST_SHAPE');
  mergedRows=payload.data;
 }

 const preRank=rankedCandidates({data:mergedRows},d,now,{maxListSize:1000});
 const missing=[];
 for(const p of active){
  if(d.pinned.includes(p.pool)||preRank.observed.some(m=>m.pool===p.pool))continue;
  try{
   const data=await fetchIndexedJson('/pools/'+p.pool,{fetcher});
   const m=poolObservation(data,now);
   assert(m?.pool===p.pool,'DISCOVERY_DETAIL_IDENTITY');preRank.observed.push(m);
  }catch{missing.push(p.pool)}
 }

 const prePlan=planPools({active,observed:preRank.observed,candidates:preRank.candidates,d,now,history});
 let finalRank=preRank;
 const probed=[];
 if(d.selectionMode==='stratified'&&rpc&&(forceProbe||prePlan.actions.some(a=>a.reason!=='PINNED'))){
  const visitedPools=new Set([...(history?.visitedPools??[]),...active.map(x=>x.pool),...d.pinned]);
  const visitedPairs=new Set(d.onceOnly?(history?.visitedPairs??[]):[]);
  const unvisited=preRank.candidates.filter(x=>!visitedPools.has(x.pool)&&(!x.pairKey||!visitedPairs.has(x.pairKey)));
  const shortlist=[];
  for(const st of ['S6','S2','S3','S1','S4','S5']){
   const limit=(st==='S6'||st==='S2'||st==='S3')?6:4;
   for(const cand of unvisited.filter(x=>x.stratum===st).slice(0,limit)){
    if(shortlist.length<d.probeTopN*2&&!shortlist.some(s=>s.pool===cand.pool))shortlist.push(cand);
   }
  }
  const probeMap=new Map();
  let okCount=0;
  for(const cand of shortlist){
   if(okCount>=d.probeTopN)break;
   const cached=probeCache?.get(cand.pool);
   let pr;
   if(cached&&now-cached.at<=30*60*1000){pr=cached.value}
   else{
    pr=await probeCandidate(rpc,cand.pool,d,now,{allowSnapshotOnly:cand.stratum==='S6'});
    if(probeCache&&pr.reason!=='PROBE_RPC_FAILED')probeCache.set(cand.pool,{at:now,value:pr});
   }
   probeMap.set(cand.pool,pr);
   probed.push({pool:cand.pool,name:cand.name,stratum:cand.stratum,ageHours:Math.round(cand.ageHours*10)/10,...pr});
   if(pr.ok)okCount++;
  }
  finalRank=rankedCandidates({data:mergedRows},d,now,{probeMap,maxListSize:1000});
  finalRank.candidates.sort((a,b)=>{
   const ap=a.probe?.ok?1:0,bp=b.probe?.ok?1:0;
   if(ap!==bp)return bp-ap;
   return stratifiedRank(a,b);
  });
  for(const m of preRank.observed)if(!finalRank.observed.some(o=>o.pool===m.pool))finalRank.observed.push(m);
 }

 const plan=planPools({active,observed:finalRank.observed,candidates:finalRank.candidates,d,now,history});
 return {
  schemaVersion:2,
  source:'METEORA_DLMM_DATA_API',
  selectionMode:d.selectionMode,
  observedAtMs:now,
  settings:d,
  probed,
  candidates:finalRank.candidates,
  rejected:finalRank.rejected,
  missingActive:missing,
  plan
 };
}
