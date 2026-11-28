// D01/D02: indexed discovery and pure selection plan. No RPC calls or collector mutations.
import {fetchIndexedJson,ACTIVE_POOL_PATH} from './market-api.mjs';
import {assert,addr} from './core.mjs';
const HOUR=3600000;
export function discoveryConfig(c={}){
 const d={maxActive:5,minTvl:20000,minVolume24h:100000,minVolume1h:10000,minAgeHours:24,minHoldHours:6,intervalSeconds:300,coldChecks:3,...c.discovery};
 assert(Number.isInteger(d.maxActive)&&d.maxActive>=1&&d.maxActive<=5,'DISCOVERY_CAPACITY');
 for(const k of ['minTvl','minVolume24h','minVolume1h','minAgeHours','minHoldHours'])assert(Number.isFinite(d[k])&&d[k]>0,'DISCOVERY_THRESHOLD');
 assert(Number.isInteger(d.intervalSeconds)&&d.intervalSeconds>=60&&d.intervalSeconds<=3600&&Number.isInteger(d.coldChecks)&&d.coldChecks>=2&&d.coldChecks<=12,'DISCOVERY_CADENCE');
 const pinned=c.pools??[];
 assert(Array.isArray(pinned)&&pinned.length<=d.maxActive&&pinned.every(addr)&&new Set(pinned).size===pinned.length,'DISCOVERY_PINNED');
 return {...d,pinned};
}
const nonnegative=v=>typeof v==='number'&&Number.isFinite(v)&&v>=0;
export function poolObservation(p,now=Date.now()){
 const createdMs=Number.isSafeInteger(p?.created_at)&&p.created_at>0?(p.created_at>=1e12?p.created_at:p.created_at*1000):null;
 if(!addr(p?.address)||!addr(p.token_x?.address)||!addr(p.token_y?.address)||p.token_x.address===p.token_y.address||
    typeof p.is_blacklisted!=='boolean'||createdMs===null||createdMs>now||
    ![p.tvl,p.volume?.['1h'],p.volume?.['24h'],p.fees?.['1h']].every(nonnegative))return null;
 return {pool:p.address,mintX:p.token_x.address,mintY:p.token_y.address,createdMs,blacklisted:p.is_blacklisted,tvl:p.tvl,volume1h:p.volume['1h'],volume24h:p.volume['24h'],fees1h:p.fees['1h']};
}
export function eligible(p,d,now){return !!p&&!p.blacklisted&&p.tvl>=d.minTvl&&p.volume1h>=d.minVolume1h&&p.volume24h>=d.minVolume24h&&now-p.createdMs>=d.minAgeHours*HOUR}
const rank=(a,b)=>b.volume1h-a.volume1h||b.fees1h-a.fees1h||b.tvl-a.tvl||a.pool.localeCompare(b.pool);
export function rankedCandidates(payload,d,now=Date.now()){
 assert(Array.isArray(payload?.data)&&payload.data.length<=100,'DISCOVERY_LIST_SHAPE');
 const seen=new Set(),observed=[],rejected=[];
 for(const raw of payload.data){
  const p=poolObservation(raw,now);
  if(!p){rejected.push({pool:addr(raw?.address)?raw.address:null,reason:'INVALID_FIELDS'});continue}
  assert(!seen.has(p.pool),'DISCOVERY_DUPLICATE_POOL');seen.add(p.pool);
  observed.push(p);
  if(!eligible(p,d,now))rejected.push({pool:p.pool,reason:'BELOW_ADMISSION_OR_BLACKLISTED'});
 }
 assert(!payload.data.length||observed.length>0,'DISCOVERY_NO_VALID_ROWS');
 return {observed,candidates:observed.filter(p=>eligible(p,d,now)).sort(rank),rejected};
}
export function validateActive(active,d,now){
 assert(Array.isArray(active)&&active.length<=d.maxActive&&new Set(active.map(p=>p?.pool)).size===active.length,'DISCOVERY_ACTIVE');
 for(const p of active)assert(addr(p?.pool)&&Number.isSafeInteger(p.enteredMs)&&p.enteredMs<=now&&p.enteredMs>=0&&Number.isInteger(p.coldStreak??0)&&(p.coldStreak??0)>=0&&(p.coldStreak??0)<=d.coldChecks&&
  (p.lastObservedMs==null||Number.isSafeInteger(p.lastObservedMs)&&p.lastObservedMs>=p.enteredMs&&p.lastObservedMs<=now),'DISCOVERY_ACTIVE_ROW');
 assert(new Set([...active.map(p=>p.pool),...d.pinned]).size<=d.maxActive,'DISCOVERY_ACTIVE_CAPACITY');
}
// A plan is not an applied change. D03 must acknowledge actual slot anchors and transitions.
export function planPools({active=[],observed=[],candidates=[],d,now=Date.now()}){
 validateActive(active,d,now);
 const byPool=new Map(observed.map(p=>[p.pool,p])),pinned=new Set(d.pinned);
 const current=new Set([...active.map(p=>p.pool),...pinned]);
 const updates=[],cold=[];
 for(const p of active){
  const m=byPool.get(p.pool),isPinned=pinned.has(p.pool);
  let streak=p.coldStreak??0,last=p.lastObservedMs??null;
  // Missing data resets the streak, never counts as cold. Repeated observations
  // faster than the configured cadence do not advance it.
  if(!m){streak=0;last=null}
  else if(last===null||now-last>=d.intervalSeconds*1000){
   const consecutive=last!==null&&now-last<=d.intervalSeconds*2000;
   streak=isPinned||eligible(m,d,now)?0:Math.min(d.coldChecks,(consecutive?streak:0)+1);
   last=now;
  }
  const updated={pool:p.pool,enteredMs:p.enteredMs,coldStreak:streak,lastObservedMs:last};
  updates.push(updated);
  if(!isPinned&&m&&!eligible(m,d,now)&&streak>=d.coldChecks&&now-p.enteredMs>=d.minHoldHours*HOUR)cold.push(m);
 }
 const available=candidates.filter(p=>!current.has(p.pool)&&eligible(p,d,now)).sort(rank),actions=[];
 for(const pool of pinned)if(!active.some(p=>p.pool===pool))actions.push({type:'ADD',pool,reason:'PINNED'});
 let free=d.maxActive-current.size;
 while(free>0&&available.length){const p=available.shift();actions.push({type:'ADD',pool:p.pool,reason:'ACTIVE_CANDIDATE'});free--}
 // Replace the weakest confirmed cold pool first. Never drop a pool merely
 // because the top-100 list changed or because the API failed.
 cold.sort((a,b)=>rank(b,a));
 for(const p of cold){
  if(!available.length)break;
  const candidate=available[0];
  if(candidate.volume1h<=p.volume1h)continue;
  available.shift();actions.push({type:'REPLACE',pool:candidate.pool,previousPool:p.pool,reason:'CONFIRMED_COLD_POOL'});
 }
 return {scope:'SELECTION_PLAN_ONLY',actions,observedActive:updates,retain:active.filter(p=>!actions.some(a=>a.previousPool===p.pool)).map(p=>p.pool),maxActive:d.maxActive};
}
export async function discoverPools(c,active=[],{fetcher=fetch,now=Date.now()}={}){
 const d=discoveryConfig(c);validateActive(active,d,now);
 const payload=await fetchIndexedJson(ACTIVE_POOL_PATH,{fetcher,limit:4*1024*1024});
 const {observed,candidates,rejected}=rankedCandidates(payload,d,now);
 const missing=[];
 // Current dynamic pools outside the discovery list need direct observations.
 for(const p of active){
  if(d.pinned.includes(p.pool)||observed.some(m=>m.pool===p.pool))continue;
  try{
   const data=await fetchIndexedJson('/pools/'+p.pool,{fetcher});
   const m=poolObservation(data,now);
   assert(m?.pool===p.pool,'DISCOVERY_DETAIL_IDENTITY');observed.push(m);
  }catch{missing.push(p.pool)}
 }
 return {schemaVersion:1,source:'METEORA_DLMM_DATA_API',observedAtMs:now,settings:d,candidates,rejected,missingActive:missing,plan:planPools({active,observed,candidates,d,now})};
}
