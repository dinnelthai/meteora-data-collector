import {assert,pack,hash,atomic,log} from './core.mjs';
import {examine,bitmapAddress} from './protocol.mjs';
import {saveSnapshotMetrics} from './quality.mjs';
import {fetchIndexedJson} from './market-api.mjs';
import {linkEvidence} from './rpc-evidence.mjs';
export {transactions} from './standard-window.mjs';
export function snapshotSlot(anchor,last,slot){
 assert(Number.isSafeInteger(anchor)&&Number.isSafeInteger(slot)&&slot>anchor,'SNAPSHOT_PRE_ANCHOR');
 assert(last==null||slot>=last,'SNAPSHOT_SLOT_REGRESSION');
 return last===slot?'DUPLICATE_SLOT':'NEW';
}
export async function snapshot(db,rpc,pool,hints,accept=()=>{}){
 const state=db.prepare('SELECT anchor FROM pool_state WHERE pool=?').get(pool);assert(state,'POOL_STATE');
 const interval=db.prepare('SELECT anchor FROM pool_intervals WHERE pool=? AND exit_ms IS NULL').get(pool);
 const anchor=interval?.anchor??state.anchor;
 const last=db.prepare('SELECT max(slot) slot FROM snapshots WHERE pool=?').get(pool).slot;
 const minContextSlot=Math.max(anchor+1,last??0);
 let addresses=hints.get(pool)??[pool,bitmapAddress(pool)];
 for(let i=0;i<4;i++){
  const result=await rpc('getMultipleAccounts',[addresses,{encoding:'base64',commitment:'finalized',minContextSlot}]);
  const slotStatus=snapshotSlot(anchor,last,result?.context?.slot);
  const x=examine(pool,addresses,result);hints.set(pool,x.required);
  if(x.complete){
   accept();
   if(slotStatus==='DUPLICATE_SLOT'){log(db,pool,'snapshot','DUPLICATE_SLOT',{slot:x.report.slot});return}
   const raw=pack({addresses,result}),decoded=pack(x.report);
   const r=atomic(db,()=>{const ms=Date.now();const r=db.prepare('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?,?,?)').run(pool,x.report.slot,ms,x.report.expected,x.report.decoded,raw,decoded,hash(raw));if(r.changes){saveSnapshotMetrics(db,x.report,ms);linkEvidence(db,'snapshot',pool,x.report.slot,result)}return r});
   log(db,pool,'snapshot',r.changes?'OK':'DUPLICATE_SLOT',{slot:x.report.slot,expected:x.report.expected,decoded:x.report.decoded});
   return;
  }
  if(addresses.length===x.required.length&&x.required.every(a=>addresses.includes(a)))throw Error('SNAPSHOT_PARTIAL');
  addresses=x.required;
 }
 throw Error('DISCOVERY_NOT_CONVERGED');
}
export async function indexed(db,pool,accept=()=>{}){
 const p=await fetchIndexedJson('/pools/'+pool);assert(p.address===pool,'INDEX_POOL_ID');
 accept();const raw=pack(p);db.prepare('INSERT INTO indexed VALUES(?,?,?,?)').run(pool,Date.now(),raw,hash(raw));log(db,pool,'indexed','OK');
}
