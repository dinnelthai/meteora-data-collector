import {assert,pack,hash,txPage,atomic,log} from './core.mjs';
import {examine,bitmapAddress} from './protocol.mjs';
import {saveSnapshotMetrics} from './quality.mjs';
import {fetchIndexedJson} from './market-api.mjs';
export async function snapshot(db,rpc,pool,hints){
 let addresses=hints.get(pool)??[pool,bitmapAddress(pool)];
 for(let i=0;i<4;i++){
  const result=await rpc('getMultipleAccounts',[addresses,{encoding:'base64',commitment:'finalized'}]);
  const x=examine(pool,addresses,result);hints.set(pool,x.required);
  if(x.complete){
   const raw=pack({addresses,result}),decoded=pack(x.report);
   const r=atomic(db,()=>{const ms=Date.now();const r=db.prepare('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?,?,?)').run(pool,x.report.slot,ms,x.report.expected,x.report.decoded,raw,decoded,hash(raw));if(r.changes)saveSnapshotMetrics(db,x.report,ms);return r});
   log(db,pool,'snapshot',r.changes?'OK':'DUPLICATE_SLOT',{slot:x.report.slot,expected:x.report.expected,decoded:x.report.decoded});
   return;
  }
  if(addresses.length===x.required.length&&x.required.every(a=>addresses.includes(a)))throw Error('SNAPSHOT_PARTIAL');
  addresses=x.required;
 }
 throw Error('DISCOVERY_NOT_CONVERGED');
}
export async function indexed(db,pool){
 const p=await fetchIndexedJson('/pools/'+pool);assert(p.address===pool,'INDEX_POOL_ID');
 const raw=pack(p);db.prepare('INSERT INTO indexed VALUES(?,?,?,?)').run(pool,Date.now(),raw,hash(raw));log(db,pool,'indexed','OK');
}
// Only advance a fully enumerated finalized interval. Reuse stored transactions and blocks on retry.
export async function transactions(db,rpc,pool,c){
 const state=db.prepare('SELECT * FROM pool_state WHERE pool=?').get(pool);
 const upper=await rpc('getSlot',[{commitment:'finalized'}]);
 assert(Number.isSafeInteger(upper)&&upper>=state.watermark,'SLOT_REGRESSION');
 if(upper===state.watermark){log(db,pool,'transactions','NO_NEW_SLOT');return}
 let before,done=false;const found=new Map();
 for(let page=0;page<c.maxPages;page++){
  const params={limit:1000,commitment:'finalized',minContextSlot:upper,...(before?{before}:{})};
  const rows=await rpc('getSignaturesForAddress',[pool,params]),p=txPage(rows,upper,state.watermark);
  for(const r of p.selected){assert(!found.has(r.signature),'SIGNATURE_DUPLICATE');found.set(r.signature,r)}
  assert(found.size<=c.maxTransactions,'TRANSACTION_WINDOW_LIMIT');
  if(p.reached){done=true;break}
  if(!rows.length){break} // empty before reaching lower bound is not evidence of complete history
  assert(p.before!==before,'PAGINATION_STALLED');before=p.before;
 }
 // An inactive/new pool may not have a signature at or before the baseline. Preserve unresolved gap.
 assert(done,'SIGNATURE_BOUNDARY_NOT_REACHED');
 for(const r of [...found.values()].sort((a,b)=>a.slot-b.slot)){
  if(!db.prepare('SELECT 1 FROM transactions WHERE pool=? AND signature=?').get(pool,r.signature)){
   const t=await rpc('getTransaction',[r.signature,{commitment:'finalized',encoding:'json',maxSupportedTransactionVersion:0}]);
   assert(t?.slot===r.slot&&t.transaction?.signatures?.[0]===r.signature&&t.meta&&JSON.stringify(t.meta.err)===JSON.stringify(r.err)&&t.blockTime===r.blockTime,'TRANSACTION_MISSING_OR_MISMATCH');
   const raw=pack(t);db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,r.signature,r.slot,t.blockTime??null,raw,hash(raw));
  }
  if(!db.prepare('SELECT 1 FROM blocks WHERE slot=?').get(r.slot)){
   const b=await rpc('getBlock',[r.slot,{commitment:'finalized',transactionDetails:'signatures',rewards:false,maxSupportedTransactionVersion:0}]);
   assert(Array.isArray(b?.signatures)&&b.signatures.includes(r.signature),'BLOCK_ORDER_MISSING');
   const raw=pack(b);db.prepare('INSERT INTO blocks VALUES(?,?,?)').run(r.slot,raw,hash(raw));
  }
 }
 atomic(db,()=>{db.prepare('UPDATE pool_state SET watermark=? WHERE pool=? AND watermark=?').run(upper,pool,state.watermark);log(db,pool,'transactions','INDEX_WINDOW_OBSERVED',{fromExclusive:state.watermark,toInclusive:upper,signatures:found.size})});
}
