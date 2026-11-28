// Persist the fixed finalized window and paging progress before fetching transaction bodies.
import {assert,atomic,pack,hash,log,txPage} from './core.mjs';
import {resolveReadMessage,MAX_READ_TRANSACTION_VERSION} from './transaction-version.mjs';
import {gunzipSync} from 'node:zlib';
import {linkEvidence} from './rpc-evidence.mjs';
const sig=v=>typeof v==='string'&&/^[1-9A-HJ-NP-Za-km-z]{64,88}$/.test(v);
const json=v=>JSON.stringify(v);
const unpack=r=>{assert(r?.raw&&hash(r.raw)===r.sha,'STANDARD_RAW_HASH');return JSON.parse(gunzipSync(r.raw))};
function checkedPage(rows,w,limit){
 assert(Array.isArray(rows)&&rows.length<=limit,'SIGNATURE_PAGE');
 const seen=new Set();let previous=w.last_slot??Infinity;
 for(const r of rows){
  assert(sig(r.signature)&&!seen.has(r.signature)&&r.signature!==w.cursor,'SIGNATURE_DUPLICATE_OR_INVALID');
  assert(Number.isSafeInteger(r.slot)&&r.slot>=0&&r.slot<=previous,'SIGNATURE_CROSS_PAGE_ORDER');
  assert(Object.hasOwn(r,'err')&&(r.blockTime===null||Number.isSafeInteger(r.blockTime)),'SIGNATURE_META');
  previous=r.slot;seen.add(r.signature);
 }
 return txPage(rows,w.upper_slot,w.lower_slot);
}
function matchTransaction(t,r,pool){
 assert(t?.slot===r.slot&&t.transaction?.signatures?.[0]===r.signature&&t.meta&&Object.hasOwn(t.meta,'err')&&json(t.meta.err)===r.err_json&&t.blockTime===r.block_time,'TRANSACTION_MISSING_OR_MISMATCH');
 assert(resolveReadMessage(t).keys.includes(pool),'STANDARD_POOL_MEMBERSHIP');
}
function matchBlock(b,r){
 assert(Array.isArray(b?.signatures)&&new Set(b.signatures).size===b.signatures.length&&b.signatures.includes(r.signature),'BLOCK_ORDER_MISSING');
}
const getWindow=(db,pool)=>db.prepare("SELECT * FROM standard_windows WHERE pool=? AND status!='COMPLETE'").get(pool);
export async function transactions(db,rpc,pool,c){
 const state=db.prepare('SELECT * FROM pool_state WHERE pool=?').get(pool);assert(state,'POOL_STATE');
 let w=getWindow(db,pool);
 if(!w){
  const upper=await rpc('getSlot',[{commitment:'finalized'}]);
  assert(Number.isSafeInteger(upper)&&upper>=state.watermark,'SLOT_REGRESSION');
  if(upper===state.watermark){log(db,pool,'transactions','NO_NEW_SLOT');return}
  db.prepare('INSERT INTO standard_windows VALUES(?,?,?,NULL,NULL,0,0,0,?)').run(pool,state.watermark,upper,'SCANNING');
  w=getWindow(db,pool);
 }
 assert(w.lower_slot===state.watermark,'STANDARD_WATERMARK_MISMATCH');
 // Per-invocation work bounds, not maximum window size. Persist all selected signatures.
 for(let i=0;i<c.maxPages&&w.status==='SCANNING';i++){
  const limit=Math.min(1000,c.maxTransactions);
  const params={limit,commitment:'finalized',minContextSlot:w.upper_slot,...(w.cursor?{before:w.cursor}:{})};
  const rows=await rpc('getSignaturesForAddress',[pool,params]),p=checkedPage(rows,w,limit);
  // Empty page without a boundary is not proof the provider retained the entire interval.
  assert(rows.length>0,'SIGNATURE_BOUNDARY_NOT_REACHED');
  atomic(db,()=>{
   assert(!db.prepare('SELECT 1 FROM standard_cursors WHERE pool=? AND lower_slot=? AND cursor=?').get(pool,w.lower_slot,p.before),'PAGINATION_STALLED');
   db.prepare('INSERT INTO standard_cursors VALUES(?,?,?)').run(pool,w.lower_slot,p.before);
   for(const r of p.selected){
    assert(!db.prepare('SELECT 1 FROM standard_signatures WHERE pool=? AND lower_slot=? AND signature=?').get(pool,w.lower_slot,r.signature),'SIGNATURE_DUPLICATE');
    db.prepare('INSERT INTO standard_signatures(pool,lower_slot,signature,slot,block_time,err_json) VALUES(?,?,?,?,?,?)').run(pool,w.lower_slot,r.signature,r.slot,r.blockTime,json(r.err));
   }
   linkEvidence(db,'standard_page',pool,w.lower_slot+':'+w.pages,rows);
   db.prepare('UPDATE standard_windows SET cursor=?,last_slot=?,pages=pages+1,total=total+?,status=? WHERE pool=? AND lower_slot=?').run(p.before,rows.at(-1).slot,p.selected.length,p.reached?'FETCHING':'SCANNING',pool,w.lower_slot);
  });
  w=getWindow(db,pool);
 }
 if(w.status==='SCANNING'){log(db,pool,'transactions','STANDARD_PENDING',{phase:w.status,fromExclusive:w.lower_slot,toInclusive:w.upper_slot,pages:w.pages,signatures:w.total,processed:w.processed});return}
 assert(w.status==='FETCHING','STANDARD_PHASE');
 const pending=db.prepare('SELECT * FROM standard_signatures WHERE pool=? AND lower_slot=? AND done=0 ORDER BY slot,signature LIMIT ?').all(pool,w.lower_slot,c.maxTransactions);
 for(const r of pending){
  let t=db.prepare('SELECT raw,sha FROM transactions WHERE pool=? AND signature=?').get(pool,r.signature);
  if(t){matchTransaction(unpack(t),r,pool)}
  else{
   const value=await rpc('getTransaction',[r.signature,{commitment:'finalized',encoding:'json',maxSupportedTransactionVersion:MAX_READ_TRANSACTION_VERSION}]);matchTransaction(value,r,pool);
   const raw=pack(value);atomic(db,()=>{db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,r.signature,r.slot,r.block_time,raw,hash(raw));linkEvidence(db,'transaction',pool,r.signature,value)});
  }
  const b=db.prepare('SELECT raw,sha FROM blocks WHERE slot=?').get(r.slot);
  if(b)matchBlock(unpack(b),r);
  else{
   const value=await rpc('getBlock',[r.slot,{commitment:'finalized',transactionDetails:'signatures',rewards:false,maxSupportedTransactionVersion:MAX_READ_TRANSACTION_VERSION}]);matchBlock(value,r);
   const raw=pack(value);atomic(db,()=>{db.prepare('INSERT INTO blocks VALUES(?,?,?)').run(r.slot,raw,hash(raw));linkEvidence(db,'block','',r.slot,value)});
  }
  atomic(db,()=>{
   const changed=db.prepare('UPDATE standard_signatures SET done=1 WHERE pool=? AND lower_slot=? AND signature=? AND done=0').run(pool,w.lower_slot,r.signature);assert(changed.changes===1,'STANDARD_WORK_UPDATE');
   db.prepare('UPDATE standard_windows SET processed=processed+1 WHERE pool=? AND lower_slot=?').run(pool,w.lower_slot);
  });
 }
 w=getWindow(db,pool);
 if(w.processed!==w.total){log(db,pool,'transactions','STANDARD_PENDING',{phase:w.status,fromExclusive:w.lower_slot,toInclusive:w.upper_slot,pages:w.pages,signatures:w.total,processed:w.processed});return}
 atomic(db,()=>{
  const n=db.prepare('SELECT count(*) n,sum(done) done FROM standard_signatures WHERE pool=? AND lower_slot=?').get(pool,w.lower_slot);
  assert(n.n===w.total&&(n.done??0)===w.total,'STANDARD_WORK_INCOMPLETE');
  const changed=db.prepare('UPDATE pool_state SET watermark=? WHERE pool=? AND watermark=?').run(w.upper_slot,pool,w.lower_slot);
  assert(changed.changes===1,'STANDARD_WATERMARK_UPDATE');
  db.prepare("UPDATE standard_windows SET status='COMPLETE' WHERE pool=? AND lower_slot=?").run(pool,w.lower_slot);
  log(db,pool,'transactions','INDEX_WINDOW_OBSERVED',{fromExclusive:w.lower_slot,toInclusive:w.upper_slot,signatures:w.total,pages:w.pages});
 });
}
