// Forward-only, provider-indexed transactions. Never request pre-anchor slots.
import {assert,atomic,pack,hash,log,BATCH_METHOD} from './core.mjs';
import {resolveReadMessage,MAX_READ_TRANSACTION_VERSION} from './transaction-version.mjs';
import {gunzipSync} from 'node:zlib';
import {linkEvidence} from './rpc-evidence.mjs';
const sig=v=>typeof v==='string'&&/^[1-9A-HJ-NP-Za-km-z]{64,88}$/.test(v);
export function parsePage(result,pool,w){
 assert(Array.isArray(result?.data)&&result.data.length<=100&&Object.hasOwn(result,'paginationToken'),'BATCH_RESPONSE');
 const token=result.paginationToken;
 assert(token===null||typeof token==='string'&&token.length>0&&token.length<=2048,'BATCH_TOKEN');
 assert(token===null||result.data.length>0&&token!==w.token,'BATCH_TOKEN_STALLED');
 let lastSlot=w.last_slot,lastIndex=w.last_index;const seen=new Set(),rows=[];
 for(const t of result.data){
  const signature=t?.transaction?.signatures?.[0],slot=t?.slot,idx=t?.transactionIndex;
  assert(sig(signature)&&!seen.has(signature)&&Number.isSafeInteger(slot)&&slot>w.lower_slot&&slot<=w.upper_slot&&Number.isSafeInteger(idx)&&idx>=0,'BATCH_ROW_SCOPE');
  assert(slot>lastSlot||slot===lastSlot&&idx>lastIndex,'BATCH_ROW_ORDER');
  assert(t.meta&&Object.hasOwn(t.meta,'err')&&(t.blockTime===null||Number.isSafeInteger(t.blockTime)),'BATCH_ROW_META');
  assert(resolveReadMessage(t).keys.includes(pool),'BATCH_POOL_MEMBERSHIP');
  rows.push({signature,slot,idx,tx:t});seen.add(signature);lastSlot=slot;lastIndex=idx;
 }
 return {rows,token,lastSlot,lastIndex};
}
function verifyBlock(b,r){
 assert(Array.isArray(b?.signatures)&&new Set(b.signatures).size===b.signatures.length&&b.signatures[r.idx]===r.signature,'BATCH_BLOCK_ORDER_MISMATCH');
}
export async function batchTransactions(db,rpc,pool,c){
 const state=db.prepare('SELECT * FROM pool_state WHERE pool=?').get(pool);assert(state,'POOL_STATE');
 let w=db.prepare("SELECT * FROM batch_windows WHERE pool=? AND status='PENDING'").get(pool);
 if(!w){
  const head=await rpc('getSlot',[{commitment:'finalized'}]);assert(Number.isSafeInteger(head)&&head>=state.watermark,'SLOT_REGRESSION');
  const upper=head-c.batchLagSlots;if(upper<=state.watermark){log(db,pool,'transactions','NO_NEW_SLOT');return}
  w={pool,lower_slot:state.watermark,upper_slot:upper,token:null,pages:0,total:0,last_slot:state.watermark,last_index:-1,status:'PENDING'};
  db.prepare('INSERT INTO batch_windows VALUES(?,?,?,?,?,?,?,?,?)').run(pool,w.lower_slot,w.upper_slot,null,0,0,w.last_slot,-1,'PENDING');
 }
 assert(w.lower_slot===state.watermark,'BATCH_WATERMARK_MISMATCH');
 // maxPages/maxTransactions are work bounds per lane invocation, not a reason to drop data.
 let invocationRows=0;
 for(let i=0;i<c.maxPages;i++){
  const params={transactionDetails:'full',sortOrder:'asc',limit:100,commitment:'finalized',encoding:'json',maxSupportedTransactionVersion:MAX_READ_TRANSACTION_VERSION,filters:{slot:{gte:w.lower_slot+1,lte:w.upper_slot},status:'any'},...(w.token?{paginationToken:w.token}:{})};
  const result=await rpc(BATCH_METHOD,[pool,params]);
  const p=parsePage(result,pool,w);
  // Independently reconcile the first nonempty page in each window with a standard block call.
  // Also verify every row for which an independently cached block is available.
  if(w.total===0&&p.rows.length){
   const r=p.rows[0],cached=db.prepare('SELECT raw,sha FROM blocks WHERE slot=?').get(r.slot);
   if(!cached){
    const b=await rpc('getBlock',[r.slot,{commitment:'finalized',transactionDetails:'signatures',rewards:false,maxSupportedTransactionVersion:MAX_READ_TRANSACTION_VERSION}]);verifyBlock(b,r);
    const raw=pack(b);atomic(db,()=>{db.prepare('INSERT INTO blocks VALUES(?,?,?)').run(r.slot,raw,hash(raw));linkEvidence(db,'block','',r.slot,b)});
   }
  }
  const checked=new Map();
  for(const r of p.rows){
   if(!checked.has(r.slot)){
    const b=db.prepare('SELECT raw,sha FROM blocks WHERE slot=?').get(r.slot);
    if(b){assert(hash(b.raw)===b.sha,'BLOCK_HASH');checked.set(r.slot,JSON.parse(gunzipSync(b.raw)))}else checked.set(r.slot,null);
   }
   const b=checked.get(r.slot);if(b)verifyBlock(b,r);
  }
  const raw=pack({request:params,result});
  atomic(db,()=>{
   db.prepare('INSERT INTO batch_pages VALUES(?,?,?,?,?)').run(pool,w.lower_slot,w.pages,raw,hash(raw));
   linkEvidence(db,'batch_page',pool,w.lower_slot+':'+w.pages,result);
   for(const r of p.rows){
    const data=pack(r.tx);
    db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,r.signature,r.slot,r.tx.blockTime,data,hash(data));
    linkEvidence(db,'transaction',pool,r.signature,result);
    db.prepare('INSERT INTO batch_order VALUES(?,?,?,?,?,?)').run(pool,r.signature,r.slot,r.idx,w.lower_slot,w.pages);
   }
   db.prepare('UPDATE batch_windows SET token=?,pages=pages+1,total=total+?,last_slot=?,last_index=?,status=? WHERE pool=? AND lower_slot=?').run(p.token,p.rows.length,p.lastSlot,p.lastIndex,p.token===null?'COMPLETE':'PENDING',pool,w.lower_slot);
   if(p.token===null){
    const n=db.prepare('UPDATE pool_state SET watermark=? WHERE pool=? AND watermark=?').run(w.upper_slot,pool,w.lower_slot);assert(n.changes===1,'BATCH_WATERMARK_UPDATE');
    log(db,pool,'transactions','BATCH_WINDOW_OBSERVED',{fromExclusive:w.lower_slot,toInclusive:w.upper_slot,signatures:w.total+p.rows.length,pages:w.pages+1,order:'PROVIDER_INDEX_SAMPLE_CHECKED'});
   }
  });
  if(p.token===null)return;
  w={...w,token:p.token,pages:w.pages+1,total:w.total+p.rows.length,last_slot:p.lastSlot,last_index:p.lastIndex};
  invocationRows+=p.rows.length;
  if(invocationRows>=c.maxTransactions)break;
 }
 log(db,pool,'transactions','BATCH_PENDING',{fromExclusive:w.lower_slot,toInclusive:w.upper_slot,pages:w.pages,signatures:w.total});
}
