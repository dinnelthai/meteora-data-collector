import {gunzipSync} from 'node:zlib';
import {assert,hash,pack,log,reason,atomic} from './core.mjs';
import {eventMetrics} from './quality.mjs';
import {decodeTransaction,DECODER_VERSION} from './events.mjs';
export function unpackVerified(raw,sha){assert(raw&&hash(raw)===sha,'RAW_HASH_MISMATCH');return JSON.parse(gunzipSync(raw))}
const baseQuery='SELECT t.*,b.raw AS block_raw,b.sha AS block_sha,o.tx_index AS provider_index FROM transactions t JOIN pool_state p ON p.pool=t.pool LEFT JOIN blocks b ON b.slot=t.slot LEFT JOIN batch_order o ON o.pool=t.pool AND o.signature=t.signature LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature WHERE t.pool=? AND t.slot>p.anchor AND t.slot<=p.watermark';
function decodeRow(pool,r){
 let report,metrics;
 try{
  const tx=unpackVerified(r.raw,r.sha);assert(tx.slot===r.slot,'TX_SLOT_MISMATCH');
  report=decodeTransaction(pool,r.signature,tx,r.block_raw?unpackVerified(r.block_raw,r.block_sha):null,r.provider_index??null);
  metrics=eventMetrics(report);
 }catch(e){report={pool,signature:r.signature,slot:r.slot,txIndex:null,status:'DECODE_FAILED',decoderVersion:DECODER_VERSION,events:[],gaps:[reason(e)]};metrics=eventMetrics(report)}
 const swaps=report.events.filter(e=>e.kind==='swap').length,lp=report.events.filter(e=>e.kind==='liquidity').length;
 return {report,metrics,swaps,lp,packed:pack(report)};
}
function store(db,pool,r,x){
 db.prepare('INSERT INTO decoded_transactions VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(pool,signature) DO UPDATE SET slot=excluded.slot,tx_index=excluded.tx_index,status=excluded.status,swap_count=excluded.swap_count,liquidity_count=excluded.liquidity_count,gaps=excluded.gaps,raw_sha=excluded.raw_sha,report=excluded.report').run(pool,r.signature,r.slot,x.report.txIndex,x.report.status,x.swaps,x.lp,JSON.stringify(x.report.gaps),r.sha,x.packed);
 db.prepare('INSERT INTO tx_metrics VALUES(?,?,?,?,?) ON CONFLICT(pool,signature) DO UPDATE SET slot=excluded.slot,block_time=excluded.block_time,summary=excluded.summary').run(pool,r.signature,r.slot,r.block_time,JSON.stringify(x.metrics));
}
export function decodePending(db,pool,limit=100){
 assert(Number.isInteger(limit)&&limit>0&&limit<=1000,'DECODE_LIMIT');
 const rows=db.prepare(baseQuery+' AND d.signature IS NULL ORDER BY t.slot,t.signature LIMIT ?').all(pool,limit);
 const counts={decoded:0,partial:0,failedChain:0,errors:0};
 for(const r of rows){
  const x=decodeRow(pool,r);
  atomic(db,()=>store(db,pool,r,x));
  counts[x.report.status==='DECODE_FAILED'?'errors':x.report.status==='PARTIAL'?'partial':x.report.status==='FAILED_CHAIN_TRANSACTION'?'failedChain':'decoded']++;
 }
 if(rows.length)log(db,pool,'decode','BATCH',{...counts,processed:rows.length});
 return counts;
}
// Explicit operator-selected committed signature only. Never calls RPC or modifies source evidence.
export function redecode(db,pool,signature){
 const r=db.prepare(baseQuery+' AND t.signature=? AND d.signature IS NOT NULL').get(pool,signature);
 assert(r,'REDECODE_COMMITTED_RECORD_REQUIRED');
 return atomic(db,()=>{
  const old=db.prepare('SELECT * FROM decoded_transactions WHERE pool=? AND signature=?').get(pool,signature);
  assert(old?.raw_sha===r.sha,'REDECODE_SOURCE_MISMATCH');
  const oldMetrics=db.prepare('SELECT summary FROM tx_metrics WHERE pool=? AND signature=?').get(pool,signature)?.summary??null;
  const x=decodeRow(pool,r);
  const before=JSON.stringify(JSON.parse(gunzipSync(old.report))),after=JSON.stringify(x.report);
  if(before===after&&oldMetrics===JSON.stringify(x.metrics))return {status:'UNCHANGED',decoderVersion:DECODER_VERSION,decodeStatus:old.status};
  db.prepare('INSERT INTO decode_revisions(pool,signature,at,old_status,old_report,old_report_sha,old_metrics,new_status,new_report_sha,decoder_version) VALUES(?,?,?,?,?,?,?,?,?,?)').run(pool,signature,Date.now(),old.status,old.report,hash(old.report),oldMetrics,x.report.status,hash(x.packed),DECODER_VERSION);
  store(db,pool,r,x);
  log(db,pool,'decode','REDECODED',{signature,oldStatus:old.status,newStatus:x.report.status,decoderVersion:DECODER_VERSION});
  return {status:'REDECODED',decoderVersion:DECODER_VERSION,oldStatus:old.status,decodeStatus:x.report.status};
 });
}
