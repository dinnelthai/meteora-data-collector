import {gunzipSync} from 'node:zlib';
import {assert,hash,pack,log,reason,atomic} from './core.mjs';
import {eventMetrics} from './quality.mjs';
import {decodeTransaction} from './events.mjs';
export function unpackVerified(raw,sha){assert(raw&&hash(raw)===sha,'RAW_HASH_MISMATCH');return JSON.parse(gunzipSync(raw))}
export function decodePending(db,pool,limit=100){
 assert(Number.isInteger(limit)&&limit>0&&limit<=1000,'DECODE_LIMIT');
 // Do not publish partially captured windows: only transactions at or below the committed watermark.
 const rows=db.prepare('SELECT t.*,b.raw AS block_raw,b.sha AS block_sha,o.tx_index AS provider_index FROM transactions t JOIN pool_state p ON p.pool=t.pool LEFT JOIN blocks b ON b.slot=t.slot LEFT JOIN batch_order o ON o.pool=t.pool AND o.signature=t.signature LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature WHERE t.pool=? AND t.slot>p.anchor AND t.slot<=p.watermark AND d.signature IS NULL ORDER BY t.slot,t.signature LIMIT ?').all(pool,limit);
 const counts={decoded:0,partial:0,failedChain:0,errors:0};
 for(const r of rows){
  let report;
  try{
   const tx=unpackVerified(r.raw,r.sha);assert(tx.slot===r.slot,'TX_SLOT_MISMATCH');
   report=decodeTransaction(pool,r.signature,tx,r.block_raw?unpackVerified(r.block_raw,r.block_sha):null,r.provider_index??null);
  }catch(e){report={pool,signature:r.signature,slot:r.slot,txIndex:null,status:'DECODE_FAILED',events:[],gaps:[reason(e)]}}
  const swaps=report.events.filter(e=>e.kind==='swap').length,lp=report.events.filter(e=>e.kind==='liquidity').length;
  atomic(db,()=>{db.prepare('INSERT INTO decoded_transactions VALUES(?,?,?,?,?,?,?,?,?,?)').run(pool,r.signature,r.slot,report.txIndex,report.status,swaps,lp,JSON.stringify(report.gaps),r.sha,pack(report));db.prepare('INSERT INTO tx_metrics VALUES(?,?,?,?,?)').run(pool,r.signature,r.slot,r.block_time,JSON.stringify(eventMetrics(report)))});
  counts[report.status==='DECODE_FAILED'?'errors':report.status==='PARTIAL'?'partial':report.status==='FAILED_CHAIN_TRANSACTION'?'failedChain':'decoded']++;
 }
 if(rows.length)log(db,pool,'decode','BATCH',{...counts,processed:rows.length});
 return counts;
}
