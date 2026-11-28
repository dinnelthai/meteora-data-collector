import {gzipSync,gunzipSync} from 'node:zlib';
import {assert,hash} from './core.mjs';
// Native JSON.parse source context (Node >=22.13). Retain exact unsafe number lexemes.
export function parseRpcJson(bytes){
 const text=new TextDecoder('utf-8',{fatal:true}).decode(bytes);
 return JSON.parse(text,(_key,value,context)=>{
  if(typeof value!=='number')return value;
  assert(typeof context?.source==='string','RPC_NUMBER_SOURCE_UNAVAILABLE');
  if(!Number.isFinite(value)||(Number.isInteger(value)&&!Number.isSafeInteger(value)))return context.source;
  return value;
 });
}
const evidence=new WeakMap();
export function saveRpcEvidence(db,method,params,bytes,result){
 const body=Buffer.from(bytes),digest=hash(body),compressed=gzipSync(body);
 // Request parameters contain public addresses, signatures and pagination cursors; never the endpoint or headers.
 const row=db.prepare('INSERT INTO rpc_evidence(method,received_ms,request_json,body_gzip,body_sha,body_bytes) VALUES(?,?,?,?,?,?)').run(method,Date.now(),JSON.stringify(params),compressed,digest,body.length);
 const id=Number(row.lastInsertRowid);assert(Number.isSafeInteger(id),'RPC_EVIDENCE_ID');
 if(result!==null&&typeof result==='object')evidence.set(result,{db,id});
 return id;
}
// Attach in the same SQLite transaction as the corresponding projected record.
// Synthetic RPC adapters or pre-upgrade data may have no evidence; coverage reports expose this.
export function linkEvidence(db,kind,pool,key,result){
 const ref=result&&typeof result==='object'?evidence.get(result):null;
 if(!ref)return false;
 assert(ref.db===db,'RPC_EVIDENCE_DB');
 db.prepare('INSERT INTO rpc_evidence_links VALUES(?,?,?,?)').run(kind,pool,String(key),ref.id);
 return true;
}
export function readRpcEvidence(db,id){
 const r=db.prepare('SELECT * FROM rpc_evidence WHERE id=?').get(id);
 assert(r,'RPC_EVIDENCE_MISSING');
 const bytes=gunzipSync(r.body_gzip,{maxOutputLength:32*1024*1024});
 assert(bytes.length===r.body_bytes&&hash(bytes)===r.body_sha,'RPC_EVIDENCE_HASH');
 return {method:r.method,receivedMs:r.received_ms,params:JSON.parse(r.request_json),sha256:r.body_sha,bytes,parsed:parseRpcJson(bytes)};
}
export function evidenceCoverage(db){
 const q=(sql)=>db.prepare(sql).all();
 const tables=[
  ['snapshots','snapshot','s.pool','CAST(s.slot AS TEXT)'],
  ['transactions','transaction','s.pool','s.signature'],
  ['blocks','block',"''",'CAST(s.slot AS TEXT)'],
  ['batch_pages','batch_page','s.pool',"CAST(s.lower_slot AS TEXT)||':'||CAST(s.page AS TEXT)"]
 ];
 const records=tables.map(([table,kind,pool,key])=>{
  const r=db.prepare("SELECT count(*) AS total,count(e.id) AS linked FROM "+table+" s LEFT JOIN rpc_evidence_links l ON l.kind=? AND l.pool="+pool+" AND l.object_key="+key+" LEFT JOIN rpc_evidence e ON e.id=l.evidence_id").get(kind);
  return {kind,total:r.total,linked:r.linked,missing:r.total-r.linked};
 });
 return {status:'LINK_COVERAGE_NOT_FULL_HASH_AUDIT',format:'HTTP_ENTITY_UTF8_BYTES_GZIP_SHA256',byMethod:q('SELECT method,count(*) AS responses,sum(body_bytes) AS rawBytes,sum(length(body_gzip)) AS compressedBytes FROM rpc_evidence GROUP BY method'),records,standardPages:q("SELECT pool,count(*) AS linked FROM rpc_evidence_links WHERE kind='standard_page' GROUP BY pool"),standardExpectedPages:q('SELECT pool,sum(pages) AS pages FROM standard_windows GROUP BY pool')};
}
