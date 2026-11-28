import {assert,reserve,pause} from './core.mjs';
import {parseRpcJson,saveRpcEvidence} from './rpc-evidence.mjs';
export function rpcClient(db,c,endpoint,fetcher=fetch,guard=()=>{}){
 const url=new URL(endpoint);assert(url.protocol==='https:','RPC_HTTPS_REQUIRED');
 let next=0,id=0,tail=Promise.resolve();
 async function request(method,params){
  await pause(Math.max(0,next-Date.now()));
  guard();reserve(db,c,method);next=Date.now()+c.spacingMs;
  let res;const rid=++id;
  try{res=await fetcher(url,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({jsonrpc:'2.0',id:rid,method,params}),signal:AbortSignal.timeout(15000),redirect:'error'})}catch{throw Error('RPC_NETWORK_OR_TIMEOUT')}
  if(!res.ok){await res.body?.cancel().catch(()=>{});throw Error('RPC_HTTP_'+res.status)}
  const chunks=[];let bytes=0;const reader=res.body.getReader();
  try{while(true){const {done,value}=await reader.read();if(done)break;bytes+=value.length;assert(bytes<=32*1024*1024,'RPC_BODY_LIMIT');chunks.push(Buffer.from(value))}}catch(e){if(e?.message==='RPC_BODY_LIMIT')throw e;throw Error('RPC_NETWORK_OR_TIMEOUT')}finally{await reader.cancel().catch(()=>{});reader.releaseLock()}
  const body=Buffer.concat(chunks);let p;try{p=parseRpcJson(body)}catch(e){if(e?.message==='RPC_NUMBER_SOURCE_UNAVAILABLE')throw e;throw Error('RPC_JSON')}
  assert(p.jsonrpc==='2.0'&&p.id===rid&&!p.error&&Object.hasOwn(p,'result'),'RPC_RESPONSE');
  saveRpcEvidence(db,method,params,body,p.result);
  return p.result;
 }
 return (m,p)=>{const job=tail.then(()=>request(m,p));tail=job.catch(()=>{});return job};
}
