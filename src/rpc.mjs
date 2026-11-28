import {assert,reserveForProvider,pause,log,reason,BATCH_METHOD} from './core.mjs';
import {parseRpcJson,saveRpcEvidence} from './rpc-evidence.mjs';
const hardFailoverError=r=>r==='RPC_HTTP_401'||r==='RPC_HTTP_402'||r==='RPC_HTTP_403';
const failoverError=r=>hardFailoverError(r)||r==='RPC_NETWORK_OR_TIMEOUT'||r==='RPC_HTTP_429'||r==='RPC_RESPONSE'||/^RPC_HTTP_5\d\d$/.test(r);
export function rpcClient(db,c,endpoint,fetcher=fetch,guard=()=>{},options={}){
 const makeProfile=(p,ep)=>{
  const url=new URL(ep);assert(url.protocol==='https:','RPC_HTTPS_REQUIRED');
  let authHeader=null;
  if(url.username||url.password){
   authHeader='Basic '+Buffer.from(decodeURIComponent(url.username)+':'+decodeURIComponent(url.password)).toString('base64');
   url.username='';url.password='';
  }
  return {...p,url,authHeader,transactionMode:p.transactionMode??c.transactionMode??'standard',next:0,cooldownUntil:0};
 };
 const providers=[makeProfile({id:'primary',provider:c.provider,quotaDaily:c.quotaDaily,quotaTotal:c.quotaTotal,spacingMs:c.spacingMs,costs:c.costs},endpoint)];
 for(const fb of options.fallbacks??[])providers.push(makeProfile(fb,fb.endpoint));
 const cooldownMs=options.cooldownMs??60000;
 const hardCooldownMs=options.hardCooldownMs??600000;
 let id=0,tail=Promise.resolve(),activeId=null;
 async function callOne(p,method,params){
  await pause(Math.max(0,p.next-Date.now()));
  p.next=Date.now()+p.spacingMs;
  let res;const rid=++id;
  try{res=await fetcher(p.url,{method:'POST',headers:{'content-type':'application/json',...(p.authHeader?{authorization:p.authHeader}:{})},body:JSON.stringify({jsonrpc:'2.0',id:rid,method,params}),signal:AbortSignal.timeout(15000),redirect:'error'})}catch{throw Error('RPC_NETWORK_OR_TIMEOUT')}
  if(!res.ok){await res.body?.cancel().catch(()=>{});throw Error('RPC_HTTP_'+res.status)}
  const chunks=[];let bytes=0;const reader=res.body.getReader();
  try{while(true){const {done,value}=await reader.read();if(done)break;bytes+=value.length;assert(bytes<=32*1024*1024,'RPC_BODY_LIMIT');chunks.push(Buffer.from(value))}}catch(e){if(e?.message==='RPC_BODY_LIMIT')throw e;throw Error('RPC_NETWORK_OR_TIMEOUT')}finally{await reader.cancel().catch(()=>{});reader.releaseLock()}
  const body=Buffer.concat(chunks);let parsed;try{parsed=parseRpcJson(body)}catch(e){if(e?.message==='RPC_NUMBER_SOURCE_UNAVAILABLE')throw e;throw Error('RPC_JSON')}
  assert(parsed.jsonrpc==='2.0'&&parsed.id===rid&&!parsed.error&&Object.hasOwn(parsed,'result'),'RPC_RESPONSE');
  saveRpcEvidence(db,method,params,body,parsed.result);
  return parsed.result;
 }
 async function request(method,params){
  guard();
  const eligible=providers.filter(p=>method!==BATCH_METHOD||(p.provider==='alchemy'&&p.transactionMode==='alchemy-batch'&&Number.isSafeInteger(p.costs?.[BATCH_METHOD])&&p.costs[BATCH_METHOD]>0));
  assert(eligible.length>0,'READ_ONLY_METHOD');
  const now=Date.now();
  const ordered=[...eligible.filter(p=>p.cooldownUntil<=now),...eligible.filter(p=>p.cooldownUntil>now)];
  let sawDaily=false,sawTotal=false,lastErr=null;
  for(let i=0;i<ordered.length;i++){
   const p=ordered[i];
   try{reserveForProvider(db,p,method)}
   catch(e){
    const r=reason(e);
    if(r==='QUOTA_EXHAUSTED_DAILY'){sawDaily=true;continue}
    if(r==='QUOTA_EXHAUSTED_TOTAL'){sawTotal=true;continue}
    throw e;
   }
   try{
    const result=await callOne(p,method,params);
    if(activeId!==p.id){
     if(activeId!==null)log(db,null,'rpc','PROVIDER_SWITCH',{from:activeId,to:p.id,provider:p.provider});
     activeId=p.id;
     options.onActiveProvider?.({id:p.id,provider:p.provider});
    }
    return result;
   }catch(e){
    const r=reason(e);
    if(i+1<ordered.length&&failoverError(r)){
     p.cooldownUntil=Date.now()+(hardFailoverError(r)?hardCooldownMs:cooldownMs);
     log(db,null,'rpc','PROVIDER_FAILOVER',{from:p.id,provider:p.provider,reason:r,method});
     lastErr=e;continue;
    }
    throw e;
   }
  }
  if(lastErr)throw lastErr;
  if(sawDaily)throw Error('QUOTA_EXHAUSTED_DAILY');
  if(sawTotal)throw Error('QUOTA_EXHAUSTED_TOTAL');
  throw Error('RPC_PROVIDER_UNAVAILABLE');
 }
 return (m,p)=>{const job=tail.then(()=>request(m,p));tail=job.catch(()=>{});return job};
}
