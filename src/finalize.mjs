import {assert,pause,reason} from './core.mjs';
import {decodePending} from './decode-lane.mjs';
import {archiveJob} from './archive-lane.mjs';
export function finalGaps(db,c){
 const q=(sql,...args)=>db.prepare(sql).all(...args);
 const states=q('SELECT * FROM pool_state');
 const pools=c.pools.map(pool=>{
  const p=states.find(x=>x.pool===pool);
  const pending=p?q("SELECT count(*) n FROM transactions t LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature WHERE t.pool=? AND t.slot>? AND t.slot<=? AND d.signature IS NULL",pool,p.anchor,p.watermark)[0].n:0;
  const uncommitted=p?q('SELECT count(*) n FROM transactions WHERE pool=? AND slot>?',pool,p.watermark)[0].n:0;
  const decodeGaps=p?q("SELECT status,count(*) n FROM decoded_transactions WHERE pool=? AND slot>? AND slot<=? AND status IN ('PARTIAL','DECODE_FAILED') GROUP BY status",pool,p.anchor,p.watermark):[];
  return {pool,anchor:p?.anchor??null,watermark:p?.watermark??null,pending,uncommitted,decodeGaps,
   standard:q("SELECT lower_slot,upper_slot,total,processed,status FROM standard_windows WHERE pool=? AND status!='COMPLETE'",pool),
   batch:q("SELECT lower_slot,upper_slot,total,status FROM batch_windows WHERE pool=? AND status='PENDING'",pool),
   terminalSlotVerified:false};
 });
 return {pools,tailVerified:false,historyComplete:false,exactReplayReady:false};
}
export async function finalizeStudy(db,c,configPath,options={}){
 const start=Number(db.prepare("SELECT v FROM meta WHERE k='startedMs'").get()?.v);
 const end=Number(db.prepare("SELECT v FROM meta WHERE k='endsMs'").get()?.v);
 assert(Number.isSafeInteger(start)&&Number.isSafeInteger(end)&&start<end&&(options.now??Date.now)()>=end,'STUDY_NOT_ENDED');
 const cancelled=options.cancelled??(()=>false);
 const save=(phase,extra={})=>{
  const state={schemaVersion:1,phase,startedMs:start,endsMs:end,at:Date.now(),cloudUploadVerified:false,historyComplete:false,exactReplayReady:false,...extra};
  db.prepare("INSERT INTO meta VALUES('finalization',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").run(JSON.stringify(state));
  options.status?.(phase);return state;
 };
 const check=()=>{assert(!cancelled(),'FINALIZATION_CANCELLED');options.checkDisk?.()};
 let output;
 try{
  save('DRAINING');
  for(const pool of c.pools){
   while(true){
    check();options.status?.('DRAINING');
    const n=decodePending(db,pool,100);
    if(n.decoded+n.partial+n.failedChain+n.errors===0)break;
    await pause(0);
   }
  }
  const gaps=finalGaps(db,c),initialized=gaps.pools.every(p=>p.anchor!==null);
  check();
  if(!c.archiveEnabled)return save('INCOMPLETE',{reason:'ARCHIVE_DISABLED',gaps,archive:null,drive:null});
  let phase='ARCHIVING';save(phase,{gaps});
  output=await (options.archive??archiveJob)(db,c,configPath,{final:true,skipSync:!initialized,heartbeat:()=>{options.checkDisk?.();options.status?.(phase)},cancelled,onSync:()=>{phase='SYNCING';save(phase,{gaps})}});
  check();
  if(!output.ok)return save('RETRY_REQUIRED',{reason:output.sync?.reason??output.archive?.reason??'FINAL_ARCHIVE_FAILED',gaps,archive:output.archive,drive:output.sync});
  const results=output.archive?.payload?.results??[];
  const expectedKeys=new Set();
  for(let day=Math.floor(start/86400000);day<=Math.floor((end-1)/86400000);day++){
   const d=new Date(day*86400000).toISOString().slice(0,10);
   for(const pool of c.pools)expectedKeys.add(pool+':'+d);
  }
  const expected=expectedKeys.size;
  const keys=new Set(results.map(r=>r.pool+':'+r.day));
  const valid=results.every(r=>expectedKeys.has(r.pool+':'+r.day)&&/^revision-[a-f0-9]{64}$/.test(r.revision)&&['EXPORTED','UNCHANGED'].includes(r.status));
  if(!initialized||!valid||keys.size!==expected||results.length!==expected)return save('INCOMPLETE',{reason:'FINAL_ARCHIVE_COVERAGE',gaps,expectedPartitions:expected,actualPartitions:keys.size,archive:output.archive,drive:output.sync});
  if(c.driveSyncEnabled){
   const receipt=output.sync?.payload?.verifiedRevisions;
   const published=new Set((Array.isArray(receipt)?receipt:[]).filter(r=>/^[a-f0-9]{64}$/.test(r.manifestSha256)).map(r=>r.pool+':'+r.day+':'+r.revision));
   if(!output.sync?.ok||!results.every(r=>published.has(r.pool+':'+r.day+':'+r.revision)))return save('RETRY_REQUIRED',{reason:'FINAL_DRIVE_SELECTION_MISSING',gaps,archive:output.archive,drive:output.sync});
  }
  return save('FINALIZED_WITH_UNVERIFIED_TAIL',{reason:'NO_POST_DEADLINE_RPC',gaps,expectedPartitions:expected,actualPartitions:keys.size,archive:output.archive,drive:output.sync,localArchiveVerified:true,driveLocalCopyVerified:!!output.sync?.ok});
 }catch(e){return save('RETRY_REQUIRED',{reason:reason(e),gaps:finalGaps(db,c),archive:output?.archive??null,drive:output?.sync??null})}
}
