import {spawn} from 'node:child_process';
import {join} from 'node:path';
import {log,reason} from './core.mjs';
function job(db,c,configPath,script,lane,options={}){
 return new Promise(resolve=>{
  const child=spawn(c.archivePython,[script,'--config',configPath,...(options.final?['--final']:['--incremental'])],{stdio:['ignore','pipe','ignore']});
  let ended=false,output='',abortReason=null,killAt=0;
  const start=Date.now(),maxMs=options.timeoutMs??1200000;
  child.stdout.on('data',b=>{if(output.length<1024*1024)output+=b.toString().slice(0,1024*1024-output.length)});
  const timer=setInterval(()=>{
   if(!abortReason){
    try{options.heartbeat?.();if(options.cancelled?.())abortReason='ARCHIVE_CANCELLED';else if(Date.now()-start>=maxMs)abortReason='ARCHIVE_TIMEOUT'}catch(e){abortReason=reason(e)}
    if(abortReason){child.kill('SIGTERM');killAt=Date.now()+5000}
   }else if(killAt&&Date.now()>=killAt){child.kill('SIGKILL');killAt=0}
  },1000);
  const finish=(code)=>{
   if(ended)return;ended=true;clearInterval(timer);
   let payload=null;try{payload=JSON.parse(output)}catch{}
   const ok=code===0&&!abortReason&&(lane==='archive'?payload?.status==='OK':(payload?.status==='LOCAL_COPY_VERIFIED'||!options.final&&payload?.status==='LOCAL_COPY_CACHED'));
   let detail={reason:ok?'PROCESS_FINISHED':abortReason??(/^[A-Z_]+$/.test(payload?.reason??'')?payload.reason:'PROCESS_FAILED')};
   if(ok&&lane==='drive-sync')detail={...detail,study:payload.study,revisions:payload.revisions,catalog:payload.catalog,catalogRevisions:payload.catalogRevisions,cachedRevisions:payload.cachedRevisions,fullHashAudit:payload.fullHashAudit,cloudUploadVerified:false};
   if(ok&&lane==='archive')detail={...detail,cachedPartitions:payload.cachedPartitions??0,partitions:payload.results?.length??0};
   try{log(db,null,lane,ok?'OK':'FAILED',detail)}catch{}
   resolve({ok,reason:detail.reason,payload:ok?payload:null});
  };
  child.once('error',()=>finish(1));child.once('close',code=>finish(code));
 });
}
function rcloneJob(db,c,options={}){
 return new Promise(resolve=>{
  const src=join(c.driveRoot,'datasets');
  const dst=c.rcloneRemote.replace(/\/+$/,'')+'/datasets';
  const child=spawn('rclone',['copy','--checksum','--transfers','2','--checkers','4','--fast-list',src,dst],{stdio:['ignore','pipe','pipe']});
  let ended=false,errOut='',abortReason=null,killAt=0;
  const start=Date.now(),maxMs=options.timeoutMs??1200000;
  child.stderr.on('data',b=>{if(errOut.length<8192)errOut+=b.toString().slice(0,8192-errOut.length)});
  const timer=setInterval(()=>{
   if(!abortReason){
    try{options.heartbeat?.();if(options.cancelled?.())abortReason='CLOUD_SYNC_CANCELLED';else if(Date.now()-start>=maxMs)abortReason='CLOUD_SYNC_TIMEOUT'}catch(e){abortReason=reason(e)}
    if(abortReason){child.kill('SIGTERM');killAt=Date.now()+5000}
   }else if(killAt&&Date.now()>=killAt){child.kill('SIGKILL');killAt=0}
  },1000);
  const finish=(code)=>{
   if(ended)return;ended=true;clearInterval(timer);
   const ok=code===0&&!abortReason;
   const detail={reason:ok?'RCLONE_SYNCED':abortReason??'RCLONE_FAILED',remote:dst,...(!ok&&errOut?{stderrTail:errOut.trim().slice(-200)}:{})};
   try{log(db,null,'cloud-sync',ok?'OK':'FAILED',detail)}catch{}
   resolve({ok,reason:detail.reason,payload:ok?{status:'CLOUD_SYNCED',remote:dst}:null});
  };
  child.once('error',()=>{abortReason??='RCLONE_SPAWN_FAILED';finish(1)});
  child.once('close',code=>finish(code));
 });
}
export async function archiveJob(db,c,configPath,options={}){
 const archive=await job(db,c,configPath,'archive/export.py','archive',options);
 if(!archive.ok)return {ok:false,archive,sync:null};
 if(options.final&&(!Array.isArray(archive.payload.results)||archive.payload.final!==true))return {ok:false,archive:{ok:false,reason:'FINAL_ARCHIVE_RESULT'},sync:null};
 if(c.driveSyncEnabled&&!options.skipSync){
  options.onSync?.();
  const sync=await job(db,c,configPath,'archive/sync.py','drive-sync',options);
  if(!sync.ok)return {ok:false,archive,sync};
  if(c.rcloneRemote){
   const cloud=await rcloneJob(db,c,options);
   return {ok:cloud.ok,archive,sync,cloud};
  }
  return {ok:true,archive,sync};
 }
 return {ok:true,archive,sync:null};
}
