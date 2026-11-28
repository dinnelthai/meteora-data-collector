import {spawn} from 'node:child_process';
import {log} from './core.mjs';
function job(db,c,configPath,script,lane){
 return new Promise(resolve=>{
  const child=spawn(c.archivePython,[script,'--config',configPath],{stdio:['ignore','pipe','ignore']});
  let ended=false,output='';
  child.stdout.on('data',b=>{if(output.length<65536)output+=b.toString().slice(0,65536-output.length)});
  const finish=(code)=>{if(ended)return;ended=true;
   let detail={reason:code===0?'PROCESS_FINISHED':'PROCESS_FAILED'};
   if(lane==='drive-sync'){try{const r=JSON.parse(output);if(r.status==='LOCAL_COPY_VERIFIED')detail={...detail,study:r.study,revisions:r.revisions,catalog:r.catalog,catalogRevisions:r.catalogRevisions,cloudUploadVerified:false};else if(/^[A-Z_]+$/.test(r.reason))detail.reason=r.reason}catch{}}
   log(db,null,lane,code===0?'OK':'FAILED',detail);resolve(code)};
  child.once('error',()=>finish(1));child.once('close',code=>finish(code));
 });
}
export async function archiveJob(db,c,configPath){
 const code=await job(db,c,configPath,'archive/export.py','archive');
 if(code===0&&c.driveSyncEnabled)return job(db,c,configPath,'archive/sync.py','drive-sync');
 return code;
}
