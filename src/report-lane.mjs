import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {reason} from './core.mjs';
const reportScript=fileURLToPath(new URL('./report.mjs',import.meta.url));
export function reportJob(configPath,latestPath,checkpointPath=null,options={}){
 return new Promise(resolve=>{
  const args=[reportScript,'--publish',configPath,latestPath,...(checkpointPath?[checkpointPath]:[])];
  const child=spawn(process.execPath,args,{stdio:['ignore','ignore','ignore']});
  let ended=false,abortReason=null,killAt=0;
  const start=Date.now(),maxMs=options.timeoutMs??120000;
  const timer=setInterval(()=>{
   if(!abortReason){
    try{options.heartbeat?.();if(options.cancelled?.())abortReason='REPORT_CANCELLED';else if(Date.now()-start>=maxMs)abortReason='REPORT_TIMEOUT'}catch(e){abortReason=reason(e)}
    if(abortReason){child.kill('SIGTERM');killAt=Date.now()+5000}
   }else if(killAt&&Date.now()>=killAt){child.kill('SIGKILL');killAt=0}
  },1000);
  const finish=(code)=>{
   if(ended)return;ended=true;clearInterval(timer);
   const ok=code===0&&!abortReason;
   resolve({ok,reason:ok?'OK':abortReason??'REPORT_FAILED'});
  };
  child.once('error',()=>finish(1));child.once('close',code=>finish(code));
 });
}
