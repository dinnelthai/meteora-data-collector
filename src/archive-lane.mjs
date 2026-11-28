import {spawn} from 'node:child_process';
import {log} from './core.mjs';
export function archiveJob(db,c,configPath){
 return new Promise(resolve=>{
  const child=spawn(c.archivePython,['archive/export.py','--config',configPath],{stdio:['ignore','ignore','ignore']});
  let ended=false;const finish=(code)=>{if(ended)return;ended=true;log(db,null,'archive',code===0?'OK':'FAILED',{reason:code===0?'ARCHIVE_FINISHED':'ARCHIVE_PROCESS_FAILED'});resolve(code)};
  child.once('error',()=>finish(1));child.once('exit',code=>finish(code));
 });
}
