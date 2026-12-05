import {statfsSync,writeFileSync,renameSync,readFileSync,openSync,closeSync,unlinkSync,mkdirSync} from 'node:fs';
import {dirname,join,resolve} from 'node:path';
import {randomUUID} from 'node:crypto';
import {assert} from './core.mjs';
export function remainingDayMs(now=Date.now()){
 const d=new Date(now);d.setUTCHours(24,0,0,0);return d.getTime()-now;
}
export function retryDelay(failures){return Math.min(300000,1000*2**Math.min(18,Math.max(0,failures-1)))}
export function actionFor(reason){
 if(reason==='QUOTA_EXHAUSTED_DAILY')return 'PAUSE_DAILY';
 if(reason==='QUOTA_EXHAUSTED_TOTAL')return 'STOP_TOTAL';
 if(reason==='DISK_LOW')return 'STOP_DISK';
 if(reason==='STOP_REQUESTED')return 'STOP_REQUESTED';
 return 'RETRY';
}
export function freeBytes(path){
 const s=statfsSync(dirname(path),{bigint:true});return Number(s.bavail*s.bsize);
}
export function requireDisk(c){assert(freeBytes(c.db)>=c.minFreeBytes,'DISK_LOW')}
export function atomicJson(path,obj){
 mkdirSync(dirname(path),{recursive:true,mode:0o700});
 const tmp=path+'.'+randomUUID()+'.tmp';
 try{writeFileSync(tmp,JSON.stringify(obj,null,2)+'\n',{flag:'wx',mode:0o600});renameSync(tmp,path)}
 finally{try{unlinkSync(tmp)}catch(e){if(e.code!=='ENOENT')throw e}}
}
export function acquireLock(path,owner){
 const fd=openSync(path,'wx',0o600);
 try{writeFileSync(fd,JSON.stringify({pid:process.pid,owner})+'\n');return fd}
 catch(e){closeSync(fd);unlinkSync(path);throw e}
}
export function readLock(path){
 try{return JSON.parse(readFileSync(path,'utf8'))}catch{return null}
}
// Caller must have observed the exit of the specific child it spawned.
export function releaseExitedChild(path,pid,owner){
 const lock=readLock(path);
 if(!lock||!Number.isSafeInteger(pid)||lock.pid!==pid||lock.owner!==owner)return false;
 unlinkSync(path);return true;
}
function isPidAlive(pid){
 if(!Number.isSafeInteger(pid)||pid<=0)return false;
 try{process.kill(pid,0);return true}
 catch(e){return e?.code==='EPERM'}
}
export function clearStaleLocks(dbPath){
 const removed=[];
 for(const suffix of ['.supervisor.lock','.collector.lock']){
  const p=dbPath+suffix;
  const lock=readLock(p);
  if(!lock||!isPidAlive(lock.pid)){
   try{unlinkSync(p);removed.push(p)}catch(e){if(e?.code!=='ENOENT')throw e}
  }
 }
 return removed;
}
export function readStatus(path){
 try{return JSON.parse(readFileSync(path,'utf8'))}catch{return null}
}
export function heartbeatStale(status,pid,now,started,timeoutMs){
 const last=status?.pid===pid&&Number.isSafeInteger(status.at)&&status.at>=started&&status.at<=now?status.at:started;
 return now-last>timeoutMs;
}

export function studyRoot(path){
 const absolute=resolve(path);
 return absolute===resolve('data/collector.sqlite')?dirname(absolute):absolute+'.study';
}
export function reportDir(path){return join(studyRoot(path),'reports')}
