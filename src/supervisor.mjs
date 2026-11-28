import {spawn} from 'node:child_process';
import {readFileSync,existsSync,closeSync,unlinkSync,mkdirSync} from 'node:fs';
import {dirname,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomUUID} from 'node:crypto';
import {config,pause,reason,assert} from './core.mjs';
import {acquireLock,atomicJson,readStatus,releaseExitedChild,heartbeatStale,retryDelay} from './runtime.mjs';
import {stopRequested} from './control.mjs';
const mainScript=fileURLToPath(new URL('./main.mjs',import.meta.url));
const cfg=resolve(process.argv[2]??'config.json'),c=config(JSON.parse(readFileSync(cfg,'utf8')));
const lock=c.db+'.supervisor.lock',workerLock=c.db+'.collector.lock',statusPath=c.db+'.status.json',supervisorPath=c.db+'.supervisor.json';
mkdirSync(dirname(c.db),{recursive:true,mode:0o700});
let fd,child,stopping=false,killAt=0,failures=0;
const owner=randomUUID();
const update=(state,detail={})=>atomicJson(supervisorPath,{schemaVersion:1,pid:process.pid,at:Date.now(),state,restarts:failures,...detail});
function stop(){if(stopping)return;stopping=true;if(child){child.kill('SIGTERM');killAt=Date.now()+30000}}
function pollStop(){if(stopRequested(c.db,owner,process.pid))stop()}
process.on('SIGINT',stop);process.on('SIGTERM',stop);
try{
 fd=acquireLock(lock,owner);
 assert(!existsSync(workerLock),'WORKER_LOCK_PRESENT');
 while(!stopping){
  pollStop();if(stopping){update('STOPPED',{reason:'STOP_REQUESTED'});break}
  const started=Date.now();let result=null,watchdog=false;
  child=spawn(process.execPath,['--env-file-if-exists=.env',mainScript,cfg],{stdio:['inherit','inherit','pipe'],env:{...process.env,COLLECTOR_RUN_OWNER:owner}});
  const pid=child.pid;let lastReason=null,stderrLine='';
  child.stderr.setEncoding('utf8');child.stderr.on('data',chunk=>{process.stderr.write(chunk);stderrLine+=chunk;const lines=stderrLine.split('\n');stderrLine=lines.pop().slice(-256);for(const line of lines){const v=line.trim();if(/^[A-Z][A-Z0-9_]{1,100}$/.test(v))lastReason=v}});
  child.once('error',()=>{result={code:1,signal:null}});
  child.once('exit',(code,signal)=>{result={code,signal}});
  update('RUNNING',{workerPid:pid??null});
  while(!result){
   pollStop();
   if(!stopping&&!watchdog&&heartbeatStale(readStatus(statusPath),pid,Date.now(),started,c.watchdogSeconds*1000)){
    watchdog=true;child.kill('SIGTERM');killAt=Date.now()+30000;update('WATCHDOG_RESTART',{workerPid:pid??null});
   }
   if(killAt&&Date.now()>=killAt){child.kill('SIGKILL');killAt=0}
   await pause(1000);
  }
  // Remove only the lock owned by this particular exited child; never another process's lock.
  releaseExitedChild(workerLock,pid,owner);child=null;killAt=0;
  if(stopping||(!watchdog&&[0,20,21].includes(result.code))){update('STOPPED',{exitCode:result.code,signal:result.signal});break}
  if(Date.now()-started>=600000)failures=0;
  failures++;update('RESTART_BACKOFF',{exitCode:result.code,signal:result.signal,reason:lastReason});
  if(failures>=10){update('RESTART_LIMIT',{reason:lastReason});process.exitCode=1;break}
  const until=Date.now()+retryDelay(failures);
  while(!stopping&&Date.now()<until){pollStop();if(!stopping)await pause(1000)}
  if(stopping)update('STOPPED',{reason:'SIGNAL_DURING_BACKOFF'});
 }
}catch(e){console.error(reason(e));process.exitCode=1}
finally{if(child)child.kill('SIGTERM');if(fd!==undefined){closeSync(fd);unlinkSync(lock)}}
