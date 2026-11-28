import {readLock,readStatus,atomicJson} from './runtime.mjs';
import {assert} from './core.mjs';
// The stop request targets a random supervisor instance, never an arbitrary PID.
export function supervisorIdentity(db){
 const lock=readLock(db+'.supervisor.lock');
 return Number.isSafeInteger(lock?.pid)&&lock.pid>0&&typeof lock.owner==='string'&&lock.owner.length>0?lock:null;
}
export function requestStop(db){
 const target=supervisorIdentity(db);assert(target,'NO_SUPERVISOR');
 atomicJson(db+'.stop.json',{owner:target.owner,pid:target.pid,at:Date.now()});
 return {status:'STOP_REQUESTED'};
}
export function stopRequested(db,owner,pid){
 const r=readStatus(db+'.stop.json');
 return r?.owner===owner&&r.pid===pid;
}
