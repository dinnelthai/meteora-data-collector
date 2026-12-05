import {spawn,spawnSync} from 'node:child_process';
import {copyFileSync,existsSync,mkdirSync,readFileSync,rmSync} from 'node:fs';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {DatabaseSync} from 'node:sqlite';
import {config,pause} from '../src/core.mjs';
import {reportDir} from '../src/runtime.mjs';
import {resetStudy,studyName} from '../src/cleanup.mjs';

const supervisorScript=fileURLToPath(new URL('../src/supervisor.mjs',import.meta.url));
const cfgPath=resolve(process.argv[2]??'config.json');
let stopping=false,child=null;

function handleSignal(sig){
 stopping=true;
 if(child)child.kill(sig);
}
process.on('SIGINT',()=>handleSignal('SIGINT'));
process.on('SIGTERM',()=>handleSignal('SIGTERM'));

function runSupervisor(){
 return new Promise(resolveDone=>{
  child=spawn(process.execPath,[supervisorScript,cfgPath],{stdio:'inherit',env:process.env});
  child.once('error',()=>{child=null;resolveDone({code:1,signal:null})});
  child.once('exit',(code,signal)=>{child=null;resolveDone({code,signal})});
 });
}

function readFinalization(dbPath){
 if(!existsSync(dbPath))return null;
 const db=new DatabaseSync(dbPath,{readOnly:true});
 try{
  const row=db.prepare("SELECT v FROM meta WHERE k='finalization'").get();
  return row?JSON.parse(row.v):null;
 }finally{db.close()}
}

function verifyCloudAndRollover(c){
 const statusPath=c.db+'.status.json';
 if(!existsSync(statusPath))return {rolled:false,reason:'NO_STATUS_FILE'};
 const st=JSON.parse(readFileSync(statusPath,'utf8'));
 if(st.reason!=='STUDY_PERIOD_ENDED')return {rolled:false,reason:'NOT_PERIOD_END:'+(st.reason??'UNKNOWN')};
 const fin=readFinalization(c.db);
 if(!fin||fin.phase!=='FINALIZED_WITH_UNVERIFIED_TAIL'||!fin.localArchiveVerified||!fin.driveLocalCopyVerified){
  return {rolled:false,reason:'FINALIZATION_INCOMPLETE:'+(fin?.phase??'NONE')};
 }
 const name=studyName(c.db);
 if(!name)return {rolled:false,reason:'STUDY_NAME_MISSING'};
 if(!c.rcloneRemote)return {rolled:false,reason:'RCLONE_REMOTE_NOT_CONFIGURED'};
 const localStudy=join(c.driveRoot,'datasets',name);
 const remoteStudy=c.rcloneRemote.replace(/\/+$/,'')+'/datasets/'+name;
 if(!existsSync(localStudy))return {rolled:false,reason:'LOCAL_STUDY_STAGING_MISSING'};

 const cp=spawnSync('rclone',['copy','--checksum','--transfers','2','--checkers','4','--fast-list',localStudy,remoteStudy],{stdio:'inherit'});
 if(cp.status!==0)return {rolled:false,reason:'RCLONE_COPY_FAILED'};
 const chk=spawnSync('rclone',['check','--one-way','--fast-list',localStudy,remoteStudy],{stdio:'inherit'});
 if(chk.status!==0)return {rolled:false,reason:'RCLONE_CHECK_FAILED'};

 const latestReport=join(reportDir(c.db),'latest.json');
 if(existsSync(latestReport)){
  const archiveReports=join('data','study-reports');
  mkdirSync(archiveReports,{recursive:true,mode:0o700});
  copyFileSync(latestReport,join(archiveReports,name+'-final.json'));
 }
 rmSync(localStudy,{recursive:true,force:true});
 const reset=resetStudy(c);
 console.log(JSON.stringify({event:'VPS_ROLLOVER_COMPLETE',study:name,remote:remoteStudy,freedBytes:reset.freedBytes}));
 return {rolled:true,study:name};
}

while(!stopping){
 const c=config(JSON.parse(readFileSync(cfgPath,'utf8')));
 const res=await runSupervisor();
 if(stopping){process.exitCode=res.code??0;break}
 if(res.code!==0){process.exitCode=res.code??1;break}
 const roll=verifyCloudAndRollover(c);
 if(!roll.rolled){
  console.log(JSON.stringify({event:'VPS_RUNNER_STOPPED',reason:roll.reason}));
  process.exitCode=roll.reason.startsWith('NOT_PERIOD_END')?0:1;
  break;
 }
 await pause(3000);
}
