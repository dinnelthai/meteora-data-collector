import {DatabaseSync} from 'node:sqlite';
import {writeFileSync,mkdirSync,readFileSync} from 'node:fs';
import {dirname,join} from 'node:path';
import {config} from './core.mjs';
import {reportDir,atomicJson} from './runtime.mjs';
import {buildReport} from './report-core.mjs';
const publish=process.argv[2]==='--publish';
const configPath=publish?process.argv[3]:process.argv[2]??'config.json';
const c=config(JSON.parse(readFileSync(configPath,'utf8')));
const db=new DatabaseSync(c.db,{readOnly:true});
db.exec('PRAGMA busy_timeout=5000;');
const report=buildReport(db,c);db.close();
if(publish){
 const [, , , , latestPath, checkpointPath]=process.argv;
 atomicJson(latestPath,report);
 if(checkpointPath)atomicJson(checkpointPath,report);
}else{
 const out=process.argv[3]??join(reportDir(c.db),'acceptance-'+Date.now()+'.json');mkdirSync(dirname(out),{recursive:true});writeFileSync(out,JSON.stringify(report,null,2)+'\n',{flag:'wx',mode:0o600});console.log(out);
}
