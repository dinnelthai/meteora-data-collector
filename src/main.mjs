import {readFileSync,openSync,closeSync,unlinkSync,mkdirSync} from 'node:fs';
import {dirname} from 'node:path';
import {config,openDb,assert,log,reason,pause,atomic} from './core.mjs';
import {rpcClient} from './rpc.mjs';
import {snapshot,transactions,indexed} from './collector.mjs';
import {decodePending} from './decode-lane.mjs';
import {batchTransactions} from './alchemy-batch.mjs';
const c=config(JSON.parse(readFileSync(process.argv[2]??'config.json','utf8')));
assert(process.env.SOLANA_RPC_URL,'RPC_URL_REQUIRED');
mkdirSync(dirname(c.db),{recursive:true,mode:0o700});
const lock=c.db+'.collector.lock';let fd,db,stop=false;
try{
 fd=openSync(lock,'wx',0o600);
 db=openDb(c.db);
 const identity=JSON.stringify({pools:[...c.pools].sort(),provider:c.provider,costs:c.costs});
 const prior=db.prepare('SELECT v FROM meta WHERE k=?').get('identity');
 if(prior)assert(prior.v===identity,'STUDY_IDENTITY_CHANGED');
 else db.prepare('INSERT INTO meta VALUES(?,?)').run('identity',identity);
 const mode=db.prepare('SELECT v FROM meta WHERE k=?').get('transactionMode');
 if(mode)assert(mode.v===c.transactionMode,'STUDY_TRANSACTION_MODE_CHANGED');
 else {assert(c.transactionMode==='standard'||!db.prepare('SELECT 1 FROM transactions LIMIT 1').get(),'NEW_DB_REQUIRED_FOR_BATCH');db.prepare('INSERT INTO meta VALUES(?,?)').run('transactionMode',c.transactionMode)}
 const rpc=rpcClient(db,c,process.env.SOLANA_RPC_URL);
 let start=db.prepare('SELECT v FROM meta WHERE k=?').get('startedMs');
 if(!start){db.prepare('INSERT INTO meta VALUES(?,?)').run('startedMs',String(Date.now()));start=db.prepare('SELECT v FROM meta WHERE k=?').get('startedMs')}
 const ends=Number(start.v)+c.runDays*86400000;
 assert(Date.now()<ends,'STUDY_PERIOD_ENDED');
 for(const pool of c.pools)if(!db.prepare('SELECT 1 FROM pool_state WHERE pool=?').get(pool)){
  const slot=await rpc('getSlot',[{commitment:'finalized'}]);assert(Number.isSafeInteger(slot),'BASELINE_SLOT');
  db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,slot,slot);
  log(db,pool,'study','START',{anchorExclusive:slot});
 }
 process.on('SIGINT',()=>{stop=true});process.on('SIGTERM',()=>{stop=true});
 const hints=new Map(),lanes=c.pools.flatMap(pool=>[
  {pool,name:'snapshot',every:c.snapshotSeconds,fn:()=>snapshot(db,rpc,pool,hints)},
  {pool,name:'indexed',every:c.indexSeconds,fn:()=>indexed(db,pool)},
  {pool,name:'transactions',every:c.transactionSeconds,fn:()=>c.transactionMode==='alchemy-batch'?batchTransactions(db,rpc,pool,c):transactions(db,rpc,pool,c)},
  {pool,name:'decode',every:10,fn:()=>decodePending(db,pool,100)}
 ]).map(x=>({...x,next:0}));
 // Independent lanes, no overlapping invocation of the same lane; globally serialized RPC.
 async function lane(l){
  while(!stop&&Date.now()<ends){
   const wait=l.next-Date.now();if(wait>0){await pause(Math.min(wait,1000));continue}
   l.next=Date.now()+l.every*1000;
   try{await l.fn()}catch(e){const r=reason(e);log(db,l.pool,l.name,'FAILED',{reason:r});console.error(l.name,r);if(r==='QUOTA_EXHAUSTED'){stop=true;break}}
  }
 }
 await Promise.all(lanes.map(lane));
 log(db,null,'study','STOP');
}catch(e){console.error(reason(e));process.exitCode=1}
finally{db?.close();if(fd!==undefined){closeSync(fd);unlinkSync(lock)}}
