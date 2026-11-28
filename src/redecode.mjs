// Offline, one explicitly selected committed signature. Stop the collector before use.
import {readFileSync,existsSync,closeSync,unlinkSync} from 'node:fs';
import {config,openDb,assert,reason} from './core.mjs';
import {acquireLock} from './runtime.mjs';
import {redecode} from './decode-lane.mjs';
let db,fd,lock;
try{
 const [configPath,pool,signature]=process.argv.slice(2);
 assert(configPath&&pool&&typeof signature==='string'&&/^[1-9A-HJ-NP-Za-km-z]{64,88}$/.test(signature),'REDECODE_ARGS');
 const c=config(JSON.parse(readFileSync(configPath,'utf8')));
 assert((c.dynamicPools||c.pools.includes(pool))&&existsSync(c.db),'REDECODE_SCOPE');
 assert(!existsSync(c.db+'.supervisor.lock'),'SUPERVISOR_RUNNING');
 lock=c.db+'.collector.lock';fd=acquireLock(lock,'offline-redecode');
 db=openDb(c.db);
 console.log(JSON.stringify(redecode(db,pool,signature)));
}catch(e){console.error(reason(e));process.exitCode=1}
finally{db?.close();if(fd!==undefined){closeSync(fd);unlinkSync(lock)}}
