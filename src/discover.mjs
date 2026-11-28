import {readFileSync} from 'node:fs';
import {discoverPools} from './pool-discovery.mjs';
import {reason} from './core.mjs';
try{
 const [configPath='config.json',statePath]=process.argv.slice(2);
 const c=JSON.parse(readFileSync(configPath,'utf8'));
 const active=statePath?JSON.parse(readFileSync(statePath,'utf8')):[];
 const report=await discoverPools(c,active);
 console.log(JSON.stringify(report,null,2));
}catch(e){console.error(reason(e));process.exitCode=1}
