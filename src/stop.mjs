import {readFileSync} from 'node:fs';
import {config,reason} from './core.mjs';
import {requestStop} from './control.mjs';
try{
 const c=config(JSON.parse(readFileSync(process.argv[2]??'config.json','utf8')));
 console.log(JSON.stringify(requestStop(c.db)));
}catch(e){console.error(reason(e));process.exitCode=1}
