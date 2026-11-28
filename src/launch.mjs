import {spawn,spawnSync} from 'node:child_process';
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
const [major,minor]=process.versions.node.split('.').map(Number);
if(major<22||(major===22&&minor<13)){console.error('Node.js >=22.13 required');process.exit(1)}
const require=createRequire(import.meta.url);
const root=fileURLToPath(new URL('../',import.meta.url));
process.chdir(root);
try{for(const name of ['@coral-xyz/anchor','@solana/web3.js','bs58'])require.resolve(name)}
catch{
 const result=spawnSync(process.platform==='win32'?'npm.cmd':'npm',['install','--ignore-scripts'],{stdio:'inherit',shell:process.platform==='win32'});
 if(result.status!==0){console.error('DEPENDENCY_INSTALL_FAILED');process.exit(1)}
}
const child=spawn(process.execPath,[fileURLToPath(new URL('./dashboard.mjs',import.meta.url)),...process.argv.slice(2)],{stdio:'inherit',env:{...process.env,COLLECTOR_AUTOSTART:'1'}});
child.on('error',()=>{console.error('DASHBOARD_START_FAILED');process.exitCode=1});
child.on('exit',(code,signal)=>{process.exitCode=code??(signal?1:0)});
for(const signal of ['SIGINT','SIGTERM'])process.on(signal,()=>child.kill(signal));
