import {readFileSync,existsSync} from 'node:fs';
import {config as validateConfig,openDb,reason} from './core.mjs';
import {discoverPools} from './pool-discovery.mjs';
import {rpcClient} from './rpc.mjs';
import {rpcEndpoint,fallbackEndpoints} from './setup.mjs';
import {studyHistory,activeState} from './pool-rotation.mjs';

function fmtAge(h){
 if(h==null)return '-';
 return h<48?h.toFixed(1)+'h':(h/24).toFixed(1)+'d';
}
function formatTable(report){
 const lines=[];
 lines.push(`# Meteora DLMM 六席位分层选池实盘评估预览 (${new Date(report.observedAtMs).toISOString()})`);
 lines.push(`- 模式: ${report.selectionMode} | 并发席位: ${report.settings.maxActive} (S1=24h大币, S6=12h≤24h当日新狗, S2/S3=12h≤7天新狗, S4/S5=12h成熟池) | onceOnly=${report.settings.onceOnly}`);
 lines.push(`- 召回通过静态准入: ${report.candidates.length} 个池 | 拒绝淘汰: ${report.rejected.length} 个池 | 链上实测探针: ${report.probed?.length??0} 个池`);
 lines.push('');
 lines.push('## 最终入选五席计划 (plan.actions)');
 if(!report.plan.actions.length){lines.push('- (当前无新增或替换动作)');}
 else{
  lines.push('| 席位 | 池类型 | 池名称 | 池龄 | 来源/Launch | BinStep | TVL ($) | 1h Vol ($) | 实测 Sigs/h | 失败率 | BinArrays | 综合分 | Pool 地址 |');
  lines.push('| :---: | :---: | :--- | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |');
  const byPool=new Map(report.candidates.map(c=>[c.pool,c]));
  for(const a of report.plan.actions){
   const c=byPool.get(a.pool);
   if(!c){lines.push(`| ${a.seat??'-'} | - | - | - | - | - | - | - | - | - | - | - | ${a.pool} |`);continue}
   const pr=c.probe;
   lines.push(`| **${a.seat??c.stratum}** (${a.seat==='S1'?'24h':'12h'}) | ${c.stratum} | ${c.name} | ${fmtAge(c.ageHours)} | ${c.launchpad??'dex'} | ${c.binStep??'-'} | $${Math.round(c.tvl).toLocaleString()} | $${Math.round(c.volume1h).toLocaleString()} | ${pr?.sigsPerHour??'未探针'} | ${pr?.failRate!=null?(pr.failRate*100).toFixed(1)+'%':'-'} | ${pr?.expectedBinArrays??'-'} | **${c.score}** | \`${c.pool}\` |`);
  }
 }
 lines.push('');
 lines.push('## 各分层 Top 备选池 (前 15 名)');
 lines.push('| 排名 | 分层 | 池名称 | 池龄 | 来源 | BinStep | TVL ($) | 1h Vol ($) | 实测 Sigs/h | 失败率 | BinArrays | 综合分 | Pool 地址 |');
 lines.push('| ---: | :---: | :--- | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |');
 report.candidates.slice(0,15).forEach((c,i)=>{
  const pr=c.probe;
  lines.push(`| ${i+1} | ${c.stratum} | ${c.name} | ${fmtAge(c.ageHours)} | ${c.launchpad??'dex'} | ${c.binStep??'-'} | $${Math.round(c.tvl).toLocaleString()} | $${Math.round(c.volume1h).toLocaleString()} | ${pr?.sigsPerHour??'-'} | ${pr?.failRate!=null?(pr.failRate*100).toFixed(1)+'%':'-'} | ${pr?.expectedBinArrays??'-'} | ${c.score??'-'} | \`${c.pool}\` |`);
 });
 const notableRejected=report.rejected.filter(r=>r.reason&&r.reason!=='INVALID_FIELDS'&&r.reason!=='VOLUME_TOO_LOW'&&r.reason!=='TVL_TOO_LOW').slice(0,10);
 if(notableRejected.length){
  lines.push('');
  lines.push('## 典型高热/异常池拦截示例 (前 10 条)');
  for(const r of notableRejected){
   const extra=r.probe?` (sigs/h=${r.probe.sigsPerHour}, failRate=${r.probe.failRate!=null?(r.probe.failRate*100).toFixed(1)+'%':'-'}, binArrays=${r.probe.expectedBinArrays})`:'';
   lines.push(`- \`${r.pool}\` (${r.name??'unknown'}, bin_step=${r.binStep??'-'}) → 拦截原因: **${r.reason}**${extra}`);
  }
 }
 return lines.join('\n');
}

try{
 const rawArgs=process.argv.slice(2);
 const flags=new Set(rawArgs.filter(a=>a.startsWith('--')));
 const pos=rawArgs.filter(a=>!a.startsWith('--'));
 const [configPath='config.json',statePath]=pos;
 const rawCfg=JSON.parse(readFileSync(configPath,'utf8'));
 let active=statePath?JSON.parse(readFileSync(statePath,'utf8')):[];
 let history=null,memDb=null,rpc=null;
 if(!statePath&&rawCfg.db&&existsSync(rawCfg.db)){
  const existingDb=openDb(rawCfg.db);
  try{active=activeState(existingDb);history=studyHistory(existingDb)}finally{existingDb.close()}
 }
 const ep=!flags.has('--no-probe')?rpcEndpoint():'';
 if(ep&&rawCfg.discovery?.selectionMode==='stratified'){
  const validCfg=validateConfig(structuredClone(rawCfg));
  memDb=openDb(':memory:');
  const fallbacks=fallbackEndpoints(validCfg);
  rpc=rpcClient(memDb,{...validCfg,spacingMs:Math.min(validCfg.spacingMs,100)},ep,fetch,()=>{},{fallbacks});
 }
 try{
  const report=await discoverPools(rawCfg,active,{rpc,history,forceProbe:!!rpc});
  console.log(flags.has('--table')?formatTable(report):JSON.stringify(report,null,2));
 }finally{memDb?.close()}
}catch(e){console.error(reason(e));process.exitCode=1}
