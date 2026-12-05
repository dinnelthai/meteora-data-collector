import {DatabaseSync} from 'node:sqlite';
import {existsSync,mkdirSync,readFileSync,writeFileSync,appendFileSync} from 'node:fs';
import {dirname,join,resolve} from 'node:path';
import {spawnSync} from 'node:child_process';
import {config,utcDay} from './core.mjs';
import {reportDir} from './runtime.mjs';

const ZAN_PAID_PLAN_CREDITS=1_000_000_000;
const ZAN_PAID_PLAN_USD=384;

const args=process.argv.slice(2);
const noNotify=args.includes('--no-notify');
const cfgPath=resolve(args.find(a=>!a.startsWith('--'))??'config.json');
const c=config(JSON.parse(readFileSync(cfgPath,'utf8')));
const day=utcDay();
const nowLocal=new Date().toLocaleString('zh-CN',{hour12:false});

const fmtNum=n=>Number(n||0).toLocaleString('en-US');
const fmtPct=(a,b)=>b>0?((a/b)*100).toFixed(2)+'%':'0.00%';
const fmtUsd=credits=>'$'+((credits/ZAN_PAID_PLAN_CREDITS)*ZAN_PAID_PLAN_USD).toFixed(3);

const rows=[];
if(existsSync(c.db)){
 const db=new DatabaseSync(c.db,{readOnly:true});
 db.exec('PRAGMA busy_timeout=5000;');
 try{
  const pToday=db.prepare('SELECT coalesce(sum(cost),0) AS cost,coalesce(sum(n),0) AS n FROM rpc_usage WHERE day=?').get(day);
  const pTotal=db.prepare('SELECT coalesce(sum(cost),0) AS cost,coalesce(sum(n),0) AS n FROM rpc_usage').get();
  rows.push({
   id:'primary ('+c.provider+')',
   rawId:'primary',
   todayCost:pToday.cost,todayN:pToday.n,dailyLimit:c.quotaDaily,
   totalCost:pTotal.cost,totalN:pTotal.n,totalLimit:c.quotaTotal
  });
  const hasProviderTable=!!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='provider_rpc_usage'").get();
  for(const fb of c.fallbackProviders??[]){
   const fToday=hasProviderTable
    ?db.prepare('SELECT coalesce(sum(cost),0) AS cost,coalesce(sum(n),0) AS n FROM provider_rpc_usage WHERE provider_id=? AND day=?').get(fb.id,day)
    :{cost:0,n:0};
   const fTotal=hasProviderTable
    ?db.prepare('SELECT coalesce(sum(cost),0) AS cost,coalesce(sum(n),0) AS n FROM provider_rpc_usage WHERE provider_id=?').get(fb.id)
    :{cost:0,n:0};
   rows.push({
    id:fb.id,
    rawId:fb.id,
    todayCost:fToday.cost,todayN:fToday.n,dailyLimit:fb.quotaDaily,
    totalCost:fTotal.cost,totalN:fTotal.n,totalLimit:fb.quotaTotal
   });
  }
 }finally{db.close()}
}else{
 rows.push({id:'primary ('+c.provider+')',rawId:'primary',todayCost:0,todayN:0,dailyLimit:c.quotaDaily,totalCost:0,totalN:0,totalLimit:c.quotaTotal});
 for(const fb of c.fallbackProviders??[]){
  rows.push({id:fb.id,rawId:fb.id,todayCost:0,todayN:0,dailyLimit:fb.quotaDaily,totalCost:0,totalN:0,totalLimit:fb.quotaTotal});
 }
}

const paid=rows.find(r=>r.rawId==='zan-paid');
const lines=[
 `# Meteora 采集器每日 RPC 用度报告 (${day})`,
 '',
 `- 生成时间（本地）：${nowLocal}`,
 `- 统计日期（UTC）：${day}`,
 `- 数据库状态：${existsSync(c.db)?'运行中 / 已有数据':'尚未初始化'}`,
 ''
];

if(paid){
 lines.push(
  '## 付费 ZAN（zan-paid）重点监控',
  `- **今日消耗**：${fmtNum(paid.todayCost)} / ${fmtNum(paid.dailyLimit)} Credits（日限额占比 ${fmtPct(paid.todayCost,paid.dailyLimit)}｜占 1B 套餐 ${fmtPct(paid.todayCost,ZAN_PAID_PLAN_CREDITS)}｜估算费用 **${fmtUsd(paid.todayCost)}**）`,
  `- **累计消耗**：${fmtNum(paid.totalCost)} / ${fmtNum(paid.totalLimit)} Credits（总限额占比 ${fmtPct(paid.totalCost,paid.totalLimit)}｜占 1B 套餐 ${fmtPct(paid.totalCost,ZAN_PAID_PLAN_CREDITS)}｜估算费用 **${fmtUsd(paid.totalCost)}**）`,
  ''
 );
}

lines.push(
 '## 各节点详细用度',
 '| 节点 | 今日 Credits | 今日请求数 | 日上限占比 | 累计 Credits | 总上限占比 |',
 '| :--- | ---: | ---: | ---: | ---: | ---: |'
);
for(const r of rows){
 lines.push(`| ${r.id} | ${fmtNum(r.todayCost)} / ${fmtNum(r.dailyLimit)} | ${fmtNum(r.todayN)} | ${fmtPct(r.todayCost,r.dailyLimit)} | ${fmtNum(r.totalCost)} / ${fmtNum(r.totalLimit)} | ${fmtPct(r.totalCost,r.totalLimit)} |`);
}
lines.push('');

const md=lines.join('\n');
const outDir=reportDir(c.db);
mkdirSync(outDir,{recursive:true,mode:0o700});
const latestPath=join(outDir,'daily-usage-latest.md');
const historyPath=join(outDir,'daily-usage-history.md');
writeFileSync(latestPath,md,{mode:0o600});
appendFileSync(historyPath,`\n---\n${md}`,{mode:0o600});

if(c.driveSyncEnabled&&c.driveRoot&&existsSync(c.driveRoot)){
 const driveReport=join(c.driveRoot,'daily-usage-latest.md');
 try{
  writeFileSync(driveReport,md);
  if(c.rcloneRemote){
   const remoteReport=c.rcloneRemote.replace(/\/+$/,'')+'/daily-usage-latest.md';
   spawnSync('rclone',['copyto',driveReport,remoteReport],{stdio:'ignore',timeout:60000});
  }
 }catch{}
}

if(!noNotify&&process.platform==='darwin'){
 const paidSummary=paid
  ?`付费ZAN今日: ${fmtNum(paid.todayCost)}/${fmtNum(paid.dailyLimit)} (${fmtUsd(paid.todayCost)})，累计: ${fmtNum(paid.totalCost)} (${fmtUsd(paid.totalCost)})`
  :'未配置付费ZAN';
 const totalToday=rows.reduce((s,r)=>s+r.todayCost,0);
 const body=`${paidSummary}｜全节点今日合计 ${fmtNum(totalToday)} Credits`;
 const esc=s=>s.replace(/\\/g,'\\\\').replace(/"/g,'\\"');
 spawnSync('osascript',['-e',`display notification "${esc(body)}" with title "Meteora RPC 每日用度报告 (${day})"`],{stdio:'ignore'});
}

console.log(md);
