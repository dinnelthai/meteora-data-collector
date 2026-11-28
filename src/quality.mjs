// Observed coverage only. No interpolated prices, independent-sample or profitability claims.
import {assert} from './core.mjs';
const HOUR=3600000,DAY=86400000;
const pct=(n,d)=>d?Math.round(n/d*10000)/100:null;
const raw=v=>{assert(typeof v==='string'&&/^\d+$/.test(v),'QUALITY_RAW_INTEGER');return BigInt(v)};
export function snapshotMetrics(r){
 let x=0n,y=0n,occupied=0,active=false;
 for(const a of r.arrays)for(const b of a.bins){
  const bx=raw(b.amountXRaw),by=raw(b.amountYRaw);x+=bx;y+=by;
  if(bx>0n||by>0n)occupied++;
  if(b.binId===r.activeId)active=true;
 }
 return {activeId:r.activeId,binStep:r.binStep,mintX:r.mintX,mintY:r.mintY,feePresent:r.feeState?1:0,activePresent:active?1:0,occupied,inventoryX:x.toString(),inventoryY:y.toString()};
}
export function saveSnapshotMetrics(db,r,ms){
 const m=snapshotMetrics(r);
 db.prepare('INSERT INTO snapshot_metrics VALUES(?,?,?,?,?,?,?,?,?,?,?,?)').run(r.pool,r.slot,ms,m.activeId,m.binStep,m.mintX,m.mintY,m.feePresent,m.activePresent,m.occupied,m.inventoryX,m.inventoryY);
}
export function eventMetrics(report){
 const s={status:report.status,swaps:0,xToY:0,yToX:0,richFee:0,feeSideKnown:0,crossBin:0,adds:0,removes:0,rebalances:0,otherLiquidity:0,xIn:0n,yIn:0n,xOut:0n,yOut:0n,addX:0n,addY:0n,removeX:0n,removeY:0n};
 // Partial evidence is counted separately; exclude from volume/fee/liquidity aggregates.
 if(report.status!=='DECODED_UNVERIFIED')return {status:report.status};
 for(const e of report.events){
  if(e.kind==='swap'){
   s.swaps++;
   if(e.direction==='X_TO_Y'){s.xToY++;s.xIn+=raw(e.amountInRaw);s.yOut+=raw(e.amountOutRaw)}
   else if(e.direction==='Y_TO_X'){s.yToX++;s.yIn+=raw(e.amountInRaw);s.xOut+=raw(e.amountOutRaw)}
   else throw Error('QUALITY_DIRECTION');
   if(e.event==='Swap2Evt'&&e.mmFeeRaw!=null)s.richFee++;
   if(e.feeToken==='X'||e.feeToken==='Y')s.feeSideKnown++;
   if(e.startBinId!==e.endBinId)s.crossBin++;
  }else if(e.event==='AddLiquidity'){s.adds++;s.addX+=raw(e.amountXRaw);s.addY+=raw(e.amountYRaw)}
  else if(e.event==='RemoveLiquidity'){s.removes++;s.removeX+=raw(e.amountXRaw);s.removeY+=raw(e.amountYRaw)}
  else if(e.event==='Rebalancing'){s.rebalances++}
  else s.otherLiquidity++;
 }
 return Object.fromEntries(Object.entries(s).map(([k,v])=>[k,typeof v==='bigint'?v.toString():v]));
}
export function timeCoverage(times,start,end,step){
 assert(Number.isSafeInteger(start)&&Number.isSafeInteger(end)&&end>=start&&Number.isSafeInteger(step)&&step>0,'QUALITY_TIME_RANGE');
 // Study-relative full buckets only. Partial trailing bucket not included in denominator.
 const expected=Math.floor((end-start)/step),seen=new Set();
 for(const t of times)if(t>=start&&t<start+expected*step)seen.add(Math.floor((t-start)/step));
 let longest=0,gapStart=null,last=-1;
 for(const i of [...seen].sort((a,b)=>a-b)){
  if(i-last-1>longest){longest=i-last-1;gapStart=start+(last+1)*step}last=i;
 }
 if(expected-last-1>longest){longest=expected-last-1;gapStart=start+(last+1)*step}
 return {expectedBuckets:expected,observedBuckets:seen.size,coveragePct:pct(seen.size,expected),longestMissingBuckets:longest,longestMissingMs:longest*step,longestGapStartMs:gapStart,stepMs:step};
}
const logPrice=r=>r.active_id*Math.log1p(r.bin_step/10000);
export function marketWindows(rows,start,end,step){
 // Nonoverlapping study-relative hours. Price proxy changes only, not executable price.
 const expected=Math.floor((end-start)/HOUR),groups=new Map();
 for(const r of rows){const i=Math.floor((r.observed_ms-start)/HOUR);if(i>=0&&i<expected){if(!groups.has(i))groups.set(i,[]);groups.get(i).push(r)}}
 const counts={UP:0,DOWN:0,RANGE:0,INSUFFICIENT:0},windows=[];
 for(let i=0;i<expected;i++){
  const a=start+i*HOUR,b=a+HOUR,g=(groups.get(i)??[]).sort((x,y)=>x.observed_ms-y.observed_ms);
  const coverage=timeCoverage(g.map(r=>r.observed_ms),a,b,step);
  let state='INSUFFICIENT',returnPct=null,realizedLogVolPct=null,validIntervals=0,inventoryChange=null;
  const first=g[0],last=g.at(-1);
  const eligible=g.length>=2&&coverage.coveragePct>=80&&first.observed_ms-a<=2*step&&b-last.observed_ms<=2*step&&coverage.longestMissingMs<=2*step&&g.every(r=>r.active_present===1&&r.mint_x===first.mint_x&&r.mint_y===first.mint_y&&r.bin_step===first.bin_step&&r.bin_step>0);
  if(eligible){
   const delta=logPrice(last)-logPrice(first);returnPct=100*Math.expm1(delta);
   if(Number.isFinite(returnPct)){
    state=delta>=Math.log(1.01)?'UP':delta<=Math.log(0.99)?'DOWN':'RANGE';
    let sum=0;
    for(let j=1;j<g.length;j++)if(g[j].observed_ms-g[j-1].observed_ms<=2*step){sum+=(logPrice(g[j])-logPrice(g[j-1]))**2;validIntervals++}
    realizedLogVolPct=100*Math.sqrt(sum);
    inventoryChange={xRaw:(raw(last.inventory_x)-raw(first.inventory_x)).toString(),yRaw:(raw(last.inventory_y)-raw(first.inventory_y)).toString()};
   }else returnPct=null;
  }
  counts[state]++;windows.push({startMs:a,endMs:b,state,coveragePct:coverage.coveragePct,returnPct,realizedLogVolPct,validIntervals,inventoryChange});
 }
 return {counts,windows,nonOverlappingWindows:expected,independenceVerified:false,priceProxy:'ACTIVE_BIN_LOG_PRICE_Y_PER_X',thresholdPct:1,minimumCoveragePct:80};
}
const volumeKeys=['xIn','yIn','xOut','yOut','addX','addY','removeX','removeY'];
const countKeys=['swaps','xToY','yToX','richFee','feeSideKnown','crossBin','adds','removes','rebalances','otherLiquidity'];
function eventTotals(rows){
 const out=Object.fromEntries([...countKeys.map(k=>[k,0]),...volumeKeys.map(k=>[k,0n])]);let accepted=0,excluded=0;
 for(const r of rows){
  const s=JSON.parse(r.summary);
  if(s.status!=='DECODED_UNVERIFIED'){excluded++;continue}
  accepted++;
  for(const k of countKeys){assert(Number.isSafeInteger(s[k])&&s[k]>=0,'QUALITY_EVENT_COUNT');out[k]+=s[k]}
  for(const k of volumeKeys)out[k]+=raw(s[k]);
 }
 return {...Object.fromEntries(Object.entries(out).map(([k,v])=>[k,typeof v==='bigint'?v.toString():v])),acceptedTransactions:accepted,excludedTransactions:excluded,richFeeCoveragePct:pct(out.richFee,out.swaps),feeSideCoveragePct:pct(out.feeSideKnown,out.swaps)};
}
export function buildQuality(db,c,meta,now=Date.now()){
 const start=Number(meta.startedMs),end=Math.min(now,Number(meta.endsMs)||now);
 if(!Number.isSafeInteger(start)||start<=0||end<start||end-start>32*DAY||!Number.isSafeInteger(c.snapshotSeconds)||!Number.isSafeInteger(c.indexSeconds))return {status:'NOT_INITIALIZED',statisticalSufficiency:'NOT_ASSESSED'};
 const dynamic=meta.dynamicPools==='1';
 const pools=(dynamic?db.prepare('SELECT pool FROM pool_state ORDER BY pool').all().map(p=>p.pool):c.pools??db.prepare('SELECT pool FROM pool_state').all().map(p=>p.pool));
 return {status:'OBSERVED_UNVERIFIED',startMs:start,endMs:end,statisticalSufficiency:'NOT_ASSESSED',historyComplete:false,exactReplayReady:false,pools:pools.map(pool=>{
  const args=[pool,start,end];
  const times=table=>db.prepare('SELECT observed_ms FROM '+table+' WHERE pool=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms').all(...args).map(x=>x.observed_ms);
  const snapshots=times('snapshots'),indexed=times('indexed');
  const metrics=db.prepare('SELECT * FROM snapshot_metrics WHERE pool=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms,slot').all(...args);
  const ms=metrics.map(r=>r.observed_ms);
  const intervals=dynamic?db.prepare('SELECT entered_ms,exit_ms,anchor,exit_watermark FROM pool_intervals WHERE pool=? ORDER BY entered_ms').all(pool).map(r=>({...r,start:Math.max(start,r.entered_ms),end:Math.min(end,r.exit_ms??end)})).filter(r=>r.end>=r.start):[{start,end}];
  const covered=(values,step)=>{
   const parts=intervals.map(r=>timeCoverage(values,r.start,r.end,step));
   if(!dynamic)return parts[0];
   const expected=parts.reduce((n,x)=>n+x.expectedBuckets,0),seen=parts.reduce((n,x)=>n+x.observedBuckets,0);
   const longest=parts.reduce((a,b)=>a===null||b.longestMissingMs>a.longestMissingMs?b:a,null);
   return {expectedBuckets:expected,observedBuckets:seen,coveragePct:pct(seen,expected),longestMissingBuckets:longest?.longestMissingBuckets??0,longestMissingMs:longest?.longestMissingMs??0,longestGapStartMs:longest?.longestGapStartMs??null,stepMs:step,scope:'ACTIVE_INTERVALS_ONLY'};
  };
  const markets=intervals.map(r=>marketWindows(metrics.filter(m=>m.observed_ms>=r.start&&m.observed_ms<r.end),r.start,r.end,c.snapshotSeconds*1000));
  const market=dynamic?{counts:Object.fromEntries(['UP','DOWN','RANGE','INSUFFICIENT'].map(k=>[k,markets.reduce((n,x)=>n+x.counts[k],0)])),windows:markets.flatMap(x=>x.windows),nonOverlappingWindows:markets.reduce((n,x)=>n+x.nonOverlappingWindows,0),independenceVerified:false,priceProxy:'ACTIVE_BIN_LOG_PRICE_Y_PER_X',thresholdPct:1,minimumCoveragePct:80,scope:'ACTIVE_INTERVALS_ONLY'}:markets[0];
  const p=db.prepare('SELECT anchor,watermark FROM pool_state WHERE pool=?').get(pool);
  const tx=p?db.prepare('SELECT t.slot,t.block_time,d.status FROM transactions t LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature WHERE t.pool=? AND t.slot>? AND t.slot<=?').all(pool,p.anchor,p.watermark):[];
  const events=p?db.prepare('SELECT m.summary,m.block_time FROM tx_metrics m WHERE m.pool=? AND m.slot>? AND m.slot<=?').all(pool,p.anchor,p.watermark):[];
  const byDay=new Map();
  for(const r of events)if(Number.isSafeInteger(r.block_time)){const d=new Date(r.block_time*1000).toISOString().slice(0,10);if(!byDay.has(d))byDay.set(d,[]);byDay.get(d).push(r)}
  const dailyEvents=[...byDay].sort(([a],[b])=>a.localeCompare(b)).map(([day,rows])=>({day,...eventTotals(rows)}));
  const status={};for(const r of tx){const k=r.status??'PENDING';status[k]=(status[k]??0)+1}
  return {pool,initialized:!!p,...(dynamic?{intervals}:{}),snapshotTime:covered(snapshots,c.snapshotSeconds*1000),indexedTime:covered(indexed,c.indexSeconds*1000),marketMetricTime:covered(ms,c.snapshotSeconds*1000),snapshotMetrics:{snapshots:snapshots.length,metrics:metrics.length,missingMetrics:Math.max(0,snapshots.length-metrics.length),feeParameterCoveragePct:pct(metrics.filter(x=>x.fee_present).length,snapshots.length),activeBinCoveragePct:pct(metrics.filter(x=>x.active_present).length,snapshots.length),occupiedBinsMin:metrics.reduce((m,r)=>m===null?r.occupied_bins:Math.min(m,r.occupied_bins),null),occupiedBinsMax:metrics.reduce((m,r)=>m===null?r.occupied_bins:Math.max(m,r.occupied_bins),null)},market,transactions:{anchor:p?.anchor??null,watermark:p?.watermark??null,committed:tx.length,status,decodedPct:pct(tx.filter(x=>x.status!=null).length,tx.length),noBlockTime:tx.filter(x=>x.block_time==null).length,metricRows:events.length,missingMetrics:Math.max(0,tx.length-events.length),...eventTotals(events),dailyEvents}};
 })};
}
