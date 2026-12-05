const $=id=>document.getElementById(id);
let state=null,tab='overview',busy=false,dirty=false;
const titles={overview:'采集总览',pools:'采集池',settings:'配置',quality:'数据质量',quota:'RPC 额度',exports:'日志与导出'};
const fmt=v=>v==null?'—':typeof v==='number'?v.toLocaleString('en-US'):String(v);
const pct=v=>v==null?'—':fmt(v)+'%';
const date=v=>v==null?'—':new Date(v).toLocaleString();
const short=v=>typeof v==='string'&&v.length>14?v.slice(0,7)+'…'+v.slice(-6):fmt(v);
const sum=(rows,k)=>rows?.reduce((n,r)=>n+(r[k]??0),0)??null;
function el(tag,txt,cls){const x=document.createElement(tag);if(txt!=null)x.textContent=txt;if(cls)x.className=cls;return x}
function clear(x){x.replaceChildren();return x}
function panel(parent,title){const a=el('article');a.append(el('h2',title));parent.append(a);return a}
function metric(parent,label,value){const a=el('article');a.append(el('div',label,'label'),el('div',value,'metric'));parent.append(a)}
function table(parent,headers,rows){
 if(!rows.length){parent.append(el('div','暂无数据','empty'));return}
 const wrap=el('div',null,'scroll'),t=el('table'),h=el('thead'),tr=el('tr');headers.forEach(s=>tr.append(el('th',s)));h.append(tr);t.append(h);
 const b=el('tbody');for(const r of rows){const row=el('tr');r.forEach(v=>row.append(el('td',fmt(v))));b.append(row)}t.append(b);wrap.append(t);parent.append(wrap);
}
function bar(parent,value,max){const b=el('div',null,'bar'),p=el('progress');p.max=max||1;p.value=value||0;b.append(p);parent.append(b)}
function overview(s){
 const root=clear($('overview')),l=s.live,r=s.report,q=r?.quality?.pools??[],g=el('div',null,'grid');root.append(g);
 metric(g,s.config.dynamicPools?'活动池 / 历史池':'已初始化池 / 配置池',s.config.dynamicPools?fmt((l?.poolIntervals??[]).filter(x=>x.exit_ms==null).length)+' / '+fmt(l?.pools?.length??0):fmt(l?.pools?.length??0)+' / '+fmt(s.config.pools.length));metric(g,'Bin 快照',fmt(sum(l?.snapshots,'n')));metric(g,'已解码 Swap（无已知缺口）',fmt(l?sum(l.decoded.filter(x=>x.status==='DECODED_UNVERIFIED'),'swaps'):null));metric(g,'估算 RPC 用量',fmt(sum(l?.usage,'cost')));
 const p=panel(root,'研究周期');const end=l?.endsMs,start=l?.startedMs;const elapsed=start&&end?Math.max(0,Math.min(1,(s.at-start)/(end-start))):null;
 p.append(el('div',elapsed==null?'尚未启动':(elapsed*100).toFixed(1)+'% · '+date(start)+' → '+date(end),'metric'));bar(p,elapsed,1);
 p.append(el('p','时间进度不是数据完整度。报告每小时刷新，心跳每10秒刷新。'));
 const a=panel(root,'采集池状态');table(a,['Pool','状态','Bin 快照','原始交易','Bin 时间覆盖','最新快照'],(s.config.dynamicPools?[...new Set([...s.config.pools,...(l?.pools??[]).map(x=>x.pool)])]:s.config.pools).map(pool=>{const b=l?.snapshots.find(x=>x.pool===pool),t=l?.transactions.find(x=>x.pool===pool),v=q.find(x=>x.pool===pool);return [short(pool),s.config.dynamicPools?((l?.poolIntervals??[]).some(x=>x.pool===pool&&x.exit_ms==null)?'在采':(l?.pools??[]).some(x=>x.pool===pool)?'已退出':'待启动'):(l?.pools??[]).some(x=>x.pool===pool)?'已初始化':'待启动',b?.n,t?.n,pct(v?.snapshotTime.coveragePct),date(b?.lastMs)]}));
 const lanes=panel(root,'采集服务');
 const procParts=[];
 if(s.runtime?.pid)procParts.push('Worker PID '+s.runtime.pid);
 if(s.supervisor?.pid)procParts.push('Supervisor PID '+s.supervisor.pid+'（重启 '+fmt(s.supervisor.restarts??0)+' 次）');
 if(s.runtime?.activeRpcProvider)procParts.push('当前 RPC '+s.runtime.activeRpcProvider.id+' ('+s.runtime.activeRpcProvider.provider+')');
 if(s.heartbeatAgeMs!=null)procParts.push('上次心跳 '+Math.round(s.heartbeatAgeMs/1000)+' 秒前');
 if(procParts.length)lanes.append(el('p',procParts.join(' · ')));
 table(lanes,['采集任务','状态','最后成功','失败原因'],Object.entries(s.runtime?.lanes??{}).map(([k,v])=>{const [scope,name]=k.split(':');return [(scope==='system'?'系统':short(scope))+' / '+name,v.state,date(v.lastSuccessAt),v.lastError]}));
 const failedLogs=(l?.logs??[]).filter(x=>x.status==='FAILED').slice(0,5);
 if(failedLogs.length){const errPanel=panel(root,'最近异常（实时日志）');table(errPanel,['时间','池','任务','详情'],failedLogs.map(r=>[date(r.at),r.pool?short(r.pool):'系统',r.lane,r.detail]))}
}
function quality(s){
 const root=clear($('quality')),q=s.report?.quality;
 if(!q?.pools?.length){panel(root,'等待验收报告').append(el('p','启动采集后生成真实覆盖指标。'));return}
 for(const p of q.pools){
  const a=panel(root,short(p.pool)+' · 时间与事件覆盖');a.append(el('p','报告时间：'+date(s.report.createdAt)));const g=el('div',null,'grid');a.append(g);
  metric(g,'Bin 覆盖',pct(p.snapshotTime.coveragePct));metric(g,'Meteora 覆盖',pct(p.indexedTime.coveragePct));metric(g,'最长缺口',fmt(p.snapshotTime.longestMissingMs/1000)+' s');metric(g,'MM Fee 字段覆盖',pct(p.transactions.richFeeCoveragePct));
  const h=el('div',null,'heat');for(const w of p.market.windows){const c=el('div',null,'cell '+w.state);c.title=date(w.startMs)+' '+w.state+' '+pct(w.coveragePct);h.append(c)}a.append(el('h2','小时市场状态 · 24格/行'),h);
  const legend=el('div',null,'legend');for(const k of ['UP','DOWN','RANGE','INSUFFICIENT']){const label=el('span');label.append(el('i',null,'cell '+k),document.createTextNode(k+' '+fmt(p.market.counts[k])));legend.append(label)}a.append(legend,el('p','仅为 Active Bin 价格代理的非重叠时间窗口，不代表独立样本或完整逐笔回放。'));
  table(a,['UTC 日期','Swap','LP 增加','LP 撤出','跨 Bin','富手续费字段'],p.transactions.dailyEvents.map(d=>[d.day,d.swaps,d.adds,d.removes,d.crossBin,d.richFee]));
 }
}
function quota(s){
 const root=clear($('quota'));if(!s.live){panel(root,'尚无用量记录').append(el('p','等待采集数据库初始化。'));return}const u=s.live.usage,pu=s.live.providerUsage??[],day=new Date(s.at).toISOString().slice(0,10),today=sum(u.filter(r=>r.day===day),'cost'),total=sum(u,'cost');
 if(s.runtime?.activeRpcProvider){const ap=panel(root,'当前活跃 RPC 节点');ap.append(el('div',s.runtime.activeRpcProvider.id+' ('+s.runtime.activeRpcProvider.provider+')','metric'))}
 for(const [name,n,max] of [['主节点（'+s.config.provider+'）今日（UTC）',today,s.config.quotaDaily],['主节点（'+s.config.provider+'）累计预算',total,s.config.quotaTotal]]){const a=panel(root,name);a.append(el('div',fmt(n)+' / '+fmt(max),'metric'));bar(a,n,max)}
 for(const fb of s.config.fallbackProviders??[]){
  const rows=pu.filter(r=>r.provider_id===fb.id),fToday=sum(rows.filter(r=>r.day===day),'cost'),fTotal=sum(rows,'cost');
  const st=s.setup?.fallbacks?.find(x=>x.id===fb.id);
  const a=panel(root,'备用节点 '+fb.id+'（'+fb.provider+(st?.configured?' · 已配置':' · 未配置 URL')+'）');
  a.append(el('p','今日（UTC）：'+fmt(fToday)+' / '+fmt(fb.quotaDaily)),el('p','累计：'+fmt(fTotal)+' / '+fmt(fb.quotaTotal)));bar(a,fToday,fb.quotaDaily);
 }
 const p=panel(root,'主节点按日期 / RPC 方法');table(p,['UTC 日期','方法','请求次数','估算费用'],u.map(r=>[r.day,r.method,r.n,r.cost]));p.append(el('p','本地预扣费用估算，非供应商账单。'));
 if(pu.length){const fp=panel(root,'备用节点按日期 / RPC 方法');table(fp,['节点','UTC 日期','方法','请求次数','估算费用'],pu.map(r=>[r.provider_id,r.day,r.method,r.n,r.cost]))}
}
const identityFields=['mode','max-active','provider','tx-mode','costs','addresses'];
const editableFields=['rpc-url','daily','total','archive','python','drive','drive-root'];
const defaultFbCosts={getSlot:20,getMultipleAccounts:20,getSignaturesForAddress:20,getTransaction:20,getBlock:20};
let fbDraft=[];
function renderFbList(running){
 const box=clear($('fb-list'));
 $('add-fb').disabled=running||busy||fbDraft.length>=32;
 if(!fbDraft.length){box.append(el('div','暂未配置备用 RPC 节点','empty'));return}
 fbDraft.forEach((p,idx)=>{
  const row=el('div',null,'settings-grid');
  const mk=(lbl,type,val,onChange,ph='')=>{
   const l=el('label',lbl),inp=el('input');inp.type=type;inp.value=val??'';inp.placeholder=ph;inp.disabled=running||busy;
   inp.addEventListener('input',()=>{dirty=true;onChange(inp.value)});l.append(inp);return l;
  };
  row.append(
   mk('节点 ID（如 zan-1）','text',p.id,v=>{p.id=v.trim().toLowerCase();p.envVar='SOLANA_RPC_URL_'+p.id.replace(/[^a-z0-9]+/g,'_').toUpperCase()},'zan-1'),
   mk('供应商（zan/helius/chainstack/alchemy）','text',p.provider,v=>{p.provider=v.trim().toLowerCase()},'zan'),
   mk('每日额度（UTC）','number',p.quotaDaily,v=>{p.quotaDaily=Number(v)}),
   mk('累计额度','number',p.quotaTotal,v=>{p.quotaTotal=Number(v)}),
   mk('请求间隔 ms (≥50)','number',p.spacingMs,v=>{p.spacingMs=Number(v)}),
   mk('RPC URL（'+(p.configured?'已配置，留空保留':'未配置，必填 HTTPS')+'）','password',p.url??'',v=>{p.url=v.trim()},'https://…')
  );
  const del=el('button','删除节点','secondary');del.type='button';del.disabled=running||busy;
  del.onclick=()=>{dirty=true;fbDraft.splice(idx,1);renderFbList(running)};
  row.append(del);box.append(row);
 });
}
function settings(s){
 const c=s.config,running=s.locked||s.ownedRunning;
 if(!dirty){
  $('mode').value=c.dynamicPools?'dynamic':'fixed';$('max-active').value=c.maxActive;$('provider').value=c.provider;$('tx-mode').value=c.transactionMode??'standard';$('daily').value=c.quotaDaily;$('total').value=c.quotaTotal;$('costs').value=JSON.stringify(c.costs,null,2);$('archive').checked=c.archiveEnabled;$('python').value=c.archivePython??'python3';$('drive').checked=c.driveSyncEnabled;$('drive-root').value=c.driveRoot??'';$('addresses').value=c.pools.join('\n');
  fbDraft=(c.fallbackProviders??[]).map(p=>({...p,costs:{...(p.costs??defaultFbCosts)},configured:!!s.setup?.fallbacks?.find(x=>x.id===p.id)?.configured,url:''}));
 }
 for(const id of identityFields)$(id).disabled=running||s.hasDb;
 for(const id of editableFields)$(id).disabled=running;
 renderFbList(running);
 $('save').disabled=running||busy;$('rpc-state').textContent=s.setup.rpcConfigured?'已配置 RPC（不显示密钥）':'尚未配置 RPC';
 $('pool-lock').textContent=running?'停止采集后才能修改配置。':s.hasDb?'已存在研究：仅修改 RPC、资源池、预算和存储。':'保存配置后即可启动。';
 const a=panel(clear($('settings-summary')),'当前采集配置');table(a,['配置','值'],Object.entries(c).filter(([k])=>!['pools','costs','fallbackProviders'].includes(k)))
}
const mb=b=>b==null?'—':(b/1048576).toFixed(2)+' MB';
function exportsView(s){
 $('report-time').textContent=s.report?'报告时间：'+date(s.report.createdAt):'尚无报告';
 $('download').classList.toggle('disabled',!s.report);$('download').setAttribute('aria-disabled',String(!s.report));
 const st=s.storage;
 $('storage-summary').textContent=st?'本地数据库 '+mb(st.dbBytes)+' · 本地归档 '+mb(st.archiveBytes)+' · 缓存/日志 '+mb(st.cacheBytes)+' · 可安全清理的已同步归档 '+st.prunableCount+' 份（'+mb(st.prunableBytes)+'）':'尚无存储信息';
 $('sync-now').disabled=busy||!s.config.archiveEnabled;
 $('prune-synced').disabled=busy||!(st?.prunableCount>0);
 $('clean-caches').disabled=busy||!(st?.cacheBytes>0);
 $('reset-study').disabled=busy||!st?.canResetStudy;
 const pl=clear($('prunable-list'));
 if(st?.prunable?.length)table(pl,['Pool','UTC 日期','Revision','本地大小'],st.prunable.map(r=>[short(r.pool),r.day,short(r.revision),mb(r.bytes)]));
 const a=panel(clear($('logs')),'最近100条运行日志');table(a,['时间','池','任务','状态','详情'],(s.live?.logs??[]).map(r=>[date(r.at),short(r.pool),r.lane,r.status,r.detail]));
}
function pools(s){
 const root=clear($('pools')),l=s.live,c=s.config;
 const a=panel(root,'采集池列表');
 a.append(el('p',c.dynamicPools?'分层自动轮换 · 同时最多 '+c.maxActive+' 个池（12h 单次切片）':'固定池模式'));
 const addresses=[...new Set([...c.pools,...(l?.pools??[]).map(x=>x.pool)])];
 table(a,['Pool 地址','状态','Bin 快照','原始交易','最新快照'],addresses.map(pool=>{
  const b=l?.snapshots.find(x=>x.pool===pool),t=l?.transactions.find(x=>x.pool===pool);
  const status=c.dynamicPools?(l?.poolIntervals??[]).some(x=>x.pool===pool&&x.exit_ms==null)?'在采':(l?.pools??[]).some(x=>x.pool===pool)?'已退出':'待启动':(l?.pools??[]).some(x=>x.pool===pool)?'已初始化':'待启动';
  return [pool,status,b?.n,t?.n,date(b?.lastMs)]
 }));
 if(c.dynamicPools&&l?.poolIntervals?.length){
  const iv=panel(root,'切片轮换记录（pool_intervals）');
  table(iv,['序号','Pool','入池原因/分层','入池时间','退池时间','已采时长','退池原因'],[...l.poolIntervals].reverse().map(r=>{
   const durHours=(((r.exit_ms??s.at)-r.entered_ms)/3600000).toFixed(2)+' h';
   return [r.id,short(r.pool),r.enter_reason,date(r.entered_ms),r.exit_ms?date(r.exit_ms):'采集中',durHours,r.exit_reason??'—'];
  }));
 }
}
const pages={overview,pools,settings,quality,quota,exports:exportsView};
function render(s){$('status').textContent=s.heartbeatStale?'心跳过期':s.runtime?.state??(s.ownedRunning?'启动中':'未启动');$('start').disabled=busy||!s.setup?.ready||s.locked||s.ownedRunning;if(!s.ownedRunning&&s.setup?.error)$('notice').textContent='无法启动：'+s.setup.error+'，请打开配置。';else if(s.startError||s.supervisor?.reason&&['RESTART_BACKOFF','RESTART_LIMIT'].includes(s.supervisor.state))$('notice').textContent='采集启动失败：'+(s.startError??s.supervisor.reason);else if(s.lastExit?.code)$('notice').textContent='采集已退出：'+(s.lastExit.reason??s.lastExit.code);$('setup-link').hidden=!!s.setup?.ready;$('stop').disabled=busy||!s.ownedRunning;$('updated').textContent='本地状态更新时间 '+date(s.at)+(s.dbError?' · '+s.dbError:'');pages[tab](s)}
async function refresh(){try{const r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw Error('STATE_FAILED');state=await r.json();if($('notice').textContent==='无法连接本地采集管理服务')$('notice').textContent='';render(state)}catch{$('notice').textContent='无法连接本地采集管理服务'}}
async function action(path,body){if(busy||!state)return;busy=true;render(state);try{const r=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-Collector-Token':state.token},body:JSON.stringify(body)}),v=await r.json();if(!r.ok)throw Error(v.error);$('notice').textContent=v.status??'配置已保存';if(path==='/api/settings'){dirty=false;$('rpc-url').value=''}}catch(e){$('notice').textContent=e.message}finally{busy=false;await refresh()}}
function navigate(next,{push=false}={}){
 tab=Object.hasOwn(titles,next)?next:'overview';
 if(push)history.pushState(null,'',tab==='settings'?'/settings':'/'+(tab==='overview'?'':'#'+tab));
 document.querySelectorAll('nav button').forEach(x=>x.classList.toggle('selected',x.dataset.tab===tab));
 for(const k of Object.keys(titles))$(k).hidden=k!==tab;
 $('heading').textContent=titles[tab];if(state)render(state);
}
const initialTab=()=>location.pathname==='/settings'?'settings':location.hash.slice(1)||'overview';
document.querySelectorAll('nav button').forEach(b=>b.addEventListener('click',()=>navigate(b.dataset.tab,{push:true})));
$('setup-link').addEventListener('click',e=>{e.preventDefault();navigate('settings',{push:true})});
window.addEventListener('popstate',()=>navigate(initialTab()));
navigate(initialTab());
for(const id of [...identityFields,...editableFields])$(id).addEventListener('input',()=>{dirty=true});
$('add-fb').onclick=()=>{
 dirty=true;
 const n=fbDraft.length+1,id='rpc-'+n;
 fbDraft.push({id,provider:'zan',envVar:'SOLANA_RPC_URL_RPC_'+n,quotaDaily:1500000,quotaTotal:22500000,spacingMs:300,costs:{...defaultFbCosts},configured:false,url:''});
 renderFbList(state?.locked||state?.ownedRunning);
};
$('save').onclick=()=>{
 try{
 const fallbackProviders=fbDraft.map(({id,provider,envVar,quotaDaily,quotaTotal,spacingMs,costs})=>({id,provider,envVar:envVar||'SOLANA_RPC_URL_'+id.replace(/[^a-z0-9]+/g,'_').toUpperCase(),quotaDaily:Number(quotaDaily),quotaTotal:Number(quotaTotal),spacingMs:Number(spacingMs),costs:costs??{...defaultFbCosts}}));
 const fallbackUrls=Object.fromEntries(fbDraft.filter(p=>p.url).map(p=>[p.envVar||'SOLANA_RPC_URL_'+p.id.replace(/[^a-z0-9]+/g,'_').toUpperCase(),p.url]));
 const body={rpcUrl:$('rpc-url').value.trim(),quotaDaily:Number($('daily').value),quotaTotal:Number($('total').value),archiveEnabled:$('archive').checked,archivePython:$('python').value,driveSyncEnabled:$('drive').checked,driveRoot:$('drive-root').value.trim(),fallbackProviders,fallbackUrls};
 if(!state.hasDb)Object.assign(body,{dynamicPools:$('mode').value==='dynamic',maxActive:Number($('max-active').value),provider:$('provider').value,transactionMode:$('tx-mode').value,costs:JSON.parse($('costs').value),pools:$('addresses').value.split(/\s+/).filter(Boolean)});
 action('/api/settings',body)
 }catch{$('notice').textContent='RPC 成本 JSON 格式错误'}
};
$('start').onclick=()=>{if(confirm('开始真实只读采集，将消耗已配置的 RPC 额度。确认启动？'))action('/api/start',{confirm:true})};
$('stop').onclick=()=>{if(confirm('停止后台采集服务？关闭网页或 Web 服务本身不会停止采集。'))action('/api/stop',{confirm:true})};
$('sync-now').onclick=()=>{if(confirm('立即导出已结束的 UTC 日并同步到 Google Drive？'))action('/api/sync',{confirm:true})};
$('prune-synced').onclick=()=>{if(confirm('仅删除已在 Google Drive 核验通过 SHA256 的本地 Parquet 副本，保留实时数据库。确认清理？'))action('/api/cleanup',{action:'prune_synced',confirm:true})};
$('clean-caches').onclick=()=>{if(confirm('清理可重建缓存和 supervisor 日志？不影响采集数据。'))action('/api/cleanup',{action:'clean_caches',confirm:true})};
$('reset-study').onclick=()=>{if(confirm('危险操作：永久删除本地测试数据库、报告与归档以重新开始新周期（不影响已同步到 Google Drive 的数据）。确认重置？'))action('/api/cleanup',{action:'reset_study',confirm:true})};
await refresh();setInterval(refresh,10000);
