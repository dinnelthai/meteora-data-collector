"""Read-only SQLite -> immutable daily Parquet revisions. No network."""
import argparse
import datetime as dt
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
from collections import Counter
from cache import load_cache,save_cache,fresh,stamps,now_ms
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

DAY=86400000

def study_root(path):
    path=Path(path).resolve()
    return path.parent if path==Path('data/collector.sqlite').resolve() else path.with_name(path.name+'.study')

IDL="6715f5cf19dffa8651a185ac0dd823218c6a2a75"
RAW64=("amountXRaw","amountYRaw")
RAW128=("priceQ64Raw","liquiditySupplyRaw","feeXPerTokenRaw","feeYPerTokenRaw")
ORDERS=("openOrderAmountRaw","totalProcessingOrderAmountRaw","processedOrderRemainingAmountRaw")
SWAP_RAW=("amountInRaw","amountOutRaw","feeBpsFieldRaw","protocolFeeRaw","hostFeeRaw","legacyFeeRaw","mmFeeRaw","amountLeftRaw","limitOrderFeeRaw")
LP_RAW=("amountXRaw","amountYRaw","withdrawXRaw","withdrawYRaw","addXRaw","addYRaw","feeXRaw","feeYRaw")
def schema(strings,ints=(),bools=()):
    return pa.schema([(x,pa.string()) for x in strings]+[(x,pa.int64()) for x in ints]+[(x,pa.bool_()) for x in bools])
BASE=("pool","day","source_sha256")
SCHEMAS={
 "bin_snapshots":schema(BASE+("idlBlob","mintX","mintY","arrayAddress")+RAW64+RAW128+ORDERS,("slot","observedAtMs","decimalsX","decimalsY","activeId","binStep","arrayIndex","arrayVersion","binId")),
 "pool_snapshots":schema(BASE+("idlBlob","mintX","mintY","feeStateJson","decoded_sha256"),("slot","observedAtMs","decimalsX","decimalsY","activeId","binStep","expectedArrays","decodedArrays")),
 "swaps":schema(BASE+("id","signature","event","direction","source","idlBlob","feeToken","orderSource","decodeStatus")+SWAP_RAW,("slot","txIndex","eventIndex","blockTime","outerIndex","innerIndex","startBinId","endBinId"),("feeOnInput",)),
 "liquidity_events":schema(BASE+("id","signature","event","position","source","idlBlob","orderSource","decodeStatus")+LP_RAW,("slot","txIndex","eventIndex","blockTime","outerIndex","innerIndex","activeBinId","oldMinId","oldMaxId","newMinId","newMaxId")),
 "transactions":schema(BASE+("signature","decodeStatus","gapsJson"),("slot","blockTime","txIndex","swapCount","liquidityCount")),
 "indexed":schema(BASE+("payloadJson",),("observedAtMs",))
}
def require(ok,reason):
    if not ok: raise ValueError(reason)
def sha(b):return hashlib.sha256(b).hexdigest()
def file_sha(p):
    h=hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda:f.read(1024*1024),b""):h.update(b)
    return h.hexdigest()
def unpack(b,h=None):
    if h is not None:require(sha(b)==h,"SOURCE_HASH")
    return json.loads(gzip.decompress(b))
def unsigned(v,bits,optional=False):
    if v is None and optional:return None
    require(isinstance(v,str) and v.isascii() and v.isdigit() and len(v)<=39 and int(v)<2**bits,"RAW_INTEGER")
    return v
def day_ms(day):
    return int(dt.datetime.combine(dt.date.fromisoformat(day),dt.time(),dt.timezone.utc).timestamp()*1000)
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True)
class Writer:
    def __init__(self,root):
        self.root=root;self.buffers={k:[] for k in SCHEMAS};self.writers={};self.counts=Counter()
    def add(self,k,row):
        self.buffers[k].append(row);self.counts[k]+=1
        if len(self.buffers[k])>=4096:self.flush(k)
    def flush(self,k):
        b=self.buffers[k]
        if not b:return
        if k not in self.writers:self.writers[k]=pq.ParquetWriter(self.root/(k+".parquet"),SCHEMAS[k],compression="zstd")
        self.writers[k].write_table(pa.Table.from_pylist(b,schema=SCHEMAS[k]))
        b.clear()
    def close(self):
        for k in SCHEMAS:
            self.flush(k)
            if k not in self.writers:self.writers[k]=pq.ParquetWriter(self.root/(k+".parquet"),SCHEMAS[k],compression="zstd")
            self.writers[k].close()
def state(db,pool,lo,hi):
    p=db.execute("SELECT anchor,watermark FROM pool_state WHERE pool=?",(pool,)).fetchone()
    require(p is not None,"POOL_NOT_INITIALIZED")
    bounds=(pool,lo,hi)
    q=lambda sql,args:dict(db.execute(sql,args).fetchone())
    return {"anchor":p["anchor"],"watermark":p["watermark"],
      "snapshots":q("SELECT count(*) n,max(slot) maxSlot FROM snapshots WHERE pool=? AND observed_ms>=? AND observed_ms<?",bounds),
      "indexed":q("SELECT count(*) n,max(observed_ms) maxMs FROM indexed WHERE pool=? AND observed_ms>=? AND observed_ms<?",bounds),
      "transactions":q("SELECT count(*) n,max(t.slot) maxSlot,count(d.signature) decoded FROM transactions t LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature WHERE t.pool=? AND t.block_time>=? AND t.block_time<? AND t.slot>? AND t.slot<=?",(pool,lo//1000,(hi+999)//1000,p["anchor"],p["watermark"])),
      "nullBlockTime":db.execute("SELECT count(*) FROM transactions WHERE pool=? AND block_time IS NULL AND slot>? AND slot<=?",(pool,p["anchor"],p["watermark"])).fetchone()[0]}
FINGERPRINT_VERSION=3

def dynamic_partitions(db,start,end):
    result=set()
    for r in db.execute('SELECT pool,entered_ms,exit_ms FROM pool_intervals'):
        lo=max(start,r[1]);hi=min(end,r[2] if r[2] is not None else end)
        if hi<=lo:continue
        for day in range(lo//DAY,(hi-1)//DAY+1):
            result.add((r[0],dt.datetime.fromtimestamp(day*DAY/1000,dt.timezone.utc).date().isoformat()))
    for r in db.execute("SELECT DISTINCT t.pool,date(t.block_time,'unixepoch') FROM transactions t JOIN pool_state p ON p.pool=t.pool WHERE t.slot>p.anchor AND t.slot<=p.watermark AND t.block_time>=? AND t.block_time<?",(start//DAY*86400,(end+999)//1000)):
        if r[1]:result.add((r[0],r[1]))
    return result
def source_fingerprint(db,pool,day,lo,hi,s):
    """Hash selected source contents and export schema inside the same read transaction."""
    h=hashlib.sha256()
    def feed(v):
        b=canonical(v).encode("utf-8");h.update(len(b).to_bytes(8,"big"));h.update(b)
    def blob(b,expected=None):
        if b is None:
            require(expected is None,"SOURCE_HASH");return None
        digest=sha(b)
        if expected is not None:require(digest==expected,"SOURCE_HASH")
        return digest
    feed({"fingerprintVersion":FINGERPRINT_VERSION,"schemaVersion":1,"idlBlob":IDL,
          "schemas":{k:sha(v.serialize().to_pybytes()) for k,v in SCHEMAS.items()},
          "pool":pool,"day":day,"fromMs":lo,"untilMs":hi,"sourceState":{k:v for k,v in s.items() if k!="watermark"}})
    feed("snapshots")
    for r in db.execute("SELECT slot,observed_ms,expected,decoded,raw,decoded_json,sha FROM snapshots WHERE pool=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms,slot",(pool,lo,hi)):
        feed([r["slot"],r["observed_ms"],r["expected"],r["decoded"],blob(r["raw"],r["sha"]),blob(r["decoded_json"])])
    feed("transactions")
    sql="""SELECT t.signature,t.slot,t.block_time,t.raw,t.sha,d.status,d.tx_index,d.swap_count,d.liquidity_count,d.gaps,d.raw_sha,d.report
      FROM transactions t LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature
      WHERE t.pool=? AND t.block_time>=? AND t.block_time<? AND t.slot>? AND t.slot<=? ORDER BY t.slot,t.signature"""
    for r in db.execute(sql,(pool,lo//1000,(hi+999)//1000,s["anchor"],s["watermark"])):
        feed([r["signature"],r["slot"],r["block_time"],blob(r["raw"],r["sha"]),r["status"],r["tx_index"],r["swap_count"],r["liquidity_count"],r["gaps"],r["raw_sha"],blob(r["report"])])
    feed("indexed")
    for r in db.execute("SELECT observed_ms,raw,sha FROM indexed WHERE pool=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms",(pool,lo,hi)):
        feed([r["observed_ms"],blob(r["raw"],r["sha"])])
    return h.hexdigest()
def archive_token(db,pool,day,lo,hi,s):
    # Counts/max/decoded and nullBlockTime account for watermark advancement; generations
    # catch equal-count changes. A watermark regression invalidates separately.
    generation=db.execute("SELECT generation FROM archive_generations WHERE pool=? AND day=?",(pool,day)).fetchone()
    null_generation=db.execute("SELECT generation FROM archive_generations WHERE pool=? AND day='*'",(pool,)).fetchone()
    return {"version":FINGERPRINT_VERSION,"fromMs":lo,"untilMs":hi,
            "generation":generation[0] if generation else 0,"nullGeneration":null_generation[0] if null_generation else 0,
            "state":{k:v for k,v in s.items() if k!="watermark"}}

def export_day(db,root,pool,day,min_free=0,final_end=None,cache=None,pruned=None):
    lo=day_ms(day);hi=lo+DAY
    if final_end is not None:
        require(lo<final_end,"DAY_OUTSIDE_STUDY")
        hi=min(hi,final_end)
    require(hi<=int(dt.datetime.now(dt.timezone.utc).timestamp()*1000),"UTC_DAY_NOT_CLOSED")
    require(pool.isascii() and pool.isalnum() and 32<=len(pool)<=44,"POOL_PATH")
    target=root/pool/day;target.mkdir(parents=True,exist_ok=True)
    db.execute("BEGIN")
    stage=None
    try:
        s=state(db,pool,lo,hi)
        token=archive_token(db,pool,day,lo,hi,s) if cache is not None else None
        key=pool+"/"+day;names=["manifest.json"]+[k+".parquet" for k in SCHEMAS]
        prior=cache.get(key,{}) if cache is not None else {}
        if not isinstance(prior,dict):prior={}
        revision=prior.get("revision","")
        if (cache is not None and fresh(prior) and prior.get("token")==token
            and isinstance(prior.get("watermark"),int) and prior["watermark"]<=s["watermark"]
            and isinstance(revision,str) and __import__("re").fullmatch(r"revision-[a-f0-9]{64}",revision)):
            current=stamps(target/revision,names)
            if current is not None and prior.get("stamps")==current:
                return {"status":"UNCHANGED","pool":pool,"day":day,"revision":revision,"verification":"CACHED_METADATA"}
        def remember(name):
            if cache is not None:
                current=stamps(target/name,names)
                if current is not None:cache[key]={"token":token,"watermark":s["watermark"],"revision":name,"verifiedMs":now_ms(),"stamps":current}
        # Watermark progress alone must not generate another copy of unchanged daily data.
        fingerprint=source_fingerprint(db,pool,day,lo,hi,s)
        rev_name="revision-"+fingerprint
        if pruned and f"{pool}/{day}/{rev_name}" in pruned:
            return {"status":"UNCHANGED","pool":pool,"day":day,"revision":rev_name,"verification":"PRUNED_IN_DRIVE"}
        for existing in target.glob("revision-*"):
            manifest=existing/"manifest.json"
            if not manifest.is_file():continue
            m=json.loads(manifest.read_text())
            if m.get("fingerprint")==fingerprint:
                require(existing.name=="revision-"+fingerprint and m.get("fingerprintVersion")==FINGERPRINT_VERSION and m.get("pool")==pool and m.get("day")==day,"EXISTING_ARCHIVE_SCOPE")
                require(len(m["files"])==len(SCHEMAS) and {x["kind"] for x in m["files"]}==set(SCHEMAS),"EXISTING_ARCHIVE_SCHEMA")
                require(all(x["path"]==x["kind"]+".parquet" and (existing/x["path"]).is_file() and file_sha(existing/x["path"])==x["sha256"] for x in m["files"]),"EXISTING_ARCHIVE_HASH")
                remember(existing.name)
                return {"status":"UNCHANGED","pool":pool,"day":day,"revision":existing.name,"verification":"FULL_HASH"}
        require(shutil.disk_usage(target).free>=min_free,"DISK_LOW")
        stage=Path(tempfile.mkdtemp(prefix=".stage-",dir=target));w=Writer(stage);quality=Counter()
        for r in db.execute("SELECT * FROM snapshots WHERE pool=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms,slot",(pool,lo,hi)):
            raw=unpack(r["raw"],r["sha"]);x=unpack(r["decoded_json"])
            require(x["pool"]==pool and x["slot"]==r["slot"]==raw["result"]["context"]["slot"] and x["idlBlob"]==IDL and raw["addresses"][0]==pool,"SNAPSHOT_IDENTITY")
            require(x["expected"]==x["decoded"]==r["expected"]==r["decoded"]==len(x["arrays"]),"ARRAY_COVERAGE")
            base={k:x[k] for k in ("slot","idlBlob","mintX","mintY","decimalsX","decimalsY","activeId","binStep")}
            base.update(pool=pool,day=day,source_sha256=r["sha"],observedAtMs=r["observed_ms"])
            fee=x.get("feeState")
            if fee is None:quality["snapshotMissingFeeState"]+=1
            w.add("pool_snapshots",dict(base,feeStateJson=canonical(fee) if fee is not None else None,decoded_sha256=sha(r["decoded_json"]),expectedArrays=x["expected"],decodedArrays=x["decoded"]))
            ids=set()
            for a in x["arrays"]:
                require(a["version"] in (2,3) and len(a["bins"])==70,"BIN_LAYOUT")
                for i,b in enumerate(a["bins"]):
                    bid=b["binId"];require(bid==a["index"]*70+i and bid not in ids,"BIN_ID");ids.add(bid)
                    row=dict(base,arrayAddress=a["address"],arrayIndex=a["index"],arrayVersion=a["version"],binId=bid)
                    row.update({k:unsigned(b[k],64) for k in RAW64});row.update({k:unsigned(b[k],128) for k in RAW128})
                    row.update({k:unsigned(b.get(k),64,a["version"]==2) for k in ORDERS})
                    require(a["version"]!=2 or all(row[k] is None for k in ORDERS),"V2_ORDER_FIELDS")
                    w.add("bin_snapshots",row)
            if x["activeId"] not in ids:quality["activeBinMissing"]+=1
        query="""SELECT t.*,d.status,d.tx_index,d.swap_count,d.liquidity_count,d.gaps,d.raw_sha,d.report
          FROM transactions t LEFT JOIN decoded_transactions d ON d.pool=t.pool AND d.signature=t.signature
          WHERE t.pool=? AND t.block_time>=? AND t.block_time<? AND t.slot>? AND t.slot<=? ORDER BY t.slot,t.signature"""
        for r in db.execute(query,(pool,lo//1000,(hi+999)//1000,s["anchor"],s["watermark"])):
            tx=unpack(r["raw"],r["sha"]);require(tx["slot"]==r["slot"] and tx["transaction"]["signatures"][0]==r["signature"] and tx["blockTime"]==r["block_time"],"TX_IDENTITY")
            status=r["status"] or "PENDING"
            quality["tx_"+status]+=1
            base=dict(pool=pool,day=day,source_sha256=r["sha"],signature=r["signature"],slot=r["slot"],blockTime=r["block_time"],decodeStatus=status,txIndex=r["tx_index"])
            w.add("transactions",dict(base,swapCount=r["swap_count"],liquidityCount=r["liquidity_count"],gapsJson=r["gaps"]))
            if not r["report"]:continue
            require(r["raw_sha"]==r["sha"],"DECODE_SOURCE_HASH")
            d=unpack(r["report"])
            require(d["pool"]==pool and d["signature"]==r["signature"] and d["slot"]==r["slot"] and d["status"]==status,"DECODE_IDENTITY")
            require(sum(e["kind"]=="swap" for e in d["events"])==r["swap_count"] and sum(e["kind"]=="liquidity" for e in d["events"])==r["liquidity_count"],"EVENT_COUNTS")
            for e in d["events"]:
                require(e["pool"]==pool and e["signature"]==r["signature"] and e["slot"]==r["slot"] and e["blockTime"]==r["block_time"] and e["txIndex"]==r["tx_index"],"EVENT_IDENTITY")
                k="swaps" if e["kind"]=="swap" else "liquidity_events"
                row=dict(e,**base)
                for field in (SWAP_RAW if k=="swaps" else LP_RAW):row[field]=unsigned(e.get(field),128 if field=="feeBpsFieldRaw" else 64,True)
                w.add(k,row)
        for r in db.execute("SELECT * FROM indexed WHERE pool=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms",(pool,lo,hi)):
            x=unpack(r["raw"],r["sha"]);require(x["address"]==pool,"INDEX_IDENTITY")
            w.add("indexed",dict(pool=pool,day=day,source_sha256=r["sha"],observedAtMs=r["observed_ms"],payloadJson=canonical(x)))
        w.close()
        files=[]
        for k in SCHEMAS:
            path=stage/(k+".parquet");pf=pq.ParquetFile(path)
            require(pf.metadata.num_rows==w.counts[k] and pf.schema_arrow.equals(SCHEMAS[k]),"PARQUET_VERIFY")
            files.append(dict(path=path.name,kind=k,rows=w.counts[k],bytes=path.stat().st_size,sha256=file_sha(path)))
        m=dict(schemaVersion=1,kind="FORWARD_DAILY_OBSERVATIONS",pool=pool,day=day,createdAt=dt.datetime.now(dt.timezone.utc).isoformat(),fingerprint=fingerprint,fingerprintVersion=FINGERPRINT_VERSION,fromMs=lo,untilMs=hi,partialUtcDay=hi<lo+DAY,sourceState=s,quality=dict(quality),files=files,snapshotClock="LOCAL_RECEIPT_UTC",transactionClock="CHAIN_BLOCK_TIME_UTC",historyComplete=False,exactReplayReady=False,statisticalSufficiency="NOT_ASSESSED",rawEvidenceRetainedInSQLite=True)
        (stage/"manifest.json").write_text(json.dumps(m,indent=2)+"\n")
        name="revision-"+fingerprint
        require(not (target/name).exists(),"REVISION_CONFLICT")
        os.rename(stage,target/name);stage=None
        remember(name)
        return {"status":"EXPORTED","pool":pool,"day":day,"revision":name,"counts":dict(w.counts),"verification":"FULL_HASH"}
    finally:
        db.rollback()
        if stage:shutil.rmtree(stage,ignore_errors=True)
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--config",default="config.json");p.add_argument("--day");p.add_argument("--output");p.add_argument("--final",action="store_true");p.add_argument("--incremental",action="store_true")
    a=p.parse_args();c=json.loads(Path(a.config).read_text());path=Path(c["db"]).resolve()
    root=Path(a.output) if a.output else study_root(path)/"archive"
    db=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10);db.row_factory=sqlite3.Row
    try:
        start=db.execute("SELECT v FROM meta WHERE k='startedMs'").fetchone()
        require(start is not None,"STUDY_NOT_STARTED")
        first=dt.datetime.fromtimestamp(int(start[0])/1000,dt.timezone.utc).date()
        now=dt.datetime.now(dt.timezone.utc);today=now.date()
        end=db.execute("SELECT v FROM meta WHERE k='endsMs'").fetchone()
        require(end is not None,"STUDY_END_MISSING")
        end_ms=int(end[0]);require(int(start[0])<end_ms<=int(start[0])+30*DAY,"STUDY_RANGE")
        last=dt.datetime.fromtimestamp((end_ms-1)/1000,dt.timezone.utc).date()
        if a.final:require(int(now.timestamp()*1000)>=end_ms,"STUDY_NOT_ENDED")
        eligible=lambda d:first<=d<=last and (a.final or day_ms(d.isoformat())+DAY<=min(end_ms,int(now.timestamp()*1000)))
        days=[dt.date.fromisoformat(a.day)] if a.day else [first+dt.timedelta(days=i) for i in range((last-first).days+1) if eligible(first+dt.timedelta(days=i))]
        cache=None;scope=None;cache_path=path.with_name(path.name+".archive-cache.json")
        if a.incremental and not a.final and not a.output and not a.day:
            epoch=db.execute("SELECT v FROM meta WHERE k='archiveTrackingEpoch'").fetchone()
            triggers=db.execute("SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name LIKE 'archive_track_%'").fetchone()[0]
            if epoch and triggers==12:
                s=path.stat()
                scope={"epoch":epoch[0],"device":s.st_dev,"inode":s.st_ino,"startedMs":int(start[0]),
                       "endsMs":end_ms,"root":str(root.resolve()),"fingerprintVersion":FINGERPRINT_VERSION,
                       "schemas":{k:sha(v.serialize().to_pybytes()) for k,v in SCHEMAS.items()}}
                cache=load_cache(cache_path,scope)
        dynamic=db.execute("SELECT v FROM meta WHERE k='dynamicPools'").fetchone()
        require(bool(dynamic)==bool(c.get('dynamicPools',False)),'DYNAMIC_SCOPE')
        partitions=dynamic_partitions(db,int(start[0]),min(end_ms,int(now.timestamp()*1000))) if dynamic else None
        pruned_path=path.with_name(path.name+".pruned-archives.json")
        pruned=set()
        if not a.output and pruned_path.is_file():
            try:pruned=set(json.loads(pruned_path.read_text()).get("pruned",[]))
            except Exception:pruned=set()
        results=[]
        for d in days:
            require(eligible(d),"DAY_OUTSIDE_STUDY")
            pools=sorted(p for p,day in partitions if day==d.isoformat()) if dynamic else c["pools"]
            for pool in pools:
                if db.execute("SELECT 1 FROM pool_state WHERE pool=?",(pool,)).fetchone():
                    results.append(export_day(db,root,pool,d.isoformat(),c.get("minFreeBytes",2*1024**3),end_ms if a.final else None,cache,pruned))
        if cache is not None:save_cache(cache_path,scope,cache)
        print(json.dumps({"status":"OK","final":a.final,"endsMs":end_ms,"results":results,"cachedPartitions":sum(r["verification"]=="CACHED_METADATA" for r in results)}))
    finally:db.close()
if __name__=="__main__":main()
