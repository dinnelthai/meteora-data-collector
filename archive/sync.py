"""Copy approved immutable research revisions to an existing mounted Drive folder."""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
try:import fcntl
except ImportError:fcntl=None
try:import msvcrt
except ImportError:msvcrt=None
from contextlib import contextmanager
from uuid import uuid4
from pathlib import Path
import pyarrow.parquet as pq
from export import SCHEMAS, file_sha, require, canonical, day_ms, DAY, sha, study_root
from cache import load_cache,save_cache,fresh,stamps,now_ms

POOL=re.compile(r"[1-9A-HJ-NP-Za-km-z]{32,44}")
HEX=re.compile(r"[a-f0-9]{64}")
def folder(p):
    require(p.is_dir() and not p.is_symlink(),"FOLDER_REQUIRED")
    return p
def safe_file(p):
    require(p.is_file() and not p.is_symlink(),"FILE_REQUIRED")
    return p
def manifest(rev,pool,day,anchor=None):
    folder(rev);p=safe_file(rev/"manifest.json");m=json.loads(p.read_text())
    require(m.get("schemaVersion")==1 and m.get("kind")=="FORWARD_DAILY_OBSERVATIONS","MANIFEST_SCHEMA")
    require(m.get("pool")==pool and m.get("day")==day and POOL.fullmatch(pool),"MANIFEST_SCOPE")
    require(dt.date.fromisoformat(day).isoformat()==day,"DAY_SCOPE")
    fp=m.get("fingerprint","")
    require(HEX.fullmatch(fp) and rev.name=="revision-"+fp,"REVISION_SCOPE")
    require(m.get("historyComplete") is False and m.get("exactReplayReady") is False,"FALSE_COMPLETENESS")
    if anchor is not None:require(m["sourceState"]["anchor"]==anchor,"ANCHOR_MISMATCH")
    files=m["files"]
    require(len(files)==len(SCHEMAS) and {x["kind"] for x in files}==set(SCHEMAS),"TABLE_SET")
    for x in files:
        k=x["kind"];require(x["path"]==k+".parquet" and HEX.fullmatch(x["sha256"]),"FILE_SCOPE")
        q=safe_file(rev/x["path"])
        require(q.stat().st_size==x["bytes"] and file_sha(q)==x["sha256"],"FILE_HASH")
        pf=pq.ParquetFile(q)
        require(pf.metadata.num_rows==x["rows"] and pf.schema_arrow.equals(SCHEMAS[k]),"TABLE_SCHEMA")
    return m
def child_dir(parent,name):
    folder(parent)
    p=parent/name
    p.mkdir(exist_ok=True)
    return folder(p)
@contextmanager
def study_lock(dbpath):
    """Serialize local manual/automatic sync; OS releases lock on crash."""
    path=dbpath.with_name(dbpath.name+".drive-sync.lock")
    with path.open("a+b") as lock:
        if fcntl is not None:
            try:fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:raise ValueError("DRIVE_SYNC_BUSY")
            try:yield
            finally:fcntl.flock(lock.fileno(),fcntl.LOCK_UN)
        elif msvcrt is not None:
            lock.seek(0,os.SEEK_END)
            if lock.tell()==0:lock.write(b"\0");lock.flush()
            lock.seek(0)
            try:msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
            except OSError:raise ValueError("DRIVE_SYNC_BUSY")
            try:yield
            finally:
                lock.seek(0)
                msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
        else:
            yield

def copy_verified(src,dst,digest,recover=False):
    """Only repair uncommitted revision files. Publish a verified temp by rename."""
    if dst.exists() or dst.is_symlink():
        if file_sha(safe_file(dst))==digest:return False
        require(recover,"DESTINATION_CONFLICT")
        # Preserve the bad copy outside the canonical table names.
        q=child_dir(dst.parent,".quarantine")
        os.rename(dst,q/(dst.name+"."+uuid4().hex+".bad"))
    tmp=dst.parent/("."+dst.name+".copying")
    if tmp.exists() or tmp.is_symlink():
        safe_file(tmp)
        if file_sha(tmp)!=digest:tmp.unlink()
    try:
        if not tmp.exists():
            with src.open("rb") as inp,tmp.open("xb") as out:
                shutil.copyfileobj(inp,out)
                out.flush();os.fsync(out.fileno())
        require(file_sha(tmp)==digest,"COPY_HASH")
        # Single writer per study; never overwrite a published file.
        require(not dst.exists() and not dst.is_symlink(),"DESTINATION_CONFLICT")
        os.rename(tmp,dst)
        require(file_sha(dst)==digest,"DESTINATION_HASH")
        return True
    finally:
        # A killed process can leave a temp; next run verifies or rewrites it.
        if tmp.exists() and not tmp.is_symlink():tmp.unlink()

def sync_revision(src,dest,pool,day,anchor,published=False):
    m=manifest(src,pool,day,anchor)
    rev=child_dir(child_dir(child_dir(dest,pool),day),src.name)
    if (rev/"manifest.json").exists() or published:
        manifest(rev,pool,day,anchor)
        require(file_sha(rev/"manifest.json")==file_sha(src/"manifest.json"),"MANIFEST_CONFLICT")
        return "UNCHANGED"
    for x in m["files"]:copy_verified(src/x["path"],rev/x["path"],x["sha256"],recover=True)
    # Publish manifest only after all six tables are present and verified.
    copy_verified(src/"manifest.json",rev/"manifest.json",file_sha(src/"manifest.json"))
    manifest(rev,pool,day,anchor)
    return "COPIED_LOCAL"
def publish_catalog(study_dir,name,ms,pools,entries,intervals=None):
    """Catalog contains only revisions verified during this synchronization."""
    entries=sorted(entries,key=lambda x:(x["pool"],x["day"],x["revision"]))
    keys={(e["pool"],e["day"],e["revision"]) for e in entries}
    require(len(keys)==len(entries),"CATALOG_DUPLICATE")
    data={"schemaVersion":1,"kind":"FORWARD_DATASET_CATALOG","study":name,"startedMs":ms,
          "pools":[{"pool":p,"anchorExclusive":a} for p,a in sorted(pools.items())],
          "generatedAt":dt.datetime.now(dt.timezone.utc).isoformat(),"revisions":entries,
          "historyComplete":False,"exactReplayReady":False,"cloudUploadVerified":False}
    if intervals is not None:data.update(dynamicPools=True,poolIntervals=intervals)
    path=study_dir/"catalog.json"
    if path.exists() or path.is_symlink():
        old=json.loads(safe_file(path).read_text())
        require(old.get("kind")==data["kind"] and old.get("study")==name,"CATALOG_SCOPE")
        if intervals is not None:
            require(old.get("dynamicPools") is True and all(pools.get(x["pool"])==x["anchorExclusive"] for x in old["pools"]),"CATALOG_SCOPE")
        else:require(old.get("pools")==data["pools"],"CATALOG_SCOPE")
        old_keys={(e["pool"],e["day"],e["revision"]) for e in old["revisions"]}
        require(old_keys<=keys,"CATALOG_PREVIOUS_REVISION_MISSING")
        old_stable={k:v for k,v in old.items() if k!="generatedAt"}
        if old_stable=={k:v for k,v in data.items() if k!="generatedAt"}:return old
    fd,tmp=tempfile.mkstemp(prefix=".catalog-",dir=study_dir)
    try:
        with os.fdopen(fd,"w",encoding="utf8") as out:
            json.dump(data,out,indent=2);out.write("\n");out.flush();os.fsync(out.fileno())
        os.replace(tmp,path)
    finally:Path(tmp).unlink(missing_ok=True)
    return data

def catalog_entry(rev,pool,day,anchor):
    m=manifest(rev,pool,day,anchor)
    return {"pool":pool,"day":day,"revision":rev.name,
            "manifest":f"{pool}/{day}/{rev.name}/manifest.json",
            "manifestSha256":file_sha(rev/"manifest.json"),
            "sourceState":m["sourceState"],"quality":m.get("quality",{}),
            "files":m["files"],"rowsByTable":{x["kind"]:x["rows"] for x in m["files"]}}

def study(db):
    db.row_factory=sqlite3.Row
    start=db.execute("SELECT v FROM meta WHERE k='startedMs'").fetchone()
    require(start is not None,"STUDY_NOT_STARTED")
    pools={r["pool"]:r["anchor"] for r in db.execute("SELECT pool,anchor FROM pool_state ORDER BY pool")}
    dynamic=db.execute("SELECT v FROM meta WHERE k='dynamicPools'").fetchone()
    require((pools or dynamic) and all(POOL.fullmatch(p) for p in pools),"STUDY_POOLS")
    ms=int(start[0])
    if dynamic:
        epoch=db.execute("SELECT v FROM meta WHERE k='archiveTrackingEpoch'").fetchone();require(epoch,"STUDY_EPOCH")
        identity={"dynamicEpoch":epoch[0]}
    else:identity=pools
    name="study-"+str(ms)+"-"+hashlib.sha256(canonical(identity).encode()).hexdigest()[:16]
    return ms,pools,name
def run(c,final=False,incremental=False):
    require(c.get("driveSyncEnabled") is True,"DRIVE_SYNC_NOT_ENABLED")
    dest=Path(c["driveRoot"]).expanduser()
    require(dest.is_absolute(),"DRIVE_ROOT_ABSOLUTE")
    folder(dest)
    require(safe_file(dest/".meteora-collector-sync").read_text().strip()=="ALLOW_PARQUET_ONLY","DRIVE_OPT_IN_REQUIRED")
    dbpath=Path(c["db"]).resolve()
    src=study_root(dbpath)/"archive"
    require(not dest.resolve().is_relative_to(dbpath.parent.resolve()) and not dbpath.parent.resolve().is_relative_to(dest.resolve()),"DRIVE_SOURCE_OVERLAP")
    with study_lock(dbpath):return sync_study(c,dbpath,src,dest,final,incremental and not final)
def sync_study(c,dbpath,src,dest,final=False,incremental=False):
    db=sqlite3.connect(dbpath.as_uri()+"?mode=ro",uri=True)
    try:
        db.execute('BEGIN')
        ms,pools,name=study(db)
        dynamic=db.execute("SELECT v FROM meta WHERE k='dynamicPools'").fetchone()
        intervals=[dict(r) for r in db.execute('SELECT id,pool,entered_ms,anchor,exit_ms,exit_watermark,enter_reason,exit_reason FROM pool_intervals ORDER BY id')] if dynamic else None
        end=db.execute("SELECT v FROM meta WHERE k='endsMs'").fetchone()
        end_ms=int(end[0]) if end else None
        if final:require(end_ms is not None and ms<end_ms<=int(dt.datetime.now(dt.timezone.utc).timestamp()*1000),'STUDY_NOT_ENDED')
    finally:db.close()
    require(bool(dynamic)==bool(c.get("dynamicPools",False)),"DYNAMIC_SCOPE")
    if not dynamic:require(set(pools)==set(c["pools"]),"POOL_SCOPE_MISMATCH")
    study_dir=child_dir(child_dir(dest,'datasets'),name)
    entries=[]
    published=set();old_entries={}
    cache_path=dbpath.with_name(dbpath.name+".sync-cache.json")
    scope={"study":name,"src":str(src.resolve()),"dest":str(dest.resolve()),"schemas":{k:sha(v.serialize().to_pybytes()) for k,v in SCHEMAS.items()}}
    cache=load_cache(cache_path,scope) if incremental else {}
    next_cache={};cached_count=0
    names=["manifest.json"]+[k+".parquet" for k in SCHEMAS]
    catalog_path=study_dir/"catalog.json"
    if catalog_path.exists() or catalog_path.is_symlink():
        old=json.loads(safe_file(catalog_path).read_text())
        require(old.get("study")==name and old.get("kind")=="FORWARD_DATASET_CATALOG","CATALOG_SCOPE")
        published={(x["pool"],x["day"],x["revision"]) for x in old["revisions"]}
        old_entries={(x["pool"],x["day"],x["revision"]):x for x in old["revisions"]}
    pruned_path=dbpath.with_name(dbpath.name+".pruned-archives.json")
    pruned_keys=set()
    if pruned_path.is_file():
        try:pruned_keys=set(json.loads(pruned_path.read_text()).get("pruned",[]))
        except Exception:pruned_keys=set()
    first=dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).date()
    counts={"COPIED_LOCAL":0,"UNCHANGED":0}
    seen_keys=set()
    if src.exists():
        folder(src)
        for pool,anchor in pools.items():
            root=src/pool
            if not root.exists():continue
            folder(root)
            for day in sorted(root.iterdir()):
                if not re.fullmatch(r"\d{4}-\d{2}-\d{2}",day.name):continue
                date=dt.date.fromisoformat(day.name)
                if date<first or (end_ms is not None and day_ms(day.name)>=end_ms):continue
                today=dt.datetime.now(dt.timezone.utc).date()
                if date>today:continue
                if date==today and not final and (end_ms is None or end_ms>int(dt.datetime.now(dt.timezone.utc).timestamp()*1000)):continue
                folder(day)
                for rev in sorted(day.glob("revision-*")):
                    if not (rev/"manifest.json").exists():continue
                    if date==today and not final and (pool,day.name,rev.name) not in published:continue
                    if date==today or (end_ms is not None and day_ms(day.name)+DAY>end_ms):
                        m=manifest(rev,pool,day.name,anchor)
                        if not (m.get("fromMs")==day_ms(day.name) and m.get("untilMs")==end_ms and m.get("partialUtcDay") is True):
                            require((pool,day.name,rev.name) not in published,"PUBLISHED_OUTSIDE_STUDY")
                            continue
                    key=(pool,day.name,rev.name);cache_key="/".join(key)
                    seen_keys.add(key)
                    dst=study_dir/pool/day.name/rev.name
                    prior=cache.get(cache_key,{})
                    if not isinstance(prior,dict):prior={}
                    src_stamp=stamps(rev,names) if incremental else None
                    dst_stamp=stamps(dst,names) if incremental else None
                    if incremental and key in published and fresh(prior) and src_stamp is not None and dst_stamp is not None and prior.get("source")==src_stamp and prior.get("dest")==dst_stamp and prior.get("entry")==old_entries[key]:
                        entries.append(old_entries[key]);next_cache[cache_key]=prior
                        counts["UNCHANGED"]+=1;cached_count+=1;continue
                    result=sync_revision(rev,study_dir,pool,day.name,anchor,key in published)
                    counts[result]+=1
                    entry=catalog_entry(dst,pool,day.name,anchor);entries.append(entry)
                    if incremental:
                        src_stamp=stamps(rev,names);dst_stamp=stamps(dst,names)
                        if src_stamp is not None and dst_stamp is not None:
                            next_cache[cache_key]={"verifiedMs":now_ms(),"source":src_stamp,"dest":dst_stamp,"entry":entry}
    for key in sorted(published - seen_keys):
        if "/".join(key) not in pruned_keys:continue
        pool,day_str,rev_name=key
        dst=study_dir/pool/day_str/rev_name
        entry=catalog_entry(dst,pool,day_str,pools.get(pool))
        entries.append(entry);counts["UNCHANGED"]+=1
    catalog=publish_catalog(study_dir,name,ms,pools,entries,intervals)
    if incremental:save_cache(cache_path,scope,next_cache)
    return {"status":"LOCAL_COPY_VERIFIED" if not cached_count else "LOCAL_COPY_CACHED","study":name,"revisions":counts,"cachedRevisions":cached_count,"fullHashAudit":cached_count==0,
            "catalog":f"datasets/{name}/catalog.json","catalogRevisions":len(catalog["revisions"]),
            "verifiedRevisions":[{k:e[k] for k in ("pool","day","revision","manifestSha256")} for e in entries] if final else [],
            "cloudUploadVerified":False}
def main():
    p=argparse.ArgumentParser();p.add_argument("--config",default="config.json");p.add_argument("--final",action="store_true");p.add_argument("--incremental",action="store_true");a=p.parse_args()
    try:print(json.dumps(run(json.loads(Path(a.config).read_text()),a.final,a.incremental)))
    except Exception as e:
        # No paths, credentials or external error payloads in automated logs.
        print(json.dumps({"status":"FAILED","reason":str(e) if re.fullmatch(r"[A-Z_]+",str(e)) else "SYNC_FAILED"}))
        raise SystemExit(1)
if __name__=="__main__":main()
