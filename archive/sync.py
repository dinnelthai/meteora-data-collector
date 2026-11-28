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
from pathlib import Path
import pyarrow.parquet as pq
from export import SCHEMAS, file_sha, require, canonical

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
def copy_verified(src,dst,digest):
    if dst.exists() or dst.is_symlink():
        require(file_sha(safe_file(dst))==digest,"DESTINATION_CONFLICT")
        return False
    fd,tmp=tempfile.mkstemp(prefix=".copy-",dir=dst.parent)
    os.close(fd);tmp=Path(tmp)
    try:
        shutil.copyfile(src,tmp)
        require(file_sha(tmp)==digest,"COPY_HASH")
        # Exclusive publish: do not replace an existing destination.
        with tmp.open("rb") as inp,dst.open("xb") as out:
            shutil.copyfileobj(inp,out)
            out.flush();os.fsync(out.fileno())
        require(file_sha(dst)==digest,"DESTINATION_HASH")
        return True
    finally:tmp.unlink(missing_ok=True)
def sync_revision(src,dest,pool,day,anchor):
    m=manifest(src,pool,day,anchor)
    rev=child_dir(child_dir(child_dir(dest,pool),day),src.name)
    if (rev/"manifest.json").exists():
        manifest(rev,pool,day,anchor)
        require(file_sha(rev/"manifest.json")==file_sha(src/"manifest.json"),"MANIFEST_CONFLICT")
        return "UNCHANGED"
    for x in m["files"]:copy_verified(src/x["path"],rev/x["path"],x["sha256"])
    # Publish manifest only after all six tables are present and verified.
    copy_verified(src/"manifest.json",rev/"manifest.json",file_sha(src/"manifest.json"))
    manifest(rev,pool,day,anchor)
    return "COPIED_LOCAL"
def study(db):
    db.row_factory=sqlite3.Row
    start=db.execute("SELECT v FROM meta WHERE k='startedMs'").fetchone()
    require(start is not None,"STUDY_NOT_STARTED")
    pools={r["pool"]:r["anchor"] for r in db.execute("SELECT pool,anchor FROM pool_state ORDER BY pool")}
    require(pools and all(POOL.fullmatch(p) for p in pools),"STUDY_POOLS")
    ms=int(start[0])
    name="study-"+str(ms)+"-"+hashlib.sha256(canonical(pools).encode()).hexdigest()[:16]
    return ms,pools,name
def run(c):
    require(c.get("driveSyncEnabled") is True,"DRIVE_SYNC_NOT_ENABLED")
    dest=Path(c["driveRoot"]).expanduser()
    require(dest.is_absolute(),"DRIVE_ROOT_ABSOLUTE")
    folder(dest)
    require(safe_file(dest/".meteora-collector-sync").read_text().strip()=="ALLOW_PARQUET_ONLY","DRIVE_OPT_IN_REQUIRED")
    dbpath=Path(c["db"]).resolve()
    src=dbpath.parent/"archive"
    require(not dest.resolve().is_relative_to(dbpath.parent.resolve()) and not dbpath.parent.resolve().is_relative_to(dest.resolve()),"DRIVE_SOURCE_OVERLAP")
    db=sqlite3.connect(dbpath.as_uri()+"?mode=ro",uri=True)
    try:ms,pools,name=study(db)
    finally:db.close()
    require(set(pools)==set(c["pools"]),"POOL_SCOPE_MISMATCH")
    study_dir=child_dir(dest,name)
    first=dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).date()
    counts={"COPIED_LOCAL":0,"UNCHANGED":0}
    if src.exists():
        folder(src)
        for pool,anchor in pools.items():
            root=src/pool
            if not root.exists():continue
            folder(root)
            for day in sorted(root.iterdir()):
                if not re.fullmatch(r"\d{4}-\d{2}-\d{2}",day.name):continue
                date=dt.date.fromisoformat(day.name)
                if date<first or date>=dt.datetime.now(dt.timezone.utc).date():continue
                folder(day)
                for rev in sorted(day.glob("revision-*")):
                    if not (rev/"manifest.json").exists():continue
                    result=sync_revision(rev,study_dir,pool,day.name,anchor)
                    counts[result]+=1
    return {"status":"LOCAL_COPY_VERIFIED","study":name,"revisions":counts,"cloudUploadVerified":False}
def main():
    p=argparse.ArgumentParser();p.add_argument("--config",default="config.json");a=p.parse_args()
    try:print(json.dumps(run(json.loads(Path(a.config).read_text()))))
    except Exception as e:
        # No paths, credentials or external error payloads in automated logs.
        print(json.dumps({"status":"FAILED","reason":str(e) if re.fullmatch(r"[A-Z_]+",str(e)) else "SYNC_FAILED"}))
        raise SystemExit(1)
if __name__=="__main__":main()
