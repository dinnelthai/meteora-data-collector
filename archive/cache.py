"""Local performance hints only. Full verification never depends on this cache."""
import json
import os
import stat
import tempfile
import time
from pathlib import Path

TTL_MS=24*60*60*1000
def now_ms():return int(time.time()*1000)
def load_cache(path,scope):
    try:
        if path.is_symlink():return {}
        x=json.loads(path.read_text())
        return x["entries"] if x.get("version")==1 and x.get("scope")==scope and isinstance(x.get("entries"),dict) else {}
    except (OSError,ValueError,KeyError,TypeError,AttributeError):return {}
def save_cache(path,scope,entries):
    fd,tmp=tempfile.mkstemp(prefix=".cache-",dir=path.parent)
    try:
        with os.fdopen(fd,"w",encoding="utf8") as out:
            json.dump({"version":1,"scope":scope,"entries":entries},out,separators=(",",":"));out.flush();os.fsync(out.fileno())
        os.replace(tmp,path)
    finally:Path(tmp).unlink(missing_ok=True)
def fresh(entry,now=None):
    now=now_ms() if now is None else now
    at=entry.get("verifiedMs") if isinstance(entry,dict) else None
    return isinstance(at,int) and 0<=now-at<TTL_MS
def stamps(root,names):
    """Metadata comparison, NOT a content hash. Reject symlinks and missing files."""
    try:
        if root.is_symlink() or not root.is_dir():return None
        result={}
        for name in names:
            p=root/name;s=p.lstat()
            if not stat.S_ISREG(s.st_mode):return None
            result[name]=[s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns]
        return result
    except OSError:return None
