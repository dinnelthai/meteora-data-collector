"""Read verified explicit daily revisions; never choose a latest revision silently."""
import argparse
import json
from pathlib import Path
import pyarrow.parquet as pq
from sync import manifest, POOL, HEX, folder
from export import SCHEMAS, require

def selected(root,spec):
    folder(root)
    require(isinstance(spec,list) and spec,"SELECTION_REQUIRED")
    seen=set();verified=[]
    for item in spec:
        pool,day,revision=(item[k] for k in ("pool","day","revision"))
        require(POOL.fullmatch(pool) and __import__("re").fullmatch(r"\d{4}-\d{2}-\d{2}",day) and revision.startswith("revision-") and HEX.fullmatch(revision[9:]),"SELECTION_SCOPE")
        require((pool,day) not in seen,"DUPLICATE_POOL_DAY")
        seen.add((pool,day))
        rev=folder(folder(folder(root/pool)/day)/revision)
        m=manifest(rev,pool,day)
        verified.append((rev,m))
    return verified

def batches(root,spec,kind,batch_size=65536,clean_only=False):
    require(kind in SCHEMAS and 1<=batch_size<=1000000,"READER_CONFIG")
    for rev,m in selected(root,spec):
        for b in pq.ParquetFile(rev/(kind+".parquet")).iter_batches(batch_size=batch_size):
            if clean_only and kind in ("swaps","liquidity_events","transactions"):
                import pyarrow.compute as pc
                b=b.filter(pc.equal(b.column(b.schema.get_field_index("decodeStatus")),"DECODED_UNVERIFIED"))
            if b.num_rows:yield b

def main():
    p=argparse.ArgumentParser();p.add_argument("--root",required=True);p.add_argument("--selection",required=True);p.add_argument("--kind",choices=SCHEMAS,default="bin_snapshots");p.add_argument("--clean-only",action="store_true");a=p.parse_args()
    spec=json.loads(Path(a.selection).read_text());n=sum(b.num_rows for b in batches(Path(a.root),spec,a.kind,clean_only=a.clean_only))
    print(json.dumps({"kind":a.kind,"rows":n,"status":"VERIFIED_READ","exactReplayReady":False}))
if __name__=="__main__":main()
