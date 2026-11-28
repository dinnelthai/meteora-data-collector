import json
import tempfile
import unittest
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from export import SCHEMAS,file_sha
from sync import sync_revision,manifest
from reader import batches
POOL="A"*32;DAY="2026-01-01";FP="a"*64
def fixture(root):
    rev=root/("revision-"+FP);rev.mkdir()
    files=[]
    for k,s in SCHEMAS.items():
        p=rev/(k+".parquet");pq.write_table(pa.Table.from_pylist([],schema=s),p)
        files.append(dict(kind=k,path=p.name,bytes=p.stat().st_size,rows=0,sha256=file_sha(p)))
    m=dict(schemaVersion=1,kind="FORWARD_DAILY_OBSERVATIONS",pool=POOL,day=DAY,fingerprint=FP,historyComplete=False,exactReplayReady=False,sourceState={"anchor":10},files=files)
    (rev/"manifest.json").write_text(json.dumps(m));return rev
class SyncTests(unittest.TestCase):
 def test_sync_only_allowlisted_and_reader_requires_explicit_selection(self):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);src=fixture(root);dest=root/"drive";dest.mkdir()
        (src/".env").write_text("secret")
        self.assertEqual(sync_revision(src,dest,POOL,DAY,10),"COPIED_LOCAL")
        self.assertEqual(sync_revision(src,dest,POOL,DAY,10),"UNCHANGED")
        rev=dest/POOL/DAY/src.name
        self.assertFalse((rev/".env").exists())
        spec=[dict(pool=POOL,day=DAY,revision=src.name)]
        self.assertEqual(list(batches(dest,spec,"swaps")),[])
        with self.assertRaisesRegex(ValueError,"DUPLICATE_POOL_DAY"):list(batches(dest,spec+spec,"swaps"))
        (rev/"swaps.parquet").write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError,"FILE_HASH"):list(batches(dest,spec,"swaps"))
 def test_anchor_and_conflict_fail_closed(self):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);src=fixture(root);dest=root/"drive";dest.mkdir()
        with self.assertRaisesRegex(ValueError,"ANCHOR_MISMATCH"):sync_revision(src,dest,POOL,DAY,11)
        self.assertEqual(sync_revision(src,dest,POOL,DAY,10),"COPIED_LOCAL")
        (dest/POOL/DAY/src.name/"manifest.json").unlink()
        (dest/POOL/DAY/src.name/"indexed.parquet").write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError,"DESTINATION_CONFLICT"):sync_revision(src,dest,POOL,DAY,10)
        self.assertFalse((dest/POOL/DAY/src.name/"manifest.json").exists())
