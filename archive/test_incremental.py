import gzip
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from export import export_day,sha,study_root
from sync import run
from test_sync import fixture,POOL,DAY
from cache import TTL_MS
class IncrementalTests(unittest.TestCase):
 def test_export_cache_invalidates_on_generation_watermark_metadata_and_age(self):
  with tempfile.TemporaryDirectory() as d:
   db=sqlite3.connect(":memory:");db.row_factory=sqlite3.Row;root=Path(d);cache={}
   db.executescript("""CREATE TABLE pool_state(pool,anchor,watermark);
   CREATE TABLE snapshots(pool,slot,observed_ms,expected,decoded,raw,decoded_json,sha);
   CREATE TABLE indexed(pool,observed_ms,raw,sha);
   CREATE TABLE transactions(pool,signature,slot,block_time,raw,sha);
   CREATE TABLE decoded_transactions(pool,signature,status,tx_index,swap_count,liquidity_count,gaps,raw_sha,report);
   CREATE TABLE archive_generations(pool,day,generation);""")
   db.execute("INSERT INTO pool_state VALUES(?,?,?)",(POOL,1,10));db.commit()
   a=export_day(db,root,POOL,DAY,cache=cache)
   with patch("export.source_fingerprint",side_effect=AssertionError("unnecessary scan")):
    self.assertEqual(export_day(db,root,POOL,DAY,cache=cache)["verification"],"CACHED_METADATA")
    db.execute("UPDATE pool_state SET watermark=11");db.commit()
    self.assertEqual(export_day(db,root,POOL,DAY,cache=cache)["verification"],"CACHED_METADATA")
   x=gzip.compress(json.dumps({"address":POOL}).encode())
   db.execute("INSERT INTO indexed VALUES(?,?,?,?)",(POOL,1767225600000,x,sha(x)))
   db.execute("INSERT INTO archive_generations VALUES(?,?,?)",(POOL,DAY,1));db.commit()
   b=export_day(db,root,POOL,DAY,cache=cache);self.assertNotEqual(a["revision"],b["revision"])
   y=gzip.compress(json.dumps({"address":POOL,"changed":True}).encode())
   db.execute("UPDATE indexed SET raw=?,sha=?",(y,sha(y)));db.execute("UPDATE archive_generations SET generation=2");db.commit()
   c=export_day(db,root,POOL,DAY,cache=cache);self.assertNotEqual(b["revision"],c["revision"])
   cache[POOL+"/"+DAY]["verifiedMs"]-=TTL_MS
   self.assertEqual(export_day(db,root,POOL,DAY,cache=cache)["verification"],"FULL_HASH")
   rev=root/POOL/DAY/c["revision"];(rev/"indexed.parquet").write_bytes(b"bad")
   with self.assertRaisesRegex(ValueError,"EXISTING_ARCHIVE_HASH"):export_day(db,root,POOL,DAY,cache=cache)
   db.close()
 def test_sync_cache_is_not_full_audit_and_detects_changed_file(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);data=root/"data";data.mkdir();dest=root/"drive";dest.mkdir()
   source=study_root(data/"collector.sqlite")/"archive"/POOL/DAY;source.mkdir(parents=True);rev=fixture(source)
   (dest/".meteora-collector-sync").write_text("ALLOW_PARQUET_ONLY")
   path=data/"collector.sqlite";db=sqlite3.connect(path)
   db.executescript("CREATE TABLE meta(k,v); CREATE TABLE pool_state(pool,anchor);")
   db.execute("INSERT INTO meta VALUES(?,?)",("startedMs","1767225600000"))
   db.execute("INSERT INTO pool_state VALUES(?,?)",(POOL,10));db.commit();db.close()
   c=dict(db=str(path),driveRoot=str(dest),driveSyncEnabled=True,pools=[POOL])
   a=run(c,incremental=True);self.assertTrue(a["fullHashAudit"])
   with patch("sync.sync_revision",side_effect=AssertionError("unnecessary full verification")):
    b=run(c,incremental=True)
    self.assertEqual(b["status"],"LOCAL_COPY_CACHED");self.assertFalse(b["fullHashAudit"]);self.assertEqual(b["cachedRevisions"],1)
   self.assertTrue(run(c)["fullHashAudit"])
   target=dest/"datasets"/a["study"]/POOL/DAY/rev.name/"swaps.parquet"
   target.write_bytes(b"bad")
   with self.assertRaisesRegex(ValueError,"FILE_HASH"):run(c,incremental=True)
