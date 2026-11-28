import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from export import export_day,day_ms,sha,study_root
from sync import run,manifest
import gzip
import pyarrow.parquet as pq
POOL="A"*32
class FinalTests(unittest.TestCase):
 def test_final_partial_day_bound_and_sync(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);data=root/"data";data.mkdir();dest=root/"drive";dest.mkdir()
   (dest/".meteora-collector-sync").write_text("ALLOW_PARQUET_ONLY")
   path=data/"collector.sqlite";db=sqlite3.connect(path);db.row_factory=sqlite3.Row
   day=dt.datetime.now(dt.timezone.utc).date().isoformat();lo=day_ms(day);end=lo+1
   db.executescript("""CREATE TABLE meta(k,v); CREATE TABLE pool_state(pool,anchor,watermark);
   CREATE TABLE snapshots(pool,slot,observed_ms,expected,decoded,raw,decoded_json,sha);
   CREATE TABLE indexed(pool,observed_ms,raw,sha);
   CREATE TABLE transactions(pool,signature,slot,block_time,raw,sha);
   CREATE TABLE decoded_transactions(pool,signature,status,tx_index,swap_count,liquidity_count,gaps,raw_sha,report);""")
   db.executemany("INSERT INTO meta VALUES(?,?)",[("startedMs",str(lo)),("endsMs",str(end))])
   db.execute("INSERT INTO pool_state VALUES(?,?,?)",(POOL,1,10))
   raw=gzip.compress(json.dumps({"address":POOL}).encode())
   db.executemany("INSERT INTO indexed VALUES(?,?,?,?)",[(POOL,lo,raw,sha(raw)),(POOL,end,raw,sha(raw))])
   tx_in=gzip.compress(json.dumps({"slot":2,"blockTime":lo//1000,"transaction":{"signatures":["sig-in"]}}).encode())
   tx_out=gzip.compress(json.dumps({"slot":3,"blockTime":lo//1000+1,"transaction":{"signatures":["sig-out"]}}).encode())
   db.executemany("INSERT INTO transactions VALUES(?,?,?,?,?,?)",[(POOL,"sig-in",2,lo//1000,tx_in,sha(tx_in)),(POOL,"sig-out",3,lo//1000+1,tx_out,sha(tx_out))]);db.commit()
   r=export_day(db,study_root(data/"collector.sqlite")/"archive",POOL,day,final_end=end)
   rev=study_root(data/"collector.sqlite")/"archive"/POOL/day/r["revision"];m=manifest(rev,POOL,day,1)
   self.assertTrue(m["partialUtcDay"]);self.assertEqual(m["untilMs"],end)
   self.assertEqual(pq.read_table(rev/"indexed.parquet").num_rows,1)
   self.assertEqual(m["sourceState"]["transactions"]["n"],1)
   self.assertEqual(pq.read_table(rev/"transactions.parquet").num_rows,1)
   db.close()
   c=dict(db=str(path),driveRoot=str(dest),driveSyncEnabled=True,pools=[POOL])
   self.assertEqual(run(c)["catalogRevisions"],0)
   result=run(c,True);self.assertEqual(result["catalogRevisions"],1)
   self.assertFalse(result["cloudUploadVerified"])
