import gzip
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
import pyarrow.parquet as pq
from export import export_day,sha,IDL

POOL="A"*32
DAY="2026-01-01"
MS=1767225600000
def pack(x):return gzip.compress(json.dumps(x).encode())
class TestExport(unittest.TestCase):
 def test_daily_archive_precision_revision_and_integrity(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);db=sqlite3.connect(":memory:");db.row_factory=sqlite3.Row
   db.executescript("""CREATE TABLE pool_state(pool,anchor,watermark);
   CREATE TABLE snapshots(pool,slot,observed_ms,expected,decoded,raw,decoded_json,sha);
   CREATE TABLE indexed(pool,observed_ms,raw,sha);
   CREATE TABLE transactions(pool,signature,slot,block_time,raw,sha);
   CREATE TABLE decoded_transactions(pool,signature,status,tx_index,swap_count,liquidity_count,gaps,raw_sha,report);""")
   db.execute("INSERT INTO pool_state VALUES(?,?,?)",(POOL,1,10))
   raw=pack({"addresses":[POOL],"result":{"context":{"slot":5}}})
   b={"amountXRaw":"1","amountYRaw":"2","priceQ64Raw":str(2**100),"liquiditySupplyRaw":"3","feeXPerTokenRaw":"4","feeYPerTokenRaw":"5"}
   snap=dict(pool=POOL,slot=5,idlBlob=IDL,mintX=POOL,mintY=POOL,decimalsX=6,decimalsY=9,activeId=0,binStep=100,expected=1,decoded=1,arrays=[dict(index=0,version=2,address=POOL,bins=[dict(b,binId=i) for i in range(70)])])
   db.execute("INSERT INTO snapshots VALUES(?,?,?,?,?,?,?,?)",(POOL,5,MS,1,1,raw,pack(snap),sha(raw)));db.commit()
   r=export_day(db,root,POOL,DAY);folder=root/POOL/DAY/r["revision"]
   self.assertEqual(pq.read_table(folder/"bin_snapshots.parquet")["priceQ64Raw"][0].as_py(),str(2**100))
   self.assertEqual(r["counts"]["bin_snapshots"],70)
   self.assertEqual(export_day(db,root,POOL,DAY)["status"],"UNCHANGED")
   db.execute("UPDATE pool_state SET watermark=11");db.commit()
   self.assertEqual(export_day(db,root,POOL,DAY)["status"],"UNCHANGED")
   snap["arrays"][0]["bins"][0]["amountXRaw"]="999"
   db.execute("UPDATE snapshots SET decoded_json=?",(pack(snap),));db.commit()
   changed=export_day(db,root,POOL,DAY)
   self.assertNotEqual(changed["revision"],r["revision"])
   self.assertEqual(pq.read_table(root/POOL/DAY/changed["revision"]/"bin_snapshots.parquet")["amountXRaw"][0].as_py(),"999")
   x=pack({"address":POOL});db.execute("INSERT INTO indexed VALUES(?,?,?,?)",(POOL,MS,x,sha(x)));db.commit()
   r2=export_day(db,root,POOL,DAY);self.assertNotEqual(r2["revision"],r["revision"])
   self.assertTrue(folder.exists())
   x2=pack({"address":POOL,"tvl":123});db.execute("UPDATE indexed SET raw=?,sha=?",(x2,sha(x2)));db.commit()
   r3=export_day(db,root,POOL,DAY);self.assertNotEqual(r3["revision"],r2["revision"])
   tx=pack({"slot":6,"blockTime":MS//1000,"transaction":{"signatures":["test-signature"]}})
   db.execute("INSERT INTO transactions VALUES(?,?,?,?,?,?)",(POOL,"test-signature",6,MS//1000,tx,sha(tx)))
   report=dict(pool=POOL,signature="test-signature",slot=6,status="PARTIAL",events=[])
   db.execute("INSERT INTO decoded_transactions VALUES(?,?,?,?,?,?,?,?,?)",(POOL,"test-signature","PARTIAL",0,0,0,"[]",sha(tx),pack(report)));db.commit()
   r4=export_day(db,root,POOL,DAY)
   report["gaps"]=["REVIEWED"]
   db.execute("UPDATE decoded_transactions SET gaps=?,report=?",("[\"REVIEWED\"]",pack(report)));db.commit()
   r5=export_day(db,root,POOL,DAY);self.assertNotEqual(r4["revision"],r5["revision"])
   (root/POOL/DAY/r5["revision"]/"indexed.parquet").write_bytes(b"corrupt")
   with self.assertRaisesRegex(ValueError,"EXISTING_ARCHIVE_HASH"):export_day(db,root,POOL,DAY)
   db.close()
if __name__=="__main__":unittest.main()
