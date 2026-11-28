import json
import tempfile
import sqlite3
import unittest
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from export import SCHEMAS,file_sha,study_root
from sync import sync_revision,manifest,run,study_lock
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
 def test_unpublished_corrupt_copy_recovers_but_published_data_is_immutable(self):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);src=fixture(root);dest=root/"drive";dest.mkdir()
        with self.assertRaisesRegex(ValueError,"ANCHOR_MISMATCH"):sync_revision(src,dest,POOL,DAY,11)
        self.assertEqual(sync_revision(src,dest,POOL,DAY,10),"COPIED_LOCAL")
        (dest/POOL/DAY/src.name/"manifest.json").unlink()
        (dest/POOL/DAY/src.name/"indexed.parquet").write_bytes(b"bad")
        rev=dest/POOL/DAY/src.name
        self.assertEqual(sync_revision(src,dest,POOL,DAY,10),"COPIED_LOCAL")
        self.assertTrue((rev/"manifest.json").exists())
        self.assertEqual(file_sha(rev/"indexed.parquet"),file_sha(src/"indexed.parquet"))
        self.assertEqual(len(list((rev/".quarantine").glob("indexed.parquet.*.bad"))),1)
        (rev/"manifest.json").unlink()
        with self.assertRaisesRegex(ValueError,"FILE_REQUIRED"):sync_revision(src,dest,POOL,DAY,10,published=True)
        self.assertFalse((rev/"manifest.json").exists())

 def test_configured_study_sync_requires_opt_in_marker(self):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);data=root/"data";data.mkdir()
        source=study_root(data/"collector.sqlite")/"archive"/POOL/DAY;source.mkdir(parents=True);src=fixture(source)
        dest=root/"drive";dest.mkdir()
        dbpath=data/"collector.sqlite"
        db=sqlite3.connect(dbpath)
        db.executescript("CREATE TABLE meta(k,v); CREATE TABLE pool_state(pool,anchor);")
        db.execute("INSERT INTO meta VALUES(?,?)",("startedMs","1767225600000"))
        db.execute("INSERT INTO pool_state VALUES(?,?)",(POOL,10));db.commit();db.close()
        c=dict(db=str(dbpath),driveRoot=str(dest),driveSyncEnabled=True,pools=[POOL])
        with self.assertRaisesRegex(ValueError,"FILE_REQUIRED"):run(c)
        self.assertEqual(list(dest.iterdir()),[])
        (dest/".meteora-collector-sync").write_text("ALLOW_PARQUET_ONLY")
        (data/".env").write_text("secret")
        result=run(c)
        self.assertEqual(result["revisions"]["COPIED_LOCAL"],1)
        self.assertFalse(result["cloudUploadVerified"])
        study=dest/"datasets"/result["study"]
        self.assertTrue((study/POOL/DAY/src.name/"manifest.json").exists())
        catalog=study/"catalog.json"
        m=json.loads(catalog.read_text())
        self.assertEqual(result["catalogRevisions"],1)
        self.assertEqual(m["revisions"][0]["manifestSha256"],file_sha(study/m["revisions"][0]["manifest"]))
        self.assertEqual(m["revisions"][0]["rowsByTable"],{k:0 for k in SCHEMAS})
        self.assertFalse(m["cloudUploadVerified"])
        before=catalog.read_bytes()
        with study_lock(dbpath):
            with self.assertRaisesRegex(ValueError,"DRIVE_SYNC_BUSY"):run(c)
        self.assertEqual(run(c)["revisions"]["UNCHANGED"],1)
        self.assertEqual(catalog.read_bytes(),before)
        self.assertFalse(any(dest.rglob(".env")))
        (study/POOL/DAY/src.name/"indexed.parquet").write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError,"FILE_HASH"):run(c)
        self.assertEqual(catalog.read_bytes(),before)

 def test_interrupted_temp_file_is_reused_or_rewritten(self):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);src=fixture(root);dest=root/"drive";dest.mkdir()
        rev=dest/POOL/DAY/src.name;rev.mkdir(parents=True)
        (rev/".swaps.parquet.copying").write_bytes((src/"swaps.parquet").read_bytes())
        (rev/".indexed.parquet.copying").write_bytes(b"incomplete")
        self.assertEqual(sync_revision(src,dest,POOL,DAY,10),"COPIED_LOCAL")
        manifest(rev,POOL,DAY,10)
        self.assertFalse(any(rev.glob("*.copying")))
