import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import a100_loader  # noqa: E402
from export import SCHEMAS, file_sha  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402


class A100LoaderTests(unittest.TestCase):
    def test_q64_price_and_uint_scaling_precision(self):
        # 1.0 in Q64.64 with 9 vs 6 decimals => 1000.0 Y per X
        one_q64 = str(1 << 64)
        self.assertAlmostEqual(a100_loader.scale_q64_price(one_q64, 9, 6), 1000.0, places=9)
        self.assertAlmostEqual(a100_loader.scale_uint("123456789012345", 9), 123456.789012345, places=6)
        self.assertEqual(a100_loader.scale_uint(None, 6), 0.0)

    def test_explicit_selection_picks_richest_revision_per_pool_day(self):
        cat = {
            "kind": "FORWARD_DATASET_CATALOG",
            "study": "study-1-abcdef0123456789",
            "startedMs": 1000,
            "revisions": [
                {
                    "pool": "11111111111111111111111111111111",
                    "day": "2026-12-04",
                    "revision": "revision-" + "a" * 64,
                    "rowsByTable": {"transactions": 10, "pool_snapshots": 5, "bin_snapshots": 100},
                },
                {
                    "pool": "11111111111111111111111111111111",
                    "day": "2026-12-04",
                    "revision": "revision-" + "b" * 64,
                    "rowsByTable": {"transactions": 25, "pool_snapshots": 5, "bin_snapshots": 100},
                },
            ],
        }
        sel = a100_loader.build_explicit_selection(cat)
        self.assertEqual(len(sel), 1)
        self.assertEqual(sel[0]["revision"], "revision-" + "b" * 64)

    def test_stage_and_segment_verified_study(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pool = "11111111111111111111111111111111"
            fp = "c" * 64
            rev_name = "revision-" + fp
            src_study = root / "drive" / "datasets" / "study-1700000000000-0123456789abcdef"
            rev_dir = src_study / pool / "2026-12-04" / rev_name
            rev_dir.mkdir(parents=True)

            files_meta = []
            for k, sc in SCHEMAS.items():
                p = rev_dir / f"{k}.parquet"
                if k == "bin_snapshots":
                    tbl = pa.Table.from_pylist(
                        [
                            {
                                "pool": pool,
                                "day": "2026-12-04",
                                "source_sha256": "0" * 64,
                                "idlBlob": "idl",
                                "mintX": "mx",
                                "mintY": "my",
                                "arrayAddress": "arr",
                                "amountXRaw": "1000000000",
                                "amountYRaw": "2000000",
                                "priceQ64Raw": str(1 << 64),
                                "liquiditySupplyRaw": "1",
                                "feeXPerTokenRaw": "0",
                                "feeYPerTokenRaw": "0",
                                "openOrderAmountRaw": None,
                                "totalProcessingOrderAmountRaw": None,
                                "processedOrderRemainingAmountRaw": None,
                                "slot": 10,
                                "observedAtMs": 1700000005000,
                                "decimalsX": 9,
                                "decimalsY": 6,
                                "activeId": 100,
                                "binStep": 20,
                                "arrayIndex": 1,
                                "arrayVersion": 2,
                                "binId": 100,
                            }
                        ],
                        schema=sc,
                    )
                else:
                    tbl = pa.Table.from_pylist([], schema=sc)
                pq.write_table(tbl, p)
                files_meta.append(
                    {"path": p.name, "kind": k, "rows": tbl.num_rows, "bytes": p.stat().st_size, "sha256": file_sha(p)}
                )

            manifest_obj = {
                "schemaVersion": 1,
                "kind": "FORWARD_DAILY_OBSERVATIONS",
                "pool": pool,
                "day": "2026-12-04",
                "fingerprint": fp,
                "historyComplete": False,
                "exactReplayReady": False,
                "sourceState": {"anchor": 1},
                "files": files_meta,
            }
            mpath = rev_dir / "manifest.json"
            mpath.write_text(json.dumps(manifest_obj))

            cat_obj = {
                "schemaVersion": 1,
                "kind": "FORWARD_DATASET_CATALOG",
                "study": src_study.name,
                "startedMs": 1700000000000,
                "dynamicPools": True,
                "poolIntervals": [
                    {"id": 1, "pool": pool, "entered_ms": 1700000000000, "anchor": 1, "exit_ms": 1700000010000, "enter_reason": "DISCOVERY", "exit_reason": "ROTATE"}
                ],
                "revisions": [
                    {
                        "pool": pool,
                        "day": "2026-12-04",
                        "revision": rev_name,
                        "manifest": f"{pool}/2026-12-04/{rev_name}/manifest.json",
                        "manifestSha256": file_sha(mpath),
                        "files": files_meta,
                        "rowsByTable": {f["kind"]: f["rows"] for f in files_meta},
                    }
                ],
            }
            (src_study / "catalog.json").write_text(json.dumps(cat_obj))

            studies = a100_loader.discover_studies(root / "drive" / "datasets")
            self.assertEqual(len(studies), 1)
            sel = a100_loader.build_explicit_selection(studies[0].catalog)
            staged = a100_loader.stage_selection_to_local(src_study, root / "local" / src_study.name, sel)
            self.assertEqual(staged["revisionsVerified"], 1)
            self.assertEqual(staged["copiedFiles"], 7)

            # Second stage call reuses all files without copying
            staged2 = a100_loader.stage_selection_to_local(src_study, root / "local" / src_study.name, sel)
            self.assertEqual(staged2["copiedFiles"], 0)
            self.assertEqual(staged2["reusedFiles"], 7)

            # Segment extraction & active bin time series
            segs = a100_loader.build_pool_segment_features(root / "local" / src_study.name, sel, pool)
            self.assertEqual(len(segs), 1)
            series = a100_loader.segment_active_bin_series(segs[0])
            self.assertEqual(series["activeId"], [100])
            self.assertAlmostEqual(series["priceYPerX"][0], 1000.0, places=6)
            self.assertAlmostEqual(series["activeAmountX"][0], 1.0, places=6)
            self.assertAlmostEqual(series["activeAmountY"][0], 2.0, places=6)


if __name__ == "__main__":
    unittest.main()
