"""High-throughput, SHA256-verified multi-study data loader for Google Colab / GCP A100.

Design guarantees:
1. Strict compatibility with archive/reader.py (explicit pool/day/revision selection,
   full 6-table SHA256 + Arrow schema + row-count verification).
2. Local NVMe staging (stage_selection_to_local) so A100 GPUs never stall on Google Drive FUSE.
3. Dynamic pool interval segmentation via catalog.json poolIntervals: never interpolates
   across inactive/exited pool gaps.
4. High-precision decimal scaling from raw string integers (uint64 / uint128 / Q64.64)
   before constructing NumPy / PyTorch GPU tensors.
"""
from __future__ import annotations

import json
import os
import shutil
from dataclasses import dataclass
from decimal import Decimal, getcontext
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pyarrow as pa

from export import SCHEMAS, file_sha, require
from reader import batches, selected

# Enough precision for uint128 / Q64.64 fixed-point math without rounding drift.
getcontext().prec = 50
Q64 = Decimal(1 << 64)
DAY_MS = 86_400_000


@dataclass(frozen=True)
class StudySummary:
    study: str
    path: Path
    started_ms: int
    dynamic_pools: bool
    pools: List[str]
    days: List[str]
    revision_count: int
    total_bytes: int
    pool_intervals: List[Dict[str, Any]]
    catalog: Dict[str, Any]


def load_catalog(study_dir: Path) -> Dict[str, Any]:
    cat_path = Path(study_dir) / "catalog.json"
    require(cat_path.is_file(), "CATALOG_MISSING")
    cat = json.loads(cat_path.read_text(encoding="utf-8"))
    require(cat.get("kind") == "FORWARD_DATASET_CATALOG", "CATALOG_KIND")
    return cat


def discover_studies(datasets_root: Path) -> List[StudySummary]:
    """Discover all valid study-* directories sorted chronologically by startedMs."""
    root = Path(datasets_root)
    if not root.is_dir():
        return []
    studies: List[StudySummary] = []
    for child in sorted(root.iterdir()):
        if not child.is_dir() or not child.name.startswith("study-"):
            continue
        cat_path = child / "catalog.json"
        if not cat_path.is_file():
            continue
        cat = load_catalog(child)
        revs = cat.get("revisions", [])
        pools = sorted({r["pool"] for r in revs})
        days = sorted({r["day"] for r in revs})
        total_bytes = sum(
            int(f["bytes"]) for r in revs for f in r.get("files", [])
        )
        studies.append(
            StudySummary(
                study=cat["study"],
                path=child,
                started_ms=int(cat["startedMs"]),
                dynamic_pools=bool(cat.get("dynamicPools", False)),
                pools=pools,
                days=days,
                revision_count=len(revs),
                total_bytes=total_bytes,
                pool_intervals=list(cat.get("poolIntervals", [])),
                catalog=cat,
            )
        )
    studies.sort(key=lambda s: (s.started_ms, s.study))
    return studies


def build_explicit_selection(
    catalog: Dict[str, Any],
    pools: Optional[Sequence[str]] = None,
    days: Optional[Sequence[str]] = None,
) -> List[Dict[str, str]]:
    """Build a deterministic, auditable 1-revision-per-(pool, day) selection list.

    When multiple revisions exist for the same (pool, day) (e.g. a late transaction
    produced a newer revision), selects the revision with the most transactions,
    then most pool_snapshots, then lexicographically last revision id.
    """
    pool_filter = set(pools) if pools is not None else None
    day_filter = set(days) if days is not None else None
    grouped: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for rev in catalog.get("revisions", []):
        p, d = rev["pool"], rev["day"]
        if pool_filter is not None and p not in pool_filter:
            continue
        if day_filter is not None and d not in day_filter:
            continue
        grouped.setdefault((p, d), []).append(rev)

    selection: List[Dict[str, str]] = []
    for (p, d) in sorted(grouped.keys()):
        candidates = grouped[(p, d)]
        best = max(
            candidates,
            key=lambda r: (
                int(r.get("rowsByTable", {}).get("transactions", 0)),
                int(r.get("rowsByTable", {}).get("pool_snapshots", 0)),
                int(r.get("rowsByTable", {}).get("bin_snapshots", 0)),
                r["revision"],
            ),
        )
        selection.append({"pool": p, "day": d, "revision": best["revision"]})
    return selection


def stage_selection_to_local(
    source_study_dir: Path,
    local_study_dir: Path,
    selection: Sequence[Dict[str, str]],
    verify_existing: bool = True,
) -> Dict[str, Any]:
    """Copy catalog.json and selected revisions from Drive FUSE to local NVMe SSD.

    Skips files already present locally with matching byte size (and SHA256 when
    verify_existing=True). Runs archive/reader.selected() on the staged copy to
    guarantee 100% 6-table integrity before GPU consumption.
    """
    src_root = Path(source_study_dir)
    dst_root = Path(local_study_dir)
    dst_root.mkdir(parents=True, exist_ok=True)

    cat = load_catalog(src_root)
    rev_lookup = {
        (r["pool"], r["day"], r["revision"]): r for r in cat.get("revisions", [])
    }

    # Copy catalog.json atomically
    src_cat = src_root / "catalog.json"
    dst_cat = dst_root / "catalog.json"
    cat_sha = file_sha(src_cat)
    if not (dst_cat.is_file() and file_sha(dst_cat) == cat_sha):
        tmp = dst_root / ".catalog.json.tmp"
        shutil.copy2(src_cat, tmp)
        os.replace(tmp, dst_cat)

    copied_files = 0
    reused_files = 0
    copied_bytes = 0
    expected_names = ["manifest.json"] + [f"{k}.parquet" for k in SCHEMAS]

    for item in selection:
        key = (item["pool"], item["day"], item["revision"])
        meta = rev_lookup.get(key)
        require(meta is not None, "SELECTION_NOT_IN_CATALOG")
        sha_map = {"manifest.json": meta["manifestSha256"]}
        size_map = {}
        for f in meta["files"]:
            sha_map[f["path"]] = f["sha256"]
            size_map[f["path"]] = int(f["bytes"])

        src_rev = src_root / item["pool"] / item["day"] / item["revision"]
        dst_rev = dst_root / item["pool"] / item["day"] / item["revision"]
        dst_rev.mkdir(parents=True, exist_ok=True)

        for fname in expected_names:
            sp = src_rev / fname
            dp = dst_rev / fname
            expected_sha = sha_map[fname]
            if dp.is_file():
                size_ok = (fname not in size_map) or (dp.stat().st_size == size_map[fname])
                if size_ok and (not verify_existing or file_sha(dp) == expected_sha):
                    reused_files += 1
                    continue
            tmp = dst_rev / f".{fname}.tmp"
            shutil.copy2(sp, tmp)
            require(file_sha(tmp) == expected_sha, "STAGED_FILE_HASH_MISMATCH")
            os.replace(tmp, dp)
            copied_files += 1
            copied_bytes += dp.stat().st_size

    # Final verification using canonical collector reader
    verified = selected(dst_root, list(selection))
    return {
        "study": cat["study"],
        "localRoot": str(dst_root),
        "revisionsVerified": len(verified),
        "copiedFiles": copied_files,
        "reusedFiles": reused_files,
        "copiedBytes": copied_bytes,
    }


def scale_q64_price(price_q64_raw: str, decimals_x: int, decimals_y: int) -> float:
    """Convert Meteora DLMM Q64.64 bin price (raw Y per raw X) into human Y per X."""
    raw_price = Decimal(price_q64_raw) / Q64
    scale = Decimal(10) ** (int(decimals_x) - int(decimals_y))
    return float(raw_price * scale)


def scale_uint(raw_str: Optional[str], decimals: int) -> float:
    """Convert a decimal-encoded uint64/uint128 string into scaled float64 safely."""
    if raw_str is None:
        return 0.0
    return float(Decimal(raw_str) / (Decimal(10) ** int(decimals)))


def load_table(
    study_dir: Path,
    selection: Sequence[Dict[str, str]],
    kind: str,
    clean_only: bool = True,
    batch_size: int = 65536,
) -> pa.Table:
    """Load one verified table across selected revisions as a PyArrow Table."""
    tables = [
        pa.Table.from_batches([b])
        for b in batches(
            Path(study_dir),
            list(selection),
            kind,
            batch_size=batch_size,
            clean_only=clean_only,
        )
    ]
    if not tables:
        return pa.Table.from_pylist([], schema=SCHEMAS[kind])
    return pa.concat_tables(tables)


def pool_intervals_for(catalog: Dict[str, Any], pool: str) -> List[Dict[str, Any]]:
    """Return active [entered_ms, exit_ms) intervals for a pool in chronological order."""
    intervals = [
        iv for iv in catalog.get("poolIntervals", []) if iv.get("pool") == pool
    ]
    if intervals:
        return sorted(intervals, key=lambda x: int(x["entered_ms"]))
    # Fixed-pool studies have a single continuous interval from startedMs onward.
    return [{"id": 0, "pool": pool, "entered_ms": int(catalog["startedMs"]), "exit_ms": None}]


def slice_table_by_interval(
    table: pa.Table,
    ts_col: str,
    entered_ms: int,
    exit_ms: Optional[int],
    ts_is_seconds: bool = False,
) -> pa.Table:
    """Filter a PyArrow table strictly to one continuous active pool interval."""
    if table.num_rows == 0:
        return table
    import pyarrow.compute as pc

    col = table.column(ts_col)
    lo = entered_ms // 1000 if ts_is_seconds else entered_ms
    mask = pc.greater_equal(col, lo)
    if exit_ms is not None:
        hi = (exit_ms + 999) // 1000 if ts_is_seconds else exit_ms
        mask = pc.and_(mask, pc.less_equal(col, hi))
    return table.filter(mask)


def build_pool_segment_features(
    study_dir: Path,
    selection: Sequence[Dict[str, str]],
    pool: str,
    clean_only: bool = True,
) -> List[Dict[str, Any]]:
    """Load one pool's verified data split into continuous non-interpolated segments.

    Returns a list of segment dicts ready for NumPy / PyTorch A100 tensor conversion.
    """
    cat = load_catalog(study_dir)
    pool_sel = [s for s in selection if s["pool"] == pool]
    if not pool_sel:
        return []

    pool_snaps = load_table(study_dir, pool_sel, "pool_snapshots", clean_only=clean_only)
    bin_snaps = load_table(study_dir, pool_sel, "bin_snapshots", clean_only=clean_only)
    swaps = load_table(study_dir, pool_sel, "swaps", clean_only=clean_only)
    lp_events = load_table(study_dir, pool_sel, "liquidity_events", clean_only=clean_only)
    indexed = load_table(study_dir, pool_sel, "indexed", clean_only=clean_only)

    segments: List[Dict[str, Any]] = []
    for iv in pool_intervals_for(cat, pool):
        lo = int(iv["entered_ms"])
        hi = int(iv["exit_ms"]) if iv.get("exit_ms") is not None else None
        ps = slice_table_by_interval(pool_snaps, "observedAtMs", lo, hi, ts_is_seconds=False)
        bs = slice_table_by_interval(bin_snaps, "observedAtMs", lo, hi, ts_is_seconds=False)
        sw = slice_table_by_interval(swaps, "blockTime", lo, hi, ts_is_seconds=True)
        lp = slice_table_by_interval(lp_events, "blockTime", lo, hi, ts_is_seconds=True)
        ix = slice_table_by_interval(indexed, "observedAtMs", lo, hi, ts_is_seconds=False)
        if ps.num_rows == 0 and bs.num_rows == 0 and sw.num_rows == 0 and lp.num_rows == 0:
            continue
        segments.append(
            {
                "study": cat["study"],
                "pool": pool,
                "intervalId": iv["id"],
                "enteredMs": lo,
                "exitMs": hi,
                "enterReason": iv.get("enter_reason"),
                "exitReason": iv.get("exit_reason"),
                "pool_snapshots": ps,
                "bin_snapshots": bs,
                "swaps": sw,
                "liquidity_events": lp,
                "indexed": ix,
            }
        )
    return segments


def segment_active_bin_series(segment: Dict[str, Any]) -> Dict[str, List[Any]]:
    """Extract aligned active-bin time series (timestamp, activeId, price, depthX, depthY)
    from a single continuous segment for fast A100 tensor ingestion.
    """
    bs = segment["bin_snapshots"]
    if bs.num_rows == 0:
        return {"observedAtMs": [], "slot": [], "activeId": [], "binStep": [], "priceYPerX": [], "activeAmountX": [], "activeAmountY": []}
    import pyarrow.compute as pc

    active_mask = pc.equal(bs.column("binId"), bs.column("activeId"))
    active_rows = bs.filter(active_mask)
    if active_rows.num_rows == 0:
        return {"observedAtMs": [], "slot": [], "activeId": [], "binStep": [], "priceYPerX": [], "activeAmountX": [], "activeAmountY": []}

    # Sort chronologically by observedAtMs, slot
    order = pc.sort_indices(active_rows, sort_keys=[("observedAtMs", "ascending"), ("slot", "ascending")])
    active_rows = active_rows.take(order)

    obs = active_rows.column("observedAtMs").to_pylist()
    slots = active_rows.column("slot").to_pylist()
    active_ids = active_rows.column("activeId").to_pylist()
    bin_steps = active_rows.column("binStep").to_pylist()
    dec_x = active_rows.column("decimalsX").to_pylist()
    dec_y = active_rows.column("decimalsY").to_pylist()
    p_raw = active_rows.column("priceQ64Raw").to_pylist()
    ax_raw = active_rows.column("amountXRaw").to_pylist()
    ay_raw = active_rows.column("amountYRaw").to_pylist()

    prices = [scale_q64_price(p, dx, dy) for p, dx, dy in zip(p_raw, dec_x, dec_y)]
    amt_x = [scale_uint(x, dx) for x, dx in zip(ax_raw, dec_x)]
    amt_y = [scale_uint(y, dy) for y, dy in zip(ay_raw, dec_y)]
    return {
        "observedAtMs": obs,
        "slot": slots,
        "activeId": active_ids,
        "binStep": bin_steps,
        "priceYPerX": prices,
        "activeAmountX": amt_x,
        "activeAmountY": amt_y,
    }
