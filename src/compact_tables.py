"""Standalone HDFS tiny-file compactor (Section 9 Pitfall #4: rolling files by size/time).

Rolls many small per-batch Avro/Parquet files in HDFS into 1 clean file per
(partition, run_id) without changing logical rows, schemas, or other run_ids.

Examples:
  spark-submit /app/src/compact_tables.py --run-id exp1_14d_live
  spark-submit /app/src/compact_tables.py --all-runs --dry-run
  spark-submit /app/src/compact_tables.py --all-runs
"""
from __future__ import annotations

import argparse
import re

from pyspark.sql import SparkSession

from io_utils import compact_run_partition_files

TARGETS = [
    ("hdfs://namenode:8020/seismic/live/triggers_avro", "avro", "live_triggers"),
    ("hdfs://namenode:8020/seismic/live/candidates_avro", "avro", "live_candidates"),
    ("hdfs://namenode:8020/seismic/live/station_health_avro", "avro", "live_health"),
    ("hdfs://namenode:8020/seismic/live/predictions_avro", "avro", "live_preds"),
    ("hdfs://namenode:8020/seismic/live/late_chunks_avro", "avro", "live_late"),
    ("hdfs://namenode:8020/seismic/bounded/triggers_avro", "parquet", "bnd_triggers"),
    ("hdfs://namenode:8020/seismic/bounded/candidates_avro", "parquet", "bnd_candidates"),
    ("hdfs://namenode:8020/seismic/bounded/station_health_avro", "parquet", "bnd_health"),
    ("hdfs://namenode:8020/seismic/bounded/predictions_avro", "parquet", "bnd_preds"),
    ("hdfs://namenode:8020/seismic/bounded/late_chunks_avro", "parquet", "bnd_late"),
    ("hdfs://namenode:8020/seismic/bounded/region_profiles_pq", "parquet", "bnd_profiles"),
]

FILE_RE = re.compile(r"^part-(.+)-(?:b\d+|compact)-\d+\.(?:avro|parquet)$")


def discover_run_ids(spark: SparkSession, base_path: str) -> set[str]:
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    p = Path(base_path)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return set()
    rids: set[str] = set()
    it = fs.listFiles(p, True)
    while it.hasNext():
        m = FILE_RE.match(it.next().getPath().getName())
        if m:
            rids.add(m.group(1))
    return rids


def count_files(spark: SparkSession, base_path: str, fmt: str, run_id: str) -> tuple[int, int]:
    ext = "avro" if fmt == "avro" else "parquet"
    pat = re.compile(rf"^part-{re.escape(run_id)}-(?:b\d+|compact)-\d+\.{re.escape(ext)}$")
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    p = Path(base_path)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return 0, 0
    by_dir: dict[str, int] = {}
    it = fs.listFiles(p, True)
    while it.hasNext():
        fp = it.next().getPath()
        if pat.match(fp.getName()):
            d = fp.getParent().toString()
            by_dir[d] = by_dir.get(d, 0) + 1
    tot = sum(by_dir.values())
    comp_dirs = sum(1 for c in by_dir.values() if c >= 2)
    return tot, comp_dirs


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="", help="Compact only this run_id")
    ap.add_argument("--all-runs", action="store_true", help="Compact every run_id across all tables")
    ap.add_argument("--min-files", type=int, default=2, help="Only compact partitions with >= N files")
    ap.add_argument("--dry-run", action="store_true", help="Report file counts without modifying HDFS")
    args = ap.parse_args()

    if not args.run_id and not args.all_runs:
        raise SystemExit("Pass --run-id <ID> or --all-runs")

    spark = (
        SparkSession.builder.appName("seismic-compact-tiny-files")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    grand_before = 0
    grand_after = 0
    for base_path, fmt, tag in TARGETS:
        rids = [args.run_id] if args.run_id else sorted(discover_run_ids(spark, base_path))
        for rid in rids:
            if args.dry_run:
                tot, dirs = count_files(spark, base_path, fmt, rid)
                if dirs > 0:
                    print(f"[dry-run] {tag:16s} run_id={rid:24s} files={tot:5d} -> compactable_dirs={dirs}", flush=True)
            else:
                b, a = compact_run_partition_files(spark, base_path, fmt, rid, tag, min_files_to_compact=args.min_files)
                grand_before += b
                grand_after += a

    if not args.dry_run:
        print(f"[compact DONE] Total rolled: {grand_before} files -> {grand_after} files", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
