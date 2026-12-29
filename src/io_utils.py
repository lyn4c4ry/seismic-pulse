"""Idempotent, atomic HDFS Avro/Parquet writer & tiny-file compactor for Spark sinks.

Guarantees:
  - Per-batch coalesce(1) plus post-run / rolling partition compaction
    (compact_run_partition_files) to avoid tiny-file explosion in HDFS (Section 9 Pitfall #4).
  - Exactly-once on crash/restart: deterministic filenames per (run_id, batch_id)
    committed via atomic HDFS rename, so a replayed micro-batch overwrites its
    own output rather than duplicating rows in Hive or scorer.py.
"""
from __future__ import annotations

import re
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession


def atomic_write_batch(
    spark: SparkSession,
    df: DataFrame,
    base_path: str,
    fmt: str,
    partition_cols: Sequence[str],
    run_id: str,
    batch_id: int,
    tag: str,
) -> int:
    """Write a micro-batch DataFrame to HDFS atomically. Returns row count written."""
    count = df.count()
    if count == 0:
        return 0

    ext = "avro" if fmt == "avro" else "parquet"
    staging_str = f"hdfs://namenode:8020/seismic/_staging/{run_id}/{tag}_b{batch_id:06d}"

    writer = df.coalesce(1).write.mode("overwrite").format(fmt)
    if fmt == "avro":
        writer = writer.option("compression", "deflate")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(staging_str)

    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path

    staging_path = Path(staging_str)
    base_hdfs = Path(base_path)
    fs = base_hdfs.getFileSystem(hconf)

    staging_prefix = staging_path.toUri().getPath().rstrip("/") + "/"
    base_prefix = base_hdfs.toUri().getPath().rstrip("/")

    it = fs.listFiles(staging_path, True)
    per_dir_idx: dict[str, int] = {}
    while it.hasNext():
        status = it.next()
        src_path = status.getPath()
        name = src_path.getName()
        if not name.endswith(f".{ext}"):
            continue
        rel = src_path.toUri().getPath()[len(staging_prefix):]
        rel_dir = rel.rsplit("/", 1)[0] if "/" in rel else ""
        idx = per_dir_idx.get(rel_dir, 0)
        per_dir_idx[rel_dir] = idx + 1

        target_dir = Path(f"{base_prefix}/{rel_dir}" if rel_dir else base_prefix)
        if not fs.exists(target_dir):
            fs.mkdirs(target_dir)

        target_file = Path(target_dir, f"part-{run_id}-b{batch_id:06d}-{idx:02d}.{ext}")
        if fs.exists(target_file):
            fs.delete(target_file, False)
        fs.rename(src_path, target_file)

    fs.delete(staging_path, True)
    return count


def compact_run_partition_files(
    spark: SparkSession,
    base_path: str,
    fmt: str,
    run_id: str,
    tag: str,
    min_files_to_compact: int = 2,
) -> tuple[int, int]:
    """Roll many small per-batch files of a single run_id into 1 file per leaf partition.

    Only touches files matching `part-{run_id}-*.{ext}`, leaving all other runs intact.
    Returns (files_before, files_after) for the compacted partitions.
    """
    ext = "avro" if fmt == "avro" else "parquet"
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path

    base_hdfs = Path(base_path)
    fs = base_hdfs.getFileSystem(hconf)
    if not fs.exists(base_hdfs):
        return 0, 0

    pat = re.compile(rf"^part-{re.escape(run_id)}-(?:b\d+|compact)-\d+\.{re.escape(ext)}$")
    by_dir: dict[str, list] = {}
    it = fs.listFiles(base_hdfs, True)
    while it.hasNext():
        status = it.next()
        p = status.getPath()
        if pat.match(p.getName()):
            parent_str = p.getParent().toString()
            by_dir.setdefault(parent_str, []).append(p)

    before_total = 0
    after_total = 0
    for idx_dir, (dir_str, files) in enumerate(sorted(by_dir.items())):
        if len(files) < min_files_to_compact:
            continue
        before_total += len(files)
        file_strs = [f.toString() for f in files]
        staging_str = f"hdfs://namenode:8020/seismic/_staging/{run_id}/compact_{tag}_{idx_dir:04d}"
        staging_path = Path(staging_str)

        df = spark.read.format(fmt).load(file_strs)
        writer = df.coalesce(1).write.mode("overwrite").format(fmt)
        if fmt == "avro":
            writer = writer.option("compression", "deflate")
        writer.save(staging_str)

        new_files = []
        sit = fs.listFiles(staging_path, False)
        while sit.hasNext():
            sp = sit.next().getPath()
            if sp.getName().endswith(f".{ext}"):
                new_files.append(sp)

        if new_files:
            target_dir = Path(dir_str)
            tmp_target = Path(target_dir, f".tmp-compact-{run_id}.{ext}")
            final_target = Path(target_dir, f"part-{run_id}-compact-00.{ext}")
            if fs.exists(tmp_target):
                fs.delete(tmp_target, False)
            fs.rename(new_files[0], tmp_target)
            for old_f in files:
                if fs.exists(old_f):
                    fs.delete(old_f, False)
            if fs.exists(final_target):
                fs.delete(final_target, False)
            fs.rename(tmp_target, final_target)
            after_total += 1
        fs.delete(staging_path, True)

    if before_total:
        print(
            f"[compact {run_id}/{tag}] rolled {before_total} tiny {ext} files -> {after_total} files under {base_path}",
            flush=True,
        )
    return before_total, after_total