"""Idempotent, atomic HDFS Avro/Parquet writer for Spark foreachBatch sinks.

Guarantees:
  - No tiny-file explosion (coalesce(1) per batch).
  - Exactly-once on crash/restart: deterministic filenames per (run_id, batch_id)
    committed via atomic HDFS rename, so a replayed micro-batch overwrites its
    own output rather than duplicating rows in Hive or scorer.py.
"""
from __future__ import annotations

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