"""Append a single run record to HDFS /seismic/bounded/experiment_runs/ (Parquet)."""
from __future__ import annotations

import argparse
import subprocess
from datetime import datetime, timezone

from pyspark.sql import SparkSession, types as T

SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("track", T.StringType(), False),
    T.StructField("run_kind", T.StringType(), False),
    T.StructField("assets_version", T.StringType(), False),
    T.StructField("code_commit", T.StringType(), False),
    T.StructField("rule_version", T.StringType(), False),
    T.StructField("feature_version", T.StringType(), False),
    T.StructField("model_versions", T.StringType(), False),
    T.StructField("source_offsets", T.StringType(), False),
    T.StructField("replay_speed", T.StringType(), False),
    T.StructField("replay_offset_ms", T.LongType(), True),
    T.StructField("reorder_lateness_ms", T.LongType(), True),
    T.StructField("start_time", T.TimestampType(), False),
    T.StructField("end_time", T.TimestampType(), False),
])


def parse_ts(s: str) -> datetime:
    if not s or s == "now":
        return datetime.now(timezone.utc)
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc)


def git_commit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL
        ).decode().strip()
    except Exception:
        return "local-dev"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--track", default="A")
    ap.add_argument("--run-kind", choices=["live", "bounded"], required=True)
    ap.add_argument("--assets-version", default="v1")
    ap.add_argument("--code-commit", default="")
    ap.add_argument("--rule-version", default="v1")
    ap.add_argument("--feature-version", default="v1")
    ap.add_argument("--model-versions", default="")
    ap.add_argument("--source-offsets", default="earliest")
    ap.add_argument("--replay-speed", default="bounded")
    ap.add_argument("--replay-offset-ms", type=int, default=0)
    ap.add_argument("--reorder-lateness-ms", type=int, default=0)
    ap.add_argument("--start-time", default="now")
    ap.add_argument("--end-time", default="now")
    ap.add_argument("--out", default="hdfs://namenode:8020/seismic/bounded/experiment_runs")
    args = ap.parse_args()

    commit = args.code_commit or git_commit()
    spark = (
        SparkSession.builder.appName(f"log-experiment-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    row = [(
        args.run_id,
        args.track,
        args.run_kind,
        args.assets_version,
        commit,
        args.rule_version,
        args.feature_version,
        args.model_versions,
        args.source_offsets,
        args.replay_speed,
        args.replay_offset_ms,
        args.reorder_lateness_ms,
        parse_ts(args.start_time),
        parse_ts(args.end_time),
    )]
    spark.createDataFrame(row, schema=SCHEMA).coalesce(1).write.mode("append").parquet(args.out)
    print(f"[experiment_runs] Logged run_id={args.run_id} ({args.run_kind}) -> {args.out}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()