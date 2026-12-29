from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F
import log_experiment as le

OUT = "hdfs://namenode:8020/seismic/bounded/experiment_runs"
spark = (
    SparkSession.builder.appName("log-experiment-exp6-backfill")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

existing = set()
try:
    existing = {r["run_id"] for r in spark.read.parquet(OUT).select("run_id").distinct().collect()}
except Exception:
    pass

def ms_to_dt(ms):
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)

# exp1_14d_bounded gercek duvar saati araligini predictions Parquet'ten cek
b_start_ms, b_end_ms = 1797778000000, 1797779200000
try:
    agg = (
        spark.read.parquet("hdfs://namenode:8020/seismic/bounded/predictions_avro")
        .filter(F.col("run_id") == "exp1_14d_bounded")
        .agg(F.min("emitted_wall_ms").alias("mn"), F.max("emitted_wall_ms").alias("mx"))
        .collect()[0]
    )
    if agg["mn"] and agg["mx"]:
        b_start_ms, b_end_ms = int(agg["mn"]), int(agg["mx"])
except Exception:
    pass

commit = le.git_commit()

# (run_id, run_kind, rule_version, model_versions, source_offsets, replay_speed, replay_offset_ms, reorder_lateness_ms, start_ms, end_ms)
records = [
    ("exp1_14d_live",      "live",    "v1", "eew_magnitude:v1,v2;forecast_m3_7d:v1,v2", "2019-07-04T00:00:00Z..2019-07-18T00:00:00Z", "max",     235562045090, 1000, 1797779389552, 1797783954898),
    ("exp1_14d_bounded",   "bounded", "v1", "eew_magnitude:v1,v2;forecast_m3_7d:v1,v2", "2019-07-04T00:00:00Z..2019-07-18T00:00:00Z", "bounded", 0,            1000, b_start_ms,    b_end_ms),
    ("exp3_m71_v2",        "live",    "v2", "eew_magnitude:v1,v2",                      "2019-07-06T02:45:00Z..2019-07-06T03:45:00Z", "max",     235306729171, 1000, 1797692894298, 1797693005329),
    ("exp3_m71_v2_uc3",    "live",    "v2", "forecast_m3_7d:v1,v2",                     "2019-06-06T00:00:00Z..2019-07-14T00:00:00Z", "max",     237908617125, 0,    1797693061406, 1797693066378),
    ("exp4_m71_clean",     "live",    "v1", "eew_magnitude:v1,v2",                      "2019-07-06T02:45:00Z..2019-07-06T03:45:00Z", "max",     235306729171, 1000, 1797688047688, 1797688219649),
    ("exp4_m71_clean_uc3", "live",    "v1", "forecast_m3_7d:v1,v2",                     "2019-06-06T00:00:00Z..2019-07-14T00:00:00Z", "max",     237908617125, 0,    1797688291036, 1797688296955),
    ("exp4_m71_ft",        "live",    "v1", "eew_magnitude:v1,v2",                      "2019-07-06T02:45:00Z..2019-07-06T03:45:00Z", "max",     235306729171, 1000, 1797691097647, 1797691245730),
    ("exp4_m71_ft_uc3",    "live",    "v1", "forecast_m3_7d:v1,v2",                     "2019-06-06T00:00:00Z..2019-07-14T00:00:00Z", "max",     237908617125, 0,    1797691352015, 1797691379961),
    ("exp5_14d_p1",        "bounded", "v1", "uc1_p1_12parts",                           "2019-07-04T00:00:00Z..2019-07-18T00:00:00Z", "max",     0,            1000, 1797770562919, 1797777949851),
    ("exp5_14d_p2",        "bounded", "v1", "uc1_p2_12parts",                           "2019-07-04T00:00:00Z..2019-07-18T00:00:00Z", "max",     0,            1000, 1797766362381, 1797770515292),
    ("exp5_14d_p4",        "bounded", "v1", "uc1_p4_12parts",                           "2019-07-04T00:00:00Z..2019-07-18T00:00:00Z", "max",     0,            1000, 1797763648300, 1797766329588),
]

rows = []
for rid, kind, rv, mvs, offs, spd, roff, lat, s_ms, e_ms in records:
    if rid in existing:
        print(f"[skip] already logged: {rid}")
        continue
    rows.append((
        rid, "A", kind, "v1", commit, rv, "v1", mvs, offs, spd,
        int(roff), int(lat), ms_to_dt(s_ms), ms_to_dt(e_ms)
    ))

if rows:
    spark.createDataFrame(rows, schema=le.SCHEMA).coalesce(1).write.mode("append").parquet(OUT)
    print(f"[experiment_runs] Appended {len(rows)} rows -> {OUT}")
else:
    print("[experiment_runs] Nothing to append; all runs already logged.")

spark.stop()