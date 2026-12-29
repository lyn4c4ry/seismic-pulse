import csv, math
from datetime import datetime, timezone

S_WAVE_KMS = 3.5
def dist_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))

def iso_ms(s):
    d = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.astimezone(timezone.utc).timestamp() * 1000)

cities = list(csv.DictReader(open("data/cities.csv", encoding="utf-8")))
catalog = {}
for row in csv.DictReader(open("data/catalog_feed.csv", encoding="utf-8")):
    ev_id = row["event_id"]
    if ev_id in ("38443183", "38457511"):
        if ev_id not in catalog or int(row["version"]) > int(catalog[ev_id]["version"]):
            catalog[ev_id] = row

def get_col(row, name):
    for k, v in row.items():
        if k and k.split(".")[-1].strip().lower() == name:
            return v.strip() if isinstance(v, str) else v
    return None

rows = [r for r in csv.DictReader(open("exp5b_alerts.csv", encoding="utf-8")) if get_col(r, "run_id")]
if not rows:
    print("\n[lead_time_s] M6.4/M7.1 ile eslesen eew_magnitude tahmini bulunamadi.")
else:
    for r in rows:
        ev_id = get_col(r, "catalog_event_id")
        ev = catalog[ev_id]
        origin_ms = iso_ms(ev["origin_time"])
        alert_ms = int(get_col(r, "emitted_wall_ms")) - int(get_col(r, "replay_offset_ms"))
        print(f"\n=== {get_col(r, 'run_id')} | model={get_col(r, 'model_version')} | event=M{ev['magnitude']} ({ev_id}) | pred={float(get_col(r, 'prediction')):.2f} | alerted={get_col(r, 'alerted')} ===")
        print(f"alert_delay_after_origin={(alert_ms - origin_ms)/1000:.2f} s")
        for c in cities:
            h_km = dist_km(float(ev["lat"]), float(ev["lon"]), float(c["lat"]), float(c["lon"]))
            hyp_km = math.hypot(h_km, float(ev["depth_km"]))
            s_arr_ms = origin_ms + hyp_km / S_WAVE_KMS * 1000.0
            lt = (s_arr_ms - alert_ms) / 1000.0
            flag = "  [BLIND ZONE]" if lt < 0 else ""
            print(f"  {c['city']:18s}  dist={hyp_km:6.1f} km  lead_time={lt:+6.2f} s{flag}")