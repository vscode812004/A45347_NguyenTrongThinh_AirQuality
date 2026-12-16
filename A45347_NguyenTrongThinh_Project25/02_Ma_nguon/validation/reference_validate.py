"""Đối chứng độc lập bằng Pandas cho bộ mẫu.

Mục đích: kiểm tra logic làm sạch/tổng hợp bằng một công cụ khác với
PySpark. Nếu hai cách tính cho cùng kết quả, logic đáng tin hơn.
Chạy: python3 validation/reference_validate.py [thư_mục_dữ_liệu]
"""

import json
import sys
from pathlib import Path

import pandas as pd

root = Path(sys.argv[1] if len(sys.argv) > 1 else "data/sample")
air = pd.read_csv(root / "air.csv", parse_dates=["event_time", "ingest_time"])
stations = pd.read_csv(root / "stations.csv")
weather = pd.read_csv(root / "weather.csv", parse_dates=["hour_utc"])
episodes = pd.read_csv(root / "episodes.csv", parse_dates=["start_time", "end_time"])

raw = len(air)
valid_mask = (
    air["event_id"].notna() & air["station_id"].notna()
    & air["event_time"].notna() & air["ingest_time"].notna()
    & (air["pm25_ug_m3"] >= 0) & (air["pm10_ug_m3"] >= 0)
    & air["temp_c"].between(-20, 60) & air["humidity_pct"].between(0, 100)
)
invalid = int((~valid_mask).sum())
known = air[valid_mask]
unknown = int((~known["station_id"].isin(stations["station_id"])).sum())
known = known[known["station_id"].isin(stations["station_id"])]
known = known.sort_values("ingest_time")
duplicate = int(known.duplicated("event_id").sum())
clean = known.drop_duplicates("event_id", keep="first").copy()
clean = clean.merge(stations, on="station_id", how="left")
clean["hour_utc"] = clean["event_time"].dt.floor("h")

station_hour = (clean.groupby(["station_id", "zone_id", "hour_utc"])["pm25_ug_m3"]
                .mean().rename("station_pm25_avg").reset_index())
zone_hour = (station_hour.groupby(["zone_id", "hour_utc"])
             .agg(avg_pm25=("station_pm25_avg", "mean"),
                  station_count=("station_id", "nunique"))
             .reset_index())
zone_hour["status"] = [
    "INSUFFICIENT_DATA" if c < 3 else ("ALERT" if a > 50 else "NORMAL")
    for a, c in zip(zone_hour["avg_pm25"], zone_hour["station_count"])
]
zone_hour = zone_hour.merge(weather, on=["zone_id", "hour_utc"], how="left")

clean_sorted = clean.sort_values(["station_id", "event_time"])
gap_min = (clean_sorted.groupby("station_id")["event_time"].diff()
           .dt.total_seconds() / 60)
gaps = int((gap_min > 15).sum())

def in_episode(row):
    ep = episodes[episodes["zone_id"] == row["zone_id"]]
    return bool(((ep["start_time"] <= row["hour_utc"])
                 & (row["hour_utc"] < ep["end_time"])).any())

zone_hour["truth"] = zone_hour.apply(in_episode, axis=1)
zone_hour["pred"] = zone_hour["status"] == "ALERT"
tp = int((zone_hour["pred"] & zone_hour["truth"]).sum())
fp = int((zone_hour["pred"] & ~zone_hour["truth"]).sum())
fn = int((~zone_hour["pred"] & zone_hour["truth"]).sum())
tn = int((~zone_hour["pred"] & ~zone_hour["truth"]).sum())
corr = float(zone_hour["avg_pm25"].corr(zone_hour["rain_mm"]))

result = {
    "raw_rows": raw,
    "invalid_rows": invalid,
    "unknown_station_rows": unknown,
    "duplicate_rows": duplicate,
    "clean_rows": int(len(clean)),
    "balance_ok": raw == invalid + unknown + duplicate + len(clean),
    "clean_rate_pct": round(100 * len(clean) / raw, 2),
    "zone_hours": int(len(zone_hour)),
    "alert_zone_hours": int((zone_hour["status"] == "ALERT").sum()),
    "gaps_over_15min": gaps,
    "tp": tp, "fp": fp, "fn": fn, "tn": tn,
    "corr_pm25_rain": round(corr, 4),
    "alerts": zone_hour.loc[zone_hour["status"] == "ALERT",
                            ["zone_id", "hour_utc", "avg_pm25", "station_count"]]
    .assign(hour_utc=lambda d: d["hour_utc"].astype(str),
            avg_pm25=lambda d: d["avg_pm25"].round(2))
    .to_dict("records"),
}
print(json.dumps(result, indent=2, ensure_ascii=False))
