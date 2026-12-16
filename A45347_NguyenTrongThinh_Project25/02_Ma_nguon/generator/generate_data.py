"""Sinh dữ liệu mô phỏng Air Quality cho CS330 Project 25.

Dữ liệu hoàn toàn giả lập theo đặc tả trong báo cáo: 300 trạm, 20 khu vực,
lịch đo 5 phút/lần. Ba mức quy mô:
  S = 6 ngày  ->   518.400 bản ghi theo lịch
  M = 30 ngày -> 2.592.000 bản ghi theo lịch
  L = 60 ngày -> 5.184.000 bản ghi theo lịch
Bộ mẫu (sample) = 3 giờ -> 10.800 bản ghi theo lịch, đủ nhỏ để kiểm tra
logic nhưng vẫn có đủ 60 zone-hour (20 khu vực x 3 giờ).

Lỗi được tiêm có kiểm soát để kiểm thử chất lượng dữ liệu:
  - khoảng 1% bản ghi lỗi (PM âm hoặc độ ẩm ngoài miền),
  - khoảng 1% bản ghi trùng (cùng event_id, ingest muộn hơn),
  - khoảng 2% sự kiện đến muộn,
  - 5 trạm mất tín hiệu 20 phút (khoảng trống 25 phút giữa hai bản tin),
  - đợt bụi đối chứng (ground truth) lưu riêng trong episodes.csv.

Mọi lần chạy đều ghi manifest.json gồm seed, số dòng, dung lượng và
SHA-256 từng tệp để tái lập và đối soát.

Ví dụ:
  python3 src/generate_data.py --scale sample --output data/sample
  python3 src/generate_data.py --scale L --output data/L
"""

import argparse
import csv
import hashlib
import json
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

STATIONS = 300
ZONES = 20
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
SCALES_HOURS = {"sample": 3, "S": 6 * 24, "M": 30 * 24, "L": 60 * 24}


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scale", choices=sorted(SCALES_HOURS), default="sample")
    ap.add_argument("--output", required=True)
    ap.add_argument("--seed", type=int, default=25)
    ap.add_argument("--n", type=int, default=None,
                    help="Số bản ghi đích; quy đổi sang số giờ đầy đủ")
    ap.add_argument("--start", default="2026-01-01",
                    help="Ngày bắt đầu YYYY-MM-DD (UTC)")
    ap.add_argument("--end", default=None,
                    help="Ngày kết thúc YYYY-MM-DD (UTC); ưu tiên hơn --scale")
    ap.add_argument("--batch-size", type=int, default=10000)
    ap.add_argument("--rate", type=int, default=100,
                    help="Tốc độ phát lại sự kiện/giây cho stream demo")
    ap.add_argument("--invalid-rate", type=float, default=0.01)
    ap.add_argument("--duplicate-rate", type=float, default=0.01)
    ap.add_argument("--late-rate", type=float, default=0.02)
    args = ap.parse_args()

    global START
    START = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    rng = random.Random(args.seed)
    hours = SCALES_HOURS[args.scale]
    if args.end:
        end = datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        hours = max(1, int((end - START).total_seconds() // 3600))
    elif args.n:
        hours = max(1, math.ceil(args.n / (STATIONS * 12)))
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)

    # --- Danh mục trạm: 15 trạm/khu vực, tọa độ mô phỏng quanh một lưới ---
    stations = []
    for i in range(1, STATIONS + 1):
        zone = (i - 1) // 15 + 1
        lat = 21.00 + (zone % 5) * 0.03 + rng.uniform(-0.008, 0.008)
        lon = 105.80 + (zone // 5) * 0.03 + rng.uniform(-0.008, 0.008)
        stations.append((f"ST{i:04d}", f"Z{zone:02d}", round(lat, 6), round(lon, 6)))
    zone_of = {s[0]: s[1] for s in stations}
    zone_base = {f"Z{z:02d}": rng.uniform(20, 34) for z in range(1, ZONES + 1)}

    # --- Thời tiết theo khu vực/giờ ---
    weather = {}
    with open(out / "weather.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["zone_id", "hour_utc", "wind_m_s", "rain_mm"])
        for h in range(hours):
            hour = START + timedelta(hours=h)
            for z in range(1, ZONES + 1):
                zone = f"Z{z:02d}"
                rain = round(rng.expovariate(1 / 2.0), 2) if rng.random() < 0.18 else 0.0
                wind = round(rng.uniform(0.5, 6.0), 2)
                weather[(zone, h)] = rain
                w.writerow([zone, hour.strftime("%Y-%m-%d %H:%M:%S"), wind, rain])

    # --- Đợt bụi đối chứng (ground truth, không dùng làm feature) ---
    episodes = []
    if args.scale == "sample":
        episodes.append(("EP001", "Z01", 1, 3, "HIGH"))  # giờ 1 và 2
    else:
        for k in range(15):
            zone = f"Z{rng.randint(1, ZONES):02d}"
            start_h = rng.randint(0, max(0, hours - 4))
            dur = rng.randint(1, 3)
            episodes.append((f"EP{k + 1:03d}", zone, start_h, start_h + dur, "HIGH"))
    with open(out / "episodes.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["episode_id", "zone_id", "start_time", "end_time", "severity"])
        for ep, zone, sh, eh, sev in episodes:
            w.writerow([ep, zone,
                        (START + timedelta(hours=sh)).strftime("%Y-%m-%d %H:%M:%S"),
                        (START + timedelta(hours=eh)).strftime("%Y-%m-%d %H:%M:%S"), sev])
    episode_boost = {}
    for _, zone, sh, eh, _ in episodes:
        for h in range(sh, eh):
            episode_boost[(zone, h)] = 42.0

    # --- Mất tín hiệu: 5 trạm đầu, bỏ 4 bản tin liên tiếp ở giờ thứ 1 ---
    outage_stations = {f"ST{i:04d}" for i in range(1, 6)}
    with open(out / "station_outages.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["outage_id", "station_id", "start_time", "end_time", "reason"])
        for i, st in enumerate(sorted(outage_stations), 1):
            w.writerow([f"OUT{i:03d}", st,
                        (START + timedelta(hours=1, minutes=5)).strftime("%Y-%m-%d %H:%M:%S"),
                        (START + timedelta(hours=1, minutes=25)).strftime("%Y-%m-%d %H:%M:%S"),
                        "SIMULATED_OUTAGE"])

    with open(out / "stations.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["station_id", "zone_id", "lat", "lon"])
        w.writerows(stations)

    # --- Bản ghi quan trắc ---
    scheduled = STATIONS * hours * 12
    n_invalid = round(scheduled * args.invalid_rate)
    n_duplicate = round(scheduled * args.duplicate_rate)
    rows = []
    seq = 0
    removed_outage = 0
    for h in range(hours):
        diurnal = 6.0 * math.sin((h % 24 - 6) / 24 * 2 * math.pi)
        for step in range(12):
            event = START + timedelta(hours=h, minutes=5 * step)
            for st, zone, _, _ in stations:
                seq += 1
                if st in outage_stations and h == 1 and 1 <= step <= 4:
                    removed_outage += 1
                    continue
                rain = weather[(zone, h)]
                pm25 = (zone_base[zone] + diurnal
                        + episode_boost.get((zone, h), 0.0)
                        - min(rain, 8.0) * 1.2
                        + rng.gauss(0, 4.0))
                pm25 = max(2.0, pm25)
                pm10 = pm25 * rng.uniform(1.3, 1.8)
                temp = 24 + 5 * math.sin((h % 24 - 9) / 24 * 2 * math.pi) + rng.gauss(0, 1.5)
                humidity = min(98.0, max(35.0, 72 - (temp - 24) * 2 + rng.gauss(0, 6)))
                late = rng.random() < args.late_rate
                ingest = event + timedelta(minutes=rng.randint(31, 90) if late
                                           else rng.randint(0, 3))
                rows.append([
                    f"EV{seq:09d}", st,
                    event.strftime("%Y-%m-%d %H:%M:%S"),
                    ingest.strftime("%Y-%m-%d %H:%M:%S"),
                    f"{pm25:.2f}", f"{pm10:.2f}", f"{temp:.2f}", f"{humidity:.2f}",
                ])

    # Tiêm bản ghi lỗi: sao chép một dòng thật rồi phá miền giá trị.
    invalid_rows = []
    for k in range(n_invalid):
        r = list(rows[rng.randrange(len(rows))])
        r[0] = f"EV9{k:08d}"
        if k % 2 == 0:
            r[4] = f"{-rng.uniform(1, 20):.2f}"       # PM2.5 âm
        else:
            r[7] = f"{rng.uniform(101, 140):.2f}"     # độ ẩm > 100%
        invalid_rows.append(r)

    # Tiêm bản ghi trùng: cùng event_id, ingest muộn hơn bản gốc.
    duplicate_rows = []
    for _ in range(n_duplicate):
        r = list(rows[rng.randrange(len(rows))])
        ingest = datetime.strptime(r[3], "%Y-%m-%d %H:%M:%S") + timedelta(minutes=7)
        r[3] = ingest.strftime("%Y-%m-%d %H:%M:%S")
        duplicate_rows.append(r)

    all_rows = rows + invalid_rows + duplicate_rows
    rng.shuffle(all_rows)
    with open(out / "air.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "station_id", "event_time", "ingest_time",
                    "pm25_ug_m3", "pm10_ug_m3", "temp_c", "humidity_pct"])
        w.writerows(all_rows)

    manifest = {
        "scale": args.scale,
        "seed": args.seed,
        "stations": STATIONS,
        "zones": ZONES,
        "hours": hours,
        "scheduled_records": scheduled,
        "removed_outage_records": removed_outage,
        "injected_invalid": n_invalid,
        "injected_duplicate": n_duplicate,
        "raw_air_rows": len(all_rows),
        "expected_clean_rows": len(rows),
        "requested_n": args.n,
        "start_utc": START.strftime("%Y-%m-%d %H:%M:%S"),
        "end_utc": (START + timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S"),
        "batch_size": args.batch_size,
        "rate_events_per_second": args.rate,
        "invalid_rate": args.invalid_rate,
        "duplicate_rate": args.duplicate_rate,
        "late_rate": args.late_rate,
        "files": {},
    }
    for name in ["air.csv", "stations.csv", "weather.csv", "episodes.csv",
                 "station_outages.csv"]:
        p = out / name
        manifest["files"][name] = {"bytes": p.stat().st_size, "sha256": sha256_of(p)}
    (out / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in
                      ["scale", "scheduled_records", "removed_outage_records",
                       "injected_invalid", "injected_duplicate",
                       "raw_air_rows", "expected_clean_rows"]}, indent=2))


if __name__ == "__main__":
    main()
