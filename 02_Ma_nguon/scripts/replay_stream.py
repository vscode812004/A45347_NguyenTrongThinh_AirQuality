"""Phát lại air.csv thành micro-batch file stream theo tốc độ cấu hình.

Ví dụ: python3 scripts/replay_stream.py --input data/sample/air.csv \
  --output output/stream_in --rate 100 --limit 3000
Mỗi giây ghi một tệp batch_XXXX.csv chứa tối đa --rate dòng; thư mục này
là nguồn file stream cho scripts/stream_job.py (thay Kafka khi chưa có cụm).
"""
import argparse, csv, time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--input", required=True)
ap.add_argument("--output", required=True)
ap.add_argument("--rate", type=int, default=100, help="sự kiện/giây")
ap.add_argument("--limit", type=int, default=3000)
args = ap.parse_args()

rows = list(csv.reader(open(args.input, encoding="utf-8")))
header, data = rows[0], rows[1:1 + args.limit]
out = Path(args.output); out.mkdir(parents=True, exist_ok=True)
start = time.time(); sent = 0
for i in range(0, len(data), args.rate):
    batch = data[i:i + args.rate]
    tmp = out / f".batch_{i // args.rate:04d}.tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(header); w.writerows(batch)
    tmp.rename(out / f"batch_{i // args.rate:04d}.csv")
    sent += len(batch)
    print(f"sent={sent} elapsed={time.time()-start:.1f}s rate={args.rate}/s", flush=True)
    time.sleep(1.0)
print(f"REPLAY_DONE sent={sent} seconds={time.time()-start:.1f} rate={args.rate}")
