"""Benchmark truy vấn Spark trên Clean Parquet ở các mức S/M/L.

Thiết kế công bằng:
  - Cùng một truy vấn: tổng hợp trạm/giờ -> khu vực/giờ + KPI ngày.
  - Hai cấu hình: baseline (không cache) và cache Clean trong bộ nhớ.
  - Mỗi cấu hình chạy lặp --repeats lần (mặc định 3), báo cáo trung vị.
  - Thời gian khởi tạo SparkSession không tính vào thời gian truy vấn;
    lần cache đầu tiên (materialize) được ghi riêng.
  - Kết quả đầu ra hai cấu hình phải giống nhau (kiểm tra checksum đơn giản
    bằng tổng avg_pm25 làm tròn).

Điều kiện: đã chạy pipeline cho từng mức để có Clean Parquet tại
<warehouse-root>/<scale>/clean/air.

Ví dụ:
  spark-submit --master 'local[2]' scripts/benchmark.py \
      --warehouse-root output/warehouse_bench --scales S M L \
      --output evidence/benchmark_results.csv
"""

import argparse
import csv
import statistics
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def run_query(clean):
    station_hour = (clean.groupBy("station_id", "zone_id", "hour_utc")
                    .agg(F.avg("pm25_ug_m3").alias("station_pm25_avg")))
    zone_hour = (station_hour.groupBy("zone_id", "hour_utc")
                 .agg(F.avg("station_pm25_avg").alias("avg_pm25"),
                      F.countDistinct("station_id").alias("station_count")))
    daily = (zone_hour.withColumn("day_utc", F.to_date("hour_utc"))
             .groupBy("zone_id", "day_utc")
             .agg(F.avg("avg_pm25").alias("avg_pm25"),
                  F.max("avg_pm25").alias("max_hourly_pm25")))
    # Action duy nhất để buộc Spark thực thi toàn bộ lineage.
    row = daily.agg(F.count("*").alias("rows"),
                    F.round(F.sum("avg_pm25"), 2).alias("checksum")).first()
    return int(row["rows"]), float(row["checksum"])


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--warehouse-root", required=True)
    ap.add_argument("--scales", nargs="+", default=["S", "M", "L"])
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--shuffle-partitions", type=int, default=8)
    ap.add_argument("--output", required=True)
    args = ap.parse_args()
    if "://" not in args.warehouse_root:
        from pathlib import Path
        args.warehouse_root = Path(args.warehouse_root).resolve().as_uri()

    spark = (SparkSession.builder.appName("CS330-Project25-Benchmark")
             .master(args.master)
             .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", "2g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"BENCH spark={spark.version} master={args.master} "
          f"shuffle={args.shuffle_partitions} repeats={args.repeats}")

    rows_out = []
    for scale in args.scales:
        path = args.warehouse_root.rstrip("/") + f"/{scale}/clean/air"
        clean = spark.read.parquet(path)
        n = clean.count()
        partitions = clean.rdd.getNumPartitions()
        for config in ["baseline", "cache"]:
            df = clean
            materialize_s = ""
            if config == "cache":
                df = clean.cache()
                t = time.time()
                df.count()
                materialize_s = round(time.time() - t, 3)
            times, checksum = [], None
            for _ in range(args.repeats):
                t = time.time()
                _, checksum = run_query(df)
                times.append(round(time.time() - t, 3))
            median = statistics.median(times)
            rows_out.append({
                "scale": scale, "clean_rows": n, "partitions": partitions,
                "config": config, "runs_seconds": ";".join(map(str, times)),
                "median_seconds": round(median, 3),
                "records_per_second": round(n / median) if median else "",
                "cache_materialize_seconds": materialize_s,
                "checksum": checksum,
            })
            print("BENCH", rows_out[-1])
            if config == "cache":
                df.unpersist()
        # Hai cấu hình phải cho cùng kết quả.
        pair = [r for r in rows_out if r["scale"] == scale]
        assert pair[0]["checksum"] == pair[1]["checksum"], \
            f"Checksum lệch ở mức {scale}: {pair}"

    with open(args.output, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows_out[0].keys()))
        w.writeheader()
        w.writerows(rows_out)
    print("BENCH_DONE", args.output)
    spark.stop()


if __name__ == "__main__":
    main()
