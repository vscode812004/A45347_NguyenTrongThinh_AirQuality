"""Pipeline PySpark cho CS330 Project 25 – Air Quality.

Luồng xử lý (Raw -> Clean -> Serving):
  1. Đọc CSV Raw với schema tường minh (local hoặc hdfs://...).
  2. Phân loại bản ghi: lỗi miền giá trị / trạm không tồn tại / trùng /
     sạch. Bốn nhóm loại trừ nhau nên đối soát được:
         raw = invalid + unknown + duplicate + clean
  3. Ghi Clean dạng Parquet rồi ĐỌC LẠI để chứng minh kho lưu trữ được
     dùng thật, không chỉ ghi cho có.
  4. Tổng hợp PM2.5 theo trạm/giờ, rồi khu vực/giờ (mỗi trạm trọng số
     bằng nhau), gắn trạng thái ALERT / NORMAL / INSUFFICIENT_DATA.
  5. Phát hiện mất tín hiệu bằng hàm lag, join thời tiết, Spark SQL theo
     ngày, đối chứng đợt bụi ground truth.
  6. Ghi Serving Parquet + xuất CSV nhỏ cho dashboard + summary.json.

Chạy local:
  spark-submit --master 'local[2]' src/pipeline.py \
      --input-root data/sample --output-root output/warehouse \
      --export-root output/dashboard --show-plan
Chạy với HDFS (đường dẫn bắt đầu bằng hdfs://):
  spark-submit --master 'local[2]' src/pipeline.py \
      --input-root hdfs://localhost:9000/user/student/air_quality/raw \
      --output-root hdfs://localhost:9000/user/student/air_quality/warehouse \
      --export-root output/dashboard
"""

import argparse
import json
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, StringType, StructField,
                               StructType, TimestampType)

AIR_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("station_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("ingest_time", TimestampType()),
    StructField("pm25_ug_m3", DoubleType()),
    StructField("pm10_ug_m3", DoubleType()),
    StructField("temp_c", DoubleType()),
    StructField("humidity_pct", DoubleType()),
])
STATION_SCHEMA = StructType([
    StructField("station_id", StringType()),
    StructField("zone_id", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
])
WEATHER_SCHEMA = StructType([
    StructField("zone_id", StringType()),
    StructField("hour_utc", TimestampType()),
    StructField("wind_m_s", DoubleType()),
    StructField("rain_mm", DoubleType()),
])
EPISODE_SCHEMA = StructType([
    StructField("episode_id", StringType()),
    StructField("zone_id", StringType()),
    StructField("start_time", TimestampType()),
    StructField("end_time", TimestampType()),
    StructField("severity", StringType()),
])


def normalize_root(root):
    """Đường dẫn không có scheme được hiểu là local (file://).

    Tránh phụ thuộc fs.defaultFS: khi HDFS là mặc định, đường dẫn tương
    đối kiểu output/dashboard sẽ vô tình ghi lên HDFS thay vì máy local.
    Muốn dùng HDFS phải ghi rõ hdfs://... trong tham số.
    """
    if "://" in root:
        return root
    from pathlib import Path
    return Path(root).resolve().as_uri()


def join(root, name):
    return root.rstrip("/") + "/" + name


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-root", required=True)
    ap.add_argument("--output-root", required=True)
    ap.add_argument("--export-root", required=True)
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--shuffle-partitions", type=int, default=4)
    ap.add_argument("--cache-clean", action="store_true",
                    help="Cache Clean Parquet trong bộ nhớ (dùng cho benchmark)")
    ap.add_argument("--show-plan", action="store_true")
    args = ap.parse_args()
    args.input_root = normalize_root(args.input_root)
    args.output_root = normalize_root(args.output_root)
    export_is_local = "://" not in args.export_root
    args.export_root = normalize_root(args.export_root)

    t0 = time.time()
    spark = (SparkSession.builder
             .appName("CS330-Project25-AirQuality")
             .master(args.master)
             .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    summary = {"spark_version": spark.version, "master": args.master,
               "shuffle_partitions": args.shuffle_partitions,
               "input_root": args.input_root, "output_root": args.output_root}

    def read_csv(name, schema):
        return (spark.read.option("header", True).schema(schema)
                .csv(join(args.input_root, name)))

    air = read_csv("air.csv", AIR_SCHEMA)
    stations = read_csv("stations.csv", STATION_SCHEMA)
    weather = read_csv("weather.csv", WEATHER_SCHEMA)
    episodes = read_csv("episodes.csv", EPISODE_SCHEMA)

    raw_rows = air.count()

    # --- Phân loại chất lượng dữ liệu ---
    valid_cond = (
        F.col("event_id").isNotNull() & F.col("station_id").isNotNull()
        & F.col("event_time").isNotNull() & F.col("ingest_time").isNotNull()
        & (F.col("pm25_ug_m3") >= 0) & (F.col("pm10_ug_m3") >= 0)
        & F.col("temp_c").between(-20, 60)
        & F.col("humidity_pct").between(0, 100)
    )
    invalid = air.filter(~valid_cond)
    valid = air.filter(valid_cond)
    unknown = valid.join(stations.select("station_id"), "station_id", "left_anti")
    known = valid.join(stations.select("station_id"), "station_id", "left_semi")

    # Trùng event_id: giữ bản đến trước (ingest_time nhỏ nhất).
    w = Window.partitionBy("event_id").orderBy(F.col("ingest_time").asc())
    ranked = known.withColumn("rn", F.row_number().over(w))
    duplicate = ranked.filter(F.col("rn") > 1).drop("rn")
    clean = (ranked.filter(F.col("rn") == 1).drop("rn")
             .join(stations, "station_id", "left")
             .withColumn("hour_utc", F.date_trunc("hour", F.col("event_time"))))

    counts = {"raw_rows": raw_rows, "invalid_rows": invalid.count(),
              "unknown_station_rows": unknown.count(),
              "duplicate_rows": duplicate.count(), "clean_rows": clean.count()}
    counts["balance_ok"] = (
        counts["raw_rows"] == counts["invalid_rows"]
        + counts["unknown_station_rows"] + counts["duplicate_rows"]
        + counts["clean_rows"])
    summary["counts"] = counts
    print("COUNTS", json.dumps(counts))

    # --- Ghi quarantine + Clean Parquet, rồi đọc lại Clean ---
    for name, df in [("quarantine/invalid", invalid),
                     ("quarantine/unknown_station", unknown),
                     ("quarantine/duplicate", duplicate)]:
        df.write.mode("overwrite").parquet(join(args.output_root, name))
    clean_path = join(args.output_root, "clean/air")
    clean.write.mode("overwrite").parquet(clean_path)
    clean = spark.read.parquet(clean_path)
    if args.cache_clean:
        clean = clean.cache()
        clean.count()  # materialize cache
    summary["clean_partitions"] = clean.rdd.getNumPartitions()

    # --- Tổng hợp trạm/giờ -> khu vực/giờ ---
    station_hour = (clean.groupBy("station_id", "zone_id", "hour_utc")
                    .agg(F.avg("pm25_ug_m3").alias("station_pm25_avg"),
                         F.count("*").alias("sample_count")))
    zone_hour = (station_hour.groupBy("zone_id", "hour_utc")
                 .agg(F.avg("station_pm25_avg").alias("avg_pm25"),
                      F.countDistinct("station_id").alias("station_count"),
                      F.sum("sample_count").alias("sample_count"))
                 .withColumn("status",
                             F.when(F.col("station_count") < 3, "INSUFFICIENT_DATA")
                              .when(F.col("avg_pm25") > 50, "ALERT")
                              .otherwise("NORMAL"))
                 .join(weather, ["zone_id", "hour_utc"], "left")
                 .withColumn("rain_group",
                             F.when(F.col("rain_mm").isNull(), "UNKNOWN")
                              .when(F.col("rain_mm") > 0, "RAIN")
                              .otherwise("NO_RAIN")))
    if args.show_plan:
        zone_hour.explain(True)

    # --- Mất tín hiệu: lag trong từng trạm ---
    w_gap = Window.partitionBy("station_id").orderBy("event_time")
    gaps = (clean.withColumn("prev_time", F.lag("event_time").over(w_gap))
            .withColumn("gap_minutes",
                        (F.unix_timestamp("event_time")
                         - F.unix_timestamp("prev_time")) / 60.0)
            .filter(F.col("gap_minutes") > 15)
            .select("station_id", "zone_id", "prev_time",
                    F.col("event_time").alias("next_time"), "gap_minutes"))

    # --- Spark SQL: KPI theo ngày ---
    zone_hour.createOrReplaceTempView("zone_hourly_serving")
    daily = spark.sql("""
        SELECT zone_id, CAST(hour_utc AS DATE) AS day_utc,
               ROUND(AVG(avg_pm25), 2) AS avg_pm25,
               ROUND(MAX(avg_pm25), 2) AS max_hourly_pm25,
               SUM(CASE WHEN status = 'ALERT' THEN 1 ELSE 0 END) AS alert_hours,
               SUM(CASE WHEN status = 'INSUFFICIENT_DATA' THEN 1 ELSE 0 END)
                   AS insufficient_hours
        FROM zone_hourly_serving
        GROUP BY zone_id, CAST(hour_utc AS DATE)
        ORDER BY day_utc, zone_id
    """)

    rain_compare = (zone_hour.groupBy("rain_group")
                    .agg(F.count("*").alias("zone_hours"),
                         F.round(F.avg("avg_pm25"), 2).alias("avg_pm25"))
                    .orderBy("rain_group"))
    corr = zone_hour.stat.corr("avg_pm25", "rain_mm")

    # --- Đối chứng đợt bụi ground truth theo zone-hour ---
    truth = (zone_hour.join(
        episodes,
        (zone_hour.zone_id == episodes.zone_id)
        & (zone_hour.hour_utc >= episodes.start_time)
        & (zone_hour.hour_utc < episodes.end_time), "left")
        .groupBy(zone_hour.zone_id, zone_hour.hour_utc, zone_hour.status)
        .agg(F.max(F.when(F.col("episode_id").isNotNull(), 1).otherwise(0))
             .alias("is_episode")))
    conf = truth.agg(
        F.sum(F.when((F.col("status") == "ALERT") & (F.col("is_episode") == 1), 1)
              .otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("status") == "ALERT") & (F.col("is_episode") == 0), 1)
              .otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("status") != "ALERT") & (F.col("is_episode") == 1), 1)
              .otherwise(0)).alias("fn"),
        F.sum(F.when((F.col("status") != "ALERT") & (F.col("is_episode") == 0), 1)
              .otherwise(0)).alias("tn"),
    ).first().asDict()

    # --- Ghi Serving + xuất CSV cho dashboard ---
    zone_hour.write.mode("overwrite").parquet(
        join(args.output_root, "serving/zone_hourly"))
    daily.write.mode("overwrite").parquet(
        join(args.output_root, "serving/daily_zone"))
    gaps.write.mode("overwrite").parquet(
        join(args.output_root, "quality/station_gaps"))

    zone_hour.orderBy("zone_id", "hour_utc").coalesce(1).write.mode("overwrite") \
        .option("header", True).csv(join(args.export_root, "zone_hourly"))
    daily.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(join(args.export_root, "daily_zone"))
    gaps.orderBy("station_id").coalesce(1).write.mode("overwrite") \
        .option("header", True).csv(join(args.export_root, "station_gaps"))
    rain_compare.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(join(args.export_root, "rain_compare"))
    stations.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(join(args.export_root, "stations"))

    alerts = (zone_hour.filter(F.col("status") == "ALERT")
              .orderBy("zone_id", "hour_utc")
              .select("zone_id", F.col("hour_utc").cast("string").alias("hour_utc"),
                      F.round("avg_pm25", 2).alias("avg_pm25"), "station_count")
              .collect())
    summary.update({
        "zone_hours": zone_hour.count(),
        "alert_zone_hours": len(alerts),
        "alerts": [r.asDict() for r in alerts],
        "gaps_over_15min": gaps.count(),
        "confusion": {k: int(v) for k, v in conf.items()},
        "corr_pm25_rain": round(corr, 4) if corr is not None else None,
        "rain_compare": [r.asDict() for r in rain_compare.collect()],
        "elapsed_seconds": round(time.time() - t0, 2),
    })
    print("SUMMARY", json.dumps(summary, ensure_ascii=False))

    # summary.json ghi cạnh export-root (local) để dễ thu thập minh chứng.
    if export_is_local:
        from pathlib import Path
        from urllib.parse import urlparse, unquote
        p = Path(unquote(urlparse(args.export_root).path))
        p.mkdir(parents=True, exist_ok=True)
        (p / "summary.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
