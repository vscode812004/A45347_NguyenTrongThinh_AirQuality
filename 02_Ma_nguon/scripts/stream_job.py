"""Structured Streaming: file stream -> PM2.5 trung bình khu vực/giờ.

Có event-time + watermark 30 phút + checkpoint; chạy lại với cùng
checkpoint không nhân đôi dữ liệu ở sink Parquet (append theo micro-batch
đã commit). Ví dụ:
  spark-submit --master 'local[2]' scripts/stream_job.py \
    --input output/stream_in --stations data/sample/stations.csv \
    --output output/stream_out --checkpoint output/stream_checkpoint
"""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, StringType, StructField,
                               StructType, TimestampType)

ap = argparse.ArgumentParser()
ap.add_argument("--input", required=True)
ap.add_argument("--stations", required=True)
ap.add_argument("--output", required=True)
ap.add_argument("--checkpoint", required=True)
args = ap.parse_args()

spark = (SparkSession.builder.appName("CS330-Project25-Stream")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()), StructField("station_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("ingest_time", TimestampType()),
    StructField("pm25_ug_m3", DoubleType()), StructField("pm10_ug_m3", DoubleType()),
    StructField("temp_c", DoubleType()), StructField("humidity_pct", DoubleType()),
])
stations = spark.read.csv(args.stations, header=True).select("station_id", "zone_id")
stream = (spark.readStream.schema(schema).option("header", "true")
          .csv(args.input)
          .filter((F.col("pm25_ug_m3") >= 0) & (F.col("humidity_pct").between(0, 100)))
          .withWatermark("event_time", "30 minutes")
          .join(F.broadcast(stations), "station_id")
          .groupBy(F.window("event_time", "1 hour"), "zone_id", "station_id")
          .agg(F.avg("pm25_ug_m3").alias("station_pm25"), F.count("*").alias("samples"))
          .groupBy("window", "zone_id")
          .agg(F.avg("station_pm25").alias("avg_pm25"),
               F.count("*").alias("station_count"),
               F.sum("samples").alias("sample_count"))
          .select(F.col("window.start").alias("hour_utc"), "zone_id",
                  F.round("avg_pm25", 2).alias("avg_pm25"),
                  "station_count", "sample_count"))
query = (stream.writeStream.format("parquet").outputMode("append")
         .option("path", args.output)
         .option("checkpointLocation", args.checkpoint)
         .trigger(availableNow=True).start())
query.awaitTermination()
print("STREAM_DONE", query.lastProgress)
spark.stop()
