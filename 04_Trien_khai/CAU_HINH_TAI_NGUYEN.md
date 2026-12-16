# Cấu hình tài nguyên đã chạy thật

- Java OpenJDK 17, Hadoop 3.5.0 (HDFS pseudo-distributed, 1 NameNode + 1 DataNode, replication=1)
- Spark 3.5.3 bin-without-hadoop, master local[2], driver memory 2 GB, shuffle partitions 8 (benchmark)
- Python 3.12; máy thực nghiệm: VM Linux, RAM khả dụng hạn chế (ghi rõ là mô phỏng một máy,
  không tuyên bố cụm phân tán/chịu lỗi nhiều node)
- Batch: scripts/run_hdfs_demo.sh + src/pipeline.py; Stream: scripts/replay_stream.py
  (100 event/s, burst 300/s) + scripts/stream_job.py (watermark 30 phút, checkpoint)
