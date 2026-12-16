# CS330 Project 25 – Giám sát chất lượng không khí đô thị

Pipeline Big Data: sinh dữ liệu quan trắc mô phỏng (300 trạm, 20 khu vực),
lưu Raw trên HDFS, làm sạch và tổng hợp bằng PySpark, ghi Clean/Serving
dạng Parquet, cảnh báo PM2.5 theo khu vực/giờ, phát hiện mất tín hiệu,
join thời tiết, dashboard Streamlit, benchmark S/M/L.

## Cấu trúc
- `src/generate_data.py` – sinh dữ liệu sample/S/M/L + manifest SHA-256
- `src/pipeline.py` – pipeline PySpark Raw -> Clean -> Serving
- `src/rules.py` + `tests/` – quy tắc nghiệp vụ và unit test
- `validation/reference_validate.py` – đối chứng độc lập bằng Pandas
- `scripts/run_hdfs_demo.sh` – khởi động HDFS, đưa dữ liệu mẫu lên Raw
- `scripts/benchmark.py` – benchmark baseline vs cache, 3 lần lặp, trung vị
- `dashboard/app.py` – dashboard Streamlit
- `notebook/Project25_HDFS_PySpark_Colab.ipynb` – thực hành trên Colab
- `data/sample/` – bộ mẫu 3 giờ (10.800 bản ghi theo lịch)
- `output/dashboard/` – CSV nhỏ + summary.json của lần chạy mẫu
- `evidence/` – log chạy thật HDFS/PySpark/benchmark
- `report/`, `slides/` – báo cáo Word/PDF và PowerPoint/PDF
- `HUONG_DAN_THUC_HANH_TU_SO_0.md` – hướng dẫn cài WSL2/Ubuntu/Java/
  Hadoop/Spark và thực hành từng bước trên Windows

## Chạy nhanh (đã có Java 17, Hadoop 3.5.0, Spark 3.5.3)
```bash
python3 -m unittest discover -s tests -v
python3 validation/reference_validate.py data/sample
bash scripts/run_hdfs_demo.sh
spark-submit --master 'local[2]' src/pipeline.py \
  --input-root hdfs://localhost:9000/user/student/air_quality/raw \
  --output-root hdfs://localhost:9000/user/student/air_quality/warehouse \
  --export-root output/dashboard --show-plan
streamlit run dashboard/app.py
```

## Lưu ý trung thực dữ liệu
Dữ liệu hoàn toàn mô phỏng. Ngưỡng PM2.5 > 50 µg/m³ và tối thiểu 3 trạm
là quy tắc thực hành của đề, không phải AQI chính thức hay khuyến cáo
y tế. HDFS/Spark chạy pseudo-distributed/local một máy để học, không
chứng minh khả năng chịu lỗi của cụm nhiều máy.
