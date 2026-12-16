# Đối chiếu đề Project 25 (CS330_10_Project_2026.docx) với sản phẩm

| Yêu cầu đề | Trạng thái |
|---|---|
| 300 trạm, 20 khu vực, 60 ngày, ~5 triệu mẫu (L=5.184.000 lịch) | Đạt, S/M/L chạy thật |
| Schema air/station/weather/episode | Đúng nguyên văn trường |
| 1% trùng, 1% PM âm/humidity ngoài miền, 2% late, 5 trạm mất tín hiệu, 15 đợt bụi 1–3h | Đạt (generator seed 25) |
| F01 kiểm tra miền/trùng/gap >15 phút | Đạt + quarantine + đối soát |
| F02 trung bình trạm/giờ → zone, trọng số bằng nhau, báo số mẫu/trạm | Đạt |
| F03 cảnh báo >50 và ≥3 trạm, thiếu trạm = insufficient data | Đạt + unit test ngưỡng =50 |
| F04 join weather, tương quan mô tả, mưa/không mưa, top zone/ngày | Đạt |
| F05 dashboard bản đồ/chuỗi giờ/cảnh báo, lọc khu vực/ngày | Đạt (Streamlit, hiển thị giờ Asia/Ho_Chi_Minh) |
| Raw HDFS → Spark → Clean/Serving, đọc lại kho đã ghi | Đạt, log thật |
| Benchmark S/M/L ≥3 lần, median, records/s, partition, tối ưu cache | Đạt, CSV thật |
| Stream 100 event/s, burst 300/s | Bổ sung: replay file stream + Structured Streaming watermark/checkpoint, chạy thật 3.000 sự kiện @300/s |
| Hồ sơ Phần C 01–06 | Đủ 6 thư mục trong gói này |
| Tên zip CS330_<MaLop>_NhomXX_Project25.zip | Chờ điền mã lớp/nhóm |

Chưa có: minh chứng chạy trên máy cá nhân sinh viên (WSL đang sửa),
họ tên/MSSV/nhóm/phân công chờ điền, cụm ≥2 worker/DataNode (đề cho phép
local[2] + 1 node nếu ghi rõ mô phỏng — báo cáo đã ghi rõ).
