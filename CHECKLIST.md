# CHECKLIST NỘP BÀI – CS330 PROJECT 25

## Trong gói này
- [x] Báo cáo Word + PDF (report/, 24 trang; bìa/mục lục/danh mục mỗi phần 1 trang)
- [x] PowerPoint + PDF (slides/, 12 slide 16:9)
- [x] Mã nguồn (src/, scripts/, dashboard/, tests/, validation/)
- [x] Notebook Colab (notebook/)
- [x] Dữ liệu mẫu + manifest SHA-256 (data/sample/)
- [x] Kết quả dashboard mẫu + hình (output/dashboard, output/figures)
- [x] Minh chứng chạy thật: evidence/hdfs_demo.log, pipeline_hdfs_sample.log,
      pipeline_S/M/L.log, benchmark_results.csv + benchmark.log
- [x] Hướng dẫn thực hành từ số 0 (HUONG_DAN_THUC_HANH_TU_SO_0.md)

## Anh cần tự làm trên máy cá nhân
- [ ] Bật ảo hóa (VT-x) trong BIOS, cài WSL2 + Ubuntu, chụp minh chứng 1
- [ ] Cài Java 17/Hadoop 3.5.0/Spark 3.5.3, chụp minh chứng 2
- [ ] Chạy HDFS demo + pipeline + dashboard theo hướng dẫn, chụp minh chứng 3–7
- [ ] Điền họ tên, MSSV, ngành vào bìa báo cáo + slide bìa (đang để placeholder)
- [ ] Đổi tên file nộp theo yêu cầu giảng viên (không dấu, không khoảng trắng thừa)

## Số liệu thật đã đo (môi trường thực nghiệm một máy)
- Mẫu: raw 10.996, lỗi 108, trùng 108, sạch 10.780, cảnh báo 2, gap 5,
  TP/FP/FN/TN = 2/0/0/58
- Benchmark trung vị: S 2,00→1,95 s; M 2,26→1,84 s; L 3,57→3,38 s
  (baseline→cache; chi phí materialize 4,39/6,22/11,94 s)
