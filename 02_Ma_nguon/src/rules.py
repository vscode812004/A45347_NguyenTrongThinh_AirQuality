"""Quy tắc nghiệp vụ thuần Python của Project 25.

Tách riêng khỏi PySpark để kiểm thử nhanh bằng unittest mà không cần
khởi động JVM. Pipeline PySpark áp dụng đúng các ngưỡng này.
"""

ALERT_PM25_THRESHOLD = 50.0   # µg/m3, ngưỡng mô phỏng của đề bài
MIN_STATIONS = 3              # số trạm hợp lệ tối thiểu để kết luận khu vực
GAP_MINUTES = 15              # khoảng trống lớn hơn mức này = nghi mất tín hiệu


def is_valid_reading(pm25, pm10, temp_c, humidity_pct):
    """Một bản ghi hợp lệ khi mọi chỉ số nằm trong miền kiểm tra."""
    if pm25 is None or pm10 is None or temp_c is None or humidity_pct is None:
        return False
    return (
        pm25 >= 0
        and pm10 >= 0
        and -20 <= temp_c <= 60
        and 0 <= humidity_pct <= 100
    )


def zone_status(avg_pm25, station_count):
    """Trạng thái khu vực/giờ.

    Ít hơn 3 trạm thì không kết luận (INSUFFICIENT_DATA) thay vì gắn nhãn
    bình thường. Cảnh báo khi trung bình LỚN HƠN 50, không phải >= 50.
    """
    if station_count < MIN_STATIONS:
        return "INSUFFICIENT_DATA"
    if avg_pm25 is not None and avg_pm25 > ALERT_PM25_THRESHOLD:
        return "ALERT"
    return "NORMAL"


def is_gap(previous_minutes, current_minutes):
    """True nếu khoảng cách giữa hai bản tin liên tiếp vượt 15 phút."""
    return (current_minutes - previous_minutes) > GAP_MINUTES


def is_late(event_minutes, ingest_minutes, threshold_minutes=30):
    """Sự kiện đến muộn khi ingest chậm hơn event quá ngưỡng cho phép."""
    return (ingest_minutes - event_minutes) > threshold_minutes
