"""Dashboard Streamlit cho Project 25.

Đọc các CSV nhỏ trong output/dashboard do pipeline xuất ra.
Chạy: streamlit run dashboard/app.py
"""

from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1] / "output" / "dashboard"


def read_csv_folder(name):
    files = sorted((ROOT / name).glob("part-*.csv"))
    if not files:
        st.error(f"Chưa có dữ liệu {name}. Hãy chạy pipeline trước.")
        st.stop()
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


st.set_page_config(page_title="CS330 Project 25 – Air Quality", layout="wide")
st.title("Giám sát chất lượng không khí đô thị")
st.caption("Dữ liệu mô phỏng – ngưỡng PM2.5 > 50 µg/m³ là ngưỡng thực hành, "
           "không phải AQI chính thức.")

zone_hour = read_csv_folder("zone_hourly")
zone_hour["hour_utc"] = pd.to_datetime(zone_hour["hour_utc"], utc=True)
zone_hour["hour_vn"] = zone_hour["hour_utc"].dt.tz_convert("Asia/Ho_Chi_Minh")
daily = read_csv_folder("daily_zone")
gaps = read_csv_folder("station_gaps")
stations = read_csv_folder("stations")
rain = read_csv_folder("rain_compare")

zone = st.sidebar.selectbox("Khu vực", sorted(zone_hour["zone_id"].unique()))
day = st.sidebar.selectbox(
    "Ngày (UTC)", sorted(zone_hour["hour_utc"].dt.date.unique()))
view = zone_hour[(zone_hour["zone_id"] == zone)
                 & (zone_hour["hour_utc"].dt.date == day)].sort_values("hour_utc")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Mẫu quan trắc (khu vực/ngày)", int(view["sample_count"].sum()))
c2.metric("PM2.5 giờ gần nhất (µg/m³)",
          f"{view['avg_pm25'].iloc[-1]:.1f}" if len(view) else "—")
c3.metric("Giờ cảnh báo", int((view["status"] == "ALERT").sum()))
c4.metric("Khoảng mất tín hiệu (toàn hệ thống)", len(gaps))

st.subheader(f"PM2.5 trung bình theo giờ – {zone}")
st.line_chart(view.set_index("hour_vn")["avg_pm25"])
st.dataframe(view, use_container_width=True)

st.subheader("Xếp hạng khu vực theo ngày")
st.dataframe(daily[daily["day_utc"] == str(day)]
             .sort_values("avg_pm25", ascending=False),
             use_container_width=True)

st.subheader("So sánh giờ mưa / không mưa (mô tả, không suy luận nhân quả)")
st.dataframe(rain, use_container_width=True)

st.subheader("Bản đồ điểm trạm (tọa độ mô phỏng)")
st.map(stations.rename(columns={"lat": "latitude", "lon": "longitude"}))

st.subheader("Danh sách cảnh báo")
st.dataframe(zone_hour[zone_hour["status"] == "ALERT"],
             use_container_width=True)
