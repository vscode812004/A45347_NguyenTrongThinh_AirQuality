# Schema dữ liệu Project 25

- air(event_id, station_id, event_time, ingest_time, pm25_ug_m3, pm10_ug_m3, temp_c, humidity_pct) — timestamp UTC
- stations(station_id, zone_id, lat, lon)
- weather(zone_id, hour_utc, wind_m_s, rain_mm)
- ground_truth/episodes(episode_id, zone_id, start_time, end_time, severity) — nhãn đối chứng, không dùng làm feature
- ground_truth/station_outages(outage_id, station_id, start_time, end_time, reason)

Tái tạo toàn bộ: `python3 generator/generate_data.py --scale L --seed 25 --rate 100 --output data/L`
(S=518.400, M=2.592.000, L=5.184.000 bản ghi theo lịch; manifest ghi seed/N/rate/bytes/SHA-256.)
