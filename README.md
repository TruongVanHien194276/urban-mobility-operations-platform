# Urban Mobility Operations Platform

Phân tích vận hành xe đạp công cộng ở New York, dự báo nhu cầu theo trạm và giờ, rồi mô phỏng phương án điều phối xe

## Bài toán

- Dữ liệu chuyến đi cho biết nhu cầu đã được phục vụ, theo thời gian và trạm
- GBFS station status cho biết số xe và chỗ trống quan sát được tại thời điểm lấy mẫu
- Thời tiết bổ sung bối cảnh cho phân tích và dự báo
- Dự báo số lượt lấy và trả xe trong giờ tiếp theo, sau đó tính phương án điều phối có ràng buộc sức chứa và quãng đường
- Không gọi số chuyến đã hoàn thành là toàn bộ nhu cầu, hoặc suy ra chính xác thời gian hết xe từ snapshot rời rạc

## Nguồn

- [Citi Bike System Data](https://citibikenyc.com/system-data) — CSV lịch sử chuyến đi, tải theo tháng
- [Citi Bike GBFS discovery](https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json) — tìm URL station information và station status đang dùng
- [Open-Meteo Historical Weather](https://open-meteo.com/en/docs/historical-weather-api) — thời tiết giờ trong lịch sử
- [Open-Meteo Historical Forecast](https://open-meteo.com/en/docs/historical-forecast-api) — dữ liệu forecast từng có tại thời điểm dự báo để tránh leakage
- [Citi Bike Data Sharing Policy](https://citibikenyc.com/data-sharing-policy) — kiểm tra trước khi công bố dữ liệu hoặc ảnh demo

Giới hạn ban đầu: 1 tháng trip history, 50–100 trạm, GBFS poll theo TTL trong 2–4 tuần, rồi mở rộng 3–6 tháng nếu máy chạy ổn

## Kiến trúc mục tiêu

```mermaid
flowchart LR
    A[Citi Bike CSV] --> B[Raw Parquet + manifest]
    C[GBFS status] --> D[Redpanda]
    E[Open-Meteo] --> B
    D --> F[Streaming consumer]
    B --> G[Iceberg Bronze]
    F --> G
    G --> H[PySpark Silver]
    H --> I[PostgreSQL staging]
    I --> J[dbt Gold]
    J --> K[Power BI Cloud snapshot]
    J --> L[Features + MLflow]
    L --> M[Forecast + OR-Tools]
    J --> N[FastAPI]
    M --> N
    N --> O[React web]
    P[Airflow] --> B
    P --> H
    P --> J
    P --> L
```

## Stack và vai trò

| Mảng | Công nghệ | Dùng để làm gì |
|---|---|---|
| Ingestion | Python, httpx, PyArrow | API/CSV, hợp đồng dữ liệu, Parquet, manifest |
| Streaming | Redpanda, Kafka client | GBFS station status, replay và consumer offset |
| Lakehouse | Apache Iceberg, PySpark local | Bronze/Silver, schema evolution, MERGE |
| Warehouse | PostgreSQL, dbt Core | Gold marts, test, lineage, serving data nhỏ |
| Orchestration | Airflow local | Batch DAG, retry, backfill và quality gate |
| BI | Power BI Cloud | Executive, station, operations, forecast, data quality |
| ML | scikit-learn, LightGBM, PyTorch, MLflow | Baseline, PatchTST, Graph WaveNet, registry |
| Optimization | OR-Tools | Mô phỏng phân bổ xe bằng min-cost flow |
| Platform | FastAPI, React, TypeScript, Vite, TanStack Query, ECharts, MapLibre | API và web dashboard |
| Delivery | Docker Compose profiles, GitHub Actions, Terraform | Môi trường, CI và thiết kế triển khai cloud tùy chọn |

Backend dùng FastAPI, Node.js chỉ chạy toolchain React/Vite; không cần thêm Express khi chưa có nghiệp vụ riêng cho Node

## Giới hạn máy

- Máy đã kiểm tra: Apple M3, RAM 8 GB, Docker được cấp khoảng 3,8 GiB, ổ còn khoảng 123 GiB lúc lập kế hoạch
- Chạy từng profile: batch/lakehouse, streaming, warehouse, ML, web; tắt profile cũ trước khi mở profile mới
- Spark `local[2]`, driver 1–2 GiB, xử lý theo tháng hoặc theo tuần, không `collect()` toàn bộ raw vào RAM
- PyTorch CPU/MPS với top 50 trạm, sequence ngắn, batch nhỏ, early stopping
- Power BI Cloud ưu tiên upload snapshot Gold gắn ngày và nguồn, tránh phụ thuộc Mac hoặc cloud billing khi demo
- Dữ liệu raw, credential, model checkpoint lớn và output tạm nằm ngoài Git

## Chi phí: mặc định 0 USD

| Phần | Cách dùng không mất phí | Giới hạn cần nhớ |
|---|---|---|
| Citi Bike | Tải trip CSV và đọc GBFS công khai | Không đăng raw dataset lên Git, tuân thủ data sharing policy |
| Open-Meteo | Free API cho portfolio phi thương mại | Dưới 10.000 request/ngày và ghi nguồn dữ liệu |
| Lake, stream, warehouse, ML | Chạy local bằng phần mềm mã nguồn mở | Dùng ổ đĩa, RAM, điện và internet của máy |
| Docker Desktop | Docker Personal cho cá nhân | Không mua Pro cho project này |
| GitHub Actions | Repo public với standard runner | Không upload raw/model lớn làm artifact |
| Power BI Cloud | Tạo report cá nhân trong My workspace nếu tài khoản có license Free | Cần tài khoản work/school đủ điều kiện; Gmail cá nhân không đăng ký trực tiếp; Free không share report bằng tính năng Pro |
| React demo | GitHub Pages cho repo public, chỉ build static snapshot | FastAPI vẫn chạy local, Pages không host backend |
| Terraform | Viết/kiểm tra cấu hình cloud tùy chọn | Không `apply`, không bật billing, không tạo cloud resource |

Không cần thẻ thanh toán hay gói trả phí để hoàn thành bản portfolio local này; nếu không có tài khoản Power BI Free hợp lệ, dùng web dashboard làm BI chính và giữ Power BI là nhánh tùy chọn

## Bắt đầu

```bash
cd /Users/hoangyugi001/Documents/Coder/urban-mobility-operations-platform
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python scripts/check_gbfs.py
```

Lệnh cuối kiểm tra discovery feed, không tải lịch sử chuyến đi và không tạo chi phí cloud

Xem kế hoạch và lệnh theo từng tuần trong [ROADMAP.md](ROADMAP.md)

## Tuần 3 — Batch trip ingestion

```bash
source .venv/bin/activate
python -m pip install -e ".[dev]"
python -m urban_mobility.ingest.trips --month 2026-02 --dry-run
python -m urban_mobility.ingest.trips --month 2026-02 \
  --sample-zip data/tmp/week1/202602-trip-sample.zip --execute
MOBILITY_ALLOW_NETWORK=true python -m urban_mobility.ingest.trips \
  --month 2026-02 --execute
```

- Dry-run không gọi mạng; sample ghi riêng vào `data/tmp/week3/smoke`
- Bản đầy đủ ghi vào `data/raw/trips/month=2026-02/version=<SHA-16>/`; `current.json` trỏ tới version mới nhất
- Tải vào `.partial`, hỗ trợ resume bằng ETag/HTTP Range, kiểm tra CRC trước khi đổi thành `.zip`
- Mỗi CSV thành một Parquet part; CSV được đọc theo batch 20.000 dòng, `ride_id` trùng được đếm bằng SQLite tạm trên đĩa
- Manifest của bản đầy đủ đã chạy nằm ở [reports/week3/2026-02_manifest.json](reports/week3/2026-02_manifest.json): 1.219.444 dòng, 2 CSV/Parquet part, 0 `ride_id` trùng, 0 timestamp parse lỗi
- ZIP nguồn và Parquet đã được đối chiếu SHA-256 và row count với manifest; raw data nằm ngoài Git

## Tuần 4 — GBFS và thời tiết

```bash
source .venv/bin/activate
python -m urban_mobility.ingest.gbfs --once
python -m urban_mobility.ingest.gbfs --minutes 15
python -m urban_mobility.ingest.weather --date 2026-02-01
```

- GBFS discovery quyết định URL hiện hành của `station_information` và `station_status`; collector không hardcode hai feed con
- Metadata trạm được lưu một lần mỗi ngày UTC; status poll theo TTL và publish atomically thành raw JSON, JSONL đã dedupe và manifest
- Mỗi status row giữ `fetched_at`, feed `last_updated`, station `last_reported`, latency, freshness và cờ `station_late`
- `capacity_gap` chỉ là tín hiệu đối soát vì bikes + docks không được giả định luôn bằng capacity
- Open-Meteo lưu 24 giờ UTC theo ngày và dùng checksum ổn định; `generationtime_ms` không làm phát sinh version dữ liệu mới
- Bằng chứng tại [reports/week4/summary.json](reports/week4/summary.json): 2.519 trạm, một phiên 15 snapshot liên tục theo TTL 60 giây và weather đủ 24 giờ
- Raw GBFS giữ toàn bộ trạm; cohort 50 trạm chỉ được áp dụng ở bước transform tuần sau

## Tuần 1 — Kiểm tra nguồn

Kết quả dưới đây là bằng chứng của **mẫu 8 MiB** lấy từ phần đầu ZIP `202602-citibike-tripdata.zip`, không phải thống kê của cả tháng 02/2026

| Nguồn | Đã kiểm tra | Kết quả và phạm vi |
|---|---|---|
| Citi Bike trip | `reports/week1/trip_archive_inventory.json` và `trip_profile.json` | ZIP tháng 02/2026 có 2 CSV cùng 13 cột theo HTTP Range; mẫu 8 MiB chứa 42.722 chuyến trong CSV đầu, thời gian nguồn từ 2026-01-31 23:17 đến 2026-02-14 18:59, 1.959 mã trạm bắt đầu chuyến |
| GBFS discovery | `reports/week1/gbfs_profile.json` | Version 2.3, 2.519 trạm ở cả station information/status, TTL 60 giây, 0 station ID trùng trong mỗi feed tại lần kiểm tra |
| Open-Meteo | `reports/week1/weather_profile.json` | 24 giờ UTC ngày 2026-02-01, nhiệt độ °C, lượng mưa mm, tốc độ gió km/h |
| Cohort | `reports/week1/selected_stations_gbfs.csv` | 50 trạm có nhiều pickup trong mẫu và còn ghép được với GBFS hiện tại |

- ZIP mẫu hợp lệ: `data/tmp/week1/202602-trip-sample.zip`, 8.388.590 byte, SHA-256 `d961eadaf35a9e42856a0303bdbb475d1773e984e72f040ef801402e62a2ecb7`
- ZIP nguồn đầy đủ dài 237.639.864 byte; chỉ danh mục ZIP và header của cả 2 CSV được đọc qua HTTP Range, chưa tải đủ để đếm toàn bộ chuyến
- Mẫu có 51 chuyến thiếu `start_station_id` và 52 chuyến thiếu `end_station_id`; 42.671 chuyến có mã trạm bắt đầu
- `member` 39.496, `casual` 3.226; 0 `ride_id` trùng trong 42.722 dòng mẫu
- Các con số trên không được dùng làm KPI của cả tháng hoặc để kết luận về toàn bộ hệ thống

### Khóa nối và timezone

- Trip `start_station_id`/`end_station_id` dùng mã ngắn như `6170.02`, tương ứng với GBFS `station_information.short_name`
- GBFS `station_information.station_id` là UUID, vì vậy không nối trực tiếp với trip station ID
- Trong 50 mã trạm có pickup cao nhất ở mẫu, 48 mã còn khớp với `short_name` của GBFS hiện tại; cohort được chọn từ 50 mã khớp đầu tiên theo thứ hạng
- GBFS là snapshot tháng 11/2026 còn trip là mẫu tháng 02/2026; tên trạm, sức chứa và tình trạng trạm hiện tại không tự động đại diện cho thời điểm chuyến đi
- Trip timestamps không ghi timezone trong chuỗi nguồn; tạm giả định giờ địa phương `America/New_York`, kiểm tra kỹ DST trước khi chuyển sang UTC ở Silver
- GBFS `last_updated` và `last_reported` là epoch seconds UTC; weather profile được yêu cầu theo UTC

Schema đầy đủ đã quan sát trong hai profile JSON; các trường chính và ý nghĩa nằm ở [`reports/week1/data_dictionary_v1.csv`](reports/week1/data_dictionary_v1.csv)

### Câu hỏi business

1. Trạm nào có nhiều pickup và return nhất theo giờ và ngày trong tuần
2. Trạm nào có chênh lệch pickup–return lớn trong giờ cao điểm
3. Khi đã thu đủ GBFS snapshots, trạm nào thường được quan sát hết xe hoặc hết dock
4. Member/casual và thời tiết liên quan thế nào đến số chuyến đã phục vụ
5. Dự báo theo trạm–giờ có cải thiện mô phỏng điều phối so với không điều phối và heuristic đơn giản không

### KPI và target ML v1

| Tên | Grain | Định nghĩa | Giới hạn |
|---|---|---|---|
| Pickups | station × hour | Đếm chuyến có `start_station_id` tại giờ bắt đầu | Chỉ chuyến đã phục vụ |
| Returns | station × hour | Đếm chuyến có `end_station_id` tại giờ kết thúc | Không tính chuyến thiếu end station |
| Imbalance | station × hour | `pickups - returns` | Không phải số xe tồn kho thực tế |
| Observed empty rate | station × snapshot | Trong các snapshot `is_renting = true`, tỷ lệ có `num_bikes_available = 0` | Không suy ra thời lượng hết xe liên tục |
| Observed full rate | station × snapshot | Trong các snapshot `is_returning = true`, tỷ lệ có `num_docks_available = 0` | Không suy ra thời lượng đầy dock liên tục |
| `pickups_next_hour` | station × target hour | Số pickup của giờ tiếp theo | Target dự báo đầu tiên |
| `returns_next_hour` | station × target hour | Số return của giờ tiếp theo | Target dự báo thứ hai |

- Không đặt target `lost demand` vì trip history không ghi lượt khách không thuê được xe
- Weather thực tế dùng để phân tích lịch sử; khi train dự báo phải dùng forecast thời tiết từng có tại thời điểm dự báo để tránh leakage
- Một GBFS snapshot chỉ cho trạng thái quan sát tại lúc lấy mẫu, không chứng minh trạm hết xe trong toàn bộ khoảng giữa hai lần poll
- Không đăng raw ZIP/CSV lên Git hoặc phân phối như dataset độc lập; báo cáo phi thương mại phải tuân thủ [Citi Bike Data Sharing Policy](https://citibikenyc.com/data-sharing-policy)
- Open-Meteo Free API chỉ dùng cho mục đích phi thương mại trong giới hạn request, cần ghi nguồn khi công bố phân tích theo [điều khoản Open-Meteo](https://open-meteo.com/en/terms)

## Trạng thái

- Tuần 1–6 đã hoàn thành: inventory nguồn, repo/CI, raw ingestion, Iceberg Bronze và Silver
- Bronze chạy Spark `local[2]`, giới hạn driver 2 GiB và giữ lineage theo source version/file/run
- Rerun cùng source version không append thêm dữ liệu hoặc tạo Iceberg snapshot mới
- Silver chuẩn hóa UTC/New York, giữ station SCD2, quarantine reason và reconciliation theo run
- Rerun Silver dùng Iceberg `MERGE` và không tạo duplicate current key
- Pipeline, dashboard, model và web là đầu ra của các tuần sau; chưa được coi là đã hoàn thành
