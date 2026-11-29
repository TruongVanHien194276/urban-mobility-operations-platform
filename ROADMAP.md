# Roadmap — Urban Mobility Operations Platform

20 tuần, 8–12 giờ mỗi tuần, ưu tiên chạy local trên Mac M3 8 GB RAM, mặc định không bật billing hay dùng dịch vụ trả phí

Các lệnh ở tuần 2–20 là giao diện CLI dự kiến sẽ được code trong chính tuần đó, không phải lệnh đã tồn tại

## Đầu vào và đầu ra

- Input batch: CSV trip history của Citi Bike theo tháng
- Input stream: GBFS station information/status, poll theo TTL của feed
- Input bổ sung: Open-Meteo historical weather và historical forecast
- Output dữ liệu: Raw → Iceberg Bronze/Silver → PostgreSQL + dbt Gold
- Output phân tích: Power BI, SQL insights, bản đồ, biểu đồ vận hành và thống kê
- Output AI: dự báo pickup/return theo station-hour, khoảng p10/p50/p90, leaderboard và mô phỏng điều phối
- Output sản phẩm: FastAPI + React web, runbook, diagram, test và demo portfolio

Không dùng trip history để khẳng định nhu cầu bị mất do hết xe; không dùng weather thực tế của tương lai để train forecast tại thời điểm quá khứ

## Phạm vi và KPI

- Grain chuẩn: `station_id × hour_start_utc`, trình bày theo giờ New York trong BI
- Khóa trip: `ride_id`, khóa station: `station_id`, stream event: `station_id + last_reported + payload_hash`
- KPI: pickups, returns, observed empty/full snapshot rate, member share, median/p90 trip duration, demand imbalance, forecast MAE/WAPE, simulated service level
- Slice: ngày/giờ, borough hoặc vùng do mình định nghĩa, trạm, loại xe, member/casual, thời tiết
- Quality gate: key null/duplicate, timestamp lỗi, tọa độ ngoài vùng, duration âm, stock vượt capacity, feed trễ
- Quy tắc công bố: Git chỉ chứa code, dữ liệu tổng hợp và hình; raw CSV/GBFS không đưa vào Git

## Sơ đồ kho dữ liệu

```mermaid
erDiagram
    DIM_STATION ||--o{ FCT_TRIP : start_station
    DIM_STATION ||--o{ FCT_STATION_HOUR : station
    DIM_TIME ||--o{ FCT_STATION_HOUR : hour
    DIM_WEATHER ||--o{ FCT_STATION_HOUR : observed_hour
    FCT_STATION_HOUR ||--o{ MART_FORECAST : predicts
    FCT_STATION_HOUR ||--o{ MART_REBALANCE : optimizes
    DIM_STATION {
        string station_id PK
        string name
        float latitude
        float longitude
        int capacity
    }
    FCT_TRIP {
        string ride_id PK
        string start_station_id
        string end_station_id
        timestamp started_at_utc
        timestamp ended_at_utc
    }
    FCT_STATION_HOUR {
        string station_id
        timestamp hour_start_utc
        int pickups
        int returns
        int observed_empty_snapshots
    }
    MART_FORECAST {
        string station_id
        timestamp target_hour_utc
        float p10
        float p50
        float p90
        string model_version
    }
```

## Tuần 1 — Nguồn và bài toán

- Input: Citi Bike system data, GBFS discovery, Open-Meteo, chính sách chia sẻ dữ liệu
- Công nghệ: Python 3.13, SQL cơ bản, shell, Git
- Làm: chạy `python scripts/check_gbfs.py`; ghi schema trip CSV của 1 tháng, station/status schema, TTL, timezone, license; chọn 50–100 trạm và 4–6 câu hỏi vận hành
- Code: script nguồn phải lấy URL feed từ GBFS discovery, không hardcode station status URL; dùng `timeout`, `User-Agent` và kiểm tra feed còn đủ trường
- Output: source inventory, data dictionary v1, câu hỏi business, KPI/target ML, sơ đồ kiến trúc v1
- Xong khi: xác nhận có dữ liệu trip và status, ghi được giới hạn suy luận và điều kiện sử dụng

## Tuần 2 — Repo, môi trường và hợp đồng dữ liệu

- Input: inventory và schema tuần 1
- Công nghệ: `uv` hoặc `venv`, pytest, Ruff, Pydantic, Docker Compose, GitHub Actions
- Làm: tạo `src/urban_mobility`, `tests`, `config`, `sql`, `infra`, `apps`; pin dependency; `.env.example`; CLI `--dry-run`; test schema/URL/date; CI lint/test offline
- Code: `Settings` đọc env, `TripRecord` và `StationStatus` validate type/timezone, exception có reason code; CLI phải in kế hoạch trước khi chạy network hoặc ghi dữ liệu
- Chạy: `python -m ruff check . && python -m pytest -q`; `docker compose config --quiet`
- Output: package import được, CI xanh, không cần credential để chạy test
- Xong khi: clone mới `make check` chạy được và raw/secret bị `.gitignore` chặn

## Tuần 3 — Batch trip ingestion

- Input: một tháng Citi Bike trip ZIP/CSV
- Công nghệ: Python, httpx, PyArrow, Parquet, SHA-256
- Làm: download có retry/rate limit; stream ZIP/CSV theo chunk; parse timestamp; giữ raw columns; ghi `data/raw/trips/month=YYYY-MM/part-*.parquet`; manifest gồm URL, ETag, checksum, row count, run ID
- Code: tải vào file `.partial`, verify ZIP/checksum, rồi rename atomically; `--month` và `--dry-run`; không ghi đè kỳ cũ nếu checksum đổi mà chưa tạo version mới
- Chạy: `python -m urban_mobility.ingest.trips --month YYYY-MM --dry-run`, sau đó thêm `--execute`
- Output: raw partition + manifest + profiling số dòng, null, duplicate ride ID
- Xong khi: rerun cùng tháng không nhân đôi; phiên bản nguồn thay đổi được lưu vết

## Tuần 4 — GBFS và thời tiết

- Input: GBFS station information/status, Open-Meteo hourly weather
- Công nghệ: Python, httpx, Pydantic, Parquet, UTC
- Làm: poll GBFS theo TTL, lưu `fetched_at`, `last_updated`, `last_reported`; lấy station metadata hằng ngày; weather theo ngày/giờ; lọc 50–100 trạm lúc transform, giữ raw đầy đủ theo phiên ngắn
- Code: `fetch_json(url, timeout, retry)`; dedupe status bằng station/time/hash; đối chiếu `num_bikes_available + num_docks_available` với capacity nhưng không giả định luôn bằng nhau
- Chạy: `python -m urban_mobility.ingest.gbfs --minutes 15`, `python -m urban_mobility.ingest.weather --date YYYY-MM-DD`
- Output: raw JSONL/Parquet, latency/freshness log, station inventory và weather hourly
- Xong khi: mất mạng không làm hỏng partition; snapshot cũ và feed trễ được đánh dấu

## Tuần 5 — Lakehouse Bronze

- Input: raw trip, GBFS, weather và manifest
- Công nghệ: Apache Iceberg, PySpark local, Parquet
- Làm: tạo catalog local; append Bronze theo source/ingestion time; thêm metadata `_run_id`, `_source_file`, `_ingested_at`; khóa write một job một lúc
- Code: Spark session `local[2]`, driver ≤2 GiB; `spark.sql` tạo Iceberg tables; ingest bằng chunk/partition thay vì toàn bộ tháng một lần
- Chạy: `python -m urban_mobility.lake.bronze --source trips --month YYYY-MM`
- Output: 3 Bronze tables, count/checksum đối chiếu manifest, snapshot history
- Xong khi: rerun không ghi thêm cùng source version; append version mới có lineage rõ

## Tuần 6 — Silver sạch và có lịch sử

- Input: Bronze
- Công nghệ: PySpark DataFrame, Iceberg MERGE, pytest
- Làm: chuẩn hóa UTC và local hour New York; map station ID; xử lý trip thiếu station, duration âm, tọa độ bất thường; station metadata dạng SCD2; quarantine có reason
- Code: `MERGE INTO silver.trips` theo `ride_id` + source version; window chọn record mới nhất; mọi reject ghi `quarantine_reason`
- Chạy: `python -m urban_mobility.lake.silver --month YYYY-MM`
- Output: Silver trips/status/weather/station + quarantine + bảng đối soát
- Xong khi: `raw = accepted + quarantined` theo từng run và current key không duplicate

## Tuần 7 — Warehouse và dbt Gold

- Input: Silver subset đã kiểm định
- Công nghệ: PostgreSQL, PostGIS, H3 Python, dbt-postgres, SQL, dimensional modeling
- Làm: export theo tháng từ Silver sang Postgres staging; tạo `dim_station`, `dim_time`, `dim_weather`, `fct_trip`, `fct_station_hour`; thêm H3 cell cho trạm và PostGIS geometry/index để query trạm trong bán kính; mart station ops, trend, geography, DQ
- Code: dbt incremental models với unique key; test `not_null`, `unique`, `relationships`, accepted range; metric SQL cùng grain, timezone và unit
- Chạy: `dbt build --project-dir transform --profiles-dir transform`, `dbt docs generate --project-dir transform --profiles-dir transform`
- Output: Gold marts, dbt lineage, ERD, metric dictionary, bản đồ H3 và benchmark query không/có spatial index
- Xong khi: trip count trong Gold khớp Silver theo cùng filter và không cộng trùng spend/ride qua joins

## Tuần 8 — Streaming station status

- Input: GBFS status polling
- Công nghệ: Redpanda Kafka API, Python producer, Spark Structured Streaming hoặc consumer nhẹ
- Làm: topic `station-status-v1`, partition key station ID, replay fixture; parse event time, watermark, dead-letter; upsert latest status và ghi hourly aggregate; theo dõi poll gap, source lag và consumer lag
- Code: producer phát `event_id` ổn định; sink idempotent theo event ID; lưu checkpoint và offset; test out-of-order/duplicate
- Chạy: `docker compose --profile stream up -d redpanda`; `python -m urban_mobility.stream.producer --minutes 5`
- Output: near-real-time latest station table, lag/throughput metrics, replay log
- Xong khi: replay duplicate không tăng unique event count, sự kiện out-of-order không ghi đè trạng thái mới, trễ nguồn và mất poll hiện trên dashboard

## Tuần 9 — DQ, backfill và source correction

- Input: Bronze, Silver, Gold, streaming events
- Công nghệ: dbt tests, pytest, SQL assertions
- Làm: schema drift, uniqueness, null, freshness, số xe vượt capacity, timezone/DST; sửa bản nguồn và backfill 2–4 kỳ; quality gate chặn publish
- Code: audit table ghi run ID, row count, hash, status, reason; test fixture có trip sửa thời gian/trạm và GBFS out-of-order
- Chạy: `python -m urban_mobility.quality check --month YYYY-MM`; rerun cùng tháng hai lần
- Output: DQ scorecard, quarantine reason counts, before/after snapshot
- Xong khi: bản sửa cập nhật đúng current, history vẫn truy được, Gold không duplicate

## Tuần 10 — Airflow và observability

- Input: các CLI ingest/lake/dbt/DQ
- Công nghệ: Airflow local một worker, structured logs, Prometheus-style metrics tùy chọn
- Làm: DAG `extract → bronze → silver → quality → gold → publish`; retry/timeout, backfill, fail injection; task logs có run ID và source partition
- Code: mỗi task gọi CLI idempotent, không nhét logic ETL vào DAG; `max_active_runs=1` trên Mac 8 GB
- Chạy: `airflow dags test mobility_daily YYYY-MM-DD`
- Output: DAG Graph/Grid, runbook lỗi nguồn/lỗi schema/lỗi DQ
- Xong khi: rerun logical date cho cùng kết quả và lỗi dừng publish

## Tuần 11 — Business analysis và charts

- Input: Gold marts
- Công nghệ: PostgreSQL SQL, pandas trên aggregate nhỏ, Plotly
- Làm: trend giờ/ngày, giờ cao điểm, pickup-return imbalance, member/casual, top trạm, vùng thiếu xe, weather slice; HHI nếu có bài toán tập trung trạm phù hợp
- Code: một SQL file cho mỗi insight, filter và thời kỳ so sánh cố định; xuất CSV aggregate và PNG/HTML chart
- Chạy: `python -m urban_mobility.analysis build --period YYYY-MM`
- Output: 5–7 insight có câu số liệu, query kiểm chứng, chart và caveat
- Xong khi: mỗi insight nêu rõ kỳ, mẫu, unit, nguồn và giới hạn suy luận

## Tuần 12 — Power BI Cloud

- Input: Gold marts + metric dictionary
- Công nghệ: Power BI Cloud, Power Query, DAX
- Làm: kiểm tra license hiện tại trong profile Power BI; nếu có Free thì xuất snapshot Gold gọn sang CSV/XLSX và dựng 5 trang Executive, Station Explorer, Peak & Geography, Operations, Data Quality trong My workspace; nếu không có account đủ điều kiện thì dựng cùng trang trong React web
- Code: DAX measures cho trip count, observed empty rate, imbalance, WoW; dùng measure thay vì cộng sẵn tỷ lệ
- Chạy: `python -m urban_mobility.bi export --period YYYY-MM`; import vào Power BI Cloud, ghi `snapshot_at`
- Output: report cá nhân và screenshot nếu dùng được Power BI Free; luôn có web BI demo và đối soát ít nhất 3 KPI với SQL cùng filter
- Xong khi: report hoặc web BI ghi snapshot/live rõ; bản static demo không cần Mac bật

## Tuần 13 — Features và temporal validation

- Input: `fct_station_hour`, weather forecast as-of origin, station metadata
- Công nghệ: SQL, pandas/Polars, scikit-learn, MLflow
- Làm: target pickups và returns giờ kế tiếp; lag 1/24/168h, rolling mean, calendar, weather forecast; station embedding/index; folds rolling-origin
- Code: feature builder chỉ dùng `feature_time <= forecast_origin`; weather thực tế sau origin bị cấm; kiểm tra leakage bằng unit test
- Chạy: `python -m urban_mobility.ml.features --cutoff YYYY-MM-DD`; `python -m urban_mobility.ml.folds`
- Output: feature table, fold manifest, cohort report và leakage tests
- Xong khi: mọi model dùng cùng station/hour test keys và không xem dữ liệu tương lai

## Tuần 14 — Baselines

- Input: feature table và folds
- Công nghệ: seasonal naive, scikit-learn, LightGBM, MLflow
- Làm: dự báo cùng giờ tuần trước, linear/Poisson baseline, LightGBM point và quantile; lưu fold-level predictions
- Code: train từng fold, early stopping; metric theo station/hour và giờ cao điểm, không random split
- Chạy: `python -m urban_mobility.ml.train --model seasonal_naive`; lặp với `lightgbm`
- Output: leaderboard MAE, WAPE, RMSE, p10/p90 coverage, pinball, runtime, peak RAM
- Xong khi: baseline được khóa trước khi thử deep learning

## Tuần 15 — Deep learning và model hiện đại

- Input: cùng folds và cohort của tuần 14
- Công nghệ: PyTorch, PatchTST, Graph WaveNet, MLflow
- Làm: PatchTST cho chuỗi station-hour; Graph WaveNet cho top 50 trạm với adjacency từ tọa độ/OD training; sweep nhỏ và early stopping; kiểm tra interval coverage theo trạm và giờ cao điểm
- Code: dataset sequence 168–336 giờ, batch 16–32, hidden size nhỏ, 2–3 seed; graph chỉ xây từ dữ liệu train của từng fold
- Chạy: `python -m urban_mobility.ml.train --model patchtst`; lặp với `graph_wavenet`
- Output: leaderboard 4 nhóm seasonal/LightGBM/PatchTST/Graph WaveNet, actual-vs-forecast, residual, interval chart, model card
- Xong khi: chỉ chọn model vượt baseline ≥5% MAE trên test và nằm trong ngân sách RAM/runtime; nếu không giữ baseline

## Tuần 16 — Mô phỏng điều phối xe

- Input: forecast pickups/returns, station capacity, khoảng cách trạm, giả định số xe tải
- Công nghệ: OR-Tools min-cost flow, Python
- Làm: quyết định chuyển xe giữa trạm thiếu/thừa, giới hạn xe tải và dock capacity; so no-rebalance, heuristic, forecast + optimizer trên holdout; chạy thêm kịch bản forecast p10/p50/p90
- Code: objective gồm estimated unmet pickups, quãng đường và số lượt chuyển; replay từng giờ theo cùng điều kiện ban đầu; kiểm tra bảo toàn số xe, không âm xe và không vượt capacity
- Chạy: `python -m urban_mobility.optimize simulate --from YYYY-MM-DD --to YYYY-MM-DD`
- Output: route/transfer suggestions, cost/service trade-off chart, sensitivity theo số xe tải và độ bất định dự báo
- Xong khi: báo cáo gọi đây là mô phỏng, không tuyên bố uplift thực tế ngoài dữ liệu quan sát

## Tuần 17 — Registry, scoring và drift

- Input: model thắng, Gold mới nhất
- Công nghệ: MLflow, Python batch scoring, PostgreSQL
- Làm: register version, ghi forecast p10/p50/p90 theo station-hour, model version/data cutoff; monitor actual-vs-forecast và input drift
- Code: upsert forecast theo `(station_id, target_hour, model_version)`; quality gate chạy trước score; alert khi error/latency vượt ngưỡng
- Chạy: `python -m urban_mobility.ml.score --origin YYYY-MM-DDTHH:00:00Z`
- Output: forecast mart, model card, drift dashboard, rerun evidence
- Xong khi: rerun không duplicate và một forecast truy được tới run/model/data cutoff

## Tuần 18 — FastAPI

- Input: Gold, forecast, DQ, simulation summary
- Công nghệ: FastAPI, Pydantic, PostgreSQL client, pytest
- Làm: `/overview`, `/stations`, `/trends`, `/map`, `/forecasts`, `/rebalancing`, `/health`; filter whitelist, pagination, cache, timeout, request ID
- Code: repository layer chỉ query Gold/forecast; response schema có `data_as_of`, `unit`, `source_mode`; parameterized SQL
- Chạy: `uvicorn apps.api.main:app --host 127.0.0.1 --port 8000`; `pytest tests/api -q`
- Output: OpenAPI docs, JSON examples, offline fixture tests, p50/p95 benchmark
- Xong khi: API read-only, 3 KPI khớp SQL/BI và không lộ raw hay credentials

## Tuần 19 — React web platform

- Input: API và wireframe business
- Công nghệ: React, TypeScript, Vite, TanStack Query, ECharts, MapLibre, Playwright
- Làm: 6 màn hình Overview, Stations, Mobility Map, Forecast, Rebalancing, Pipeline Health; URL-synced filters, drill-down, loading/empty/error states; màn hình Rebalancing cho đổi số xe tải và xem cost/service trade-off; xuất static snapshot để có thể demo trên GitHub Pages repo public
- Code: `src/api/client.ts` gọi FastAPI; chart tách `series`, `unit`, `as_of`; không gọi PostgreSQL/BigQuery trực tiếp từ browser
- Chạy: `cd apps/web && npm ci && npm run dev`; `npm run build && npx playwright test`
- Output: responsive web, screenshots/video demo, UI tests
- Xong khi: KPI web khớp SQL/BI cùng filter và thể hiện sample/snapshot/live rõ

## Tuần 20 — Full run, hardening và portfolio

- Input: pipeline, BI, ML, API, web
- Công nghệ: GitHub Actions, Docker Compose, Terraform plan, Mermaid, benchmark scripts
- Làm: source → Gold → forecast → API → web; thử retry/backfill/schema drift/API outage; đo bytes, thời gian, RAM, API p50/p95; chốt SLO về freshness/quality; scan secret/license; Terraform chỉ là thiết kế cloud tùy chọn, không `apply` hoặc bật billing
- Code: `make smoke` dựng fixture nhỏ offline; `make check` lint/test/build; `make benchmark` lưu JSON metrics
- Output: architecture, DAG, ERD, lineage, ML lifecycle, benchmark table, runbook, demo 5–7 phút, CV bullets
- Xong khi: clone mới chạy smoke không cần secret, KPI SQL–BI–API–web khớp, có ảnh/chứng cứ cho từng claim

## Thứ tự chạy trên Mac 8 GB

1. Raw/trip ingestion và Spark batch — chỉ mở profile `lake`, Spark `local[2]`
2. Dừng Spark rồi mở Redpanda để capture/replay GBFS, không chạy train cùng lúc
3. Dừng Redpanda rồi mở PostgreSQL + dbt/Airflow một worker
4. Dừng Airflow rồi train ML; top 50 trạm trước, không tải full network lên RAM
5. Chạy FastAPI + React sau khi đã có Gold/forecast snapshot

## Nguồn kỹ thuật

- [Data Engineer Roadmap tham khảo](https://github.com/rahulsaklecha101/data-engineer-roadmap) — chọn công nghệ theo vai trò trong project, không triển khai mọi công cụ trong danh sách
- [Citi Bike System Data](https://citibikenyc.com/system-data) và [Data Sharing Policy](https://citibikenyc.com/data-sharing-policy)
- [GBFS specification](https://gbfs.org/documentation/reference/)
- [Open-Meteo Historical Forecast API](https://open-meteo.com/en/docs/historical-forecast-api)
- [Apache Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Spark Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)
- [PatchTST paper](https://openreview.net/forum?id=Jbdc0vTOcol) và [Graph WaveNet paper](https://arxiv.org/abs/1906.00121)
- [OR-Tools min-cost flow](https://developers.google.com/optimization/flow/mincostflow)
- [H3 geospatial indexing](https://h3geo.org/docs/core-library/overview/) và [PostGIS ST_DWithin](https://postgis.net/documentation/tips/st-dwithin/)
- [Power BI Free](https://learn.microsoft.com/power-bi/fundamentals/end-user-features), [Docker Personal](https://docs.docker.com/subscription-billing/plans/docker/), [GitHub Actions billing](https://docs.github.com/en/billing/concepts/product-billing/github-actions), [GitHub Pages limits](https://docs.github.com/en/pages/getting-started-with-github-pages/github-pages-limits), [Open-Meteo terms](https://open-meteo.com/en/terms)
