# Checkpoint 4: baseline trước tối ưu

Mốc Git: `checkpoint4-baseline`. Pipeline dùng `raw.distinct().count()` để đếm duplicate toàn dòng. Input là đúng một manifest Yellow Taxi 01/2025 và Taxi Zone Lookup. Gold có grain `(pickup_date, pickup_hour, pickup_borough)` với KPI `trip_count`.

## Chạy trên Windows PowerShell

```powershell
./scripts/setup.ps1
./scripts/benchmark_checkpoint4.ps1 -Variant baseline -Runs 3
```

Harness chạy một warm-up và ba run đo, mỗi run là một Spark process qua `scripts/run.ps1`. Output mới nằm dưới `data/processed/checkpoint4/baseline/`; số đo được thêm vào `reports/benchmark.csv`. Manifest mặc định là `data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json`; pipeline kiểm bytes và SHA-256 raw trước khi đọc. Không đọc gộp nhiều manifest cùng snapshot.

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Tag này là baseline dùng để so với `checkpoint4-optimized`. Thời gian chạy phụ thuộc máy và cache; chỉ so sánh khi giữ cùng input, tài nguyên và cấu hình. Kết quả Gold phải đối soát `sum(trip_count)` với số chuyến trong phạm vi và giữ grain duy nhất.
