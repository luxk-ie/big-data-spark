# Checkpoint 5: Storage và Serving

Input là một manifest `success` của Yellow Taxi 01/2025 và Taxi Zone Lookup. Pipeline tạo Silver Parquet Snappy, Gold theo `(pickup_date, pickup_hour, pickup_borough)`, kết quả Serving và benchmark CSV so với Parquet.

## Chạy

```powershell
./scripts/setup.ps1
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint5', '--manifest', $manifest)
```

Mỗi lần chạy tạo thư mục UTC riêng dưới `data/processed/checkpoint5/`. Kiểm tra `quality.json`, `serving.json`, `benchmark.csv`, `silver/` và `gold/` trong output mới. Dữ liệu raw không bị ghi đè. Kết quả benchmark thuộc từng lần chạy; thời gian có thể khác.

## Kiểm tra và bằng chứng

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Kết quả của lần chạy và bài test nằm ở máy chạy, không nằm trong Git.

Giới hạn: lần rà soát dùng runtime đã cài; nhánh `setup.ps1` tải Python/Java từ mạng chưa được kiểm tra từ máy trống.
