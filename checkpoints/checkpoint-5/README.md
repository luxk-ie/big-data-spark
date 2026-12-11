# Checkpoint 5: Storage và Serving

Mốc kỹ thuật đã công bố: commit `d6eb9ca`. Input là một manifest `success` của Yellow Taxi 01/2025 và Taxi Zone Lookup. Pipeline tạo Silver Parquet Snappy, Gold theo `(pickup_date, pickup_hour, pickup_borough)`, kết quả Serving và benchmark CSV so với Parquet.

## Chạy

```powershell
./scripts/setup.ps1
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint5', '--manifest', $manifest)
```

Mỗi lần chạy tạo thư mục UTC riêng dưới `data/processed/checkpoint5/`. Kiểm tra `quality.json`, `serving.json`, `benchmark.csv`, `silver/` và `gold/` trong output mới. Dữ liệu raw không bị ghi đè. Các file benchmark trong `evidence/checkpoint5/` là phép đo lịch sử; lần chạy mới có thể cho thời gian khác.

## Kiểm tra và bằng chứng

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Commit `d6eb9ca` qua 9/9 unit test và full pipeline thoát 0 trên checkout của commit đó trong lần rà soát 11/12/2026 bằng môi trường Python/Java sẵn có. Output lần rà soát nằm ngoài Git, dưới `.report-build/audit-cp5/data/processed/checkpoint5-audit/`. Kết quả lịch sử, giới hạn benchmark và provenance ở `reports/checkpoint5.md` và `evidence/checkpoint5/`.

Giới hạn: lần rà soát dùng runtime đã cài; nhánh `setup.ps1` tải Python/Java từ mạng chưa được kiểm tra từ máy trống.
