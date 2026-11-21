# Big Data: NYC Yellow Taxi

Checkpoint 4 dùng NYC TLC Yellow Taxi 01/2025. Chọn một manifest `success`; các run ingest thành công là cùng snapshot, không đọc gộp.

## Chạy từ bản clone (Windows PowerShell)

```powershell
./scripts/setup.ps1
./scripts/run.ps1 src/env_check.py
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script src/inspect_raw.py -ScriptArgs @($manifest)
./scripts/run.ps1 -Script src/pipeline_tlc.py -ScriptArgs @('--manifest', $manifest)
```

Raw và lookup có trong commit. Manifest ghi đường dẫn của máy ingest; code dùng Parquet nằm cạnh manifest khi đường dẫn đó không tồn tại. Output mới ở `data/processed/` và không commit.

Checkpoint 4: `./scripts/benchmark_checkpoint4.ps1 -Variant baseline -Runs 3` trên tag baseline; dùng `-Variant after_hash` trên tag optimized. Benchmark ghi vào `reports/benchmark.csv`.

## Kiểm thử

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

- Kết quả: `docs/checkpoint2_report.md`
- Kết quả: `reports/checkpoint3.md`
- Kết quả: `reports/checkpoint4.md`
