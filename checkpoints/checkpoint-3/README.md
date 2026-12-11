# Checkpoint 3: nhu cầu taxi theo giờ và borough

Mốc Git: `checkpoint-3`. Input là đúng một manifest `success` của Yellow Taxi 01/2025 và `data/reference/taxi_zone_lookup.csv`. Output Gold có một dòng cho mỗi `(pickup_date, pickup_hour, pickup_borough)` và KPI `trip_count`.

## Chạy

```powershell
./scripts/setup.ps1
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script src/pipeline_tlc.py -ScriptArgs @('--manifest', $manifest)
```

Pipeline kiểm byte count và SHA-256 của raw, join zone, ghi `gold.parquet`, `preview.csv`, `plan.txt` và `evidence.json` dưới `data/processed/nyc_tlc_yellow/`. Chạy lại cùng manifest và code để đối chiếu Gold. Raw và manifest lịch sử không bị sửa. Không dùng wildcard để đọc nhiều run ingest vì chúng là cùng snapshot.

## Kiểm tra và bằng chứng

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Tag `checkpoint-3` qua 8/8 unit test trong lần rà soát 11/12/2026 bằng môi trường sẵn có. Bằng chứng full run lịch sử: `evidence/checkpoint3/`; diễn giải quy tắc chất lượng: `docs/checkpoint3_plan.md`; báo cáo: `reports/checkpoint3.md`. Số đo trong báo cáo thuộc lần chạy gốc, không phải số đo của lần rà soát.
