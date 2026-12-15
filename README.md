# Big Data: NYC Yellow Taxi

Pipeline PySpark `local[*]` xử lý NYC TLC Yellow Taxi 01/2025. Repo giữ một số manifest ingest thành công của cùng một snapshot; mỗi lần chạy chỉ chọn **một** manifest. Raw và Taxi Zone Lookup có sẵn để chạy từ bản clone mà không cần tải dữ liệu lại.

## Chạy trên Windows PowerShell

```powershell
./scripts/setup.ps1
./scripts/run.ps1 src/env_check.py
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script src/pipeline_tlc.py -ScriptArgs @('--manifest', $manifest)
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint5', '--manifest', $manifest)
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint6', '--manifest', $manifest)
```

`setup.ps1` tạo `.venv`, cài các phiên bản trong `requirements.txt` và chuẩn bị Java 17. Pipeline kiểm byte count và SHA-256 của raw trước khi xử lý; nếu đường dẫn tuyệt đối ghi trong manifest thuộc máy ingest cũ, code dùng file Parquet nằm cạnh manifest. Lookup ở `data/reference/taxi_zone_lookup.csv`. Các lệnh tạo Gold và Silver/Gold/Serving dưới `data/processed/`; file output mới không commit.

Chạy test:

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Checkpoint 4 benchmark bằng `./scripts/benchmark_checkpoint4.ps1 -Variant after_hash -Runs 3`. Lệnh có một warm-up và ba run đo, ghi thêm vào `reports/benchmark.csv`; không dùng số đo mới thay cho số liệu lịch sử.

## Theo checkpoint

- [Checkpoint 2](checkpoints/checkpoint-2/README.md): ingest, manifest, kiểm raw.
- [Checkpoint 3](checkpoints/checkpoint-3/README.md): transform, join, Gold và [báo cáo](reports/checkpoint3.md).
- [Checkpoint 4](checkpoints/checkpoint-4/README.md): benchmark, tối ưu và [báo cáo](reports/checkpoint4.md).
- [Checkpoint 5](checkpoints/checkpoint-5/README.md): Silver, Gold và Serving.
- [Checkpoint 6](checkpoints/checkpoint-6/README.md): tích hợp, T01–T06, benchmark và log.

`reports/` giữ kết quả và số đo kỹ thuật; `evidence/` giữ output mẫu và bằng chứng đối chiếu. Output runtime mới nằm ngoài Git. `setup.ps1` chưa được kiểm từ máy hoàn toàn trống trong lần rà soát này; các lần kiểm trước dùng Python/Java đã có.
