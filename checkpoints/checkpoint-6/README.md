# Checkpoint 6: Tích hợp và kiểm thử

Pipeline batch Spark `local[*]` dùng một manifest Yellow Taxi 01/2025 và Taxi Zone Lookup. Runner tạo fixture riêng để kiểm T01–T06, rồi chạy full snapshot qua pipeline Checkpoint 5. Bronze không bị sửa; Silver có một dòng cho mỗi pickup trong tháng; Gold có grain `(pickup_date, pickup_hour, pickup_borough)`; Spark SQL trả top borough theo ngày.

## Chạy từ bản clone trên Windows PowerShell

```powershell
./scripts/setup.ps1
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint6', '--manifest', $manifest)
```

Runner trả mã thoát khác 0 nếu test hoặc đối soát full snapshot thất bại. Mỗi lần chạy có run ID UTC riêng. Output lớn nằm dưới `data/processed/checkpoint6/<run_id>/`; evidence gọn nằm dưới `evidence/checkpoint6/<run_id>/` trên máy chạy. Đọc `test-results.csv`, `full-run.json`, `serving.json`, `benchmark.csv` và `run-log.jsonl` của **cùng run ID**. Thư mục output và evidence mới không nằm trong Git.

`test-results.csv` ghi expected, actual và kết quả T01–T06. T05 dùng manifest thiếu trong thư mục thử nghiệm, không xóa raw. Benchmark so CSV không nén với Parquet Snappy trên cùng Silver và truy vấn, warm-up từng định dạng, `clearCache()` trước mỗi action và đo ba lần mỗi định dạng. So sánh này bao gồm cả khác biệt codec; OS cache không được kiểm soát. `timestamp_ntz` giữ giờ nguồn, chưa xác nhận múi giờ nguồn.

Kiểm thử code riêng:

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```
