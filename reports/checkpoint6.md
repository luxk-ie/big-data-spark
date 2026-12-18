# Checkpoint 6

**Nhóm / thành viên / đề tài / commit:** Nhóm 13 — Nguyễn Phú Vinh; tích hợp pipeline NYC TLC Yellow Taxi 01/2025. Run `20261216T173322872986Z` (UTC; ngày 17/12/2026 theo giờ Việt Nam) chạy từ clone sạch của commit lịch sử `70c7dc7`, `working_tree_dirty=false`. Tag `checkpoint-6` (`008d871`) có cùng cây file với commit này sau khi gộp lịch sử checkpoint. Bằng chứng gọn ở [evidence/checkpoint6](../evidence/checkpoint6/20261216T173322872986Z/full-run.json).

## Kiến trúc

```text
TLC Yellow Taxi raw Parquet + manifest ─┐
                                        ├→ Spark batch local[*] → Silver Parquet → Gold Parquet → Spark SQL Serving
Taxi Zone Lookup CSV ───────────────────┘                         └→ benchmark CSV/Parquet
                              run log + quality/reconciliation xuyên suốt
```

Runner dùng **một manifest success** Yellow Taxi 01/2025, xác minh bytes/SHA-256 trước khi đọc; raw SHA-256 `9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a`. Lookup SHA-256 `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`, `LocationID` unique. Silver có một dòng cho mỗi pickup trong tháng; Gold grain `(pickup_date, pickup_hour, pickup_borough)` và KPI `trip_count`. Chọn batch vì nguồn là snapshot tháng; hệ thống hiện chạy local một máy, không có streaming. `timestamp_ntz` giữ giờ nguồn vì quy ước múi giờ chưa được xác nhận.

## End-to-end

Lệnh chạy từ thư mục gốc trên Windows PowerShell:

```powershell
./scripts/setup.ps1
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint6', '--manifest', $manifest)
```

Runner kiểm fixture T01–T06 rồi chạy full snapshot qua pipeline Checkpoint 5. Run này ghi **3.475.226 raw = 0 pickup null + 22 ngoài tháng + 3.475.204 Silver**; Gold **4.652 nhóm**, `sum(trip_count) = 3.475.204`. Spark SQL trên Gold trả top borough ngày 01/01/2025: Manhattan **74.690**, Queens **10.981**, Brooklyn **3.405** chuyến. Serving được đối chiếu trực tiếp với Silver. [full-run.json](../evidence/checkpoint6/20261216T173322872986Z/full-run.json) ghi input, output, schema, counts và commit; [serving.json](../evidence/checkpoint6/20261216T173322872986Z/serving.json) ghi SQL và kết quả. Output lớn của run nằm trên máy chạy, không đưa vào Git.

## Tests

[test-results.csv](../evidence/checkpoint6/20261216T173322872986Z/test-results.csv) có expected, actual, status và evidence cho từng test. Fixture gồm 5 bản ghi raw, tách khỏi full snapshot:

| Test | Expected và actual quan trọng | Kết quả / evidence |
| --- | --- | --- |
| T01 Happy path | Silver 3, Gold 2 nhóm; Serving Queens 2, Unknown unmatched 1 | PASS — [fixture-serving.json](../evidence/checkpoint6/20261216T173322872986Z/fixture-serving.json) |
| T02 Quality | Amount âm được gắn cờ 1; zone unmatched giữ 1; pickup null 1 và ngoài tháng 1 bị loại | PASS — [fixture-run1.json](../evidence/checkpoint6/20261216T173322872986Z/fixture-run1.json) |
| T03 Reconciliation | Raw 5 = null 1 + ngoài tháng 1 + Silver 3; tổng Gold 3, grain unique | PASS — [fixture-run1.json](../evidence/checkpoint6/20261216T173322872986Z/fixture-run1.json) |
| T04 Rerun | Silver và Gold của hai build bằng nhau về dữ liệu logic | PASS — [fixture-run1.json](../evidence/checkpoint6/20261216T173322872986Z/fixture-run1.json) |
| T05 Fault | Manifest thiếu gây `FileNotFoundError`, có log lỗi và không tạo output mới | PASS — [run-log.jsonl](../evidence/checkpoint6/20261216T173322872986Z/run-log.jsonl) |
| T06 Recovery | Khôi phục manifest; Gold theo key/value và Serving khớp T01 | PASS — [fixture-recovery.json](../evidence/checkpoint6/20261216T173322872986Z/fixture-recovery.json) |

Full snapshot được đối chiếu riêng: Silver/Gold build hai lần và Serving đều bằng dữ liệu logic; `matches_checkpoint3_full_counts=true`. Bộ unit test Spark đã chạy **9/9 OK** trên cùng mã pipeline. T05 chỉ tác động thư mục thử nghiệm, không sửa raw.

## Benchmark & monitoring

Cùng full Silver, Spark 3.5.8 `local[*]`, schema và truy vấn top borough; warm-up mỗi định dạng, `clearCache()` trước từng action, đo `collect()` ba lần. CSV không nén và Parquet Snappy đều một file; kết quả logic khớp. [benchmark.csv](../evidence/checkpoint6/20261216T173322872986Z/benchmark.csv) lưu từng lần:

| Định dạng | Ba lần (giây) | Median (giây) | Bytes |
| --- | --- | ---: | ---: |
| CSV | 0,797686 / 0,780769 / 0,716084 | **0,780769** | 364.183.929 |
| Parquet Snappy | 0,247858 / 0,231829 / 0,197732 | **0,231829** | 55.512.888 |

Speedup median **3,37×** trong phép đo này. Khác biệt codec, OS cache chưa kiểm soát và chế độ local giới hạn khả năng suy rộng. [run-log.jsonl](../evidence/checkpoint6/20261216T173322872986Z/run-log.jsonl) ghi run ID, UTC, commit, cờ dirty, snapshot, counts, thời gian và status/lỗi theo stage; full stage mất **162,947 s**, không phải runtime của truy vấn benchmark.

## Readiness

**CONDITIONAL:** pipeline chạy từ clone sạch của commit lịch sử `70c7dc7`, T01–T06 và đối soát full snapshot đều đạt; [README CP6](../checkpoints/checkpoint-6/README.md) ghi cách chạy lại. [Issue log](../evidence/checkpoint6/issue-log.md) xác nhận lỗi evidence dirty cũ đã xử lý. Giới hạn còn lại là quy ước timezone nguồn chưa được xác nhận; nhánh setup tải Python/Java trên máy hoàn toàn trống chưa được thử. Trạng thái này là nghiệm thu thử dựa trên bằng chứng, không phải kết luận điểm số.
