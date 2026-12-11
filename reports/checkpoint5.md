# Báo cáo Checkpoint 5 — Storage và Serving

Trạng thái kỹ thuật **VERIFIED** trên full snapshot Yellow Taxi 01/2025 ngày 08/12/2026. Sáu slide theo template đã tạo và kiểm tra, hiện lưu ngoài Git; kịch bản trình bày ở `reports/checkpoint5_presentation_script.md`. Commit kỹ thuật Checkpoint 5 hiện là `b790d1f` sau khi dọn lịch sử Git; pitch và nộp bài **PENDING**. Nguồn yêu cầu: `BigData_DoAn5_Brief_Checkpoint5_Template.docx` §2–§12 và slide Buổi 12 số 3–30.

## Kiến trúc và quyết định

Một manifest `success` có SHA-256 `9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a`; lookup zone SHA-256 `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`. Bronze raw được giữ nguyên. Silver Parquet Snappy có một dòng trên mỗi chuyến pickup trong tháng, không gán trip ID giả; lỗi ở measure tùy chọn được giữ bằng cờ. Không partition thư mục vì chỉ một tháng và một file 55,5 MB, tránh small files; nếu mở rộng nhiều tháng, đo lại theo truy vấn trước khi chọn partition. Gold có grain `(pickup_date, pickup_hour, pickup_borough)` và KPI `trip_count = count(*)`. Serving bằng Spark SQL đọc Gold cho người xem nhu cầu taxi theo borough ngày 01/01/2025. Không cần DB ngoài.

Windows hiện tại thiếu `winutils.exe` cho Spark Hadoop writer. Spark thực hiện biến đổi/đọc/truy vấn; PyArrow 19.0.1 ghi Parquet và CSV. Output đầy đủ nằm ở `data/processed/checkpoint5/raw_9af277e4c0d3_zone_1a99e1050922/20261208T101749526952Z/` (Git ignore).

## Correctness và rerun

**VERIFIED:** raw 3.475.226 = 0 pickup null + 22 ngoài tháng + 3.475.204 Silver. Gold 4.652 nhóm và `sum(trip_count) = 3.475.204`; grain duy nhất. Hai lần dựng Silver và Gold riêng từ cùng snapshot cho dữ liệu logic bằng nhau bằng `exceptAll` hai chiều. Mẫu Silver có nguồn từ output full run tại `evidence/checkpoint5/silver_sample.csv`. Serving khớp phép tính trực tiếp từ Silver; output mẫu ở `evidence/checkpoint5/serving.json`. Chưa có business trip ID duy nhất, nên không loại những chuyến có giá trị cột giống nhau theo khóa tự suy diễn.

## Benchmark CSV và Parquet

**VERIFIED:** cùng dữ liệu Silver, schema Spark, query lọc ngày 01/01/2025 và top borough; cùng Spark `local[*]`, 200 shuffle partitions, máy và output logic. CSV không nén và Parquet Snappy đều một data file. Warm-up từng phương án, sau đó đo action `collect()` 3 vòng với thứ tự CSV/Parquet, Parquet/CSV, CSV/Parquet; `clearCache()` trước mỗi lần. Plan tóm tắt tại `evidence/checkpoint5/plan_summary.md`, bản đầy đủ trong output runtime. Số đo từng lần tại `evidence/checkpoint5/benchmark.csv`.

| Định dạng | Bytes | Ba lần đo (s) | Median (s) |
| --- | ---: | --- | ---: |
| CSV | 364.183.929 | 0,723696 / 0,720867 / 0,708758 | 0,720867 |
| Parquet | 55.512.888 | 0,185453 / 0,201591 / 0,172019 | 0,185453 |

Storage saving = `(364183929 - 55512888) / 364183929 × 100` ≈ **84,76%**. Speedup = `0,720867 / 0,185453` ≈ **3,89×** trong phép đo này. Phép so sánh bao gồm khác biệt codec và định dạng; OS cache không kiểm soát, local mode không đại diện cluster. Không suy ra riêng ảnh hưởng của Parquet hay tốc độ khi dữ liệu tăng 100 lần.

## Hướng tiếp theo

**PROPOSED:** thử thêm các tháng TLC để đo kích thước Silver, số file và thời gian truy vấn trước khi chọn cách partition. Dùng cùng một truy vấn và ghi riêng thời gian đọc, shuffle, số dòng và checksum output cho mỗi phương án. Nếu Serving cần nhiều kiểu truy vấn, đo trên các truy vấn đó trước khi chọn bảng tổng hợp mới. Các đề xuất này chưa được triển khai hoặc đo.

Lần đo trên một tháng chỉ chứng minh kết quả ở môi trường local đã ghi trên; dữ liệu và bằng chứng của lần chạy nằm trong `evidence/checkpoint5/`.
