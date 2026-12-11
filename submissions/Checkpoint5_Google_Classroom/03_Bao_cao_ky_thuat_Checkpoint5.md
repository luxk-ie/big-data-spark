# Báo cáo Checkpoint 5: Storage và Serving

Nhóm 13 dùng NYC TLC Yellow Taxi 01/2025 để trả lời câu hỏi: số chuyến đón khách thay đổi theo ngày, giờ và borough như thế nào? Pipeline, truy vấn và benchmark đã chạy trên toàn bộ snapshot ngày 08/12/2026 (VERIFIED). Commit kỹ thuật Checkpoint 5 `d6eb9ca` đã push GitHub; phân công thành viên, pitch và nộp bài còn PENDING. Yêu cầu đối chiếu theo `BigData_DoAn5_Brief_Checkpoint5_Template.docx` §2–§12 và `BigData_DoAn5_Checkpoint5_Report_Template.pptx` slide 1–6.

## 1. Kiến trúc và lựa chọn lưu trữ

Luồng dữ liệu: Bronze raw cùng manifest và Taxi Zone Lookup → Silver Parquet Snappy → Gold Parquet Snappy → Spark SQL Serving. Nhóm chỉ chọn một manifest `success`, kiểm tra bytes/SHA-256 trước khi đọc. Raw SHA-256 là `9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a`; lookup SHA-256 là `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`. Bronze giữ nguyên. Sơ đồ và hợp đồng dữ liệu ở `code/docs/architecture.md`; manifest ở `evidence/manifest.json`.

Workload hiện tại là lọc ngày pickup, tổng hợp theo borough và xem số chuyến. Parquet giữ schema và cho phép plan chỉ đọc hai cột cần cho benchmark. CSV được dùng làm phương án so sánh. Spark SQL đọc Gold đã đáp ứng truy vấn serving nên chưa thêm DB ngoài. Silver không partition thư mục: snapshot này chỉ có một tháng, một file 55.512.888 bytes. Chia theo ngày ở quy mô này dễ tạo nhiều file nhỏ. Mỗi lần chạy ghi vào thư mục UTC riêng dưới `data/processed/checkpoint5/`, không append vào raw hoặc output cũ. Nếu dữ liệu tăng hoặc có nhiều tháng, cần đo lại số file và truy vấn trước khi chọn partition key; thao tác thay thế output trên Windows chưa được kiểm chứng là nguyên tử.

Spark 3.5.8 chạy `local[*]`. Do máy Windows chạy phép đo thiếu `winutils.exe` cho Hadoop writer, Spark biến đổi/đọc/truy vấn còn PyArrow 19.0.1 ghi Parquet và CSV. Điều này không biến kết quả local thành benchmark cluster.

## 2. Bronze, Silver và Gold

Bronze là một file `yellow_tripdata_2025-01.parquet` được định danh bằng `evidence/manifest.json`. File raw có 3.475.226 dòng. Quy tắc nhận Silver: pickup không null và nằm trong `[2025-01-01, 2025-02-01)` theo timestamp nguồn. Có 0 pickup null và 22 dòng ngoài tháng, nên Silver có 3.475.204 dòng. `tpep_pickup_datetime` được đọc là `timestamp_ntz`; nhóm chưa xác nhận timezone nguồn nên không tự đổi sang UTC/New York.

Silver có grain một dòng trên một bản ghi chuyến trong phạm vi, 12 cột: `pickup` và `dropoff` (`timestamp_ntz`), `pickup_date` (`date`), `pickup_hour` (`long`), `pickup_location_id` (`long`), `pickup_borough` và `zone_status` (`string`), `trip_distance` và `total_amount` (`double`), `invalid_dropoff`, `invalid_distance`, `invalid_amount` (`boolean`). Pickup null hoặc ngoài tháng bị loại theo quy tắc trên. Borough không khớp lookup được giữ trong nhóm Unknown có nhãn. Distance, amount hoặc dropoff lỗi được giữ cùng cờ; các cờ này chưa có bảng đếm riêng trong bằng chứng CP5. Nguồn không cấp business trip ID duy nhất, nên không tuyên bố Silver unique theo một khóa tự đặt và không `dropDuplicates` theo thời gian/zone. Silver có một file Parquet, 55.512.888 bytes. Xem schema đầy đủ ở `evidence/quality.json` và ba dòng mẫu ở `evidence/silver_sample.csv`.

Gold có grain `(pickup_date, pickup_hour, pickup_borough)` và công thức `trip_count = count(*)` trên Silver. Schema gồm `pickup_date: date`, `pickup_hour: long`, `pickup_borough: string`, `trip_count: long`. Có 4.652 nhóm, một file Parquet 20.357 bytes. Khóa nhóm không trùng và `sum(trip_count) = 3.475.204`, đúng bằng số dòng Silver. Mẫu từ output full run:

| pickup_date | pickup_hour | pickup_borough | trip_count |
| --- | ---: | --- | ---: |
| 2025-01-01 | 0 | Bronx | 42 |
| 2025-01-01 | 0 | Brooklyn | 237 |
| 2025-01-01 | 0 | Manhattan | 6.560 |

Mẫu đầy đủ năm dòng ở `evidence/gold_sample.csv`. Tổng KPI đã được đối soát; phép tính lại từng khóa Gold từ Silver trên toàn bộ tháng chưa được lưu thành báo cáo riêng.

## 3. Truy vấn phục vụ

Người xem là nhóm phân tích nhu cầu taxi. Truy vấn Spark SQL đọc Gold để xếp borough theo số chuyến pickup ngày 01/01/2025:

```sql
SELECT pickup_borough, SUM(trip_count) AS trip_count
FROM pickup_demand
WHERE pickup_date = DATE '2025-01-01'
GROUP BY pickup_borough
ORDER BY trip_count DESC, pickup_borough
LIMIT 10;
```

Kết quả đầu: Manhattan 74.690 chuyến, Queens 10.981, Brooklyn 3.405. Output mang raw SHA-256 của snapshot và đầy đủ tám borough tại `evidence/serving.json`. Pipeline đối chiếu từng dòng của kết quả trên Gold với phép đếm trực tiếp từ Silver cùng ngày; kết quả bằng nhau.

## 4. Benchmark CSV và Parquet

Hai định dạng dùng cùng dữ liệu Silver, schema Spark và truy vấn lọc ngày 01/01/2025, `groupBy(pickup_borough)`, `count(*)`, lấy top 10. CSV không nén; Parquet dùng Snappy. Mỗi định dạng có một data file. Cùng máy, Spark `local[*]` và 200 shuffle partitions. Nhóm warm-up từng định dạng, rồi đo action `collect()` ba vòng theo thứ tự CSV/Parquet, Parquet/CSV, CSV/Parquet; gọi `clearCache()` trước mỗi action. Output từng lần khớp kết quả tham chiếu. Log gốc ở `evidence/benchmark.csv`.

| Định dạng | Bytes | Files | Run 1 / 2 / 3 (s) | Median (s) |
| --- | ---: | ---: | --- | ---: |
| CSV | 364.183.929 | 1 | 0,723696 / 0,720867 / 0,708758 | 0,720867 |
| Parquet Snappy | 55.512.888 | 1 | 0,185453 / 0,201591 / 0,172019 | 0,185453 |

Storage saving = `(364183929 - 55512888) / 364183929 × 100` ≈ 84,76%. Speedup theo median = `0,720867 / 0,185453` ≈ 3,89× trên máy local này. Plan của cả hai có `PushedFilters` cho `pickup_date = 2025-01-01`, `ReadSchema` chỉ gồm `pickup_date` và `pickup_borough`, rồi `HashAggregate` và `Exchange`. Không có `PartitionFilters` vì không partition thư mục. Parquet scan có `Batched: true`, CSV là `false`. Xem `evidence/plan_summary.md`, `evidence/plan_csv.txt`, `evidence/plan_parquet.txt`. Hai file khác cả codec lẫn định dạng; OS cache chưa được kiểm soát, nên số đo không tách riêng tác động của Parquet và không dự đoán tốc độ trên cluster hoặc khi dữ liệu tăng 100 lần.

## 5. Correctness, rerun và tái lập

Đối soát input: `3.475.226 raw = 0 pickup null + 22 ngoài tháng + 3.475.204 Silver`. Gold có grain duy nhất và tổng `trip_count` bằng Silver. Hai bản Silver và Gold được dựng riêng từ cùng raw; `exceptAll` hai chiều xác nhận dữ liệu logic bằng nhau. Serving trên Gold khớp phép đếm trực tiếp từ Silver. Các cờ `silver_rerun_equal`, `gold_rerun_equal`, `serving_equal` trong `evidence/quality.json` đều là `true`. Việc chạy lại ghi thư mục riêng, không nhân đôi số chuyến trong Gold.

Chạy từ thư mục `code/` sau `./scripts/setup.ps1`. Máy khác cần ingest raw để tạo manifest có `destination` đúng máy rồi chạy:

```powershell
./scripts/run.ps1 src/ingest_tlc.py
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint5', '--manifest', '<duong-dan-manifest-success-tren-may-dang-chay>')
```

Dependencies pin ở `code/requirements.txt`; lệnh trên dùng `scripts/run.ps1` và Spark local. Manifest trong bộ nộp là bằng chứng của máy tạo, có `destination` tuyệt đối nên không dùng nguyên xi trên máy khác. Output đầy đủ của lần đo nằm ở `data/processed/checkpoint5/raw_9af277e4c0d3_zone_1a99e1050922/20261208T101749526952Z/` trên máy tạo; raw và output lớn không đưa vào bộ nộp.

## 6. Việc còn lại

Nhóm cần chốt thành viên và người phụ trách, đối chiếu commit kỹ thuật `d6eb9ca` đã ghi trong form và slide. Pitch 6 phút, exit ticket và nộp bài còn PENDING. Cho Buổi 13, nhóm cần mô tả nguồn event, latency mong muốn và tầng đích; chưa triển khai streaming ở checkpoint này.
