# Checkpoint 5

**Nhóm / đề tài / commit / snapshot:** Nhóm 13 — Nguyễn Phú Vinh; phân tích nhu cầu đón khách NYC TLC Yellow Taxi 01/2025. Mã CP5 nằm tại tag `checkpoint-5` (`f4df30c`); lần đo `20261208T101749526952Z` không ghi commit vào evidence, nên không gán phép đo đó cho một commit cụ thể. Raw SHA-256 `9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a`; Taxi Zone Lookup SHA-256 `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`.

## Architecture & storage decision

```text
Một manifest success → Bronze raw Parquet bất biến → Spark lọc/join → Silver Parquet Snappy
Taxi Zone Lookup ────────────────────────────────────────────────┘          │
                                                                           ├→ Gold Parquet → Spark SQL Serving
                                                                           └→ CSV/Parquet benchmark
```

Workload hiện tại gồm một tháng TLC, 3.475.226 bản ghi raw, truy vấn nhu cầu theo ngày và borough. Chỉ chọn **một** manifest success; không cộng các run ingest cùng snapshot. Silver và Gold dùng một file Parquet mỗi tầng, không partition thư mục theo ngày khi mới có một tháng để tránh nhiều file nhỏ. Nếu mở rộng dữ liệu nhiều tháng, cần đo lại layout theo truy vấn trước khi chọn partition key. Spark 3.5.8 chạy `local[*]`; trên Windows, PyArrow 19.0.1 ghi file vì Spark Hadoop writer thiếu `winutils.exe`. Raw và manifest không bị ghi đè.

## Silver / Gold

Output của lần đo ở `data/processed/checkpoint5/raw_9af277e4c0d3_zone_1a99e1050922/20261208T101749526952Z/`. Silver `silver/part-00000.parquet` có **3.475.204 dòng**, **55.512.888 byte**, một file. Grain là một bản ghi pickup trong tháng theo nguồn; không tự tạo trip ID hoặc khử trùng theo khóa suy diễn. Schema gồm `pickup`, `dropoff`, `pickup_date`, `pickup_hour`, `pickup_location_id`, `pickup_borough`, `zone_status`, `trip_distance`, `total_amount` và ba cờ `invalid_dropoff`, `invalid_distance`, `invalid_amount`. Lỗi ở measure tùy chọn được giữ bằng cờ khi pickup hợp lệ.

Gold `gold/part-00000.parquet` có **4.652 dòng**, **20.357 byte**, một file. Grain duy nhất là `(pickup_date, pickup_hour, pickup_borough)`; KPI `trip_count = count(*)`, không phải số hành khách hay doanh thu. `sum(trip_count) = 3.475.204`. Nguồn: [quality.json](../evidence/checkpoint5/quality.json) và `quality.json` trong output runtime.

## Serving

Người phân tích nhu cầu taxi dùng Spark SQL trên Gold để xem top borough theo số chuyến đón ngày 01/01/2025:

```sql
SELECT pickup_borough, SUM(trip_count) AS trip_count
FROM pickup_demand
WHERE pickup_date = DATE '2025-01-01'
GROUP BY pickup_borough
ORDER BY trip_count DESC, pickup_borough
LIMIT 10;
```

Ba dòng đầu: Manhattan **74.690**, Queens **10.981**, Brooklyn **3.405** chuyến. Kết quả SQL bằng phép tính trực tiếp từ Silver; [serving.json](../evidence/checkpoint5/serving.json) giữ output mẫu. Chưa có DB hoặc API phục vụ ngoài Spark SQL.

## Benchmark

Cùng dữ liệu Silver, Spark schema, máy `local[*]`, 200 shuffle partitions và truy vấn top borough; CSV không nén và Parquet Snappy đều có một data file. Warm-up từng định dạng, rồi đo action `collect()` ba lần theo thứ tự CSV/Parquet, Parquet/CSV, CSV/Parquet; `clearCache()` trước mỗi lần. [benchmark.csv](../evidence/checkpoint5/benchmark.csv) lưu từng phép đo.

| Định dạng | Ba lần (giây) | Median (giây) | Bytes |
| --- | --- | ---: | ---: |
| CSV | 0,723696 / 0,720867 / 0,708758 | **0,720867** | 364.183.929 |
| Parquet Snappy | 0,185453 / 0,201591 / 0,172019 | **0,185453** | 55.512.888 |

Parquet nhỏ hơn **84,76%** và truy vấn nhanh hơn **3,89×** theo median trong phép đo này. [Plan tóm tắt](../evidence/checkpoint5/plan_summary.md) cho thấy cả hai đọc `pickup_date` và `pickup_borough`, sau đó filter, aggregate và exchange; Parquet dùng scan dạng batch. Phép so sánh bao gồm khác biệt codec và định dạng; OS cache không kiểm soát, kết quả local không đại diện cluster hoặc workload lớn hơn.

## Correctness & rerun

Raw **3.475.226** = pickup null **0** + ngoài tháng **22** + Silver **3.475.204**. Gold có grain duy nhất và tổng `trip_count` bằng Silver. Hai lần dựng Silver và Gold từ cùng snapshot bằng nhau về dữ liệu logic qua `exceptAll` hai chiều; serving khớp truy vấn trực tiếp từ Silver. Các cờ chất lượng có thể chồng lấp, nên không cộng chúng như các nhóm loại trừ. Evidence: [quality.json](../evidence/checkpoint5/quality.json), [mẫu Silver](../evidence/checkpoint5/silver_sample.csv) và output runtime của cùng run ID.

## Decision & next action

**Giữ** Silver/Gold Parquet Snappy và Spark SQL Serving cho snapshot một tháng: output đúng grain, rerun tương đương và benchmark hiện tại ủng hộ lựa chọn lưu trữ. Quy ước timezone của `timestamp_ntz` nguồn chưa được xác nhận; pipeline giữ nguyên giờ nguồn. Bước kỹ thuật tiếp theo là thử nhiều tháng TLC, kiểm schema và chất lượng theo tháng, rồi đo lại số file, runtime, shuffle và truy vấn Serving trước khi quyết định partition. Nếu phát sinh yêu cầu cập nhật liên tục, cần xác định event contract và độ trễ mục tiêu trước khi thiết kế streaming.
