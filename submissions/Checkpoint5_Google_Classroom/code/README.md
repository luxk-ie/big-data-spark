# Mã nguồn Checkpoint 5 — Storage và Serving

Repo GitHub: https://github.com/luxk-ie/big-data-spark, commit kỹ thuật `d6eb9ca`.
Bộ này giữ code và cấu hình cần cho CP5; raw Parquet và output lớn không kèm theo.

## Input và cách chạy

Python 3.12, Spark 3.5.8 và PyArrow 19.0.1 theo `requirements.txt`.
Trên Windows, từ thư mục `code/`:

```powershell
./scripts/setup.ps1
./scripts/run.ps1 -Script '-m' -ScriptArgs @('src.checkpoint5', '--manifest', 'data/raw/nyc_tlc_yellow/<run>/manifest.json')
```

Cần một manifest `success` của Yellow Taxi 01/2025 và file raw Parquet nằm cùng run;
lookup ở `data/reference/taxi_zone_lookup.csv`, hash trong `metadata/taxi_zone_lookup.json`.
Thay `<run>` bằng đường dẫn run thực tế. Manifest trong `../evidence/` ghi
đường dẫn tuyệt đối của máy đã chạy, chỉ dùng làm bằng chứng; nếu chạy trên máy
khác, ingest lại snapshot rồi dùng manifest mới.

## Output và kiểm tra

Mỗi lần chạy ghi thư mục UTC riêng dưới `data/processed/checkpoint5/`.
Silver là Parquet một dòng cho mỗi chuyến pickup trong tháng; Gold có grain
`(pickup_date, pickup_hour, pickup_borough)` với `trip_count`. `serving.json`
lưu truy vấn Spark SQL và kết quả, `quality.json` lưu đối soát, `benchmark.csv`
chứa ba lần đo CSV và Parquet sau warm-up. Chương trình so hai build Silver/Gold
bằng `exceptAll` hai chiều. Xem báo cáo và mẫu ở thư mục nộp cấp trên.

Spark chạy `local[*]` qua `scripts/run.ps1`. Trên máy Windows đã đo, PyArrow
ghi Parquet/CSV vì Spark Hadoop writer cần `winutils.exe`; benchmark local chưa
kiểm soát OS cache. Không append hay sửa raw. Chỉ chọn một manifest `success`.
