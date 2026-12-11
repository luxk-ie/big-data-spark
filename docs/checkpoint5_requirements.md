# Đối chiếu yêu cầu Checkpoint 5

Nguồn: `BigData_DoAn5_Brief_Checkpoint5_Template.docx` (§2–§12), `BigData_Buoi12_DoAn5_Storage_Serving.pptx` (slide 3–4, 5–21, 26–30), và `BigData_Buoi12_StarterKit/README.md`. Hai tài liệu đầu là yêu cầu giảng viên; StarterKit là ví dụ trên đơn hàng giả lập.

| Yêu cầu | Nguồn | Cách triển khai | Bằng chứng nghiệm thu | Trạng thái |
| --- | --- | --- | --- | --- |
| Bronze bất biến, một snapshot | Brief §2, §12; slide 6 | Xác minh một manifest success, bytes và SHA-256; không ghi raw | Manifest, hash trong `quality.json` | VERIFIED |
| Sơ đồ và quyết định lưu trữ | Brief §2, §6; slide 5, 10–14 | Bronze → Silver → Gold → Spark SQL; giải thích không partition do một tháng và truy vấn ngày, đo file layout | `docs/architecture.md`, báo cáo bytes/files/plan | VERIFIED |
| Silver Parquet, schema/grain/quality | Brief §2, §5; slide 7, 19 | Một dòng trên mỗi chuyến trong tháng, không suy diễn trip ID; giữ lỗi optional measure dưới dạng flags | `silver/`, schema, counts | VERIFIED |
| Gold KPI đúng grain | Brief §2, §5; slide 8 | Ngày × giờ × borough, `trip_count = count(*)` | `gold/`, grain unique, tổng khớp Silver | VERIFIED |
| Serving chạy thật | Brief §2, §5; slide 15 | Top borough theo số chuyến ngày 01/01/2025 bằng Spark SQL trên Gold; đối chiếu Silver | `serving.json` với SQL, snapshot, output | VERIFIED |
| CSV–Parquet benchmark | Brief §4; slide 16–18 | Cùng Silver/schema/query/config; warm-up, 3 vòng luân phiên, không cache; ghi codec và local/OS cache limit | `benchmark.csv`, `plan_csv.txt`, `plan_parquet.txt`, bytes/files/median | VERIFIED |
| Correctness và rerun | Brief §5, §12; slide 19–20 | Đối soát raw/scope/Silver/Gold và so dữ liệu logic hai lần build | `quality.json`, output hai build | VERIFIED |
| Demo, nộp | Brief §10–11; slide 21–23, 27, 30 | README, 6 slide, báo cáo, commit, pitch 6 phút và exit ticket | Repo, log, slide, commit ID | PENDING |

Không yêu cầu MongoDB, API, Kafka hoặc tốc độ Parquet phải nhanh hơn CSV. Không dùng số liệu mẫu slide làm kết quả đo. Full run và giới hạn đo được ghi tại `reports/checkpoint5.md`.
