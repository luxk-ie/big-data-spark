# Kịch bản trình bày Checkpoint 5

Thời lượng mục tiêu: **6 phút** theo slide Buổi 12: khoảng 3 phút kiến trúc và dữ liệu, 2 phút demo/evidence, 1 phút kết luận và phản biện. Người nói thay `PENDING` trên slide bằng commit và phân công thật trước khi nộp. Các số liệu dưới đây là kết quả full run ngày 08/12/2026 trên NYC TLC Yellow Taxi 01/2025, không phải số mẫu trong starter kit.

## Slide 1 — Kiến trúc lưu trữ (0:00–0:50)

“Nhóm 13 tiếp tục đề tài nhu cầu taxi tại New York. Câu hỏi nghiệp vụ là số chuyến đón khách thay đổi như thế nào theo ngày, giờ và borough trong tháng 01/2025. Chúng em giữ nguyên Bronze là file TLC đã ingest và chọn đúng một manifest `success`, kiểm tra size và SHA-256 trước khi xử lý. Từ đó Spark tạo Silver cho từng chuyến trong phạm vi, Gold tổng hợp số chuyến, rồi Spark SQL phục vụ truy vấn theo borough. Chọn Parquet vì cần đọc lại các cột phân tích và giữ schema. Một truy vấn Spark SQL trên Gold đã đáp ứng phần Serving hiện tại, nên nhóm chưa cần thêm database ngoài.”

Chỉ vào hai vùng của slide: luồng dữ liệu bên trái, quyết định lưu trữ bên phải. Nếu hỏi “vì sao không MongoDB?”, trả lời: brief cho phép Spark SQL; workload hiện tại là batch analytics với một truy vấn tổng hợp, chưa có yêu cầu lookup giao dịch hoặc API.

## Slide 2 — Silver và Gold (0:50–1:45)

“Silver có 3.475.204 dòng và 12 cột, mỗi dòng tương ứng một bản ghi chuyến có pickup trong tháng. Nguồn TLC không cấp trip ID duy nhất, nên nhóm không tự chọn pickup time và zone làm khóa để xóa bản ghi. Các lỗi ở dropoff, trip distance và amount được giữ bằng cờ vì KPI chính chỉ đếm pickup. Silver lưu Parquet Snappy, một data file khoảng 55,5 MB. Chưa partition thư mục theo ngày: với một tháng và một file cỡ này, chia 31 thư mục có nguy cơ tạo nhiều file nhỏ. Khi thêm nhiều tháng, nhóm sẽ đo lại truy vấn rồi mới chọn partition key.

Gold có một dòng cho mỗi ngày, giờ và borough pickup. `trip_count` là số dòng Silver trong nhóm. Có 4.652 nhóm và tổng `trip_count` đúng 3.475.204 chuyến. Trên máy Windows hiện tại Spark Hadoop writer thiếu `winutils.exe`, vì vậy PyArrow ghi file Parquet; Spark vẫn thực hiện biến đổi, đọc lại và truy vấn.”

## Slide 3 — Serving query (1:45–2:35)

“Người dùng của truy vấn là nhóm phân tích nhu cầu taxi. Chúng em lọc ngày 01/01/2025 trên Gold, cộng số chuyến theo borough và sắp xếp giảm dần. Ba kết quả đầu là Manhattan 74.690, Queens 10.981 và Brooklyn 3.405 chuyến. Query thật trả tối đa 10 borough. Nhóm tính cùng câu hỏi trực tiếp từ Silver và so sánh kết quả với Serving để chắc rằng Gold không làm sai KPI.”

Demo ngắn: mở `evidence/checkpoint5/serving.json`, chỉ `snapshot_sha256` và ba dòng đầu; sau đó chỉ `serving_equal: true` trong `evidence/checkpoint5/quality.json`. Nếu trình diễn chạy lại, dùng lệnh trong README và chờ Spark hoàn tất; không cần chạy full pipeline trong 2 phút demo.

## Slide 4 — Benchmark (2:35–3:55)

“Để so sánh lưu trữ, nhóm ghi cùng dữ liệu Silver thành CSV không nén và Parquet Snappy, mỗi định dạng một file. Spark đọc cùng schema và chạy cùng truy vấn lọc ngày, đếm chuyến theo borough. Mỗi phương án warm-up một lần, sau đó đo ba vòng có luân phiên thứ tự. Mỗi lần đo gồm đọc và action `collect`, không chỉ đo lazy transformation.

CSV dùng 364.183.929 bytes, median 0,720867 giây. Parquet dùng 55.512.888 bytes, median 0,185453 giây. Theo công thức brief, dung lượng giảm 84,76% và tỷ số hai median là 3,89 lần trong môi trường này. Plan cho thấy cả hai chỉ cần `pickup_date` và `pickup_borough`; Parquet dùng batched scan. Đây là so sánh hai cấu hình lưu trữ thực tế, trong đó codec cũng khác nhau. OS cache chưa được kiểm soát và `local[*]` không phải cluster, nên không khái quát tốc độ 3,89 lần cho mọi máy hoặc dữ liệu lớn hơn.”

Demo: mở `evidence/checkpoint5/benchmark.csv`, đọc ba dòng mỗi định dạng và file count; mở `evidence/checkpoint5/plan_summary.md` để chỉ `ReadSchema` và `Scan parquet`/`Scan csv`.

## Slide 5 — Correctness và rerun (3:55–4:50)

“Quality gate đầu tiên là đối soát input: 3.475.226 dòng raw bằng 22 dòng pickup ngoài tháng cộng 3.475.204 dòng Silver; không có pickup null trong snapshot này. Gold có grain duy nhất và tổng số chuyến bằng Silver. Nhóm dựng Silver hai lần từ cùng raw rồi dựng Gold từ từng Silver; `exceptAll` theo cả hai chiều cho cùng dữ liệu logic. Serving cũng khớp Silver. Mỗi run ghi sang thư mục riêng, không append cùng snapshot. Vì TLC không có trip ID nghiệp vụ, chúng em chỉ báo kiểm tra duplicate toàn dòng từ pipeline trước, không tuyên bố từng chuyến có khóa duy nhất.”

Demo: mở `evidence/checkpoint5/quality.json`, chỉ các trường `raw_input_rows`, `out_of_scope_rows`, `silver_rows`, `gold_rows`, `silver_rerun_equal`, `gold_rerun_equal`, `serving_equal`.

## Slide 6 — Kết luận và bước tiếp (4:50–5:25)

“Với snapshot một tháng và truy vấn hiện tại, nhóm giữ Parquet cho Silver/Gold và Spark SQL cho Serving. Quyết định dựa trên tính đúng, khả năng đọc lại, kích thước file và phép đo cùng workload. Rủi ro còn lại là giới hạn local mode, OS cache và cách bố trí file khi dữ liệu tăng. Trước khi nộp, nhóm sẽ chốt commit, người phụ trách, luyện demo. Để chuẩn bị Buổi 13, nhóm mô tả event tiềm năng, yêu cầu latency và tầng đích; chưa triển khai Kafka ở Checkpoint 5.”

## Phản biện nhanh (5:25–6:00)

- **Vì sao không partition theo ngày?** Snapshot hiện có một file Silver 55,5 MB; partition ngày có thể tạo nhiều file nhỏ. Quyết định sẽ được đo lại khi có nhiều tháng hoặc truy vấn lọc ngày đủ thường xuyên.
- **Gold có double count không?** Lookup zone kiểm `LocationID` duy nhất trước join; `sum(trip_count)` bằng số dòng Silver và grain Gold được kiểm duy nhất.
- **Vì sao Parquet nhanh hơn ở đây?** Plan cho thấy chỉ đọc hai cột và Parquet dùng batched scan. Codec và OS cache cũng ảnh hưởng, nên chỉ kết luận cho cấu hình đã đo.
- **Rerun có nhân đôi không?** Hai build dùng thư mục output riêng; so Silver và Gold bằng `exceptAll` hai chiều. Không dùng append vào cùng snapshot.

Nguồn kiểm khi chuẩn bị: `reports/checkpoint5.md`, `evidence/checkpoint5/benchmark.csv`, `evidence/checkpoint5/quality.json`, `evidence/checkpoint5/serving.json`, `evidence/checkpoint5/plan_summary.md`, `src/checkpoint5.py`.
