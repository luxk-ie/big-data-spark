# Bộ nộp Checkpoint 5: Storage và Serving

Các tệp dưới đây thuộc lần chạy Yellow Taxi 01/2025 ngày 08/12/2026. Danh mục nộp theo mục 11 của `BigData_DoAn5_Brief_Checkpoint5_Template.docx`. Chưa tải lên Google Classroom.

## Tệp để tải lên

| Tệp/thư mục | Nội dung |
| --- | --- |
| `01_Slides_Checkpoint5.pptx` | 6 slide báo cáo theo template. |
| `02_Bao_cao_nhom_Checkpoint5.docx` | Form “Báo cáo nhóm” đã điền số liệu của lần chạy. |
| `03_Bao_cao_ky_thuat_Checkpoint5.md` | Kiến trúc, schema/grain, SQL/output, benchmark ba lần đo, correctness và cách chạy lại. |
| `code/` | Mã CP5, README, phiên bản thư viện, lệnh setup/run, zone lookup và tài liệu kiến trúc. |
| `evidence/` | Manifest, quality report có schema, benchmark CSV, execution plans, SQL/output và mẫu Silver/Gold. |

Các đường dẫn `reports/...` và `evidence/checkpoint5/...` trong tài liệu là đường dẫn của repo gốc. Trong thư mục nộp, slide nằm ở `01_Slides_Checkpoint5.pptx`, báo cáo ở `03_Bao_cao_ky_thuat_Checkpoint5.md` và bằng chứng nằm ở `evidence/`.

## Cần hoàn tất trước khi nộp

- Chốt tên các thành viên và người phụ trách trong form, slide. Hiện hai mục này ghi `PENDING`.
- Commit kỹ thuật Checkpoint 5 `d6eb9ca` đã push lên https://github.com/luxk-ie/big-data-spark. Commit ID đã ghi trong form và slide. Thư mục `code/` chứa mã nguồn CP5 để nộp.
- Diễn tập phần trình bày, hoàn thành exit ticket và tải bài lên Google Classroom.

Raw Parquet 59 MB và output Silver/Gold không nằm trong thư mục nộp. `evidence/manifest.json` vẫn giữ `destination` là đường dẫn của máy đã chạy; trên máy khác cần ingest lại và dùng manifest mới. Lệnh chạy ở `code/README.md`, mục “Checkpoint 5: Storage và Serving”.
