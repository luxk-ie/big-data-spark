# Giới hạn kỹ thuật — Checkpoint 6

| ID | Mức độ | Quan sát | Kiểm chứng tiếp |
| --- | --- | --- | --- |
| I01 | P1, đã xử lý | Run cũ `20261211T104917191000Z` ghi `working_tree_dirty=true`. | Run mới `20261216T173322872986Z` từ commit `70c7dc7` trong clone sạch ghi `working_tree_dirty=false`; T01–T06 PASS, full counts và serving/rerun khớp. |
| I03 | P2 | Quy ước timezone của `timestamp_ntz` nguồn chưa được xác nhận; pipeline giữ nguyên giờ nguồn. | Xác minh quy ước thời gian từ nguồn và kiểm truy vấn qua ranh giới ngày/tháng. |

Run mới không ghi nhận lỗi P0. Pipeline đã được kiểm từ clone sạch trên máy này; nhánh setup tải runtime trên máy hoàn toàn trống chưa được kiểm.
