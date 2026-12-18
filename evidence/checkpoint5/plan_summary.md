# Physical plan của benchmark Checkpoint 5

Run `20261208T101749526952Z`; bản `explain("formatted")` đầy đủ ở output runtime `plan_csv.txt` và `plan_parquet.txt`. Truy vấn dùng ngày `2025-01-01`, group theo `pickup_borough`, đếm và lấy top 10.

| Operator | CSV | Parquet |
| --- | --- | --- |
| Scan | `Scan csv`, `Batched: false` | `Scan parquet`, `Batched: true` |
| PushedFilters | `IsNotNull(pickup_date)`, `EqualTo(pickup_date,2025-01-01)` | Giống CSV |
| ReadSchema | `struct<pickup_date:date,pickup_borough:string>` | Giống CSV |
| Sau scan | `Filter → Project → HashAggregate → Exchange hashpartitioning(pickup_borough, 200) → HashAggregate → TakeOrderedAndProject` | Giống CSV |

Plan được lấy trước các lần đo, `AdaptiveSparkPlan.isFinalPlan=false`. Không suy ra runtime chỉ từ plan. File data của mỗi định dạng là một file, không có `PartitionFilters` vì không partition thư mục.
