# Checkpoint 4: benchmark và tối ưu

Mốc Git: `checkpoint4-baseline` và `checkpoint4-optimized`. Thay đổi được giữ là đếm fingerprint `xxhash64` để kiểm duplicate toàn dòng, với fallback exact khi fingerprint trùng. Input, grain Gold và KPI giữ nguyên. Hai thử nghiệm chỉnh kích thước partition đọc và cache raw đã được hoàn tác.

## Chạy

```powershell
./scripts/setup.ps1
./scripts/benchmark_checkpoint4.ps1 -Variant after_hash -Runs 3
```

Lệnh thực hiện một warm-up và ba run đo, ghi output vào `data/processed/checkpoint4/` và thêm dòng vào `reports/benchmark.csv`. Mỗi Spark process đi qua `scripts/run.ps1`. Chạy lệnh trên ở mốc optimized hoặc commit mới hơn có cùng thuật toán; không coi lần chạy mới là số liệu của báo cáo cũ.

## Kiểm tra và bằng chứng

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Tag `checkpoint4-optimized` qua 9/9 unit test trong lần rà soát 11/12/2026 bằng môi trường sẵn có. Bảng số đo, cách ghép cặp và giới hạn đo ở `reports/checkpoint4.md`; log thí nghiệm ở `reports/experiment-log.md`; plan và stage metrics ở `evidence/checkpoint4/`. Chênh lệch thời gian chỉ áp dụng cho các batch được ghép cặp trong báo cáo.
