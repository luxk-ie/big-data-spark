# Checkpoint 2: nạp và kiểm tra raw

Mốc Git: `checkpoint-2`. Nguồn dùng trong pipeline là NYC TLC Yellow Taxi 01/2025. Ba lần ingest thành công tạo ba run riêng; SHA-256 bằng nhau nên mỗi lần phân tích chỉ chọn một manifest `success`. NYC 311 trong tài liệu ban đầu không phải input của pipeline hiện tại.

## Chạy từ checkout mới

Trong PowerShell, từ thư mục gốc repo:

```powershell
./scripts/setup.ps1
./scripts/run.ps1 src/env_check.py
$manifest = 'data/raw/nyc_tlc_yellow/ingest_date=2026-10-23/run_20261023T085112919770Z_3632e145/manifest.json'
./scripts/run.ps1 -Script src/inspect_raw.py -ScriptArgs @($manifest)
```

Raw của run trên nằm trong lịch sử Git đã công bố. Manifest ghi đường dẫn tuyệt đối của máy ingest; `inspect_raw.py` ở bản sửa hiện tại tìm file nằm cạnh manifest khi đường dẫn đó không tồn tại. Có thể tạo run mới bằng `./scripts/run.ps1 src/ingest_tlc.py`; lệnh này cần mạng và tạo dữ liệu raw mới, không ghi đè run cũ.

## Kiểm tra và bằng chứng

```powershell
./scripts/run.ps1 -Script '-m' -ScriptArgs @('unittest', 'discover', '-s', 'tests', '-v')
```

Kiểm tra manifest `status`, byte count, SHA-256 và khả năng đọc Parquet. Bản checkout của tag `checkpoint-2` đã qua 5/5 unit test trong lần rà soát 11/12/2026 bằng môi trường Python/Java sẵn có. Log ingest và kiểm tra raw cũ nằm ở `logs/`; manifest và raw của lần đo cũ không được sửa.

Giới hạn: `setup.ps1` tự tải runtime khi máy chưa có; nhánh cài đặt hoàn toàn từ mạng chưa được kiểm tra trong lần rà soát này. Tag cũ vẫn chứa bản `inspect_raw.py` chưa xử lý đường dẫn sau khi clone; dùng commit sửa mới nhất cho lệnh trên.
