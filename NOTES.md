# Project notes: PaySim fraud pipeline

Nhật ký làm việc, dùng để viết README cuối cùng. Chỉ ghi số liệu tự đo. Chỗ nào ghi TODO là chưa làm.

## 0. Môi trường
- Windows + WSL2 (Ubuntu 24.04). Project đặt trong `~/projects`, không đặt trong `/mnt/c` vì rất chậm.
- Python 3.12.3, OpenJDK 17.0.21, PySpark 3.5.3, pandas 2.2.3, numpy 2.2.6
- Spark chạy local `local[*]` (một máy, KHÔNG phải cluster), driver memory 4g, shuffle partitions 16
- Máy: RAM = TODO (chạy `free -h`), số nhân CPU = TODO (chạy `nproc`)
- Ghim pandas==2.2.3 và thêm setuptools để tránh lỗi tương thích với PySpark 3.5

## 1. Dữ liệu
- Nguồn: Kaggle `ealaxi/paysim1`, "Synthetic Financial Datasets For Fraud Detection" (do bộ mô phỏng PaySim sinh ra, KHÔNG phải dữ liệu thật)
- File gốc: `PS_20174392719_1491204439457_log.csv`, 471 MB, 11 cột, 6,362,620 giao dịch
- `step` là giờ (1 đến 743), `day = ceil(step / 24)`, dữ liệu trải trên 31 ngày

## 2. Phase 1: Ingest (CSV sang Parquet)
- Schema khai báo tường minh, ghi Parquet partition theo `day`
- Idempotent: chạy 2 lần cho cùng kết quả, 6,362,620 dòng và checksum sum(amount) = 1,144,392,944,759.78 ở cả hai lần, số dòng khớp CSV
- Benchmark truy vấn groupBy(type) tính avg(amount), 3 lần chạy:
  - CSV: 1.92 / 1.63 / 1.71 giây
  - Parquet: 0.48 / 0.36 / 0.31 giây (nhanh hơn khoảng 4 đến 5 lần)
- Lưu ý: đo trên máy cá nhân, chạy local, một truy vấn duy nhất

## 3. Phase 2: Chất lượng dữ liệu và leakage

### Tổng quan
- Tổng 6,362,620 giao dịch, 8,213 gian lận (0.129%)
- Null: 0 ở mọi cột. Dòng trùng hoàn toàn: 0
- nameOrig: 6,353,307 giá trị khác nhau (0.9985 trên mỗi dòng), gần như mỗi giao dịch một tài khoản gửi riêng, nên feature lịch sử theo nameOrig vô dụng
- nameDest: 2,722,362 giá trị khác nhau (0.4279 trên mỗi dòng), có lặp lại, nên feature lịch sử tính theo nameDest (con số này gồm cả merchant, chưa kiểm chứng riêng cho phạm vi TRANSFER và CASH_OUT)

### Gian lận theo loại giao dịch
- TRANSFER: 4,097 / 532,909 (0.77%)
- CASH_OUT: 4,116 / 2,237,500 (0.18%)
- CASH_IN, DEBIT, PAYMENT: 0 ca gian lận
- Quyết định: giới hạn bài toán vào TRANSFER + CASH_OUT (2,770,409 giao dịch, gian lận khoảng 0.30%)

### Tài khoản nhận là merchant (tên bắt đầu bằng "M")
- 2,151,495 dòng, 0 gian lận, số dư tài khoản nhận luôn bằng 0
- Số dòng trùng đúng với số dòng PAYMENT (suy luận: mọi tài khoản M đều thuộc PAYMENT, nên trong phạm vi TRANSFER + CASH_OUT, feature `dest_is_merchant` luôn bằng 0, chưa kiểm chứng)

### Leakage từ cột số dư (chỉ trong TRANSFER + CASH_OUT)

| Chỉ số | Bình thường | Gian lận | Biết được lúc nào |
|---|---|---|---|
| amount == oldbalanceOrg | gần 0 | 0.9782 | trước giao dịch (hợp lệ) |
| newbalanceOrig == 0 | 0.9010 | 0.9805 | sau giao dịch |
| oldbalanceDest và newbalanceDest cùng bằng 0 | 0.0006 | 0.4963 | sau giao dịch (leakage) |
| số dư gửi không khớp (new + amount != old) | 0.9058 | 0.0055 | sau giao dịch (leakage) |
| số dư nhận không khớp | 0.2258 | 0.5650 | sau giao dịch (leakage) |

- Tín hiệu hợp lệ mạnh nhất: gian lận rút sạch tài khoản gửi (97.8% có amount == oldbalanceOrg, còn giao dịch bình thường gần như 0). Cả hai cột đều biết trước giao dịch, nên đây KHÔNG phải leakage. Feature `orig_drain_ratio` bắt tín hiệu này.
- Leakage: các cột dùng `newbalanceOrig` và `newbalanceDest` chỉ tồn tại sau khi giao dịch hoàn tất, không có lúc cần chấm điểm.
- Kỳ vọng cần nhớ: vì "rút sạch tài khoản" đã tách gần hết gian lận, Bộ B (không leakage) có thể cũng đạt điểm rất cao. Ghi đúng kết quả đo, không kỳ vọng khoảng cách lớn giữa Bộ A và Bộ B.

### Baseline luật isFlaggedFraud
- Chỉ gắn cờ 16 giao dịch, cả 16 đều là gian lận (precision 100%)
- Recall = 16 / 8,213 = khoảng 0.19%
- amount nhỏ nhất trong các giao dịch bị gắn cờ: 353,874.2

### Phân bố theo thời gian
- Số gian lận mỗi ngày gần như không đổi (216 đến 320), nhưng số giao dịch mỗi ngày dao động từ 272 đến 574,255
- Hệ quả: tỷ lệ gian lận thay đổi rất mạnh theo ngày. Ngày 6 đến 17: khoảng 0.05% đến 0.09%. Ngày 26 đến 30: khoảng 0.5% đến 3.3%. Ngày 31: 272 dòng và cả 272 đều là gian lận (100%)
- Đây có vẻ là đặc điểm của bộ mô phỏng (suy luận từ bảng, chưa kiểm chứng ở nguồn)
- Chia theo thời gian: train step <= 500, validation 501 đến 600, test > 600 (ngày 26 đến 31, đúng 1,600 gian lận trong 103,573 giao dịch ở mọi loại)
- Hệ quả khi báo cáo: tỷ lệ gian lận của test cao hơn nhiều so với train, nên PR-AUC và precision trên test không so sánh trực tiếp được với train hay validation. Phải ghi kèm tỷ lệ gian lận của từng tập.

## 4. Phase 3: Feature
- TODO: số cột sau khi tạo feature
- TODO: dòng `BroadcastHashJoin` và `Exchange` trong kết quả `explain`
- TODO: kiểm tra feature lịch sử theo nameDest có hữu ích không (tỷ lệ dòng trong phạm vi có dest_txn_cnt_24h > 0)

## 5. Phase 4: Mô hình Spark ML
- TODO: số ca gian lận chính xác của train, validation, test và tỷ lệ gian lận từng tập
- TODO: bảng Bộ A, Bộ B, baseline luật (PR-AUC validation, PR-AUC test, precision, recall, cost, ngưỡng)
- TODO: top feature importance của Bộ A và Bộ B
- TODO: so sánh có và không có trọng số lớp
- TODO: thử FP_COST = 1, 10, 100 và xem ngưỡng đổi thế nào

## 6. Phase 5: LightGBM và API
- TODO: metrics LightGBM (bộ feature rút gọn, không có feature lịch sử)
- TODO: kết quả gọi /predict và /health, dung lượng Docker image

## 7. Phase 6: Batch scoring và drift
- TODO: PSI ngày 26 đến 31 với dữ liệu thường (kỳ vọng không có ALERT) và dữ liệu drift mô phỏng (kỳ vọng ALERT từ ngày 29)

## 8. Phase 7: Benchmark
- TODO: bảng Spark và Pandas, shuffle partitions 200 / 16 / 8, có cache và không cache, checksum phải khớp

## 9. Giả định và hạn chế (ghi vào README)
- Dữ liệu là mô phỏng. Điểm cao trên dữ liệu này không có nghĩa là sẽ cao với dữ liệu thật.
- FP_COST = 10 là giả định của tôi, không phải chi phí thật.
- Drift ở Phase 6 là mô phỏng (nhân amount lên 10 lần từ ngày 29).
- Spark chạy local `local[*]`, không phải cluster.
- API dùng bộ feature rút gọn vì feature lịch sử cần kho trạng thái (feature store) mà project không có.
- Flow Prefect tính lại feature toàn bộ dữ liệu cho đơn giản, hệ thống thật sẽ xử lý tăng dần theo ngày.
- Tỷ lệ gian lận thay đổi mạnh theo thời gian (xem Phase 2), nên số liệu giữa các tập không so sánh trực tiếp được.

## 10. Sự cố đã gặp (không đưa vào README)
- `wsl --install` báo ERROR_ALREADY_EXISTS: máy đã có Ubuntu, không cần cài lại
- Quên mật khẩu Ubuntu: vào bằng `wsl -u root` rồi `passwd <user>`
- Dán khối code dài vào terminal bằng `cat << EOF` bị lỗi: tạo file bằng VS Code (mở bằng `code .`)