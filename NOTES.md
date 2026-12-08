# Project notes: PaySim fraud pipeline

Nhật ký làm việc, dùng để viết README cuối cùng. Chỉ ghi số liệu tự đo. Chỗ nào ghi TODO là chưa làm.

## 0. Môi trường
- Windows + WSL2 (Ubuntu 24.04). Project đặt trong `~/projects`, không đặt trong `/mnt/c` vì rất chậm.
- Python 3.12.3, OpenJDK 17.0.21, PySpark 3.5.3, pandas 2.2.3, numpy 2.2.6
- Spark chạy local `local[*]` (một máy, KHÔNG phải cluster), driver memory 4g, shuffle partitions 16
- Máy (cấu hình WSL2 thấy được): 12 nhân CPU logic (`nproc`), RAM 7.6 GiB, swap 2.0 GiB (`free -h`). RAM thật của máy Windows: TODO (nếu bạn biết, điền vào)
- Spark driver memory đặt 4g, trên máy 7.6 GiB RAM. Nếu bị treo hoặc báo OutOfMemoryError thì giảm xuống 2g.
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
- Ghi ra Parquet partition theo day: 6,362,620 dòng, 23 cột (13 cột gốc gồm day và tx_id, cộng 10 feature mới)
- Bộ B (hợp lệ trước giao dịch): hour_of_day, log_amount, orig_drain_ratio, dest_old_zero, dest_txn_cnt_24h, dest_amt_sum_24h, amount_vs_type_mean (cùng amount, oldbalanceOrg, oldbalanceDest và type)
- Chỉ Bộ A (leakage, dùng số dư sau giao dịch): newbalanceOrig, newbalanceDest, err_orig, err_dest
- Feature lịch sử tính theo nameDest, cửa sổ `RangeFrame, -24, -1`: 24 giờ trước, không gồm giờ hiện tại. count và sum dùng chung một cửa sổ nên chỉ có một bước Window và một lần shuffle
- Kế hoạch thực thi (`reports/features_explain.txt`):
  - `BroadcastHashJoin ... LeftOuter, BuildRight`: bảng trung bình amount theo type được broadcast, chỉ tính từ step <= 500 (bộ lọc được đẩy xuống lúc đọc Parquet)
  - `Exchange hashpartitioning(nameDest, 16)` rồi `Sort`: xáo trộn toàn bộ 6.36 triệu dòng theo nameDest, bước tốn kém nhất. 16 là spark.sql.shuffle.partitions. Chạy local nên shuffle là ghi và đọc đĩa hoặc bộ nhớ, không qua mạng
  - `AdaptiveSparkPlan isFinalPlan=false`: Spark bật AQE nên kế hoạch có thể thay đổi lúc chạy
- Kiểm tra trong phạm vi TRANSFER + CASH_OUT, trung bình theo nhóm (`src/check_features.py`):
  - Tài khoản nhận từng có giao dịch trong 24 giờ trước: 55.9% (bình thường) so với 12.6% (gian lận)
  - Số giao dịch trung bình tới tài khoản nhận trong 24 giờ trước: 1.61 so với 0.32
  - Tiền trung bình tài khoản nhận đã nhận trong 24 giờ trước: 464,871 so với 80,842
  - oldbalanceDest == 0: 13.9% so với 65.2%
  - dest_is_merchant: bằng 0 ở cả hai nhóm, nên đã loại khỏi Bộ B (còn 10 feature). Cột vẫn có trong Parquet.
- Nhận xét: gian lận có xu hướng đi tới tài khoản nhận mới hoặc đang trống, nên feature lịch sử theo nameDest có tín hiệu. Đây là trung bình theo nhóm, chưa phải kết quả của model.
- Cột avg_drain_ratio trung bình bị kéo bởi các giao dịch có oldbalanceOrg = 0 (khi đó tỷ lệ bằng amount), không dùng để diễn giải (suy luận, chưa kiểm chứng)

## 5. Phase 4: Mô hình Spark ML
- Chia theo thời gian, chỉ TRANSFER + CASH_OUT: train step <= 500, validation 501 đến 600, test > 600
- Kích thước và tỷ lệ gian lận từng tập:

| Tập | Giao dịch | Gian lận | Tỷ lệ |
|---|---|---|---|
| train | 2,645,779 | 5,561 | 0.21% |
| validation | 81,080 | 1,052 | 1.30% |
| test | 43,550 | 1,600 | 3.67% |

- Trọng số lớp gian lận = 474.8. Mô hình: GBTClassifier của Spark ML, 50 cây, độ sâu 5. Ngưỡng chọn trên validation theo chi phí (FP_COST = 10, giả định), báo cáo trên test.
- Kết quả lần chạy mặc định (có trọng số):

| | PR-AUC val | PR-AUC test | Ngưỡng | Precision | Recall | Cost test | Thời gian fit |
|---|---|---|---|---|---|---|---|
| Bộ A (14 feature, có leakage) | 0.9999 | 0.9994 | 0.08 | 0.985 | 0.999 | 399,295 | 74s (lần chạy đầu) |
| Bộ B (10 feature) | 0.9999 | 0.9996 | 0.50 | 0.989 | 0.999 | 399,225 | 78s (lần chạy đầu) |
| Luật isFlaggedFraud | | | | 1.000 | 0.005 | 2,615,895,709 | |
| Luật amount == oldbalanceOrg (oldbalanceOrg > 0) | | | | 1.000 | 0.964 | 487,715,300 | |

- Top feature: Bộ A: err_orig 81%, newbalanceOrig 14%. Bộ B: orig_drain_ratio 93%, oldbalanceOrg 3%.
- Nhận xét (chỉ với cấu hình có trọng số; không trọng số thì khác, xem so sánh cấu hình bên dưới): Bộ A và Bộ B có điểm gần như bằng nhau, không kết luận B hơn A. Leakage không làm điểm cao ảo, mà là đường tắt không dùng được lúc chấm điểm: A dựa gần hết vào cột số dư sau giao dịch, B đạt cùng điểm nhờ tín hiệu rút sạch tài khoản biết trước giao dịch.
- Cảnh báo: PR-AUC rất cao và một feature gánh 93% độ quan trọng, cho thấy mẫu gian lận của dữ liệu mô phỏng rất đơn giản. Baseline isFlaggedFraud (recall 0.5%) rất yếu, nên đã thêm baseline luật mạnh hơn (amount == oldbalanceOrg, kết quả bên dưới). Điểm cao ở đây không có nghĩa là sẽ cao với dữ liệu thật.
- Tỷ lệ gian lận khác nhau giữa các tập, nên precision và PR-AUC giữa train, val, test không so sánh trực tiếp được.
- Baseline luật mạnh hơn `amount == oldbalanceOrg` (và oldbalanceOrg > 0), tính bằng src/check_rule.py: trên validation precision 1.000, recall 0.985, cost 140,000,000. Trên test precision 1.000, recall 0.964 (bắt 1,542, bỏ sót 58 trên 1,600), cost 487,715,300.
- Model Bộ B so với luật này: recall tăng từ 0.964 lên 0.999 (bắt 1,599 ca so với 1,542 của luật, thêm 57 ca), precision giảm từ 1.000 xuống 0.989. Giá trị thực của model là phần còn lại sau luật đơn giản, không phải so với isFlaggedFraud (recall 0.5%).
- Cost của luật amount == oldbalanceOrg đến từ 58 ca bỏ sót (không có báo nhầm), trung bình khoảng 8.4 triệu mỗi ca (487,715,300 / 58). Suy luận, chưa kiểm chứng: số tiền của các ca này bị chặn trần trong bộ mô phỏng nên không bằng đúng số dư.
- So sánh các cấu hình (test, ngưỡng chọn trên validation):

| Cấu hình | Bộ | Ngưỡng | Precision | Recall | Cost test |
|---|---|---|---|---|---|
| Không trọng số | A | 0.26 | 0.998 | 1.000 | 40 |
| Không trọng số | B | 0.02 | 0.037 | 0.999 | 818,215 |
| Có trọng số, FP_COST=1 | A / B | 0.08 / 0.50 | 0.985 / 0.989 | 0.999 / 0.999 | 399,070 / 399,063 |
| Có trọng số, FP_COST=10 (mặc định) | A / B | 0.08 / 0.50 | 0.985 / 0.989 | 0.999 / 0.999 | 399,295 / 399,225 |
| Có trọng số, FP_COST=100 | A / B | 0.08 / 0.50 | 0.985 / 0.989 | 0.999 / 0.999 | 401,545 / 400,845 |

- Không trọng số, Bộ B kém hẳn: PR-AUC test 0.9438 (có trọng số: 0.9996). Ngưỡng chọn 0.02 cho precision 0.037, xấp xỉ tỷ lệ gian lận của test (3.67%), tức gần như gắn cờ mọi giao dịch. Ngược lại Bộ A không trọng số lại rất tốt (precision 0.998, recall 1.000, cost 40), tốt hơn A có trọng số (cost 399,295). Chưa rõ nguyên nhân, chưa kiểm chứng.
- Hệ quả: kết luận "A và B gần như bằng nhau" chỉ đúng với cấu hình có trọng số. Không trọng số thì A (dùng cột số dư sau giao dịch) vượt B rõ rệt. README phải ghi cả hai, không chỉ cấu hình có lợi.
- FP_COST 1, 10, 100 không đổi ngưỡng (A 0.08, B 0.50), cost chỉ đổi nhẹ (Bộ B: 399,063 / 399,225 / 400,845). Bộ B trên test (đo trực tiếp từ results_spark.json): tp 1,599, fp 18, fn 1, precision 0.989, recall 0.9994. Bộ A báo nhầm 25 (suy ra từ chênh lệch cost giữa các FP_COST, không in trực tiếp). Cost 399,225 của Bộ B gồm 18 x 10 = 180 cho báo nhầm và khoảng 399,045 cho đúng một ca gian lận bị bỏ sót, nên cost gần như chỉ là số tiền của một ca, không phụ thuộc FP_COST.
- Chạy lại cấu hình mặc định cho đúng số cũ (cost 399,295 / 399,225), nên kết quả tái lập được (seed=42). Thời gian fit dao động 177 đến 326 giây giữa các lần chạy, không dùng để so sánh mô hình.

## 6. Phase 5: LightGBM và API
- Model phục vụ: LightGBM, 9 feature (amount, log_amount, oldbalanceOrg, oldbalanceDest, hour_of_day = step % 24, orig_drain_ratio, is_drain, dest_old_zero, is_transfer). Không có feature lịch sử theo nameDest (cần kho trạng thái) và không có amount_vs_type_mean. Cùng cách chia thời gian, ngưỡng chọn trên validation theo FP_COST = 10. Feature tính bằng pandas từ CSV gốc, dùng chung hàm src/serving_features.py cho huấn luyện và API.
- Lần 1, tham số mặc định (trọng số 474.8, 31 lá, 200 cây), 8 feature: PR-AUC val 0.5656, test 0.7326; precision 0.748, recall 0.976 (tp 1,562, fp 525, fn 38), cost 5,163,987. Rất kém so với Spark Bộ B.
- Lần 2, thêm cờ is_drain: tệ hơn, PR-AUC val 0.1869, test 0.3560 (fp 2,208). Giả thuyết "histogram binning làm mờ orig_drain_ratio = 1" bị bác bỏ.
- Chẩn đoán (src/diag_serving.py, src/diag2_serving.py): luật is_drain chính xác trên cả ba tập (train 5,440 tp / 0 fp / 121 fn; val 1,036 / 0 / 16; test 1,542 / 0 / 58), PR-AUC của cờ 0/1: val 0.9850, test 0.9651. Model mặc định xếp hạng tệ: với 3 feature, không trọng số, PR-AUC bằng đúng tỷ lệ gian lận (0.0130 và 0.0367). Cơ chế chính xác chưa kiểm chứng. Điểm thô (raw) cao hơn xác suất ở một cấu hình, nên sigmoid bão hòa có góp phần, nhưng cách sửa hiệu quả là điều chuẩn.
- Cách sửa: num_leaves = 7, min_child_samples = 200, reg_lambda = 10, max_delta_step = 1. Với cấu hình này PR-AUC val và test đều 1.0000 ở cả ba mức trọng số (474.8, căn bậc hai, 1), nên trọng số lớp không còn cần thiết. Lưu ý: tham số được chọn sau khi xem cả PR-AUC val và test của vài cấu hình, nên test không hoàn toàn độc lập (ba cấu hình điều chuẩn cho kết quả gần như giống nhau nên ảnh hưởng nhỏ).
- Kết quả cuối (trọng số 474.8, điều chuẩn): ngưỡng 0.62, test tp 1,599, fp 0, fn 1; precision 1.000, recall 0.9994; PR-AUC test 0.99998; cost 399,045.08; fit 6.1 giây. Cost bằng đúng số tiền của một ca bị bỏ sót. Cost của Bộ B Spark (399,225) = 180 cho 18 báo nhầm + khoảng 399,045, nên có vẻ cùng một ca (suy luận, chưa kiểm chứng).
- Cảnh báo: điểm gần hoàn hảo, cao hơn cả Spark Bộ B dù ít feature hơn, cho thấy dữ liệu mô phỏng còn một mẫu đơn giản ngoài "rút sạch tài khoản" (suy luận, chưa kiểm chứng). Không có nghĩa là sẽ tốt với dữ liệu thật.
- API FastAPI (src/api.py): GET /health, POST /predict (type TRANSFER hoặc CASH_OUT, step, amount, oldbalanceOrg, oldbalanceDest). Thử local: giao dịch rút sạch (TRANSFER, amount = oldbalanceOrg = 181) cho điểm 0.9789, is_fraud true; giao dịch bình thường (CASH_OUT, 500, số dư 90,000) điểm 0.0029, is_fraud false.
- Docker: python:3.12-slim + libgomp1, build 42.5 giây, image 629MB (cột SIZE của docker images). Trong container chỉ thử giao dịch rút sạch: điểm 0.9789, trùng với chạy local. Chưa tối ưu kích thước image, chưa thử tải.
- MLflow: các lần chạy train_serving (gồm hai lần thất bại) được ghi vào mlflow.db, experiment paysim-serving. TODO: mở giao diện MLflow xem lại.

## 7. Phase 6: Batch scoring và drift
- Giám sát drift bằng PSI (src/monitor.py, báo cáo reports/drift_report.md): tham chiếu là step <= 500 (ngày 1 đến 21), so với từng ngày 26 đến 31, chia 10 thùng theo phân vị của tham chiếu. Ngưỡng: ok < 0.1, WARN 0.1 đến 0.25, ALERT > 0.25. Mô hình chấm điểm là LightGBM của Phase 5.
- Lần đầu quy tắc là "feature lệch nhất hoặc điểm model", kết quả ALERT ở mọi ngày kể cả dữ liệu thật, vì hour_of_day có PSI 0.9 đến 2.2 mỗi ngày. Suy luận, chưa kiểm chứng: từ ngày 26 giao dịch thường rất ít, phần lớn là gian lận trải đều theo giờ nên phân bố theo giờ khác các ngày đầu.
- Quyết định đưa ra SAU KHI xem kết quả: chỉ dùng điểm model và amount để quyết định trạng thái, các feature khác vẫn in ra để tham khảo. Phải nói rõ điều này trong README.
- Kết quả dữ liệu thật: ngày 26 đến 29 `ok` (PSI điểm model 0.010 đến 0.052, PSI amount tối đa 0.025). Ngày 30 ALERT (PSI điểm model 0.271). Ngày 31 ALERT (PSI điểm model 8.341, is_drain 8.510), chỉ 272 dòng và cả 272 đều gian lận. Hai ALERT này không do mô phỏng, phù hợp với việc tỷ lệ gian lận đổi theo ngày (Phase 2), suy luận chưa kiểm chứng cho ngày 30.
- Kết quả drift mô phỏng (amount nhân 10 từ ngày 29): ngày 26 đến 28 vẫn `ok`, ngày 29 đến 31 ALERT (PSI amount 3.070, 3.064, 5.414; PSI điểm model 0.645, 0.913, 3.517).
- Hạn chế: drift mô phỏng chỉ đổi amount, một dạng drift đơn giản; PSI cho ngày ít dòng (ngày 31) rất nhiễu; ngưỡng 0.1 và 0.25 là quy ước phổ biến, không tinh chỉnh theo dữ liệu này.
- Flow Prefect (flows/daily.py, chạy bằng python -m flows.daily [--simulate-drift]): bốn bước là nạp dữ liệu, tính điểm tham chiếu (step <= 500), chấm điểm từng ngày 26 đến 31 (ghi Parquet data/scored/day=N.parquet, ghi đè nên chạy lại không nhân đôi), đo PSI và ghi báo cáo reports/daily_flow_normal.md, reports/daily_flow_drift.md. Task chấm điểm có retries = 2. Chấm điểm theo lô nằm trong flow này, không có script riêng.
- Kết quả flow khớp từng chữ số với src/monitor.py (cùng hàm PSI). Dữ liệu thật: ngày 26 đến 29 ok, ngày 30 và 31 ALERT. Drift mô phỏng: ngày 26 đến 28 ok, 29 đến 31 ALERT.
- Số ca bị gắn cờ (ngưỡng 0.62): dữ liệu thật 248 đến 279 mỗi ngày (ngày 31: 272 trên 272). Drift mô phỏng: ngày 29 gắn cờ 0 trên 23,313, ngày 30 gắn cờ 1, ngày 31 gắn cờ 3. Suy luận, chưa kiểm chứng: mô phỏng chỉ nhân amount mà giữ nguyên số dư nên quan hệ amount == oldbalanceOrg bị phá và is_drain mất tác dụng. Đây là cách mô phỏng thiếu thực tế (dữ liệu tự mâu thuẫn), không kết luận chung về độ bền của model. Flow không đọc nhãn nên không tính recall theo ngày.
- Hạn chế: Prefect chạy bằng server tạm thời trên máy (không có server riêng, không có lịch chạy hay deployment); chạy tay.

## 8. Phase 7: Benchmark
- Phép tính (src/benchmark.py, báo cáo reports/benchmark_features.md): feature lịch sử 24 giờ theo nameDest (số giao dịch và tổng tiền trong [step-24, step-1], không gồm giờ hiện tại), trên 2,770,409 dòng TRANSFER + CASH_OUT. Thời gian gồm cả đọc CSV. Máy: 12 nhân CPU logic, RAM 7.6 GiB (WSL2).
- Kết quả (giây): Pandas 27.1 (1 lần chạy). Spark local[*], shuffle 200: 11.4 / 5.9; shuffle 16: 6.2 / 5.6; shuffle 8: 6.4 / 5.2 (lần 1 / lần 2, lần 1 gồm khởi động JVM).
- Kiểm tra tính đúng: tổng count 3,092,177 giống hệt ở cả bảy lần chạy; tổng sum 1,056,641,856,914.64 khớp tới chữ số thập phân cuối (sai khác do thứ tự cộng số thực).
- Spark nhanh hơn khoảng 4.6 đến 5.2 lần so với Pandas khi so lần 2 (27.1 so với 5.2 đến 5.9), khoảng 2.4 đến 4.4 lần khi so lần 1.
- Hạn chế: Pandas là bản vòng lặp theo nhóm do tôi tự viết, một luồng, chỉ đo một lần; cách viết Pandas khác (merge_asof, rolling theo thời gian) có thể nhanh hơn. Spark chạy local trên một máy, nhanh nhờ chạy song song trên nhiều nhân, không phải phân tán nhiều máy. Mỗi cấu hình Spark chỉ đo hai lần. Chênh lệch giữa shuffle 200, 16, 8 (5.2 đến 5.9 giây ở lần 2) nằm trong nhiễu, không kết luận cấu hình nào tốt hơn. Dòng 11.4 giây lẫn thời gian khởi động JVM, không tách được. Không đo trường hợp có cache.

## 9. Giả định và hạn chế (ghi vào README)
- Dữ liệu là mô phỏng. Điểm cao trên dữ liệu này không có nghĩa là sẽ cao với dữ liệu thật.
- FP_COST = 10 là giả định của tôi, không phải chi phí thật.
- Drift ở Phase 6 là mô phỏng (nhân amount lên 10 lần từ ngày 29).
- Spark chạy local `local[*]`, không phải cluster.
- API dùng bộ feature rút gọn vì feature lịch sử cần kho trạng thái (feature store) mà project không có.
- Flow Prefect tính lại feature toàn bộ dữ liệu cho đơn giản, hệ thống thật sẽ xử lý tăng dần theo ngày.
- Tỷ lệ gian lận thay đổi mạnh theo thời gian (xem Phase 2), nên số liệu giữa các tập không so sánh trực tiếp được.
- Kết luận "Bộ A gần bằng Bộ B" chỉ đúng với cấu hình có trọng số; không trọng số thì A vượt B rõ (Phase 4).
- Tham số điều chuẩn của LightGBM được chọn sau khi xem PR-AUC val và test của vài cấu hình, nên test không hoàn toàn độc lập (Phase 5).
- Spark GBT và LightGBM dùng bộ feature và mức tinh chỉnh khác nhau, không xếp hạng điểm của hai mô hình với nhau.
- Quy tắc cảnh báo PSI (chỉ điểm model và amount) được chọn sau khi xem lần chạy đầu (Phase 6).
- Benchmark Pandas là bản tự viết, một luồng, đo một lần (Phase 7).
- Prefect chạy tay trên server tạm thời, không có lịch chạy.

## 10. Sự cố đã gặp (không đưa vào README)
- `wsl --install` báo ERROR_ALREADY_EXISTS: máy đã có Ubuntu, không cần cài lại
- Quên mật khẩu Ubuntu: vào bằng `wsl -u root` rồi `passwd <user>`
- Dán khối code dài vào terminal bằng `cat << EOF` bị lỗi: tạo file bằng VS Code (mở bằng `code .`)
- Cài libgomp1 (sudo apt install libgomp1): LightGBM báo thiếu libgomp.so.1 trên Ubuntu mới
- Docker trong WSL: lệnh docker không tìm thấy cho đến khi bật Docker Desktop, Settings, Resources, WSL integration cho distro Ubuntu
- LightGBM tham số mặc định thất bại trên dữ liệu lệch 0.2% (xem Phase 5), thêm điều chuẩn mới ổn

## 11. Tiến độ commit
- c4c32a8: Phase 0-1 (setup + ingest)
- 69a14b2: Phase 2 (data quality + leakage report, kèm NOTES.md)
- 769c571 Phase 3: time-safe features
- f7cbe17 Phase 4: Spark ML, leakage experiment, cost-based threshold
- ef0f6b2 Phase 4: so sánh trọng số, FP_COST, baseline luật mạnh
- 3c7e350 Phase 5: LightGBM, FastAPI, Docker
- c009bd1 Phase 6: Prefect daily flow, batch scoring, PSI drift
- b82f1c3 Phase 7: benchmark Spark và Pandas
- TODO: commit README.md và README.vi.md; đẩy lên GitHub