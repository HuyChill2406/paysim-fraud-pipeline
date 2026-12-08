# Pipeline phát hiện gian lận PaySim

[English](README.md)

Dự án phát hiện gian lận từ đầu đến cuối trên bộ dữ liệu ví điện tử PaySim: nạp dữ liệu và tạo feature an toàn theo thời gian bằng Spark, mô hình Spark ML và LightGBM, dịch vụ chấm điểm FastAPI + Docker, giám sát drift bằng PSI trong flow Prefect, và benchmark Spark so với Pandas. Mục tiêu là đi trọn đường từ dữ liệu thô đến mô hình được phục vụ, và báo cáo trung thực, kể cả những chỗ không thành công.

> **Đọc trước**
> - Dữ liệu là **mô phỏng** (Kaggle `ealaxi/paysim1`, do bộ mô phỏng sinh ra). Điểm cao ở đây không nói nhiều về hiệu quả với dữ liệu thật. Mẫu gian lận rất đơn giản: một luật một dòng đã bắt 96% gian lận ở giai đoạn test.
> - Spark chạy ở chế độ **`local[*]` trên một máy** (12 nhân CPU logic, 7.6 GiB RAM trong WSL2), không phải cluster.
> - `FP_COST = 10` (chi phí một lần báo nhầm) là **giả định của tôi**, không phải chi phí kinh doanh thật.
> - Drift ở phần giám sát là **mô phỏng** (`amount` nhân 10 từ ngày 29).

## Kết quả tóm tắt

Phạm vi: chỉ `TRANSFER` + `CASH_OUT` (hai loại duy nhất có gian lận). Chia theo thời gian: train `step <= 500`, validation 501 đến 600, test `step > 600` (ngày 26 đến 31). Ngưỡng chọn trên validation, báo cáo trên test.

| Tập | Giao dịch | Gian lận | Tỷ lệ |
|---|---|---|---|
| train | 2,645,779 | 5,561 | 0.21% |
| validation | 81,080 | 1,052 | 1.30% |
| test | 43,550 | 1,600 | 3.67% |

Tỷ lệ gian lận khác nhau nhiều giữa các tập, nên precision và PR-AUC không so sánh trực tiếp giữa các tập được.

Kết quả trên tập test (cost = tổng số tiền gian lận bị bỏ sót + `FP_COST` x số lần báo nhầm, theo đơn vị tiền của bộ dữ liệu):

| Phương pháp | PR-AUC | Precision | Recall | tp / fp / fn | Cost |
|---|---|---|---|---|---|
| Luật `isFlaggedFraud` (cờ có sẵn của dữ liệu) | | 1.000 | 0.005 | | 2,615,895,709 |
| Luật `amount == oldbalanceOrg` (rút sạch tài khoản) | | 1.000 | 0.964 | 1,542 / 0 / 58 | 487,715,300 |
| Spark GBT, bộ feature B (10 feature) | 0.9996 | 0.989 | 0.999 | 1,599 / 18 / 1 | 399,225 |
| LightGBM phục vụ (9 feature, có điều chuẩn) | 0.99998 | 1.000 | 0.9994 | 1,599 / 0 / 1 | 399,045 |

Cách đọc trung thực: giá trị thực của mô hình là phần vượt trên luật một dòng (recall từ 0.964 lên 0.999), không phải phần vượt trên `isFlaggedFraud`. Cả hai mô hình bỏ sót cùng một giao dịch (suy luận từ cost, chưa kiểm tra trực tiếp). Tham số LightGBM được chọn sau khi xem PR-AUC val và test của vài cấu hình, nên với mô hình này tập test không hoàn toàn độc lập.

## Đã xây dựng

| Phase | Nội dung | Code |
|---|---|---|
| 1. Nạp dữ liệu | CSV sang Parquet, schema tường minh, chia partition theo ngày, idempotent (kiểm tra số dòng và checksum qua hai lần chạy) | `src/ingest.py` |
| 2. Chất lượng dữ liệu | Kiểm tra null, trùng, gian lận theo loại, phân tích leakage, phân bố theo thời gian | `src/quality.py` |
| 3. Feature | Feature cửa sổ an toàn theo thời gian cho tài khoản nhận, broadcast join bảng trung bình theo loại chỉ tính từ train; lưu kế hoạch `.explain()` | `src/features.py`, `src/check_features.py` |
| 4. Spark ML | GBT có và không có cột leakage, trọng số lớp, ngưỡng theo chi phí, baseline luật, ghi MLflow | `src/train_spark.py`, `src/check_rule.py` |
| 5. Phục vụ | LightGBM trên feature có sẵn lúc gọi API, FastAPI `/health` và `/predict`, image Docker | `src/train_serving.py`, `src/api.py`, `Dockerfile` |
| 6. Giám sát | PSI theo ngày, flow Prefect chấm điểm từng ngày và báo cáo drift | `src/monitor.py`, `flows/daily.py` |
| 7. Benchmark | Feature 24 giờ theo tài khoản, Spark so với Pandas, kiểm tra bằng checksum | `src/benchmark.py` |

## Phát hiện

**Chất lượng dữ liệu.** 6,362,620 giao dịch, 8,213 gian lận (0.129%), không có null, không có dòng trùng. Toàn bộ gian lận nằm ở `TRANSFER` (0.77%) và `CASH_OUT` (0.18%); `CASH_IN`, `DEBIT`, `PAYMENT` không có ca nào. Parquet nhanh hơn CSV khoảng 4 đến 5 lần cho truy vấn group-by đơn giản (0.31 đến 0.48 giây so với 1.63 đến 1.92 giây, một truy vấn, một máy).

**Leakage.** Các cột số dư sau giao dịch (`newbalanceOrig`, `newbalanceDest`) và feature suy ra từ chúng chỉ tồn tại sau khi giao dịch hoàn tất, nên không dùng được lúc chấm điểm. "Bộ A" có các cột này, "bộ B" không có. Khi có trọng số lớp, hai bộ cho điểm gần như bằng nhau (PR-AUC test 0.9994 so với 0.9996), vì một tín hiệu hợp lệ biết trước giao dịch đã mang phần lớn gian lận: 97.8% gian lận rút sạch tài khoản gửi (`amount == oldbalanceOrg`), còn giao dịch bình thường gần như không có. Khi bỏ trọng số, bức tranh đổi: bộ A đạt cost 40 trong khi bộ B sụp đổ (PR-AUC test 0.9438, ngưỡng 0.02, precision 0.037, tức gắn cờ gần hết). Vì vậy "A gần bằng B" chỉ đúng với cấu hình có trọng số, và tôi báo cả hai.

**Feature an toàn theo thời gian.** Feature lịch sử dùng `rangeBetween(-24, -1)` theo tài khoản nhận, loại trừ giờ hiện tại. Kế hoạch thực thi có một `Exchange` (xáo trộn theo `nameDest`) là bước tốn kém nhất; chạy local nên đó là đĩa và bộ nhớ, không qua mạng. Lịch sử theo tài khoản gửi vô dụng ở đây vì gần như mỗi giao dịch có một tài khoản gửi khác nhau (0.9985 giá trị khác nhau trên mỗi dòng).

**Ngưỡng theo chi phí.** Đổi `FP_COST` giữa 1, 10 và 100 không làm đổi ngưỡng được chọn (0.08 và 0.50) và chỉ đổi nhẹ cost trên test (bộ B: 399,063 / 399,225 / 400,845), vì cost thực chất là số tiền của một ca bỏ sót. Vì vậy riêng con số cost là tóm tắt yếu; cần đọc cùng recall và số lượng ca.

**Một mô hình thất bại trước.** Lần chạy LightGBM đầu với tham số mặc định đạt PR-AUC test 0.73 (525 báo nhầm, 38 bỏ sót). Thêm cờ rút sạch làm nó tệ hơn (0.36). Bản thân luật rút sạch chính xác trên cả ba tập (train 5,440 / 0 / 121, validation 1,036 / 0 / 16, test 1,542 / 0 / 58 theo tp / fp / fn), nên vấn đề nằm ở huấn luyện. Mô hình 3 feature cho điểm bằng đúng tỷ lệ gian lận nền, nghĩa là nó không xếp hạng được gì. Điều chuẩn mạnh (7 lá, `min_child_samples=200`, `reg_lambda=10`, `max_delta_step=1`) đã sửa được. Tôi chưa xác định chính xác cơ chế; sự bão hòa xác suất có góp phần nhưng điều chuẩn mới là cách hiệu quả. Phần chẩn đoán nằm ở `src/diag_serving.py`, `src/diag2_serving.py` và `reports/`.

**Giám sát drift.** Tham chiếu là ngày 1 đến 21. Trạng thái dựa trên PSI của điểm model và của `amount` (ok dưới 0.1, WARN 0.1 đến 0.25, ALERT trên 0.25). Quy tắc này được chọn sau khi xem lần chạy đầu, khi `hour_of_day` gây ALERT mọi ngày vì giai đoạn cuối chủ yếu là gian lận trải đều theo giờ (suy luận).

| Ngày | Dữ liệu thật | Mô phỏng (`amount` x10 từ ngày 29) |
|---|---|---|
| 26 đến 28 | ok | ok |
| 29 | ok | ALERT (PSI amount 3.07) |
| 30 | ALERT (PSI điểm model 0.271) | ALERT |
| 31 | ALERT (272 dòng, toàn gian lận) | ALERT |

Hai ALERT ở ngày 30 và 31 của dữ liệu thật không phải mô phỏng; chúng khớp với việc tỷ lệ gian lận đổi theo ngày. Ở lần chạy mô phỏng, model gắn cờ 0 trên 23,313 giao dịch của ngày 29. Mô phỏng đổi `amount` mà không đổi số dư, làm hỏng quan hệ rút sạch tài khoản, nên đây là hệ quả của cách mô phỏng chứ không phải kết luận về độ bền của model.

**Spark so với Pandas.** Feature: số giao dịch và tổng tiền trong 24 giờ theo tài khoản nhận, trên 2,770,409 dòng, gồm cả đọc CSV. Count và sum khớp ở mọi lần chạy.

| Cấu hình | Thời gian (giây), lần 1 / lần 2 |
|---|---|
| Pandas, vòng lặp theo nhóm (chạy 1 lần) | 27.1 |
| Spark `local[*]`, shuffle partitions 200 | 11.4 / 5.9 |
| Spark `local[*]`, shuffle partitions 16 | 6.2 / 5.6 |
| Spark `local[*]`, shuffle partitions 8 | 6.4 / 5.2 |

Spark nhanh hơn khoảng 4.6 đến 5.2 lần so với vòng lặp Pandas của tôi (lần 2 so với một lần chạy Pandas). Bản Pandas là tự viết, một luồng và chỉ đo một lần, nên một cách viết Pandas tốt hơn có thể nhanh hơn. Chênh lệch giữa các số partition nằm trong nhiễu, và lần chạy Spark đầu có cả thời gian khởi động JVM.

## Cách chạy

Yêu cầu: Python 3.12, Java 17 (Spark), `libgomp1` trên Ubuntu (LightGBM), Docker (tùy chọn). Tải `ealaxi/paysim1` từ Kaggle và đặt file CSV tại `data/raw/paysim.csv`.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m src.ingest                 # CSV sang Parquet + benchmark (tùy chọn: --csv PATH, --runs N)
python -m src.quality                # báo cáo chất lượng dữ liệu
python -m src.features               # feature an toàn theo thời gian (tùy chọn: --variant, --explain)
python -m src.check_features
python -m src.train_spark            # tùy chọn: --no-weight, --fp-cost N, --variants
python -m src.check_rule             # baseline luật một dòng
python -m src.train_serving          # mô hình LightGBM phục vụ + MLflow
python -m src.monitor                # báo cáo drift PSI
python -m flows.daily                # flow Prefect (thêm --simulate-drift)
python -m src.benchmark              # Spark so với Pandas
```

Phục vụ:

```bash
uvicorn src.api:app --port 8000
# hoặc
docker build -t paysim-fraud-api . && docker run -p 8000:8000 paysim-fraud-api

curl -s -X POST localhost:8000/predict -H 'Content-Type: application/json' \
  -d '{"type":"TRANSFER","step":10,"amount":181,"oldbalanceOrg":181,"oldbalanceDest":0}'
```

API trả về `fraud_score` và `is_fraud` (ngưỡng 0.62). Image Docker nặng 629 MB (`docker images`); chưa tối ưu kích thước và chưa thử tải.

## Hạn chế

- Dữ liệu mô phỏng với mẫu gian lận đơn giản; điểm số không chuyển sang dữ liệu thật.
- Mô hình phục vụ dùng bộ feature rút gọn (không có lịch sử theo tài khoản nhận), vì feature lịch sử cần kho trạng thái mà project này không có.
- Flow Prefect chạy tay trên server tạm thời ở máy cá nhân; không có lịch chạy hay deployment. Nó tính lại toàn bộ các ngày được chọn thay vì xử lý tăng dần.
- Tỷ lệ gian lận đổi mạnh theo thời gian (0.21% ở train, 3.67% ở test; ngày 31 có 272 dòng và cả 272 đều gian lận). Có vẻ là đặc điểm của bộ mô phỏng (suy luận).
- `FP_COST` là giả định; ngưỡng 0.62 và 0.50 ở đây phụ thuộc vào nó rất ít, nhưng các con số cost không phải tiền thật.
- Spark GBT và LightGBM không được so sánh với cùng bộ feature hay cùng mức tinh chỉnh, nên không xếp hạng điểm của hai mô hình với nhau.

## Cấu trúc thư mục

```
src/        nạp dữ liệu, chất lượng, feature, huấn luyện, API, giám sát, benchmark
flows/      flow Prefect hằng ngày
reports/    kết quả đã đo (chất lượng dữ liệu, benchmark, log huấn luyện, drift)
models/     file mô hình phục vụ (mô hình Spark bị git-ignore)
NOTES.md    nhật ký làm việc, ghi mọi con số đã đo và các lưu ý
```