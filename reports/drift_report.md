# Drift report (PSI)

Tham chiếu: step <= 500 (ngày 1 đến 21). Ngưỡng: ok < 0.1, WARN 0.1 đến 0.25, ALERT > 0.25.

### Dữ liệu thật, ngày 26 đến 31

| Ngày | Số dòng | PSI điểm model | PSI amount | Feature lệch nhất | PSI | Trạng thái |
|---|---|---|---|---|---|---|
| 26 | 5,458 | 0.031 | 0.025 | hour_of_day | 1.716 | ok |
| 27 | 3,722 | 0.052 | 0.007 | hour_of_day | 2.159 | ok |
| 28 | 5,724 | 0.023 | 0.015 | hour_of_day | 1.971 | ok |
| 29 | 23,313 | 0.010 | 0.000 | hour_of_day | 0.892 | ok |
| 30 | 5,061 | 0.271 | 0.004 | hour_of_day | 1.398 | ALERT |
| 31 | 272 | 8.341 | 0.574 | is_drain | 8.510 | ALERT |

### Drift mô phỏng: amount x10 từ ngày 29

| Ngày | Số dòng | PSI điểm model | PSI amount | Feature lệch nhất | PSI | Trạng thái |
|---|---|---|---|---|---|---|
| 26 | 5,458 | 0.031 | 0.025 | hour_of_day | 1.716 | ok |
| 27 | 3,722 | 0.052 | 0.007 | hour_of_day | 2.159 | ok |
| 28 | 5,724 | 0.023 | 0.015 | hour_of_day | 1.971 | ok |
| 29 | 23,313 | 0.645 | 3.070 | amount | 3.070 | ALERT |
| 30 | 5,061 | 0.913 | 3.064 | amount | 3.064 | ALERT |
| 31 | 272 | 3.517 | 5.414 | orig_drain_ratio | 6.534 | ALERT |