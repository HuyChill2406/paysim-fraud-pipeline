# Benchmark: feature lịch sử 24 giờ theo nameDest (TRANSFER + CASH_OUT)

| Cấu hình | Lần chạy | Thời gian (s) | Tổng count | Tổng sum | Khớp Pandas |
|---|---|---|---|---|---|
| Pandas (vòng lặp theo nhóm) |  | 27.1 | 3,092,177 | 1,056,641,856,914.64 | có |
| Spark local[*], shuffle=200 | lần 1 | 11.4 | 3,092,177 | 1,056,641,856,914.64 | có |
| Spark local[*], shuffle=200 | lần 2 | 5.9 | 3,092,177 | 1,056,641,856,914.64 | có |
| Spark local[*], shuffle=16 | lần 1 | 6.2 | 3,092,177 | 1,056,641,856,914.64 | có |
| Spark local[*], shuffle=16 | lần 2 | 5.6 | 3,092,177 | 1,056,641,856,914.64 | có |
| Spark local[*], shuffle=8 | lần 1 | 6.4 | 3,092,177 | 1,056,641,856,914.64 | có |
| Spark local[*], shuffle=8 | lần 2 | 5.2 | 3,092,177 | 1,056,641,856,914.64 | có |