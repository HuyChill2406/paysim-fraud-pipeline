# Data quality & leakage report

## 1. Tổng quan

| rows | fraud | fraud_rate | distinct_nameOrig | distinct_nameDest | nameOrig_per_row | nameDest_per_row |
|---|---|---|---|---|---|---|
| 6,362,620 | 8,213 | 0.0013 | 6,353,307 | 2,722,362 | 0.9985 | 0.4279 |

## 2. Null

| column | null_count |
|---|---|
| step | 0 |
| type | 0 |
| amount | 0 |
| nameOrig | 0 |
| oldbalanceOrg | 0 |
| newbalanceOrig | 0 |
| nameDest | 0 |
| oldbalanceDest | 0 |
| newbalanceDest | 0 |
| isFraud | 0 |
| isFlaggedFraud | 0 |
| tx_id | 0 |
| day | 0 |

## 3. Dòng trùng hoàn toàn

Số dòng trùng: **0**

## 4. Gian lận theo loại

| type | rows | fraud | fraud_rate |
|---|---|---|---|
| CASH_IN | 1,399,284 | 0 | 0.0000 |
| CASH_OUT | 2,237,500 | 4,116 | 0.0018 |
| DEBIT | 41,432 | 0 | 0.0000 |
| PAYMENT | 2,151,495 | 0 | 0.0000 |
| TRANSFER | 532,909 | 4,097 | 0.0077 |

## 5. Theo ngày

| day | rows | fraud | fraud_rate |
|---|---|---|---|
| 1 | 574,255 | 271 | 0.0005 |
| 2 | 455,238 | 309 | 0.0007 |
| 3 | 1,070 | 310 | 0.2897 |
| 4 | 28,240 | 262 | 0.0093 |
| 5 | 9,789 | 252 | 0.0257 |
| 6 | 441,005 | 228 | 0.0005 |
| 7 | 420,583 | 272 | 0.0006 |
| 8 | 449,637 | 278 | 0.0006 |
| 9 | 417,919 | 255 | 0.0006 |
| 10 | 392,945 | 282 | 0.0007 |
| 11 | 417,859 | 262 | 0.0006 |
| 12 | 349,776 | 298 | 0.0009 |
| 13 | 428,583 | 242 | 0.0006 |
| 14 | 397,876 | 246 | 0.0006 |
| 15 | 401,282 | 250 | 0.0006 |
| 16 | 375,594 | 252 | 0.0007 |
| 17 | 425,766 | 320 | 0.0008 |
| 18 | 20,999 | 268 | 0.0128 |
| 19 | 11,300 | 256 | 0.0227 |
| 20 | 19,727 | 236 | 0.0120 |
| 21 | 24,593 | 272 | 0.0111 |
| 22 | 53,437 | 256 | 0.0048 |
| 23 | 51,012 | 216 | 0.0042 |
| 24 | 32,709 | 280 | 0.0086 |
| 25 | 57,853 | 240 | 0.0041 |
| 26 | 13,885 | 272 | 0.0196 |
| 27 | 8,578 | 280 | 0.0326 |
| 28 | 14,661 | 248 | 0.0169 |
| 29 | 54,890 | 260 | 0.0047 |
| 30 | 11,287 | 268 | 0.0237 |
| 31 | 272 | 272 | 1.0000 |

## 6. Tài khoản nhận là merchant ('M...')

| dest_is_merchant | rows | fraud | share_oldbalanceDest_zero | share_newbalanceDest_zero |
|---|---|---|---|---|
| 1 | 2,151,495 | 0 | 1.0000 | 1.0000 |
| 0 | 4,211,125 | 8,213 | 0.1313 | 0.0684 |

## 7. Leakage từ cột số dư (TRANSFER + CASH_OUT)

| isFraud | rows | share_newbalanceOrig_zero | share_amount_eq_oldbalanceOrg | share_dest_both_zero | share_orig_balance_mismatch | share_dest_balance_mismatch |
|---|---|---|---|---|---|---|
| 0 | 2,762,196 | 0.9010 | 0.0000 | 0.0006 | 0.9058 | 0.2258 |
| 1 | 8,213 | 0.9805 | 0.9782 | 0.4963 | 0.0055 | 0.5650 |

## 8. isFlaggedFraud (luật cứng của hệ thống gốc)

| flagged | fraud | flagged_and_fraud | min_amount_when_flagged |
|---|---|---|---|
| 16 | 8,213 | 16 | 353,874.2 |
