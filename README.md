# PaySim fraud-detection pipeline

[Tiếng Việt](README.vi.md)

An end-to-end fraud-detection project on the PaySim mobile-money dataset: Spark ingestion and time-safe feature engineering, Spark ML and LightGBM models, a FastAPI + Docker scoring service, PSI drift monitoring inside a Prefect flow, and a Spark-vs-Pandas benchmark. The goal was to practise the whole path from raw data to a served model, and to report the results honestly, including what did not work.

> **Read this first**
> - The data is **synthetic** (Kaggle `ealaxi/paysim1`, produced by a simulator). High scores here say little about real-world performance. The fraud pattern is simple: a one-line rule already catches 96% of the fraud in the test period.
> - Spark runs in **`local[*]` mode on one machine** (12 logical CPUs, 7.6 GiB RAM in WSL2), not on a cluster.
> - `FP_COST = 10` (the cost of one false alarm) is **my assumption**, not a real business cost.
> - The drift in the monitoring phase is **simulated** (`amount` x10 from day 29).

## Results at a glance

Scope: `TRANSFER` + `CASH_OUT` only (the only types that contain fraud). Time-based split: train `step <= 500`, validation 501 to 600, test `step > 600` (days 26 to 31). Thresholds are chosen on validation and reported on test.

| Set | Transactions | Fraud | Fraud rate |
|---|---|---|---|
| train | 2,645,779 | 5,561 | 0.21% |
| validation | 81,080 | 1,052 | 1.30% |
| test | 43,550 | 1,600 | 3.67% |

The fraud rate differs a lot between sets, so precision and PR-AUC are not directly comparable across sets.

Test-set results (cost = total amount of missed fraud + `FP_COST` x false alarms; in the dataset's currency units):

| Method | PR-AUC | Precision | Recall | tp / fp / fn | Cost |
|---|---|---|---|---|---|
| Rule `isFlaggedFraud` (the dataset's own flag) | | 1.000 | 0.005 | | 2,615,895,709 |
| Rule `amount == oldbalanceOrg` (account drained) | | 1.000 | 0.964 | 1,542 / 0 / 58 | 487,715,300 |
| Spark GBT, feature set B (10 features) | 0.9996 | 0.989 | 0.999 | 1,599 / 18 / 1 | 399,225 |
| LightGBM serving model (9 features, regularised) | 0.99998 | 1.000 | 0.9994 | 1,599 / 0 / 1 | 399,045 |

The honest reading: the model's real value is the gap above the one-line rule (recall 0.964 to 0.999), not the gap above `isFlaggedFraud`. Both models miss the same single transaction (inference from the cost, not checked directly). The LightGBM hyper-parameters were chosen after looking at validation and test PR-AUC of a few configurations, so the test set is not fully independent for that model.

## What was built

| Phase | What | Code |
|---|---|---|
| 1. Ingest | CSV to Parquet, explicit schema, partitioned by day, idempotent (row count and checksum verified over two runs) | `src/ingest.py` |
| 2. Data quality | Null/duplicate checks, fraud by type, leakage analysis, time distribution | `src/quality.py` |
| 3. Features | Time-safe window features per destination account, broadcast join of a train-only type mean; `.explain()` plan saved | `src/features.py`, `src/check_features.py` |
| 4. Spark ML | GBT with and without leaky columns, class weights, cost-based threshold, rule baselines, MLflow logging | `src/train_spark.py`, `src/check_rule.py` |
| 5. Serving | LightGBM on features available at request time, FastAPI `/health` and `/predict`, Docker image | `src/train_serving.py`, `src/api.py`, `Dockerfile` |
| 6. Monitoring | PSI drift per day, Prefect flow that scores each day and reports drift | `src/monitor.py`, `flows/daily.py` |
| 7. Benchmark | 24-hour per-account feature in Spark vs Pandas, checksum-verified | `src/benchmark.py` |

## Findings

**Data quality.** 6,362,620 transactions, 8,213 fraud (0.129%), no nulls, no duplicates. All fraud is in `TRANSFER` (0.77%) and `CASH_OUT` (0.18%); `CASH_IN`, `DEBIT` and `PAYMENT` have none. Parquet was about 4 to 5 times faster than CSV for a simple group-by (0.31 to 0.48 s vs 1.63 to 1.92 s, one query, one machine).

**Leakage.** Balance-after columns (`newbalanceOrig`, `newbalanceDest`) and features derived from them only exist after the transaction completes, so they cannot be used at scoring time. "Set A" includes them, "set B" does not. With class weights the two score almost the same (PR-AUC test 0.9994 vs 0.9996), because a valid pre-transaction signal carries most of the fraud: 97.8% of fraud drains the sender's account (`amount == oldbalanceOrg`), against almost none of the normal transactions. Without class weights the picture changes: set A reaches cost 40 while set B collapses (PR-AUC test 0.9438, threshold 0.02, precision 0.037, i.e. it flags nearly everything). So "A is about equal to B" holds only for the weighted configuration, and I report both.

**Time-safe features.** History features use `rangeBetween(-24, -1)` per destination account, which excludes the current hour. The plan shows one `Exchange` (shuffle by `nameDest`) as the expensive step; locally this is disk and memory, not network. History by origin account is useless here because nearly every transaction has a different origin (0.9985 distinct per row).

**Cost threshold.** Changing `FP_COST` between 1, 10 and 100 did not move the chosen thresholds (0.08 and 0.50) and changed the test cost only slightly (set B: 399,063 / 399,225 / 400,845), because the cost is essentially the amount of the one missed fraud. The cost figure alone is therefore a weak summary; read it with recall and the counts.

**A model that failed first.** The first LightGBM run with default parameters scored PR-AUC 0.73 on test (525 false alarms, 38 misses). Adding a drain flag made it worse (0.36). The drain rule itself was exact on all three splits (train 5,440 / 0 / 121, validation 1,036 / 0 / 16, test 1,542 / 0 / 58 as tp / fp / fn), so the problem was the training. A 3-feature model scored at the base fraud rate, meaning it ranked nothing. Strong regularisation (7 leaves, `min_child_samples=200`, `reg_lambda=10`, `max_delta_step=1`) fixed it. I did not pin down the exact mechanism; probability saturation contributed but regularisation is what worked. The diagnostics are in `src/diag_serving.py`, `src/diag2_serving.py` and `reports/`.

**Drift monitoring.** Reference = days 1 to 21. Status uses the PSI of the model score and of `amount` (ok below 0.1, WARN 0.1 to 0.25, ALERT above 0.25). That rule was chosen after seeing the first run, in which `hour_of_day` raised an alert on every day because late-period traffic is mostly fraud spread across all hours (inference).

| Day | Real data | Simulated (`amount` x10 from day 29) |
|---|---|---|
| 26 to 28 | ok | ok |
| 29 | ok | ALERT (PSI amount 3.07) |
| 30 | ALERT (score PSI 0.271) | ALERT |
| 31 | ALERT (272 rows, all fraud) | ALERT |

The ALERTs on real days 30 and 31 are not simulated; they line up with the fraud rate moving from day to day. In the simulated run the model flagged 0 of 23,313 transactions on day 29. The simulation changes `amount` but not the balances, which breaks the drain relationship, so this is an artifact of the simulation and not a statement about how robust the model is.

**Spark vs Pandas.** Feature: 24-hour transaction count and amount sum per destination account, on 2,770,409 rows, including CSV read. Count and sum match across all runs.

| Setup | Time (s), run 1 / run 2 |
|---|---|
| Pandas, per-group loop (single run) | 27.1 |
| Spark `local[*]`, shuffle partitions 200 | 11.4 / 5.9 |
| Spark `local[*]`, shuffle partitions 16 | 6.2 / 5.6 |
| Spark `local[*]`, shuffle partitions 8 | 6.4 / 5.2 |

Spark was about 4.6 to 5.2 times faster than my Pandas loop (run 2 vs the single Pandas run). The Pandas version is hand-written, single-threaded and measured once, so a better Pandas implementation could be faster. The differences between partition counts are within noise, and the first Spark run includes JVM start-up.

## Run it

Requirements: Python 3.12, Java 17 (Spark), `libgomp1` on Ubuntu (LightGBM), Docker (optional). Download `ealaxi/paysim1` from Kaggle and place the CSV at `data/raw/paysim.csv`.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m src.ingest                 # CSV to Parquet + benchmark (options: --csv PATH, --runs N)
python -m src.quality                # data-quality report
python -m src.features               # time-safe features (options: --variant, --explain)
python -m src.check_features
python -m src.train_spark            # options: --no-weight, --fp-cost N, --variants
python -m src.check_rule             # one-line rule baseline
python -m src.train_serving          # LightGBM serving model + MLflow
python -m src.monitor                # PSI drift report
python -m flows.daily                # Prefect flow (add --simulate-drift)
python -m src.benchmark              # Spark vs Pandas
```

Serving:

```bash
uvicorn src.api:app --port 8000
# or
docker build -t paysim-fraud-api . && docker run -p 8000:8000 paysim-fraud-api

curl -s -X POST localhost:8000/predict -H 'Content-Type: application/json' \
  -d '{"type":"TRANSFER","step":10,"amount":181,"oldbalanceOrg":181,"oldbalanceDest":0}'
```

The API returns `fraud_score` and `is_fraud` (threshold 0.62). The Docker image is 629 MB (`docker images`); it has not been size-optimised or load-tested.

## Limitations

- Synthetic data with a simple fraud pattern; scores do not transfer to real data.
- The serving model uses a reduced feature set (no per-destination history), because history features need a state store that this project does not have.
- The Prefect flow runs by hand on a temporary local server; there is no schedule or deployment. It recomputes everything for the chosen days rather than processing incrementally.
- Fraud prevalence shifts strongly over time (0.21% train, 3.67% test; day 31 has 272 rows, all fraud). This looks like a simulator property (inference).
- `FP_COST` is an assumption; the 0.62 and 0.50 thresholds depend on it only weakly here, but the cost numbers are not real money.
- The Spark GBT and LightGBM models were not compared with the same features or tuning, so their scores should not be ranked against each other.

## Layout

```
src/        ingest, quality, features, training, API, monitoring, benchmark
flows/      Prefect daily flow
reports/    measured outputs (data quality, benchmarks, training logs, drift)
models/     serving model files (Spark model is git-ignored)
NOTES.md    working log with every measured number and its caveats
```