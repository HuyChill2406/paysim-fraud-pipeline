import time

import numpy as np
import pandas as pd
from pyspark.sql import Window, functions as F

from src.common import RAW_CSV, REPORTS, SCOPE_TYPES, get_spark

COLS = ["step", "type", "nameDest", "amount"]


def pandas_version():
    df = pd.read_csv(str(RAW_CSV), usecols=COLS)
    df = df[df["type"].isin(SCOPE_TYPES)].sort_values(["nameDest", "step"]).reset_index(drop=True)
    cnt = np.zeros(len(df))
    sm = np.zeros(len(df))
    # cùng định nghĩa với Spark: các giao dịch có step trong [step-24, step-1] của cùng nameDest
    for _, g in df.groupby("nameDest", sort=False):
        idx = g.index.to_numpy()
        steps = g["step"].to_numpy()
        amts = g["amount"].to_numpy()
        csum = np.concatenate([[0.0], np.cumsum(amts)])
        lo = np.searchsorted(steps, steps - 24, side="left")
        hi = np.searchsorted(steps, steps, side="left")  # loại giờ hiện tại
        cnt[idx] = hi - lo
        sm[idx] = csum[hi] - csum[lo]
    return int(cnt.sum()), float(sm.sum())


def spark_version(spark):
    df = spark.read.csv(str(RAW_CSV), header=True, inferSchema=True).select(*COLS)
    df = df.filter(F.col("type").isin(SCOPE_TYPES))
    w = Window.partitionBy("nameDest").orderBy("step").rangeBetween(-24, -1)
    df = df.withColumn("c", F.count("*").over(w)).withColumn("s", F.coalesce(F.sum("amount").over(w), F.lit(0.0)))
    r = df.agg(F.sum("c").alias("c"), F.sum("s").alias("s")).collect()[0]
    return int(r["c"]), float(r["s"])


def timed(fn, *a):
    t = time.time()
    out = fn(*a)
    return out, time.time() - t


def main():
    rows = []
    out, t = timed(pandas_version)
    rows.append(("Pandas (vòng lặp theo nhóm)", "", t, out))
    print("pandas", out, round(t, 1))
    for parts in (200, 16, 8):
        spark = get_spark("bench", shuffle_partitions=parts)
        for run in (1, 2):
            out, t = timed(spark_version, spark)
            rows.append((f"Spark local[*], shuffle={parts}", f"lần {run}", t, out))
            print("spark", parts, run, out, round(t, 1))
        spark.stop()

    ref = rows[0][3]
    lines = ["# Benchmark: feature lịch sử 24 giờ theo nameDest (TRANSFER + CASH_OUT)", "",
             "| Cấu hình | Lần chạy | Thời gian (s) | Tổng count | Tổng sum | Khớp Pandas |", "|---|---|---|---|---|---|"]
    for name, run, t, (c, s) in rows:
        ok = c == ref[0] and abs(s - ref[1]) <= 1e-6 * max(1.0, abs(ref[1]))
        lines.append(f"| {name} | {run} | {t:.1f} | {c:,} | {s:,.2f} | {'có' if ok else 'KHÔNG'} |")
    (REPORTS / "benchmark_features.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()