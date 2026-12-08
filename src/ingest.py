import argparse
import time
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from src.common import RAW_CSV, REPORTS, get_spark, paths

SCHEMA = StructType([
    StructField("step", IntegerType()), StructField("type", StringType()),
    StructField("amount", DoubleType()), StructField("nameOrig", StringType()),
    StructField("oldbalanceOrg", DoubleType()), StructField("newbalanceOrig", DoubleType()),
    StructField("nameDest", StringType()), StructField("oldbalanceDest", DoubleType()),
    StructField("newbalanceDest", DoubleType()), StructField("isFraud", IntegerType()),
    StructField("isFlaggedFraud", IntegerType()),
])


def read_csv(spark, csv):
    return (spark.read.option("header", True).schema(SCHEMA).csv(str(csv))
            .withColumn("day", F.ceil(F.col("step") / 24).cast("int"))
            .withColumn("tx_id", F.monotonically_increasing_id()))


def timed(fn, repeat=3):
    ts = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t0)
    return ts


def main(csv, runs):
    spark = get_spark("ingest")
    out = str(paths()["tx"])
    for i in range(runs):
        read_csv(spark, csv).write.mode("overwrite").partitionBy("day").parquet(out)
        pq = spark.read.parquet(out)
        n = pq.count()
        checksum = pq.agg(F.round(F.sum("amount"), 2)).first()[0]
        print(f"[run {i + 1}] số dòng Parquet = {n:,} | checksum sum(amount) = {checksum:,}")
    n_csv = read_csv(spark, csv).count()
    print(f"Số dòng CSV = {n_csv:,} -> {'KHỚP' if n_csv == n else 'LỆCH!'}")

    q = lambda d: d.groupBy("type").agg(F.avg("amount"), F.count("*")).collect()
    t_csv = timed(lambda: q(spark.read.option("header", True).schema(SCHEMA).csv(str(csv))))
    t_pq = timed(lambda: q(spark.read.parquet(out)))
    REPORTS.mkdir(exist_ok=True)
    md = ["# Benchmark ingest: CSV vs Parquet", "",
          "| Nguồn | Lần 1 (s) | Lần 2 (s) | Lần 3 (s) |", "|---|---|---|---|",
          "| CSV | " + " | ".join(f"{t:.2f}" for t in t_csv) + " |",
          "| Parquet | " + " | ".join(f"{t:.2f}" for t in t_pq) + " |"]
    (REPORTS / "benchmark_ingest.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default=str(RAW_CSV))
    ap.add_argument("--runs", type=int, default=2)
    a = ap.parse_args()
    main(a.csv, a.runs)