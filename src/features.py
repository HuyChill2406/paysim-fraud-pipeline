import argparse
from pyspark.sql import Window
from pyspark.sql import functions as F
from src.common import TRAIN_END, get_spark, paths

# Bộ B: chỉ gồm thông tin biết TRƯỚC khi giao dịch hoàn tất
FEATURES_B = ["amount", "log_amount", "oldbalanceOrg", "oldbalanceDest", "hour_of_day",
              "orig_drain_ratio", "dest_old_zero",
              "dest_txn_cnt_24h", "dest_amt_sum_24h", "amount_vs_type_mean"]
# Bộ A = B + số dư SAU giao dịch (leakage), chỉ để làm thí nghiệm so sánh
LEAKY = ["newbalanceOrig", "newbalanceDest", "err_orig", "err_dest"]


def build(spark, tx_path, out_path, ref_tx_path, explain=False):
    tx = spark.read.parquet(str(tx_path))
    ref = spark.read.parquet(str(ref_tx_path))

    # Thống kê theo loại giao dịch, CHỈ từ dữ liệu train
    type_stats = (ref.filter(F.col("step") <= TRAIN_END)
                  .groupBy("type").agg(F.avg("amount").alias("type_mean_amount")))

    # 24 giờ TRƯỚC, loại trừ giờ hiện tại
    w = Window.partitionBy("nameDest").orderBy("step").rangeBetween(-24, -1)

    df = (tx
          .withColumn("hour_of_day", F.col("step") % 24)
          .withColumn("log_amount", F.log1p("amount"))
          .withColumn("orig_drain_ratio", F.col("amount") / (F.col("oldbalanceOrg") + 1))
          .withColumn("dest_is_merchant", F.col("nameDest").startswith("M").cast("int"))
          .withColumn("dest_old_zero", (F.col("oldbalanceDest") == 0).cast("int"))
          .withColumn("dest_txn_cnt_24h", F.count(F.lit(1)).over(w))
          .withColumn("dest_amt_sum_24h", F.coalesce(F.sum("amount").over(w), F.lit(0.0)))
          .join(F.broadcast(type_stats), "type", "left")
          .withColumn("amount_vs_type_mean", F.col("amount") / F.col("type_mean_amount"))
          .withColumn("err_orig", F.col("newbalanceOrig") + F.col("amount") - F.col("oldbalanceOrg"))
          .withColumn("err_dest", F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest"))
          .drop("type_mean_amount"))
    if explain:
        df.explain()
    df.write.mode("overwrite").partitionBy("day").parquet(str(out_path))
    return df


def main(variant, explain):
    spark = get_spark("features")
    p, base = paths(variant), paths("normal")
    build(spark, p["tx"], p["features"], base["tx"], explain)
    out = spark.read.parquet(str(p["features"]))
    print(f"Đã ghi {out.count():,} dòng, {len(out.columns)} cột -> {p['features']}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", default="normal")
    ap.add_argument("--explain", action="store_true")
    a = ap.parse_args()
    main(a.variant, a.explain)