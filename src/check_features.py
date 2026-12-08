from pyspark.sql import functions as F
from src.common import SCOPE_TYPES, get_spark, paths

spark = get_spark("check_features")
df = spark.read.parquet(str(paths()["features"])).filter(F.col("type").isin(SCOPE_TYPES))
res = (df.groupBy("isFraud").agg(
    F.count("*").alias("rows"),
    F.avg((F.col("dest_txn_cnt_24h") > 0).cast("int")).alias("share_dest_seen_24h"),
    F.avg("dest_txn_cnt_24h").alias("avg_cnt_24h"),
    F.avg("dest_amt_sum_24h").alias("avg_sum_24h"),
    F.avg("orig_drain_ratio").alias("avg_drain_ratio"),
    F.avg("dest_old_zero").alias("share_dest_old_zero"),
    F.avg("dest_is_merchant").alias("share_dest_is_merchant"),
).orderBy("isFraud").toPandas())
print(res.to_string())