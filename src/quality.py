import pandas as pd
from pyspark.sql import functions as F
from src.common import REPORTS, SCOPE_TYPES, get_spark, paths


def fmt(v):
    if isinstance(v, float):
        return f"{v:,.4f}" if abs(v) < 100 else f"{v:,.1f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def md_table(pdf):
    cols = list(pdf.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "|".join(["---"] * len(cols)) + "|"]
    for r in pdf.astype(object).itertuples(index=False):
        lines.append("| " + " | ".join(fmt(v.item() if hasattr(v, "item") else v) for v in r) + " |")
    return "\n".join(lines)


def main():
    spark = get_spark("quality")
    df = spark.read.parquet(str(paths()["tx"])).cache()
    out = ["# Data quality & leakage report", ""]

    total = df.count()
    fraud = df.filter("isFraud = 1").count()
    d_orig = df.select("nameOrig").distinct().count()
    d_dest = df.select("nameDest").distinct().count()
    out += ["## 1. Tổng quan", "", md_table(pd.DataFrame([{
        "rows": total, "fraud": fraud, "fraud_rate": fraud / total,
        "distinct_nameOrig": d_orig, "distinct_nameDest": d_dest,
        "nameOrig_per_row": d_orig / total, "nameDest_per_row": d_dest / total}])), ""]

    nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).toPandas().T
    nulls.columns = ["null_count"]
    out += ["## 2. Null", "", md_table(nulls.reset_index().rename(columns={"index": "column"})), ""]

    dup = total - df.drop("tx_id", "day").dropDuplicates().count()
    out += ["## 3. Dòng trùng hoàn toàn", "", f"Số dòng trùng: **{dup:,}**", ""]

    by_type = (df.groupBy("type").agg(F.count("*").alias("rows"), F.sum("isFraud").alias("fraud"))
               .withColumn("fraud_rate", F.col("fraud") / F.col("rows")).orderBy("type").toPandas())
    out += ["## 4. Gian lận theo loại", "", md_table(by_type), ""]

    by_day = (df.groupBy("day").agg(F.count("*").alias("rows"), F.sum("isFraud").alias("fraud"))
              .withColumn("fraud_rate", F.col("fraud") / F.col("rows")).orderBy("day").toPandas())
    out += ["## 5. Theo ngày", "", md_table(by_day), ""]

    merch = (df.withColumn("dest_is_merchant", F.col("nameDest").startswith("M").cast("int"))
             .groupBy("dest_is_merchant")
             .agg(F.count("*").alias("rows"), F.sum("isFraud").alias("fraud"),
                  F.avg((F.col("oldbalanceDest") == 0).cast("int")).alias("share_oldbalanceDest_zero"),
                  F.avg((F.col("newbalanceDest") == 0).cast("int")).alias("share_newbalanceDest_zero")).toPandas())
    out += ["## 6. Tài khoản nhận là merchant ('M...')", "", md_table(merch), ""]

    sc = df.filter(F.col("type").isin(SCOPE_TYPES))
    leak = (sc.groupBy("isFraud").agg(
        F.count("*").alias("rows"),
        F.avg((F.col("newbalanceOrig") == 0).cast("int")).alias("share_newbalanceOrig_zero"),
        F.avg((F.col("amount") == F.col("oldbalanceOrg")).cast("int")).alias("share_amount_eq_oldbalanceOrg"),
        F.avg(((F.col("oldbalanceDest") == 0) & (F.col("newbalanceDest") == 0)).cast("int")).alias("share_dest_both_zero"),
        F.avg((F.abs(F.col("newbalanceOrig") + F.col("amount") - F.col("oldbalanceOrg")) > 0.01).cast("int")).alias("share_orig_balance_mismatch"),
        F.avg((F.abs(F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest")) > 0.01).cast("int")).alias("share_dest_balance_mismatch"),
    ).orderBy("isFraud").toPandas())
    out += ["## 7. Leakage từ cột số dư (TRANSFER + CASH_OUT)", "", md_table(leak), ""]

    flag = df.agg(F.sum("isFlaggedFraud").alias("flagged"), F.sum("isFraud").alias("fraud"),
                  F.sum(((F.col("isFlaggedFraud") == 1) & (F.col("isFraud") == 1)).cast("int")).alias("flagged_and_fraud"),
                  F.min(F.when(F.col("isFlaggedFraud") == 1, F.col("amount"))).alias("min_amount_when_flagged")).toPandas()
    out += ["## 8. isFlaggedFraud (luật cứng của hệ thống gốc)", "", md_table(flag), ""]

    REPORTS.mkdir(exist_ok=True)
    (REPORTS / "data_quality.md").write_text("\n".join(out), encoding="utf-8")
    print("\n".join(out))


if __name__ == "__main__":
    main()