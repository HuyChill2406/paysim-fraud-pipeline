from pyspark.sql import functions as F
from src.common import SCOPE_TYPES, TRAIN_END, VAL_END, get_spark, paths, pr_at, total_cost

spark = get_spark("check_rule")
df = spark.read.parquet(str(paths()["features"])).filter(F.col("type").isin(SCOPE_TYPES))
for name, d in [("val", df.filter((F.col("step") > TRAIN_END) & (F.col("step") <= VAL_END))),
                ("test", df.filter(F.col("step") > VAL_END))]:
    pdf = d.select("isFraud", "amount", "oldbalanceOrg").toPandas()
    y = pdf.isFraud.values
    score = ((pdf.amount.values == pdf.oldbalanceOrg.values) & (pdf.oldbalanceOrg.values > 0)).astype(float)
    r = pr_at(y, score, 0.5)
    print(name, "luật amount == oldbalanceOrg:", r, "| cost =", f"{total_cost(y, score, pdf.amount.values, 0.5):,.0f}")