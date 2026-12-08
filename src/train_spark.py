import argparse
import json
import time
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from src.common import (FP_COST, MODELS, REPORTS, SCOPE_TYPES, TRAIN_END, VAL_END, best_threshold,
                        get_spark, paths, pr_at, total_cost)
from src.features import FEATURES_B, LEAKY

FEATURES_A = FEATURES_B + LEAKY


def make_pipeline(num_cols, use_weight):
    idx = StringIndexer(inputCol="type", outputCol="type_idx", handleInvalid="keep")
    ohe = OneHotEncoder(inputCols=["type_idx"], outputCols=["type_vec"])
    asm = VectorAssembler(inputCols=num_cols + ["type_vec"], outputCol="features", handleInvalid="keep")
    kw = {"weightCol": "weight"} if use_weight else {}
    gbt = GBTClassifier(labelCol="isFraud", featuresCol="features", maxIter=50, maxDepth=5, seed=42, **kw)
    return Pipeline(stages=[idx, ohe, asm, gbt])


def to_pandas(model, df):
    return (model.transform(df)
            .select("isFraud", "isFlaggedFraud", "amount", vector_to_array("probability")[1].alias("score"))
            .toPandas())


def main(variants, use_weight, fp_cost, use_mlflow):
    spark = get_spark("train_spark")
    df = spark.read.parquet(str(paths()["features"])).filter(F.col("type").isin(SCOPE_TYPES))
    train = df.filter(F.col("step") <= TRAIN_END)
    val = df.filter((F.col("step") > TRAIN_END) & (F.col("step") <= VAL_END))
    test = df.filter(F.col("step") > VAL_END)

    pos = train.filter("isFraud = 1").count()
    neg = train.filter("isFraud = 0").count()
    cw = neg / max(pos, 1)
    print(f"train: {pos:,} gian lận / {neg:,} bình thường | trọng số lớp gian lận = {cw:.1f}")
    for name, d in [("val", val), ("test", test)]:
        n_f = d.filter("isFraud = 1").count()
        n_all = d.count()
        print(f"{name}: {n_all:,} dòng, {n_f:,} gian lận ({n_f / n_all:.4%})")
        if n_f == 0:
            raise SystemExit(f"Tập {name} không có gian lận, hãy chỉnh TRAIN_END/VAL_END trong src/common.py")
    train = train.withColumn("weight", F.when(F.col("isFraud") == 1, F.lit(cw)).otherwise(F.lit(1.0)))

    ev = BinaryClassificationEvaluator(labelCol="isFraud", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    results = {"config": {"use_weight": use_weight, "fp_cost": fp_cost, "train_end": TRAIN_END, "val_end": VAL_END}}
    models = {}

    for v in variants:
        cols = FEATURES_A if v == "A" else FEATURES_B
        t0 = time.perf_counter()
        model = make_pipeline(cols, use_weight).fit(train)
        fit_s = time.perf_counter() - t0
        models[v] = model

        pr_val = ev.evaluate(model.transform(val))
        pr_test = ev.evaluate(model.transform(test))
        pv, pt = to_pandas(model, val), to_pandas(model, test)
        thr, _, _ = best_threshold(pv.isFraud.values, pv.score.values, pv.amount.values, fp_cost)
        at = pr_at(pt.isFraud.values, pt.score.values, thr)
        at["cost"] = total_cost(pt.isFraud.values, pt.score.values, pt.amount.values, thr, fp_cost)

        imp = model.stages[-1].featureImportances.toArray()
        importance = {c: float(imp[i]) for i, c in enumerate(cols)}
        importance["type(one-hot)"] = float(imp[len(cols):].sum())
        top = dict(sorted(importance.items(), key=lambda kv: -kv[1])[:6])

        results[v] = {"features": len(cols), "fit_seconds": round(fit_s, 1), "pr_auc_val": pr_val,
                      "pr_auc_test": pr_test, "threshold_from_val": thr, "test_at_threshold": at,
                      "top_importance": top}
        print(f"\n== Bộ {v} ({len(cols)} feature) | fit {fit_s:.0f}s | PR-AUC val={pr_val:.4f} test={pr_test:.4f}")
        print(f"   ngưỡng (chọn trên val) = {thr:.2f} | test: precision={at['precision']:.3f} "
              f"recall={at['recall']:.3f} cost={at['cost']:,.0f}")
        print(f"   top feature: {top}")

    pt = to_pandas(next(iter(models.values())), test)
    rule_score = pt.isFlaggedFraud.values.astype(float)
    rule = pr_at(pt.isFraud.values, rule_score, 0.5)
    rule["cost"] = total_cost(pt.isFraud.values, rule_score, pt.amount.values, 0.5, fp_cost)
    results["baseline_rule_isFlaggedFraud_test"] = rule
    print(f"\n== Baseline luật (isFlaggedFraud): precision={rule['precision']:.3f} "
          f"recall={rule['recall']:.3f} cost={rule['cost']:,.0f}")

    if "B" in models:
        MODELS.mkdir(exist_ok=True)
        models["B"].write().overwrite().save(str(MODELS / "spark_gbt_b"))
        (MODELS / "spark_threshold_b.json").write_text(
            json.dumps({"threshold": results["B"]["threshold_from_val"], "fp_cost": fp_cost}), encoding="utf-8")
        pv = to_pandas(models["B"], val)
        _, grid, costs = best_threshold(pv.isFraud.values, pv.score.values, pv.amount.values, fp_cost)
        results["cost_curve_val_B"] = {"threshold": grid.round(2).tolist(), "cost": [float(c) for c in costs]}

    REPORTS.mkdir(exist_ok=True)
    (REPORTS / "results_spark.json").write_text(json.dumps(results, indent=2), encoding="utf-8")

    if use_mlflow:
        import mlflow
        mlflow.set_experiment("paysim-fraud")
        for v in variants:
            with mlflow.start_run(run_name=f"spark_gbt_{v}"):
                mlflow.log_params({"engine": "spark_gbt", "variant": v, "use_weight": use_weight, "fp_cost": fp_cost})
                r = results[v]
                mlflow.log_metrics({"pr_auc_val": r["pr_auc_val"], "pr_auc_test": r["pr_auc_test"],
                                    "test_precision": r["test_at_threshold"]["precision"],
                                    "test_recall": r["test_at_threshold"]["recall"],
                                    "test_cost": r["test_at_threshold"]["cost"]})
    print(f"\nĐã lưu {REPORTS / 'results_spark.json'}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--variants", nargs="+", default=["A", "B"], choices=["A", "B"])
    ap.add_argument("--no-weight", action="store_true")
    ap.add_argument("--fp-cost", type=float, default=FP_COST)
    ap.add_argument("--no-mlflow", action="store_true")
    a = ap.parse_args()
    main(a.variants, not a.no_weight, a.fp_cost, not a.no_mlflow)