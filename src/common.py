import os
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
MODELS = ROOT / "models"
REPORTS = ROOT / "reports"
RAW_CSV = DATA / "raw" / "paysim.csv"

TRAIN_END = 500   # train: step <= 500
VAL_END = 600     # validation: 500 < step <= 600 ; test: step > 600
SCOPE_TYPES = ["TRANSFER", "CASH_OUT"]   # chỉ 2 loại này có gian lận
FP_COST = 10.0    # GIẢ ĐỊNH: chi phí xử lý thủ công 1 giao dịch bị chặn nhầm


def paths(variant="normal"):
    s = "" if variant == "normal" else f"_{variant}"
    return {"tx": DATA / "parquet" / f"transactions{s}",
            "features": DATA / "parquet" / f"features{s}",
            "scores": DATA / "parquet" / f"scores{s}"}


def get_spark(app="paysim", shuffle_partitions=None, mem=None):
    from pyspark.sql import SparkSession
    mem = mem or os.environ.get("PAYSIM_SPARK_MEM", "4g")
    sp = shuffle_partitions or int(os.environ.get("PAYSIM_SHUFFLE_PARTITIONS", "16"))
    spark = (SparkSession.builder.master("local[*]").appName(app)
             .config("spark.driver.memory", mem)
             .config("spark.sql.shuffle.partitions", str(sp))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def pr_at(y, score, thr):
    pred = score >= thr
    tp = int((pred & (y == 1)).sum())
    fp = int((pred & (y == 0)).sum())
    fn = int((~pred & (y == 1)).sum())
    return {"threshold": float(thr), "tp": tp, "fp": fp, "fn": fn,
            "precision": tp / (tp + fp) if tp + fp else 0.0,
            "recall": tp / (tp + fn) if tp + fn else 0.0}


def total_cost(y, score, amount, thr, fp_cost=FP_COST):
    pred = score >= thr
    fn_loss = amount[(~pred) & (y == 1)].sum()
    fp_n = ((pred) & (y == 0)).sum()
    return float(fn_loss + fp_cost * fp_n)


def best_threshold(y, score, amount, fp_cost=FP_COST):
    grid = np.linspace(0.01, 0.99, 99)
    costs = np.array([total_cost(y, score, amount, t, fp_cost) for t in grid])
    i = int(np.argmin(costs))
    return float(grid[i]), grid, costs