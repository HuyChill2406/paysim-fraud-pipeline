import json
import time

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

from src.common import RAW_CSV, MODELS, TRAIN_END, VAL_END, SCOPE_TYPES, FP_COST
from src.serving_features import SERVING_FEATURES, make_features


def cost_at(y, score, amount, thr):
    pred = score >= thr
    tp = int((pred & (y == 1)).sum())
    fp = int((pred & (y == 0)).sum())
    fn = int((~pred & (y == 1)).sum())
    cost = float(amount[(~pred) & (y == 1)].sum() + FP_COST * fp)
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    return dict(threshold=float(thr), tp=tp, fp=fp, fn=fn, precision=prec, recall=rec, cost=cost)


def main():
    cols = ["step", "type", "amount", "oldbalanceOrg", "oldbalanceDest", "isFraud"]
    df = pd.read_csv(str(RAW_CSV), usecols=cols)
    df = df[df["type"].isin(SCOPE_TYPES)].reset_index(drop=True)
    X = make_features(df)
    y = df["isFraud"].to_numpy()
    amt = df["amount"].to_numpy()
    tr = (df["step"] <= TRAIN_END).to_numpy()
    va = ((df["step"] > TRAIN_END) & (df["step"] <= VAL_END)).to_numpy()
    te = (df["step"] > VAL_END).to_numpy()

    spw = float((y[tr] == 0).sum() / (y[tr] == 1).sum())
    params = dict(n_estimators=200, learning_rate=0.05, num_leaves=7, min_child_samples=200,
                  reg_lambda=10, max_delta_step=1.0, scale_pos_weight=spw,
                  random_state=42, verbose=-1)
    t0 = time.time()
    model = lgb.LGBMClassifier(**params).fit(X[tr], y[tr])
    fit_s = time.time() - t0

    s_va = model.predict_proba(X[va])[:, 1]
    s_te = model.predict_proba(X[te])[:, 1]
    grid = np.round(np.arange(0.02, 1.0, 0.02), 2)
    best = min(grid, key=lambda t: cost_at(y[va], s_va, amt[va], t)["cost"])
    res = cost_at(y[te], s_te, amt[te], best)
    res["pr_auc_val"] = float(average_precision_score(y[va], s_va))
    res["pr_auc_test"] = float(average_precision_score(y[te], s_te))
    res["fit_seconds"] = round(fit_s, 1)
    print("Ngưỡng (chọn trên val):", best)
    print("Test:", res)

    MODELS.mkdir(exist_ok=True)
    model.booster_.save_model(str(MODELS / "serving_lgbm.txt"))
    meta = {"features": SERVING_FEATURES, "threshold": float(best), "fp_cost": FP_COST}
    (MODELS / "serving_meta.json").write_text(json.dumps(meta, indent=2))

    mlflow.set_tracking_uri("sqlite:///mlflow.db")
    mlflow.set_experiment("paysim-serving")
    with mlflow.start_run(run_name="lightgbm_reduced"):
        mlflow.log_params({**params, "n_features": len(SERVING_FEATURES), "fp_cost": FP_COST})
        mlflow.log_metrics({k: v for k, v in res.items()})
        mlflow.log_artifact(str(MODELS / "serving_lgbm.txt"))
        mlflow.log_artifact(str(MODELS / "serving_meta.json"))


if __name__ == "__main__":
    main()