import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score as ap

from src.common import RAW_CSV, TRAIN_END, VAL_END, SCOPE_TYPES
from src.serving_features import make_features

df = pd.read_csv(str(RAW_CSV), usecols=["step", "type", "amount", "oldbalanceOrg", "oldbalanceDest", "isFraud"])
df = df[df["type"].isin(SCOPE_TYPES)].reset_index(drop=True)
X = make_features(df)
y = df["isFraud"].to_numpy()
tr = (df["step"] <= TRAIN_END).to_numpy()
va = ((df["step"] > TRAIN_END) & (df["step"] <= VAL_END)).to_numpy()
te = (df["step"] > VAL_END).to_numpy()
full = float((y[tr] == 0).sum() / (y[tr] == 1).sum())

print("Luật is_drain (cờ 0/1): PR-AUC val=%.4f test=%.4f" % (ap(y[va], X.loc[va, "is_drain"]), ap(y[te], X.loc[te, "is_drain"])))

base = dict(n_estimators=200, learning_rate=0.05, random_state=42, verbose=-1)
reg = dict(num_leaves=7, min_child_samples=200, reg_lambda=10, max_delta_step=1.0)
configs = {
    "A mặc định, spw=1": dict(scale_pos_weight=1.0),
    "B 7 lá, spw=full": dict(scale_pos_weight=full, num_leaves=7, min_child_samples=200),
    "C B + lambda=10 + max_delta_step=1": dict(scale_pos_weight=full, **reg),
    "D như C, spw=sqrt": dict(scale_pos_weight=full ** 0.5, **reg),
    "E như C, spw=1": dict(scale_pos_weight=1.0, **reg),
}
for name, extra in configs.items():
    m = lgb.LGBMClassifier(**{**base, **extra}).fit(X[tr], y[tr])
    p = m.predict_proba(X[va])[:, 1]
    raw_va = m.predict(X[va], raw_score=True)
    raw_te = m.predict(X[te], raw_score=True)
    print(f"{name}: PR-AUC val={ap(y[va], p):.4f} test={ap(y[te], m.predict_proba(X[te])[:, 1]):.4f} | "
          f"raw val={ap(y[va], raw_va):.4f} test={ap(y[te], raw_te):.4f} | "
          f"điểm khác nhau trên val={len(np.unique(p))}, điểm >=0.9999={(p >= 0.9999).mean():.3f}")