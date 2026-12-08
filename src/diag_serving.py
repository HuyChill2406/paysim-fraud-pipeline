import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

from src.common import RAW_CSV, TRAIN_END, VAL_END, SCOPE_TYPES
from src.serving_features import SERVING_FEATURES, make_features

cols = ["step", "type", "amount", "oldbalanceOrg", "oldbalanceDest", "isFraud"]
df = pd.read_csv(str(RAW_CSV), usecols=cols)
df = df[df["type"].isin(SCOPE_TYPES)].reset_index(drop=True)
X = make_features(df)
y = df["isFraud"].to_numpy()
tr = (df["step"] <= TRAIN_END).to_numpy()
va = ((df["step"] > TRAIN_END) & (df["step"] <= VAL_END)).to_numpy()
te = (df["step"] > VAL_END).to_numpy()

print("== Luật is_drain trên từng tập (tp, fp, fn)")
for name, m in [("train", tr), ("val", va), ("test", te)]:
    d = X["is_drain"].to_numpy() == 1
    print(name, int((d & m & (y == 1)).sum()), int((d & m & (y == 0)).sum()), int((~d & m & (y == 1)).sum()))

spw_full = float((y[tr] == 0).sum() / (y[tr] == 1).sum())
configs = {
    "spw=1, 200 cây": dict(scale_pos_weight=1.0),
    "spw=sqrt, 200 cây": dict(scale_pos_weight=spw_full ** 0.5),
    "spw=full, 200 cây": dict(scale_pos_weight=spw_full),
    "spw=full, leaves=7, min_child=200": dict(scale_pos_weight=spw_full, num_leaves=7, min_child_samples=200),
}
print("\n== PR-AUC val / test")
for name, extra in configs.items():
    p = dict(n_estimators=200, learning_rate=0.05, random_state=42, verbose=-1)
    p.update(extra)
    m = lgb.LGBMClassifier(**p).fit(X[tr], y[tr])
    a = average_precision_score(y[va], m.predict_proba(X[va])[:, 1])
    b = average_precision_score(y[te], m.predict_proba(X[te])[:, 1])
    print(f"{name}: val={a:.4f} test={b:.4f}")

print("\n== Chỉ 3 feature [is_drain, amount, oldbalanceOrg], spw=1")
cols3 = ["is_drain", "amount", "oldbalanceOrg"]
m = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, random_state=42, verbose=-1).fit(X.loc[tr, cols3], y[tr])
print("val=%.4f test=%.4f" % (average_precision_score(y[va], m.predict_proba(X.loc[va, cols3])[:, 1]),
                              average_precision_score(y[te], m.predict_proba(X.loc[te, cols3])[:, 1])))