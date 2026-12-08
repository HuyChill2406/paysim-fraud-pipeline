import lightgbm as lgb
import numpy as np
import pandas as pd

from src.common import RAW_CSV, MODELS, REPORTS, TRAIN_END, SCOPE_TYPES
from src.serving_features import make_features

MONITORED = ["amount", "orig_drain_ratio", "oldbalanceOrg", "oldbalanceDest",
             "hour_of_day", "is_drain", "dest_old_zero"]


def psi(ref, cur, bins=10):
    """Population Stability Index, chia thùng theo phân vị của tập tham chiếu."""
    inner = np.unique(np.quantile(ref, np.linspace(0, 1, bins + 1)[1:-1]))
    r = np.bincount(np.searchsorted(inner, ref, side="left"), minlength=len(inner) + 1) / len(ref)
    c = np.bincount(np.searchsorted(inner, cur, side="left"), minlength=len(inner) + 1) / len(cur)
    r, c = np.clip(r, 1e-4, None), np.clip(c, 1e-4, None)
    return float(np.sum((c - r) * np.log(c / r)))


def status(v):
    return "ALERT" if v > 0.25 else "WARN" if v > 0.1 else "ok"


def run(df, booster, label):
    X = make_features(df)
    score = booster.predict(X)
    ref = (df["step"] <= TRAIN_END).to_numpy()
    lines = [f"### {label}", "",
             "| Ngày | Số dòng | PSI điểm model | PSI amount | Feature lệch nhất | PSI | Trạng thái |",
             "|---|---|---|---|---|---|---|"]
    for day in sorted(df.loc[df["step"] > 600, "day"].unique()):
        cur = (df["day"] == day).to_numpy()
        p_score = psi(score[ref], score[cur])
        p_feat = {f: psi(X.loc[ref, f].to_numpy(), X.loc[cur, f].to_numpy()) for f in MONITORED}
        worst = max(p_feat, key=p_feat.get)
        st = status(max(p_score, p_feat["amount"]))
        lines.append(f"| {day} | {int(cur.sum()):,} | {p_score:.3f} | {p_feat['amount']:.3f} | "
                     f"{worst} | {p_feat[worst]:.3f} | {st} |")
    return "\n".join(lines)


def main():
    cols = ["step", "type", "amount", "oldbalanceOrg", "oldbalanceDest"]
    df = pd.read_csv(str(RAW_CSV), usecols=cols)
    df = df[df["type"].isin(SCOPE_TYPES)].reset_index(drop=True)
    df["day"] = np.ceil(df["step"] / 24).astype(int)
    booster = lgb.Booster(model_file=str(MODELS / "serving_lgbm.txt"))

    out = ["# Drift report (PSI)", "",
           "Tham chiếu: step <= 500 (ngày 1 đến 21). Ngưỡng: ok < 0.1, WARN 0.1 đến 0.25, ALERT > 0.25.", ""]
    out.append(run(df, booster, "Dữ liệu thật, ngày 26 đến 31"))
    sim = df.copy()
    sim.loc[sim["day"] >= 29, "amount"] *= 10
    out += ["", run(sim, booster, "Drift mô phỏng: amount x10 từ ngày 29")]
    text = "\n".join(out)
    (REPORTS / "drift_report.md").write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()