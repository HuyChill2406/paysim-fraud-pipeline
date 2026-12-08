import argparse
import json

import lightgbm as lgb
import numpy as np
import pandas as pd
from prefect import flow, task, get_run_logger

from src.common import RAW_CSV, MODELS, REPORTS, DATA, TRAIN_END, SCOPE_TYPES
from src.monitor import psi, status
from src.serving_features import make_features


@task
def load(simulate_drift: bool) -> pd.DataFrame:
    df = pd.read_csv(str(RAW_CSV), usecols=["step", "type", "amount", "oldbalanceOrg", "oldbalanceDest"])
    df = df[df["type"].isin(SCOPE_TYPES)].reset_index(drop=True)
    df["day"] = np.ceil(df["step"] / 24).astype(int)
    if simulate_drift:
        df.loc[df["day"] >= 29, "amount"] *= 10
    return df


@task
def reference(df: pd.DataFrame):
    booster = lgb.Booster(model_file=str(MODELS / "serving_lgbm.txt"))
    ref = df[df["step"] <= TRAIN_END]
    return booster.predict(make_features(ref)), ref["amount"].to_numpy()


@task(retries=2, retry_delay_seconds=5)
def score_day(df: pd.DataFrame, day: int) -> dict:
    meta = json.loads((MODELS / "serving_meta.json").read_text())
    booster = lgb.Booster(model_file=str(MODELS / "serving_lgbm.txt"))
    d = df[df["day"] == day]
    score = booster.predict(make_features(d))
    out = d[["step", "type", "amount"]].copy()
    out["fraud_score"] = score
    out["is_fraud_pred"] = score >= meta["threshold"]
    path = DATA / "scored" / f"day={day}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(path, index=False)  # ghi đè, chạy lại không nhân đôi
    return {"day": day, "n": len(d), "flagged": int(out["is_fraud_pred"].sum()),
            "scores": score, "amounts": d["amount"].to_numpy()}


@task
def drift_day(res: dict, ref_score, ref_amount) -> dict:
    p_score = psi(ref_score, res["scores"])
    p_amount = psi(ref_amount, res["amounts"])
    return {"day": res["day"], "n": res["n"], "flagged": res["flagged"],
            "psi_score": p_score, "psi_amount": p_amount, "status": status(max(p_score, p_amount))}


@task
def write_report(rows: list, label: str):
    lines = [f"# Flow hằng ngày: {label}", "",
             "| Ngày | Số dòng | Bị gắn cờ | PSI điểm model | PSI amount | Trạng thái |", "|---|---|---|---|---|---|"]
    for r in rows:
        lines.append(f"| {r['day']} | {r['n']:,} | {r['flagged']:,} | {r['psi_score']:.3f} | "
                     f"{r['psi_amount']:.3f} | {r['status']} |")
    name = "daily_flow_drift.md" if "drift" in label else "daily_flow_normal.md"
    (REPORTS / name).write_text("\n".join(lines), encoding="utf-8")


@flow(name="paysim-daily")
def daily(days: tuple = (26, 27, 28, 29, 30, 31), simulate_drift: bool = False):
    log = get_run_logger()
    df = load(simulate_drift)
    ref_score, ref_amount = reference(df)
    rows = []
    for day in days:
        r = drift_day(score_day(df, day), ref_score, ref_amount)
        (log.warning if r["status"] != "ok" else log.info)(f"ngày {day}: {r['status']}  {r}")
        rows.append(r)
    write_report(rows, "drift mô phỏng" if simulate_drift else "dữ liệu thật")
    return rows


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--simulate-drift", action="store_true")
    daily(simulate_drift=ap.parse_args().simulate_drift)