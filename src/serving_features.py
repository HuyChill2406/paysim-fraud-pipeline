import numpy as np
import pandas as pd

SERVING_FEATURES = ["amount", "log_amount", "oldbalanceOrg", "oldbalanceDest",
                    "hour_of_day", "orig_drain_ratio", "is_drain", "dest_old_zero", "is_transfer"]


def make_features(df: pd.DataFrame) -> pd.DataFrame:
    """Cột đầu vào: type, step, amount, oldbalanceOrg, oldbalanceDest. Chỉ dùng thông tin biết trước giao dịch."""
    out = pd.DataFrame(index=df.index)
    out["amount"] = df["amount"].astype(float)
    out["log_amount"] = np.log1p(out["amount"])
    out["oldbalanceOrg"] = df["oldbalanceOrg"].astype(float)
    out["oldbalanceDest"] = df["oldbalanceDest"].astype(float)
    out["hour_of_day"] = df["step"] % 24
    out["orig_drain_ratio"] = np.where(out["oldbalanceOrg"] > 0,
                                       out["amount"] / out["oldbalanceOrg"].clip(lower=1e-9),
                                       out["amount"])
    out["is_drain"] = ((out["amount"] == out["oldbalanceOrg"]) & (out["oldbalanceOrg"] > 0)).astype(int)
    out["dest_old_zero"] = (out["oldbalanceDest"] == 0).astype(int)
    out["is_transfer"] = (df["type"] == "TRANSFER").astype(int)
    return out[SERVING_FEATURES]