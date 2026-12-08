import json
from typing import Literal

import lightgbm as lgb
import pandas as pd
from fastapi import FastAPI
from pydantic import BaseModel, Field

from pathlib import Path
MODELS = Path(__file__).resolve().parent.parent / "models"
from src.serving_features import make_features

app = FastAPI(title="PaySim fraud scoring")
booster = lgb.Booster(model_file=str(MODELS / "serving_lgbm.txt"))
meta = json.loads((MODELS / "serving_meta.json").read_text())


class Tx(BaseModel):
    type: Literal["TRANSFER", "CASH_OUT"]
    step: int = Field(ge=1)
    amount: float = Field(ge=0)
    oldbalanceOrg: float = Field(ge=0)
    oldbalanceDest: float = Field(ge=0)


@app.get("/health")
def health():
    return {"status": "ok", "threshold": meta["threshold"]}


@app.post("/predict")
def predict(tx: Tx):
    X = make_features(pd.DataFrame([tx.model_dump()]))
    score = float(booster.predict(X)[0])
    return {"fraud_score": score, "is_fraud": score >= meta["threshold"],
            "threshold": meta["threshold"]}