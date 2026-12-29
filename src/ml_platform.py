"""Shared ML platform (Section 4.5): unified JSON model format & single scoring function.

Both UC3 (forecast_m3_7d, type='logistic') and UC4 (eew_magnitude, type='linear')
use the exact same JSON schema and scoring function across training and streaming.
"""
from __future__ import annotations

import json
import math
import os
from typing import Dict, List, Optional


def load_model(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def save_model(model: dict, path: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(model, f, indent=2)


def score_model(model: dict, feature_map: Dict[str, float]) -> float:
    """Unified linear / logistic scorer for all JSON models in the registry."""
    z = float(model.get("intercept", 0.0))
    feats: List[str] = model["features"]
    coefs: List[float] = model["coefficients"]
    means: Optional[List[float]] = model.get("means")
    stds: Optional[List[float]] = model.get("stds")

    for i, name in enumerate(feats):
        x = float(feature_map[name])
        if means is not None and stds is not None:
            sd = float(stds[i])
            if sd > 0.0:
                x = (x - float(means[i])) / sd
        z += float(coefs[i]) * x

    mtype = model["type"]
    if mtype == "linear":
        return z
    if mtype == "logistic":
        if z >= 0:
            ez = math.exp(-min(z, 500.0))
            return 1.0 / (1.0 + ez)
        ez = math.exp(max(z, -500.0))
        return ez / (1.0 + ez)
    raise ValueError(f"Unsupported model type: {mtype}")