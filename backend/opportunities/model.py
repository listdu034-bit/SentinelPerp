"""Logistic scores on cross-sectional feature ranks.

The design row is [rank - 0.5, |rank - 0.5|] per feature. Training
standardises with its own mean and population standard deviation, then runs
a fixed number of gradient steps with L2 1e-3. The same weights score live
hours and walk-forward folds.
"""

import math

import numpy as np
import pandas as pd

from backend.opportunities.features import FEATURE_NAMES

ITERATIONS = 400
STEP = 0.5
L2 = 1e-3
KINDS = ("move", "up")
LABELS = {"move": "up20_or_down20", "up": "up_first"}


def design(ranks):
    """Centre each rank and append its absolute value."""
    centered = np.asarray(ranks, dtype=np.float64) - 0.5
    if centered.ndim == 1:
        centered = centered.reshape(1, -1)
    return np.concatenate([centered, np.abs(centered)], axis=1)


def _sigmoid(linear):
    out = np.empty_like(linear, dtype=np.float64)
    positive = linear >= 0
    out[positive] = 1.0 / (1.0 + np.exp(-linear[positive]))
    negative = ~positive
    exp_z = np.exp(linear[negative])
    out[negative] = exp_z / (1.0 + exp_z)
    return out


def fit(matrix, labels, *, iterations=ITERATIONS, step=STEP, l2=L2):
    """Return weights, intercept, and the train mean and sd of ``matrix``."""
    samples = np.asarray(matrix, dtype=np.float64)
    target = np.asarray(labels, dtype=np.float64)
    if len(target) == 0:
        raise ValueError("no training rows")
    if samples.shape[0] != target.shape[0]:
        raise ValueError("design and labels differ in length")
    mean = samples.mean(axis=0)
    scale = samples.std(axis=0, ddof=0) + 1e-9
    standardized = (samples - mean) / scale
    weights = np.zeros(standardized.shape[1], dtype=np.float64)
    rate = float(np.clip(target.mean(), 1e-6, 1.0 - 1e-6))
    intercept = math.log(rate / (1.0 - rate))
    count = float(len(target))
    for _ in range(iterations):
        residual = _sigmoid(standardized @ weights + intercept) - target
        weights -= step * (standardized.T @ residual / count + l2 * weights)
        intercept -= step * float(residual.mean())
    return {
        "features": list(FEATURE_NAMES),
        "weights": weights,
        "intercept": float(intercept),
        "mean": mean,
        "sd": scale,
    }


def predict(matrix, model):
    """Logit scores from a stored model. Higher means more likely."""
    samples = np.asarray(matrix, dtype=np.float64)
    standardized = (samples - np.asarray(model["mean"], dtype=np.float64)) / np.asarray(
        model["sd"], dtype=np.float64
    )
    return standardized @ np.asarray(model["weights"], dtype=np.float64) + float(
        model["intercept"]
    )


def score_ranks(rank_frame, model):
    """Score rows whose columns are feature percentile ranks.

    An all-missing row stays NaN. Any other missing rank is 0.5, matching
    the fill applied after ranking.
    """
    names = list(model["features"])
    values = rank_frame.loc[:, names].to_numpy(dtype=np.float64)
    missing = ~np.isfinite(values).any(axis=1)
    filled = np.where(np.isfinite(values), values, 0.5)
    scores = np.asarray(predict(design(filled), model), dtype=np.float64)
    scores[missing] = np.nan
    return scores


def _raw_value(values, name):
    """Finite raw feature value, or null when it was missing."""
    if values is None:
        return None
    try:
        value = values[name]
    except (KeyError, IndexError, TypeError):
        return None
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def contributions(ranks, model, limit=5, values=None):
    """Largest logit terms. ``ranks`` maps a feature name to its percentile.

    ``values`` maps each feature to its raw value at T. A missing or
    non-finite value is null. An ``|x|`` term carries the raw value of ``x``.
    The value is not an input to the score, the rank, or the term order.
    """
    names = list(model["features"])
    raw = np.array([ranks[name] for name in names], dtype=np.float64)
    raw = np.where(np.isfinite(raw), raw, 0.5)
    standardized = (design(raw).reshape(-1) - np.asarray(model["mean"])) / np.asarray(
        model["sd"]
    )
    terms = np.asarray(model["weights"], dtype=np.float64) * standardized
    labels = [*names, *(f"|{name}|" for name in names)]
    order = np.argsort(-np.abs(terms), kind="mergesort")
    picked = []
    width = len(names)
    for index in order[:limit]:
        name = names[int(index) % width]
        picked.append(
            {
                "feature": labels[int(index)],
                "rank": float(raw[int(index) % width]),
                "weight_times_value": float(terms[int(index)]),
                "value": _raw_value(values, name),
            }
        )
    return picked


def auc(score, label):
    """Mann-Whitney AUC. NaN when a class is absent."""
    score = np.asarray(score, dtype=np.float64)
    label = np.asarray(label, dtype=np.float64)
    finite = np.isfinite(score) & np.isfinite(label)
    score = score[finite]
    label = label[finite]
    positives = float(label.sum())
    negatives = float(len(label) - positives)
    if positives == 0.0 or negatives == 0.0:
        return float("nan")
    ranks = pd.Series(score).rank(method="average").to_numpy()
    return float(
        (ranks[label == 1].sum() - positives * (positives + 1) / 2)
        / (positives * negatives)
    )
