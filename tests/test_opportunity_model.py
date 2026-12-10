"""Deterministic logistic fit and stored-weight scoring."""

import numpy as np
import pandas as pd

from backend.opportunities.features import FEATURE_NAMES
from backend.opportunities.model import (
    auc,
    contributions,
    design,
    fit,
    predict,
    score_ranks,
)


def _sample(seed=0, rows=40):
    generator = np.random.default_rng(seed)
    ranks = generator.random((rows, len(FEATURE_NAMES)))
    labels = (generator.random(rows) < 0.25).astype(float)
    labels[0] = 0.0
    labels[1] = 1.0
    return design(ranks), labels, ranks


def test_fit_is_deterministic_and_stored_weights_reproduce_scores():
    matrix, labels, _ranks = _sample()
    first = fit(matrix, labels)
    second = fit(matrix, labels)
    assert np.array_equal(first["weights"], second["weights"])
    assert first["intercept"] == second["intercept"]
    expected_features = (
        "r1",
        "r6",
        "r24",
        "r72",
        "oi6",
        "oi24",
        "oi6_minus_r6",
        "fund24",
        "fund_last",
        "vratio6",
        "vratio24_7d",
        "dnorm6",
        "dnorm24",
        "basis6",
        "basis24",
        "obi6",
        "liq_short_share24",
        "liq24_over_vol",
        "excess24",
        "ls_chg24",
        "tls_chg24",
        "range24",
        "dist_low72",
        "log_vol24",
    )
    assert FEATURE_NAMES == expected_features
    assert first["features"] == list(expected_features)
    assert np.array_equal(first["mean"], second["mean"])
    assert np.array_equal(first["sd"], second["sd"])
    assert len(first["weights"]) == 2 * len(FEATURE_NAMES)
    scores = predict(matrix, first)
    manual = (matrix - first["mean"]) / first["sd"] @ first["weights"] + first[
        "intercept"
    ]
    assert np.allclose(scores, manual)
    assert np.allclose(scores, predict(matrix, second))


def test_score_ranks_uses_the_half_fill_and_skips_empty_rows():
    matrix, labels, ranks = _sample(rows=8)
    model = fit(matrix, labels)
    frame = pd.DataFrame(ranks, columns=list(FEATURE_NAMES))
    frame.iloc[0, 0] = np.nan
    frame.iloc[1, :] = np.nan
    scores = score_ranks(frame, model)
    filled = frame.fillna(0.5)
    expected = predict(design(filled.to_numpy(dtype=float)), model)
    assert scores[0] == expected[0]
    assert np.isnan(scores[1])
    assert np.allclose(scores[2:], expected[2:])
    terms = contributions(frame.iloc[2].to_dict(), model)
    assert len(terms) == 5
    assert {item["feature"] for item in terms}
    products = [abs(item["weight_times_value"]) for item in terms]
    assert products == sorted(products, reverse=True)


def test_auc_is_one_for_perfect_separation():
    assert auc([0, 1, 2, 3], [0, 0, 1, 1]) == 1
    assert np.isnan(auc([0, 1], [0, 0]))
