"""Walk-forward fit shared by the model script.

A fold trains only on labelled hours whose 24h label window ends before the
fold starts. Calibration, AUC, top-k precision, and mover recall use the
fold predictions, never the in-sample scores of the final model.
"""

import math
from datetime import timedelta

import numpy as np
import pandas as pd

from backend.opportunities.features import FEATURE_NAMES, build
from backend.opportunities.labels import LABEL_HOURS, compute_labels
from backend.opportunities.model import (
    LABELS,
    auc,
    contributions,
    design,
    fit,
    score_ranks,
)

FOLD = timedelta(days=7)
WARMUP = timedelta(days=14)
LABEL_GAP = timedelta(hours=LABEL_HOURS)
BANDS = (("1-3", 1, 3), ("4-10", 4, 10), ("11-30", 11, 30), ("31+", 31, None))
KINDS = ("move", "up")


def assemble(rows, modes, *, start=None, end=None, btc_symbol=None):
    """Features and labels for scored hours in ``[start, end)``."""
    kwargs = {} if btc_symbol is None else {"btc_symbol": btc_symbol}
    features = build(rows, modes, **kwargs)
    if features.empty:
        return features
    frame = features.join(compute_labels(rows), how="left")
    return _clip(frame, start, end)


def _clip(frame, start, end):
    if start is None and end is None:
        return frame
    hours = frame.index.get_level_values("hour")
    mask = np.ones(len(frame), dtype=bool)
    if start is not None:
        mask &= np.asarray(hours >= pd.Timestamp(start).tz_convert("UTC"))
    if end is not None:
        mask &= np.asarray(hours < pd.Timestamp(end).tz_convert("UTC"))
    return frame.loc[mask]


def fold_bounds(hours):
    """Weekly folds starting 14 days after the first labelled hour."""
    stamps = [pd.Timestamp(hour).tz_convert("UTC") for hour in hours]
    if not stamps:
        return []
    first, last = min(stamps), max(stamps)
    start = first + WARMUP
    folds = []
    while start <= last:
        folds.append((start, start + FOLD))
        start += FOLD
    return folds


def _labelled_mask(frame):
    return (
        frame["eligible"].to_numpy(dtype=bool)
        & ~frame["already_moving"].to_numpy(dtype=bool)
        & frame["up20"].notna().to_numpy()
        & frame["down20"].notna().to_numpy()
        & frame["up_first"].notna().to_numpy()
    )


def _universe_mask(frame):
    return frame["eligible"].to_numpy(dtype=bool) & ~frame["already_moving"].to_numpy(
        dtype=bool
    )


def _target(frame, kind):
    if kind == "move":
        values = (frame["up20"] >= 0.5) | (frame["down20"] >= 0.5)
    elif kind == "up":
        values = frame["up_first"] >= 0.5
    else:
        raise ValueError(f"unknown kind {kind}")
    return values.to_numpy(dtype=float)


def _filled_ranks(values):
    return np.where(np.isfinite(values), values, 0.5)


def _scores(data, model):
    """Logit per row. An all-missing rank row stays NaN."""
    names = list(model["features"])
    ranks = data.loc[:, [f"rank_{name}" for name in names]].to_numpy(dtype=np.float64)
    return score_ranks(pd.DataFrame(ranks, columns=names), model)


def _within_hour_ranks(part):
    """1 is the highest score. Symbol ascending breaks ties. NaN scores stay null."""
    ranks = np.full(len(part), np.nan)
    finite = np.isfinite(part["score"].to_numpy(dtype=float))
    if not finite.any():
        return ranks
    work = part.loc[finite, ["hour", "symbol", "score"]].sort_values(
        ["hour", "score", "symbol"],
        ascending=[True, False, True],
        kind="mergesort",
    )
    work = work.copy()
    work["rank"] = work.groupby("hour", sort=False).cumcount() + 1
    ranks[np.flatnonzero(finite)] = work.sort_index()["rank"].to_numpy()
    return ranks


def assigned_scores(data, model):
    """Scores and ranks for a flat frame. Outside the ranking universe both are null."""
    scores = np.asarray(_scores(data, model), dtype=np.float64)
    scores = np.where(_universe_mask(data), scores, np.nan)
    part = data.loc[:, ["hour", "symbol"]].copy()
    part["score"] = scores
    return scores, _within_hour_ranks(part)


def _pack(part):
    if part is None or len(part) == 0:
        return {
            "count": 0,
            "up20": None,
            "down20": None,
            "up_first": None,
            "median_max_up": None,
            "median_max_down": None,
        }
    return {
        "count": int(len(part)),
        "up20": float(part["up20"].mean()),
        "down20": float(part["down20"].mean()),
        "up_first": float(part["up_first"].mean()),
        "median_max_up": None
        if part["max_up"].isna().all()
        else float(part["max_up"].median()),
        "median_max_down": None
        if part["max_down"].isna().all()
        else float(part["max_down"].median()),
    }


def summarize(frame):
    """Hit rates by score-rank band. ``frame`` must already be out of sample."""
    bands = []
    empty = frame is None or len(frame) == 0
    for name, low, high in BANDS:
        if empty:
            part = frame
        elif high is None:
            part = frame[frame["rank"] >= low]
        else:
            part = frame[(frame["rank"] >= low) & (frame["rank"] <= high)]
        bands.append({"band": name, **_pack(part)})
    return {"bands": bands, "base": _pack(frame)}


def _precision(oos, kind):
    result = {}
    labelled = oos[oos["labelled"]] if len(oos) else oos
    if len(labelled) == 0:
        base = None
    elif kind == "move":
        base = float(((labelled["up20"] >= 0.5) | (labelled["down20"] >= 0.5)).mean())
    else:
        base = float((labelled["up_first"] >= 0.5).mean())
    for k in (1, 3, 10):
        picks = oos[(oos["rank"] <= k) & oos["labelled"]] if len(oos) else oos
        if len(picks) == 0:
            rate = None
        elif kind == "move":
            rate = float(((picks["up20"] >= 0.5) | (picks["down20"] >= 0.5)).mean())
        else:
            rate = float((picks["up_first"] >= 0.5).mean())
        result[str(k)] = {"rate": rate, "base": base, "count": int(len(picks))}
    return result


def _mover_recall(oos, events, folds):
    chosen = []
    for event in events or ():
        opened = pd.Timestamp(event["opened_at"])
        if opened.tzinfo is None:
            raise ValueError("opened_at must be timezone-aware")
        opened = opened.tz_convert("UTC")
        if any(start <= opened < end for start, end in folds):
            chosen.append((str(event["symbol"]), opened))
    if not chosen:
        return {"events": 0, "hits": 0, "share": None, "median_lead_hours": None}
    leads = []
    lookup = None if len(oos) == 0 else oos.set_index(["hour", "symbol"])["rank"]
    for symbol, opened in chosen:
        if lookup is None:
            continue
        window_start = opened.floor("h") - pd.Timedelta(hours=24)
        window_end = opened.floor("h") - pd.Timedelta(hours=1)
        found = []
        for hour in pd.date_range(window_start, window_end, freq="h", tz="UTC"):
            try:
                rank = lookup.loc[(hour, symbol)]
            except KeyError:
                continue
            if np.ndim(rank):
                rank = np.asarray(rank, dtype=float).reshape(-1)[0]
            if np.isfinite(rank) and float(rank) <= 10:
                found.append(hour)
        if found:
            leads.append((opened - min(found)).total_seconds() / 3600.0)
    return {
        "events": len(chosen),
        "hits": len(leads),
        "share": len(leads) / len(chosen),
        "median_lead_hours": None if not leads else float(np.median(leads)),
    }


def _symbols_per_day(oos):
    if len(oos) == 0:
        return None
    top = oos[np.isfinite(oos["rank"]) & (oos["rank"] <= 10)]
    if len(top) == 0:
        return 0.0
    days = pd.to_datetime(top["hour"], utc=True).dt.floor("D")
    return float(top.groupby(days, sort=False)["symbol"].nunique().mean())


def json_ready(value):
    """JSON value: NaN becomes null and numpy scalars become Python numbers."""
    return _clean(value)


def _clean(value):
    if isinstance(value, dict):
        return {key: _clean(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean(item) for item in value]
    if isinstance(value, np.ndarray):
        return _clean(value.tolist())
    if isinstance(value, (np.floating, float)):
        number = float(value)
        return number if math.isfinite(number) else None
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def _stamp(value):
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware")
    return stamp.tz_convert("UTC").to_pydatetime()


def evaluate(frame, events=(), *, end=None):
    """Fit both kinds. Metrics and calibration come from the folds only."""
    if frame.empty:
        raise ValueError("no samples")
    data = frame.reset_index()
    data["hour"] = pd.to_datetime(data["hour"], utc=True)
    hours = data["hour"]
    labelled = _labelled_mask(data)
    universe = _universe_mask(data)
    if not labelled.any():
        raise ValueError("no labelled samples")
    folds = fold_bounds(hours[labelled])
    rank_values = data.loc[:, [f"rank_{name}" for name in FEATURE_NAMES]].to_numpy(
        dtype=np.float64
    )
    trained_from = _stamp(hours[labelled].min())
    if end is None:
        trained_until = _stamp(hours.max() + pd.Timedelta(hours=1))
    else:
        trained_until = _stamp(end)
    models = []
    for kind in KINDS:
        target = _target(data, kind)
        parts = []
        fold_reports = []
        for fold_start, fold_end in folds:
            train = labelled & np.asarray(hours < fold_start - LABEL_GAP)
            if not train.any():
                continue
            model = fit(design(_filled_ranks(rank_values[train])), target[train])
            test = (
                universe
                & np.asarray(hours >= fold_start)
                & np.asarray(hours < fold_end)
            )
            report = {
                "start": _stamp(fold_start),
                "end": _stamp(fold_end),
                "train": int(train.sum()),
                "test": int((test & labelled).sum()),
                "train_max_hour": _stamp(hours[train].max()),
                "auc": None,
            }
            if test.any():
                subset = data.loc[data.index[test]].reset_index(drop=True)
                scores, score_rank = assigned_scores(subset, model)
                columns = [
                    "hour",
                    "symbol",
                    "max_up",
                    "max_down",
                    "up20",
                    "down20",
                    "up_first",
                ]
                part = subset.loc[:, columns].copy()
                part["score"] = scores
                part["labelled"] = labelled[test]
                part["rank"] = score_rank
                labelled_scores = part.loc[part["labelled"], "score"]
                labelled_target = target[test][part["labelled"].to_numpy()]
                report["auc"] = auc(labelled_scores, labelled_target)
                parts.append(part)
            fold_reports.append(report)
        oos = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        labelled_oos = oos[oos["labelled"]] if len(oos) else oos
        calibration = summarize(labelled_oos)
        if len(labelled_oos) == 0:
            overall = None
        elif kind == "move":
            overall = auc(
                labelled_oos["score"],
                (
                    (labelled_oos["up20"] >= 0.5) | (labelled_oos["down20"] >= 0.5)
                ).astype(float),
            )
        else:
            overall = auc(
                labelled_oos["score"],
                (labelled_oos["up_first"] >= 0.5).astype(float),
            )
        metrics = {
            "auc": overall,
            "folds": fold_reports,
            "precision": _precision(oos, kind),
            "mover_recall": _mover_recall(oos, events, folds),
            "distinct_symbols_per_day": _symbols_per_day(oos),
            "calibration": calibration,
            "samples": int(labelled.sum()),
        }
        final = fit(design(_filled_ranks(rank_values[labelled])), target[labelled])
        models.append(
            {
                "version": f"{kind}-v1-{trained_until:%Y%m%d%H%M}",
                "kind": kind,
                "label": LABELS[kind],
                "features": list(FEATURE_NAMES),
                "weights": final["weights"],
                "intercept": final["intercept"],
                "mean": final["mean"],
                "sd": final["sd"],
                "trained_from": trained_from,
                "trained_until": trained_until,
                "calibration": json_ready(calibration),
                "metrics": json_ready(metrics),
                "active": False,
            }
        )
    return models


def _empty_predictions():
    index = pd.MultiIndex.from_arrays([[], []], names=["hour", "symbol"])
    return pd.DataFrame(
        columns=[
            "score",
            "rank",
            "eligible",
            "already_moving",
            "contributions",
            "kind",
            "model_version",
        ],
        index=index,
    )


def predictions_at(frame, model):
    """Score one stored model. The live job and the fit script both call this.

    Rank 1 is the best score in the hour. Reference, ineligible, and
    already-moving rows keep a null score and rank. Contributions are the
    top five logit terms and are present only for rank <= 30. Each term
    includes the raw feature value at T; an ``|x|`` term carries ``x``.
    """
    if frame.empty:
        return _empty_predictions()
    data = frame.reset_index()
    scores, score_rank = assigned_scores(data, model)
    names = list(model["features"])
    notes = []
    for index, rank in enumerate(score_rank):
        if not np.isfinite(rank) or rank > 30:
            notes.append(None)
            continue
        raw = {name: data[f"rank_{name}"].iloc[index] for name in names}
        values = {
            name: data[name].iloc[index] if name in data.columns else None
            for name in names
        }
        notes.append(contributions(raw, model, values=values))
    scored = data.loc[:, ["hour", "symbol"]].copy()
    scored["score"] = scores
    scored["rank"] = score_rank
    scored["eligible"] = data["eligible"].to_numpy(dtype=bool)
    scored["already_moving"] = data["already_moving"].to_numpy(dtype=bool)
    scored["contributions"] = notes
    scored["kind"] = model.get("kind")
    scored["model_version"] = model.get("version")
    return scored.set_index(["hour", "symbol"]).sort_index()
