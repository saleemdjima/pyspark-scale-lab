"""The extract, loaded once and split by symbol: a callback only slices memory."""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

DATASETS = ("bars_1h", "bars_1m", "forecasts", "model_daily", "feature_drift")


@dataclass(frozen=True)
class Extract:
    manifest: dict[str, Any]
    hours: dict[str, pd.DataFrame]
    minutes: dict[str, pd.DataFrame]
    forecasts: dict[str, pd.DataFrame]
    daily: pd.DataFrame
    drift: pd.DataFrame

    @property
    def symbols(self) -> list[str]:
        return sorted(self.hours)

    @property
    def days(self) -> list[str]:
        return sorted(str(d) for d in self.daily["day"].unique())


def by_symbol(df: pd.DataFrame, time: str) -> dict[str, pd.DataFrame]:
    return {str(s): g.drop(columns="symbol").set_index(time) for s, g in df.groupby("symbol", observed=True)}


def load(root: Path) -> Extract:
    """One extract folder, dash_<snapshot>_<sha>/, from pyspark_scale_lab/dashboard/extract.py."""
    frames = {name: pd.read_parquet(root / name) for name in DATASETS}
    manifest = json.loads(next((root / "manifest").glob("part-*")).read_text())
    for name, df in frames.items():
        if len(df) != manifest["rows"][name]:
            raise ValueError(f"{name}: {len(df)} rows, the manifest says {manifest['rows'][name]}")
    return Extract(
        manifest=manifest,
        hours=by_symbol(frames["bars_1h"], "hour"),
        minutes=by_symbol(frames["bars_1m"], "minute"),
        forecasts=by_symbol(frames["forecasts"], "minute"),
        daily=frames["model_daily"],
        drift=frames["feature_drift"],
    )


def one_day(df: pd.DataFrame, day: str) -> pd.DataFrame:
    start = pd.Timestamp(day, tz="UTC")
    return df.loc[start : start + pd.Timedelta(days=1) - pd.Timedelta(minutes=1)]


def daily_bars(hours: pd.DataFrame) -> pd.DataFrame:
    """Daily bars from hourly ones; daily volatility is the root of the summed squared hourly ones."""
    day = hours.resample("1D")
    out = day.agg({"open": "first", "high": "max", "low": "min", "close": "last"})
    for col in ("volume", "buy_volume", "sell_volume"):
        out[col] = day[col].sum()
    out["vwap"] = (hours["vwap"] * hours["volume"]).resample("1D").sum() / out["volume"]
    out["rv_1d"] = np.sqrt((hours["rv_1h"] ** 2).resample("1D").sum(min_count=1))
    return out


def skill_summary(daily: pd.DataFrame) -> pd.DataFrame:
    return daily.groupby("model").agg(
        mean_skill=("median_skill", "mean"),
        worst_day=("median_skill", "min"),
        fewest_symbols=("symbols_beating", "min"),
        qlike=("qlike", "mean"),
        days=("day", "nunique"),
    )


PSI_ALERT = 0.2


def model_headline(daily: pd.DataFrame) -> dict[str, Any]:
    """Days LightGBM beats HAR on skill and on QLIKE, its smallest lead, and whether both always beat persistence."""
    skill = daily.pivot(index="day", columns="model", values="median_skill")
    qlike = daily.pivot(index="day", columns="model", values="qlike")
    lead = skill["lightgbm"] - skill["har"]
    return {
        "days": len(skill),
        "skill_days": int((lead > 0).sum()),
        "qlike_days": int((qlike["lightgbm"] < qlike["har"]).sum()),
        "smallest_lead": float(lead.min()),
        "both_positive": bool((skill > 0).all().all()),
    }


def drift_headline(drift: pd.DataFrame, daily: pd.DataFrame) -> dict[str, float]:
    """Days with at least one PSI alert, how many fall on a weekend, and LightGBM's skill on and off those days."""
    alerts = drift.assign(alert=drift["psi"] > PSI_ALERT).groupby("day")["alert"].any()
    skill = daily[daily["model"] == "lightgbm"].set_index("day")["median_skill"].reindex(alerts.index)
    weekend = pd.to_datetime(pd.Series(alerts.index)).dt.day_of_week.to_numpy() >= 5
    return {
        "days": len(alerts),
        "alert_days": int(alerts.sum()),
        "weekend_alert_days": int((alerts.to_numpy() & weekend).sum()),
        "weekend_days": int(weekend.sum()),
        "skill_alert": float(skill[alerts].mean()),
        "skill_other": float(skill[~alerts].mean()),
    }
