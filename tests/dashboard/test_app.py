import importlib
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

from dashboard import figures
from dashboard.app import create_app, default_root
from dashboard.data import DATASETS, Extract, daily_bars, drift_headline, load, model_headline, one_day
from dashboard.theme import DARK, LIGHT

SYMBOLS = ["BTCUSDT", "ETHUSDT"]
DAYS = ["2025-12-06", "2025-12-08"]  # a Saturday and a Monday
FEATURES = ["rv_5m", "rv_60m"]


def bars(index: pd.DatetimeIndex, time: str) -> pd.DataFrame:
    close = 100 + np.arange(len(index), dtype=float)
    frames = []
    for symbol in SYMBOLS:
        frames.append(
            pd.DataFrame(
                {
                    "symbol": symbol,
                    time: index,
                    "open": close - 0.5,
                    "high": close + 1,
                    "low": close - 1,
                    "close": close,
                    "vwap": close,
                    "volume": 3.0,
                    "buy_volume": 2.0,
                    "sell_volume": 1.0,
                    "trade_count": 10,
                }
            )
        )
    return pd.concat(frames, ignore_index=True)


@pytest.fixture(scope="module")
def root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A tiny extract on disk, in the layout written by the Spark job."""
    minutes = pd.date_range("2025-12-06", "2025-12-09", freq="min", tz="UTC", inclusive="left")
    hours = pd.date_range("2025-12-01", "2026-01-01", freq="h", tz="UTC", inclusive="left")
    hourly = bars(hours, "hour").assign(rv_1h=0.01)
    forecasts = bars(minutes, "minute")[["symbol", "minute"]].assign(
        rv_5m=0.002, rv_next_5m=0.003, lightgbm=0.0025, har=0.0024
    )
    daily = pd.DataFrame(
        [
            {"day": d, "model": m, "median_skill": s, "symbols_beating": 18, "qlike": q, "n_rows": 100}
            for d in DAYS
            for m, s, q in [("lightgbm", 0.24, 0.70), ("har", 0.21, 0.75)]
        ]
    )
    drift = pd.DataFrame(
        [
            {"day": d, "feature": f, "psi": 0.5 if d == DAYS[0] and f == "rv_60m" else 0.05, "n_rows": 100}
            for d in DAYS
            for f in FEATURES
        ]
    )
    frames = {
        "bars_1h": hourly,
        "bars_1m": bars(minutes, "minute"),
        "forecasts": forecasts,
        "model_daily": daily,
        "feature_drift": drift,
    }
    out = tmp_path_factory.mktemp("extract") / "dash_1_abc1234"
    for name, df in frames.items():
        (out / name).mkdir(parents=True)
        df.to_parquet(out / name / "part-00000.parquet")
    manifest = {
        "extract_id": out.name,
        "model_version": 1,
        "start": DAYS[0],
        "end": DAYS[-1],
        "rows": {name: len(df) for name, df in frames.items()},
    }
    (out / "manifest").mkdir()
    (out / "manifest" / "part-00000.txt").write_text(json.dumps(manifest))
    return out


@pytest.fixture(scope="module")
def extract(root: Path) -> Extract:
    return load(root)


def callback(app: Any, output: str) -> Any:
    """The function behind a server callback, called without a server."""
    key = next(k for k, v in app.callback_map.items() if output in k and "callback" in v)
    return app.callback_map[key]["callback"].__wrapped__


def test_load_splits_by_symbol_and_refuses_a_truncated_dataset(root: Path, extract: Extract) -> None:
    assert extract.symbols == SYMBOLS
    assert extract.days == DAYS
    assert len(extract.hours["BTCUSDT"]) == 31 * 24

    manifest = root / "manifest" / "part-00000.txt"
    original = manifest.read_text()
    broken = json.loads(original)
    broken["rows"]["bars_1m"] += 1
    manifest.write_text(json.dumps(broken))
    try:
        with pytest.raises(ValueError, match="bars_1m"):
            load(root)
    finally:
        manifest.write_text(original)


def test_daily_bars_add_up_the_hours(extract: Extract) -> None:
    hours = extract.hours["BTCUSDT"]
    days = daily_bars(hours)
    first = hours.loc["2025-12-01"]
    assert len(days) == 31
    assert days["volume"].iloc[0] == first["volume"].sum()
    assert days["high"].iloc[0] == first["high"].max()
    assert days["rv_1d"].iloc[0] == pytest.approx(0.01 * np.sqrt(24))


def test_one_day_keeps_the_1440_minutes_of_that_utc_day(extract: Extract) -> None:
    day = one_day(extract.minutes["BTCUSDT"], "2025-12-08")
    assert len(day) == 1440
    assert day.index.min() == pd.Timestamp("2025-12-08", tz="UTC")


def test_headlines_are_computed_from_the_data(extract: Extract) -> None:
    model = model_headline(extract.daily)
    assert model == {
        "days": 2,
        "skill_days": 2,
        "qlike_days": 2,
        "smallest_lead": pytest.approx(0.03),
        "both_positive": True,
    }
    drift = drift_headline(extract.drift, extract.daily)
    assert drift["alert_days"] == 1
    assert drift["weekend_alert_days"] == 1  # the Saturday
    assert drift["weekend_days"] == 1


def test_drift_outlines_only_the_cells_above_the_threshold(extract: Extract) -> None:
    fig = figures.drift_heatmap(LIGHT, extract.drift)
    ring, outline = fig.data[1], fig.data[2]
    assert list(outline.x) == ["<b>Sat<br>06</b>"]
    assert list(outline.y) == ["rv_60m"]
    assert outline.marker.color == LIGHT.warning and ring.marker.color == LIGHT.surface
    assert list(fig.data[0].y)[-1] == "rv_60m"  # most alerts on top
    assert list(figures.drift_days(LIGHT, extract.drift).data[0].x) == [0, 1]


@pytest.mark.parametrize("resolution", ["day", "minute"])
def test_market_callback_draws_the_chosen_resolution(extract: Extract, resolution: str) -> None:
    market = callback(create_app(extract), "market.figure")
    fig, title, data, columns, day_style = market("ETHUSDT", resolution, DAYS[1], "dark")

    assert len(fig.data[0].x) == (31 if resolution == "day" else 1440)
    assert fig.layout.paper_bgcolor == DARK.surface
    assert fig.layout.xaxis3.gridcolor == DARK.grid  # subplots styled too
    assert [t.name for t in fig.data] == ["Price", "VWAP", "Buys", "Sells", "Volatility"]
    assert fig.layout.annotations[1].text == "Aggressive buys and sells, ETH"
    assert title.startswith("ETHUSDT")
    assert len(data) == (31 if resolution == "day" else 24)
    assert columns[0]["field"] == "time"
    assert data[0]["rv"] == pytest.approx(0.01 * np.sqrt(24) if resolution == "day" else 0.01)
    assert day_style == ({"display": "none"} if resolution == "day" else {})


def test_model_callback_falls_back_on_unknown_inputs_and_smooths(extract: Extract) -> None:
    model = callback(create_app(extract), "forecast.figure")
    forecast, title, skill = model("NOPE", "1999-01-01", 15, "unknown-theme")

    assert [t.name for t in forecast.data] == ["Realized", "LightGBM", "HAR", "Persistence"]
    assert forecast.data[3].visible == "legendonly"
    assert len(forecast.data[0].x) == 1440
    assert "15-minute average" in title
    assert [t.name for t in skill.data] == ["LightGBM", "HAR"]
    assert forecast.layout.paper_bgcolor == LIGHT.surface


def test_every_dataset_name_is_read(root: Path) -> None:
    assert sorted(p.name for p in root.iterdir() if p.name != "manifest") == sorted(DATASETS)


def test_wsgi_serves_the_extract_named_by_dashboard_data(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DASHBOARD_DATA", str(root))
    sys.modules.pop("dashboard.wsgi", None)
    wsgi = importlib.import_module("dashboard.wsgi")

    response = wsgi.server.test_client().get("/", headers={"Accept-Encoding": "gzip"})
    assert response.status_code == 200
    assert response.headers["Content-Encoding"] == "gzip"


def test_default_root_says_what_is_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DASHBOARD_DATA", raising=False)
    monkeypatch.chdir(tmp_path)
    with pytest.raises(FileNotFoundError, match="DASHBOARD_DATA"):
        default_root()
