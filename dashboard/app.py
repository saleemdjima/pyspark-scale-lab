"""Public dashboard: market bars, the volatility forecast against HAR, and feature drift."""

import os
from pathlib import Path
from typing import Any

import dash_ag_grid as dag
import pandas as pd
from dash import Dash, Input, Output, dcc, html

from dashboard import figures
from dashboard.data import Extract, daily_bars, drift_headline, load, model_headline, one_day, skill_summary
from dashboard.theme import GRAPH_CONFIG, LIGHT, THEMES

REPO = "https://github.com/saleemdjima/pyspark-scale-lab"
DATA_SOURCE = "https://data.binance.vision"

MODEL_TERMS = [
    ("Persistence", "the baseline: the next 5 minutes will be as volatile as the last 5."),
    (
        "Skill",
        "1 − MAE of the model / MAE of persistence, per symbol and day; the median over the 20 symbols. "
        "Above 0, the model beats persistence.",
    ),
    ("QLIKE", "a loss that punishes under-forecasting volatility more than over-forecasting it. Lower is better."),
    ("HAR", "linear regression on the realized volatility of the last 5, 15 and 60 minutes: the standard benchmark."),
]
FEATURE_TERMS = [
    ("rv_5m, rv_15m, rv_60m", "realized volatility of the last 5, 15 and 60 minutes"),
    ("ret_1m, abs_ret_1m", "return of the last minute, and its absolute value"),
    ("range_5m", "high minus low over 5 minutes, relative to the price"),
    ("trades_per_min_5m, avg_trade_size_5m", "trading activity over 5 minutes"),
    ("imbalance_5m", "aggressive buys minus sells, over their sum"),
    ("volume_ratio_5m_60m", "volume of the last 5 minutes against the last hour"),
    ("PSI", "population stability index: how far a day's distribution is from training. Alert above 0.2."),
]


def default_root() -> Path:
    """DASHBOARD_DATA, or the latest extract under data/dashboard."""
    if path := os.environ.get("DASHBOARD_DATA"):
        return Path(path)
    extracts = sorted(Path("data/dashboard").glob("dash_*"))
    if not extracts:
        raise FileNotFoundError("no extract: set DASHBOARD_DATA or download one under data/dashboard/")
    return extracts[-1]


def number(fmt: str) -> dict[str, str]:
    return {"function": f"params.value == null ? '' : d3.format('{fmt}')(params.value)"}


def table(table_id: str, columns: list[dict[str, Any]], data: list[dict[Any, Any]] | None = None) -> html.Div:
    return html.Div(
        className="table",
        children=[
            html.Div(
                className="table-head",
                children=[html.H3("Table view"), html.Button("Download CSV", id=f"{table_id}-csv", className="button")],
            ),
            dag.AgGrid(
                id=table_id,
                columnDefs=columns,
                rowData=data or [],
                defaultColDef={"sortable": True, "resizable": True, "minWidth": 110, "flex": 1},
                dashGridOptions={"pagination": True, "paginationPageSize": 10, "domLayout": "autoHeight"},
                csvExportParams={"fileName": f"{table_id}.csv"},
            ),
        ],
    )


def card(title: str, children: list[Any], subtitle: Any = None, title_id: str | None = None) -> html.Section:
    head: list[Any] = [html.H2(title, id=title_id) if title_id else html.H2(title)]
    if subtitle:
        head.append(html.P(subtitle, className="subtitle"))
    return html.Section(className="card", children=[*head, *children])


def graph(graph_id: str, min_width: int = 0) -> Any:
    """min_width makes a dense chart scroll sideways on a phone instead of shrinking."""
    style = {"minWidth": f"{min_width}px"} if min_width else {}
    loading = dcc.Loading(dcc.Graph(id=graph_id, config=GRAPH_CONFIG, style=style), type="dot", delay_show=300)
    return html.Div(loading, className="scroll-x") if min_width else loading


def field(label: str, control: Any, field_id: str | None = None) -> html.Div:
    return html.Div([html.Label(label, className="field-label"), control], className="field", id=field_id or "")


def glossary(summary: str, terms: list[tuple[str, str]]) -> html.Details:
    items = [html.Div([html.Dt(term), html.Dd(text)]) for term, text in terms]
    return html.Details([html.Summary(summary), html.Dl(items)], className="glossary")


def tile(label: str, value: str, note: str) -> html.Div:
    return html.Div(
        [
            html.Div(label, className="tile-label"),
            html.Div(value, className="tile-value"),
            html.Div(note, className="tile-note"),
        ],
        className="tile",
    )


def model_tiles(daily: pd.DataFrame) -> html.Div:
    stats: Any = skill_summary(daily).to_dict("index")
    head = model_headline(daily)
    tiles = [
        tile(
            f"{name}, mean daily skill",
            f"{stats[model]['mean_skill']:.1%}",
            f"worst day {stats[model]['worst_day']:.1%} · mean QLIKE {stats[model]['qlike']:.3f}",
        )
        for model, name in figures.MODEL_NAMES.items()
    ]
    tiles.append(
        tile(
            "Days LightGBM beats HAR",
            f"{head['skill_days']} / {head['days']}",
            f"on skill; {head['qlike_days']} / {head['days']} on QLIKE",
        )
    )
    return html.Div(tiles, className="tiles")


def market_columns(daily: bool) -> list[dict[str, Any]]:
    price, volume = number(",.2f"), number(",.3~f")
    return [
        {"field": "time", "headerName": "Day (UTC)" if daily else "Hour (UTC)", "pinned": "left"},
        {"field": "open", "headerName": "Open", "valueFormatter": price},
        {"field": "high", "headerName": "High", "valueFormatter": price},
        {"field": "low", "headerName": "Low", "valueFormatter": price},
        {"field": "close", "headerName": "Close", "valueFormatter": price},
        {"field": "buy_volume", "headerName": "Aggressive buys", "valueFormatter": volume},
        {"field": "sell_volume", "headerName": "Aggressive sells", "valueFormatter": volume},
        {
            "field": "rv",
            "headerName": "Realized volatility, 1 day" if daily else "Realized volatility, 1 hour",
            "valueFormatter": number(".2%"),
        },
    ]


def market_rows(bars: pd.DataFrame, rv: pd.Series, freq: str) -> list[dict[Any, Any]]:
    """Bars rolled up to the table's grain; rv is already at that grain."""
    rolled = bars.resample(freq).agg(
        {"open": "first", "high": "max", "low": "min", "close": "last", "buy_volume": "sum", "sell_volume": "sum"}
    )
    rolled["rv"] = rv.reindex(rolled.index)
    rolled = rolled.reset_index(names="time")
    rolled["time"] = rolled["time"].dt.strftime("%Y-%m-%d" if freq == "1D" else "%Y-%m-%d %H:%M")
    return rolled.to_dict("records")


SKILL_COLUMNS: list[dict[str, Any]] = [
    {"field": "day", "headerName": "Day", "pinned": "left"},
    {"field": "model", "headerName": "Model"},
    {"field": "median_skill", "headerName": "Median skill", "valueFormatter": number(".1%")},
    {"field": "symbols_beating", "headerName": "Symbols beating persistence"},
    {"field": "qlike", "headerName": "QLIKE", "valueFormatter": number(".3f")},
    {"field": "n_rows", "headerName": "Forecasts", "valueFormatter": number(",")},
]


def create_app(extract: Extract) -> Dash:
    # gzip: plotly.min.js alone is 4.7 MB, near the 6 MB limit of a Lambda response.
    app = Dash(__name__, title="Crypto volatility lab", compress=True)
    symbols, days = extract.symbols, extract.days
    m = extract.manifest
    mh, dh = model_headline(extract.daily), drift_headline(extract.drift, extract.daily)
    period = f"{pd.Timestamp(m['start']):%B %-d} to {pd.Timestamp(m['end']):%B %-d, %Y}"
    skill_rows = extract.daily.astype({"day": str}).replace({"model": figures.MODEL_NAMES}).to_dict("records")
    day_options = [{"label": pd.Timestamp(d).strftime("%a %b %d"), "value": d} for d in days]

    def symbol_picker(picker_id: str) -> html.Div:
        return field("Symbol", dcc.Dropdown(symbols, "BTCUSDT", id=picker_id, clearable=False, className="picker"))

    def day_picker(picker_id: str, field_id: str | None = None) -> html.Div:
        picker = dcc.Dropdown(day_options, days[0], id=picker_id, clearable=False, className="picker")
        return field("Day (UTC)", picker, field_id)

    market_tab = [
        html.Div(
            className="filters",
            children=[
                symbol_picker("market-symbol"),
                field(
                    "Period",
                    dcc.RadioItems(
                        [{"label": "2025, by day", "value": "day"}, {"label": "One day, by minute", "value": "minute"}],
                        "day",
                        id="market-resolution",
                        inline=True,
                        className="segmented",
                    ),
                ),
                day_picker("market-day", "market-day-field"),
            ],
        ),
        card(
            "",
            [graph("market"), table("market-table", market_columns(True))],
            subtitle="Aggressive buys and sells: volume where the buyer, or the seller, was the taker "
            "(hit a resting order). "
            "Volatility: root of summed squared 1-minute returns, over the day or over the last 5 minutes.",
            title_id="market-title",
        ),
    ]

    model_tab = [
        html.P(
            f"LightGBM beats HAR, the standard benchmark, on all {mh['days']} days of {period} "
            f"(smallest lead {mh['smallest_lead']:.1%} of skill)"
            + (", and both beat persistence on every day." if mh["both_positive"] else ".")
            if mh["skill_days"] == mh["days"]
            else f"LightGBM beats HAR on {mh['skill_days']} of {mh['days']} days of {period}.",
            className="headline",
        ),
        model_tiles(extract.daily),
        glossary("What these terms mean", MODEL_TERMS),
        card(
            "Daily median skill against persistence",
            [
                graph("skill"),
                table("skill-table", SKILL_COLUMNS, skill_rows),
            ],
            subtitle="Above 0, the model beats persistence. Weekends shaded.",
        ),
        html.Div(
            className="filters",
            children=[
                symbol_picker("model-symbol"),
                day_picker("model-day"),
                field(
                    "Smoothing",
                    dcc.RadioItems(
                        [{"label": "None", "value": 1}, {"label": "15 minutes", "value": 15}],
                        1,
                        id="model-smoothing",
                        inline=True,
                        className="segmented",
                    ),
                ),
            ],
        ),
        card(
            "",
            [graph("forecast")],
            subtitle="Each point: what the models forecast at that minute for the next 5, against what happened. "
            "Persistence is hidden; click its legend entry to show it.",
            title_id="forecast-title",
        ),
    ]

    drift_tab = [
        html.P(
            f"{dh['alert_days']} of {dh['days']} days raise a PSI alert, including {dh['weekend_alert_days']} of the "
            f"{dh['weekend_days']} weekend days: calm trading fills the low bins of a reference that mixes all of "
            f"2025. The model does not suffer: LightGBM's skill averages {dh['skill_alert']:.1%} on "
            f"alert days and {dh['skill_other']:.1%} on the others. Retraining is triggered by the skill, not by PSI.",
            className="headline",
        ),
        glossary("What the features and PSI mean", FEATURE_TERMS),
        card(
            "PSI per feature and day",
            [graph("drift-heatmap", min_width=900)],
            subtitle="Against the training distribution. Weekends in bold; outlined cells are alerts.",
        ),
        card(
            "Days with an alert, per feature",
            [
                graph("drift-days"),
                table(
                    "drift-table",
                    [{"field": "day", "headerName": "Day", "pinned": "left"}]
                    + [
                        {"field": f, "headerName": f, "valueFormatter": number(".3f")}
                        for f in figures.feature_order(extract.drift)
                    ],
                    extract.drift.pivot(index="day", columns="feature", values="psi")
                    .reset_index()
                    .astype({"day": str})
                    .to_dict("records"),
                ),
            ],
        ),
    ]

    app.layout = html.Div(
        id="root",
        children=[
            dcc.Store(id="theme-sink"),
            html.Header(
                className="header",
                children=[
                    html.Div(
                        [
                            html.H1("Crypto market and 5-minute volatility forecast"),
                            html.P(
                                "One year of trades from 20 Binance spot pairs, aggregated with Spark on EMR "
                                "Serverless into Iceberg tables, and a LightGBM model forecasting the volatility "
                                f"of the next 5 minutes, scored on {period}.",
                                className="lede",
                            ),
                        ]
                    ),
                    dcc.RadioItems(
                        [{"label": "Light", "value": "light"}, {"label": "Dark", "value": "dark"}],
                        "light",
                        id="theme",
                        inline=True,
                        className="segmented",
                        persistence=True,
                        persistence_type="local",
                    ),
                ],
            ),
            dcc.Tabs(
                className="tabs",
                mobile_breakpoint=0,
                children=[
                    dcc.Tab(label="Market", children=market_tab),
                    dcc.Tab(label="Model", children=model_tab),
                    dcc.Tab(label="Drift", children=drift_tab),
                ],
            ),
            html.Footer(
                [
                    html.A("Source code and method", href=REPO),
                    " · Data: ",
                    html.A("Binance public data", href=DATA_SOURCE),
                    f" · Model v{m['model_version']} · Extract {m['extract_id']} · All times UTC",
                ]
            ),
        ],
    )

    # On <html>, so dropdown menus rendered outside #root follow the theme too.
    app.clientside_callback(  # type: ignore[no-untyped-call]
        """function (theme) {
            const root = document.documentElement;
            root.dataset.theme = theme;
            root.setAttribute("data-ag-theme-mode", theme);
            return theme;
        }""",
        Output("theme-sink", "data"),
        Input("theme", "value"),
    )

    for table_id in ("market-table", "skill-table", "drift-table"):
        app.clientside_callback(  # type: ignore[no-untyped-call]
            "function (n) { return n > 0; }",
            Output(table_id, "exportDataAsCsv"),
            Input(f"{table_id}-csv", "n_clicks"),
            prevent_initial_call=True,
        )

    @app.callback(
        Output("market", "figure"),
        Output("market-title", "children"),
        Output("market-table", "rowData"),
        Output("market-table", "columnDefs"),
        Output("market-day-field", "style"),
        Input("market-symbol", "value"),
        Input("market-resolution", "value"),
        Input("market-day", "value"),
        Input("theme", "value"),
    )
    def market(symbol: str, resolution: str, day: str, name: str) -> tuple[Any, ...]:
        theme = THEMES.get(name, LIGHT)
        symbol = symbol if symbol in extract.hours else symbols[0]
        by_minute = resolution == "minute" and day in days
        if by_minute:
            bars = one_day(extract.minutes[symbol], day)
            rv = one_day(extract.forecasts[symbol], day)["rv_5m"]
            rv_table = one_day(extract.hours[symbol], day)["rv_1h"]
            title, freq = f"{symbol} on {pd.Timestamp(day):%a %b %d, %Y}, by minute", "1h"
        else:
            bars = daily_bars(extract.hours[symbol])
            rv = rv_table = bars["rv_1d"]
            title, freq = f"{symbol} in 2025, by day", "1D"
        base = symbol.removesuffix("USDT")
        return (
            figures.market(theme, bars, rv, base),
            title,
            market_rows(bars, rv_table, freq),
            market_columns(not by_minute),
            {} if resolution == "minute" else {"display": "none"},
        )

    @app.callback(
        Output("forecast", "figure"),
        Output("forecast-title", "children"),
        Output("skill", "figure"),
        Input("model-symbol", "value"),
        Input("model-day", "value"),
        Input("model-smoothing", "value"),
        Input("theme", "value"),
    )
    def model(symbol: str, day: str, smoothing: int, name: str) -> tuple[Any, ...]:
        theme = THEMES.get(name, LIGHT)
        symbol = symbol if symbol in extract.forecasts else symbols[0]
        day = day if day in days else days[0]
        frame = one_day(extract.forecasts[symbol], day)
        if smoothing == 15:
            frame = frame.rolling("15min").mean()
        suffix = ", 15-minute average" if smoothing == 15 else ""
        return (
            figures.forecast(theme, frame),
            f"Next 5 minutes, realized against forecast: {symbol} on {pd.Timestamp(day):%a %b %d}{suffix}",
            figures.daily_skill(theme, extract.daily),
        )

    @app.callback(Output("drift-heatmap", "figure"), Output("drift-days", "figure"), Input("theme", "value"))
    def drift(name: str) -> tuple[Any, ...]:
        theme = THEMES.get(name, LIGHT)
        return figures.drift_heatmap(theme, extract.drift), figures.drift_days(theme, extract.drift)

    return app


if __name__ == "__main__":
    # Local development only; in the container gunicorn serves dashboard.wsgi.
    create_app(load(default_root())).run(host="127.0.0.1", port=int(os.environ.get("PORT", "8050")))
