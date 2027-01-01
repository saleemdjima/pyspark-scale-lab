"""Figures as plain functions of frames; one measure per y-axis, never a second scale on the same one."""

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from dashboard.data import PSI_ALERT
from dashboard.theme import Theme, axis_style, layout

MODEL_NAMES = {"lightgbm": "LightGBM", "har": "HAR"}


def shade_weekends(fig: go.Figure, theme: Theme, start: pd.Timestamp, end: pd.Timestamp, daily: bool) -> None:
    """Saturday and Sunday as faint full-height bands, set in one call (add_vrect per band is slow).

    Daily points sit at midnight, so their bands start half a day early to be centered on them.
    """
    offset = pd.Timedelta(hours=12) if daily else pd.Timedelta(0)
    shapes = [
        {
            "type": "rect",
            "xref": "x",
            "yref": "paper",
            "x0": sat - offset,
            "x1": sat + pd.Timedelta(days=2) - offset,
            "y0": 0,
            "y1": 1,
            "fillcolor": theme.shade,
            "line": {"width": 0},
            "layer": "below",
        }
        for sat in pd.date_range(start.normalize(), end, freq="W-SAT")
    ]
    fig.update_layout(shapes=shapes)


def market(theme: Theme, bars: pd.DataFrame, rv: pd.Series, base: str) -> go.Figure:
    """Price, aggressive volume and realized volatility on one shared time axis: zoom and hover move together."""
    fig = make_subplots(
        rows=3,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        row_heights=[0.5, 0.25, 0.25],
        subplot_titles=("Price, USDT", f"Aggressive buys and sells, {base}", "Realized volatility"),
    )
    fig.update_layout(layout(theme, height=640))
    fig.add_candlestick(
        x=bars.index,
        open=bars["open"],
        high=bars["high"],
        low=bars["low"],
        close=bars["close"],
        name="Price",
        increasing={"line": {"color": theme.up, "width": 1}, "fillcolor": theme.up},
        decreasing={"line": {"color": theme.down, "width": 1}, "fillcolor": theme.down},
        row=1,
        col=1,
    )
    fig.add_scatter(
        x=bars.index,
        y=bars["vwap"],
        name="VWAP",
        mode="lines",
        line={"color": theme.ink_secondary, "width": 1.5},
        hovertemplate="%{y:,.2f}",
        row=1,
        col=1,
    )
    for column, name, color in [("buy_volume", "Buys", theme.up), ("sell_volume", "Sells", theme.down)]:
        fig.add_bar(
            x=bars.index,
            y=bars[column],
            name=name,
            marker={"color": color, "line": {"width": 0}},
            hovertemplate="%{y:,.2f}",
            row=2,
            col=1,
        )
    fig.add_scatter(
        x=rv.index,
        y=rv,
        name="Volatility",
        mode="lines",
        line={"color": theme.series[0], "width": 2},
        hovertemplate="%{y:.2%}",
        showlegend=False,
        row=3,
        col=1,
    )
    fig.update_layout(
        barmode="stack",
        bargap=0.1,
        margin={"t": 24, "b": 48},
        legend={"x": 0, "y": -0.06, "yanchor": "top", "traceorder": "normal"},
    )
    # Subplots add xaxis2, yaxis2...: the layout only styled the first pair.
    fig.update_xaxes(axis_style(theme), rangeslider_visible=False, matches="x")
    fig.update_yaxes(axis_style(theme))
    fig.update_yaxes(tickformat=",.0f", row=1, col=1)
    fig.update_yaxes(tickformat="~s", row=2, col=1)
    fig.update_yaxes(tickformat=".1%", rangemode="tozero", row=3, col=1)
    fig.update_annotations(font={"color": theme.ink_secondary, "size": 12}, x=0, xanchor="left")
    return fig


def forecast(theme: Theme, day: pd.DataFrame) -> go.Figure:
    fig = go.Figure(layout=layout(theme, height=380))
    lines = [
        ("rv_next_5m", "Realized", theme.ink, 1.5, True),
        ("lightgbm", "LightGBM", theme.series[0], 2.0, True),
        ("har", "HAR", theme.series[1], 2.0, True),
        ("rv_5m", "Persistence", theme.series[2], 2.0, "legendonly"),
    ]
    for column, name, color, width, visible in lines:
        fig.add_scatter(
            x=day.index,
            y=day[column],
            name=name,
            mode="lines",
            line={"color": color, "width": width},
            visible=visible,
            hovertemplate="%{y:.3%}",
        )
    fig.update_yaxes(tickformat=".2%", rangemode="tozero")
    return fig


def daily_skill(theme: Theme, daily: pd.DataFrame) -> go.Figure:
    fig = go.Figure(layout=layout(theme, height=320))
    for i, (model, name) in enumerate(MODEL_NAMES.items()):
        rows = daily[daily["model"] == model].sort_values("day")
        color = theme.series[i]
        fig.add_scatter(
            x=pd.to_datetime(rows["day"]),
            y=rows["median_skill"],
            name=name,
            mode="lines+markers",
            line={"color": color, "width": 2},
            marker={"size": 8, "color": color, "line": {"color": theme.surface, "width": 2}},
            hovertemplate="%{y:.1%}",
        )
    days = pd.to_datetime(daily["day"])
    shade_weekends(fig, theme, days.min(), days.max(), daily=True)
    fig.update_xaxes(range=[days.min() - pd.Timedelta(hours=18), days.max() + pd.Timedelta(hours=18)])
    fig.add_hline(y=0, line={"color": theme.axis, "width": 1})
    fig.update_yaxes(tickformat=".0%", rangemode="tozero")
    fig.update_xaxes(tickformat="%b %d")
    return fig


def day_labels(days: pd.Series) -> list[str]:
    """'Sat<br>13', weekends in bold: the weekend pattern is what the drift chart shows."""
    labels = []
    for d in pd.to_datetime(days):
        text = d.strftime("%a<br>%d")
        labels.append(f"<b>{text}</b>" if d.day_of_week >= 5 else text)
    return labels


def feature_order(drift: pd.DataFrame) -> list[str]:
    """Most alerts first, then highest PSI."""
    stats = drift.assign(alert=drift["psi"] > PSI_ALERT).groupby("feature").agg(a=("alert", "sum"), p=("psi", "max"))
    return list(stats.sort_values(["a", "p"], ascending=False).index)


def drift_heatmap(theme: Theme, drift: pd.DataFrame) -> go.Figure:
    order = feature_order(drift)
    grid = drift.pivot(index="feature", columns="day", values="psi").loc[order[::-1]]
    labels = day_labels(pd.Series(grid.columns))
    steps = len(theme.ramp) - 1
    fig = go.Figure(layout=layout(theme, height=440))
    fig.add_heatmap(
        z=grid.to_numpy(),
        x=labels,
        y=list(grid.index),
        colorscale=[[i / steps, c] for i, c in enumerate(theme.ramp)],
        zmin=0,
        colorbar={
            "title": {"text": "PSI", "font": {"color": theme.ink_secondary}},
            "tickfont": {"color": theme.ink_secondary},
            "thickness": 12,
        },
        xgap=2,
        ygap=2,
        customdata=[[str(d) for d in grid.columns]] * len(grid),
        hovertemplate="%{y}<br>%{customdata}: PSI %{z:.3f}<extra></extra>",
    )
    label_of = dict(zip(grid.columns, labels, strict=True))
    alerts = drift[drift["psi"] > PSI_ALERT]
    x, y = [label_of[d] for d in alerts["day"]], list(alerts["feature"])
    # A surface-colored ring under the outline keeps it visible on pale and dark cells alike.
    for color, size, width, show in [(theme.surface, 15, 4, False), (theme.warning, 13, 2, True)]:
        fig.add_scatter(
            x=x,
            y=y,
            mode="markers",
            name=f"PSI above {PSI_ALERT} (alert)",
            showlegend=show,
            marker={"symbol": "square-open", "size": size, "color": color, "line": {"width": width}},
            hoverinfo="skip",
        )
    fig.update_layout(hovermode="closest", showlegend=True)
    fig.update_xaxes(showgrid=False, tickangle=0, tickfont={"size": 10})
    fig.update_yaxes(showgrid=False)
    return fig


def drift_days(theme: Theme, drift: pd.DataFrame) -> go.Figure:
    counts = drift.assign(alert=drift["psi"] > PSI_ALERT).groupby("feature")["alert"].sum()
    counts = counts.reindex(feature_order(drift)[::-1])
    fig = go.Figure(layout=layout(theme, height=340))
    fig.add_bar(
        x=counts.to_numpy(),
        y=list(counts.index),
        orientation="h",
        marker={"color": theme.series[0], "line": {"width": 0}},
        text=counts.to_numpy(),
        textposition="outside",
        textfont={"color": theme.ink},
        cliponaxis=False,
        hovertemplate="%{y}: %{x} days<extra></extra>",
    )
    fig.update_layout(showlegend=False, hovermode="closest", bargap=0.3, margin={"t": 8, "r": 32})
    fig.update_xaxes(title_text="days with an alert", dtick=2)
    return fig
