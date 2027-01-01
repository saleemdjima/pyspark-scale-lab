"""Colors and Plotly layout, light and dark."""

from dataclasses import dataclass
from typing import Any

import plotly.graph_objects as go

FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'


@dataclass(frozen=True)
class Theme:
    name: str
    surface: str
    page: str
    ink: str
    ink_secondary: str
    grid: str
    axis: str
    up: str
    down: str
    series: tuple[str, str, str]
    ramp: tuple[str, ...]
    warning: str
    shade: str


LIGHT = Theme(
    name="light",
    surface="#ffffff",
    page="#f5f5f5",
    ink="#191919",
    ink_secondary="#666666",
    grid="#e7e7e7",
    axis="#c2c2c2",
    up="#257de0",
    down="#ec4647",
    series=("#257de0", "#f47230", "#00b894"),
    ramp=("#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"),
    warning="#a66f00",
    shade="rgba(0, 0, 0, 0.04)",
)

# Same hues stepped for the dark surface; the ramp is reversed so low values still recede.
DARK = Theme(
    name="dark",
    surface="#191919",
    page="#0b0b0b",
    ink="#efefef",
    ink_secondary="#9c9c9c",
    grid="#303030",
    axis="#474747",
    up="#338ced",
    down="#eb6263",
    series=("#338ced", "#e76624", "#00a888"),
    ramp=("#0e3d7e", "#1757ac", "#2370cd", "#338ced", "#6aabf1", "#9dc8f7", "#cce3fd"),
    warning="#fbb315",
    shade="rgba(255, 255, 255, 0.05)",
)

THEMES = {t.name: t for t in (LIGHT, DARK)}
GRAPH_CONFIG: Any = {
    "displaylogo": False,
    "responsive": True,
    "modeBarButtonsToRemove": ["select2d", "lasso2d", "autoScale2d", "toImage"],
}


def axis_style(theme: Theme) -> dict[str, Any]:
    return {
        "gridcolor": theme.grid,
        "linecolor": theme.axis,
        "zerolinecolor": theme.grid,
        "tickfont": {"color": theme.ink_secondary},
        "title": {"font": {"color": theme.ink_secondary}},
        "showline": True,
        "automargin": True,
    }


def layout(theme: Theme, height: int = 320) -> go.Layout:
    """No Plotly title: the card header names the chart, so it wraps on small screens."""
    axis = axis_style(theme)
    return go.Layout(
        height=height,
        margin={"l": 8, "r": 8, "t": 32, "b": 8},
        paper_bgcolor=theme.surface,
        plot_bgcolor=theme.surface,
        font={"family": FONT, "color": theme.ink, "size": 12},
        xaxis=axis,
        yaxis=axis,
        legend={
            "orientation": "h",
            "y": 1.0,
            "x": 0,
            "xanchor": "left",
            "yanchor": "bottom",
            "font": {"color": theme.ink_secondary},
        },
        hoverlabel={"bgcolor": theme.surface, "bordercolor": theme.axis, "font": {"color": theme.ink, "family": FONT}},
        hovermode="x unified",
    )
