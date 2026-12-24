"""Colours and Plotly styling shared by every chart.

Colour rules (so charts stay readable, including for colour-blind viewers):
  * Each airport / airline keeps the SAME colour everywhere, whatever the filters –
    colour follows the entity, never its rank.
  * Categorical slots come in a fixed order that was checked for colour-blind separation
    in both light and dark mode; dark mode uses its own, re-stepped values.
  * Magnitudes (heatmaps) use one hue going light -> dark, never a rainbow.
  * Every chart has a data table next to it, because a few light-mode colours have low
    contrast against the white background.
"""

from __future__ import annotations

import plotly.graph_objects as go
import streamlit as st

from extract.config import AIRPORTS

CATEGORICAL = {
    "light": ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6",
              "#e34948"],
    "dark": ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#0ca30c", "#9085e9",
             "#e66767"],
}
NEUTRAL = {"light": "#a3a29c", "dark": "#6f6e69"}  # "Other" buckets
SEQUENTIAL_BLUE = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]

# Fixed slot per airport (order of extract.config.AIRPORTS: Delhi first ... Kochi last).
AIRPORT_SLOT = {icao: i for i, icao in enumerate(AIRPORTS)}
# Fixed slot per airline: the largest carriers get their own colour, everyone else is grey.
AIRLINE_SLOT = {"IGO": 0, "AIC": 1, "AXB": 2, "AKJ": 3, "UAE": 4, "ETD": 5}
OTHER_AIRLINES = "Other airlines"


def theme() -> str:
    try:
        return "dark" if st.context.theme.type == "dark" else "light"
    except AttributeError:  # older Streamlit / tests
        return "light"


def airport_colors(labels: dict[str, str]) -> dict[str, str]:
    """{display label: colour} for airports, given {icao: display label}."""
    pal = CATEGORICAL[theme()]
    return {label: pal[AIRPORT_SLOT[icao]] for icao, label in labels.items()}


def airline_color(key: str) -> str:
    slot = AIRLINE_SLOT.get(key)
    return CATEGORICAL[theme()][slot] if slot is not None else NEUTRAL[theme()]


def series_color(slot: int) -> str:
    return CATEGORICAL[theme()][slot]


def surface() -> str:
    """Page background, used to draw 2px gaps between touching bar segments."""
    return "#ffffff" if theme() == "light" else "#0e1117"


def sequential_scale() -> list[str]:
    # On a dark background "near zero" should recede into the background, so flip the ramp.
    return SEQUENTIAL_BLUE if theme() == "light" else SEQUENTIAL_BLUE[::-1]


def style(fig: go.Figure, height: int = 380, legend: bool = True) -> go.Figure:
    """Thin marks, recessive grid, legend on top, room for hover labels."""
    fig.update_layout(
        height=height,
        margin={"l": 8, "r": 8, "t": 56 if legend else 12, "b": 8},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.04, "x": 0, "title": None},
        showlegend=legend,
        hoverlabel={"namelength": -1},
        bargap=0.25,
        barcornerradius=4,
    )
    fig.update_xaxes(showgrid=False, title=None)
    fig.update_yaxes(gridwidth=1, zeroline=False, title=None)
    fig.update_traces(selector={"type": "scatter"}, line={"width": 2}, marker={"size": 8})
    return fig


def show(fig: go.Figure) -> None:
    st.plotly_chart(fig, width="stretch", theme="streamlit",
                    config={"displayModeBar": False})
