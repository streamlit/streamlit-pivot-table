# Copyright 2025 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Streamlit Pivot Table -- BI-focused pivot table component for Streamlit."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import logging
import re
import warnings
from collections import OrderedDict
from datetime import date, datetime
import math
from math import prod
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast

import pandas as pd

_logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Callable

try:
    import streamlit as st
    from streamlit.dataframe_util import convert_anything_to_pandas_df
except ImportError as e:
    raise ImportError(
        "streamlit_pivot requires Streamlit >= 1.51. "
        "Install it with: pip install 'streamlit>=1.51'"
    ) from e


# ---------------------------------------------------------------------------
# Config schema v1
# ---------------------------------------------------------------------------

CONFIG_SCHEMA_VERSION = 1


class SortConfig(TypedDict, total=False):
    """Sort configuration for a pivot axis (rows or columns).

    When ``by="key"`` (default), rows/columns are sorted alphabetically by
    their dimension labels.  When ``by="value"``, they are sorted by an
    aggregated measure (optionally restricted to a specific column via
    ``col_key`` for row sorting).
    """

    by: str  # "key" | "value"
    direction: str  # "asc" | "desc"
    value_field: str  # required when by="value"
    col_key: list[str]  # for row sort: sort within this specific column
    dimension: str  # optional: scope sort to this dimension level and below


class TopNFilter(TypedDict):
    """Required fields for a Top N / Bottom N row or column filter.

    Use ``TopNFilterFull`` in the public API to allow the optional ``axis`` key.
    """

    field: str  # dimension field whose members are ranked and trimmed
    n: int  # keep top/bottom N members per parent group
    by: str  # value (measure) field used to rank members
    direction: str  # "top" | "bottom"


class TopNFilterFull(TopNFilter, total=False):
    """``TopNFilter`` with the optional ``axis`` field."""

    axis: str  # "rows" | "columns" (default "rows")


class ValueFilter(TypedDict):
    """Required fields for a value-predicate filter on dimension members.

    Use ``ValueFilterFull`` in the public API to allow optional keys.
    """

    field: str  # dimension field whose members are suppressed when predicate fails
    by: str  # measure field evaluated against the predicate (at grand-total column)
    operator: str  # "gt" | "gte" | "lt" | "lte" | "eq" | "neq" | "between"
    value: float


class ValueFilterFull(ValueFilter, total=False):
    """``ValueFilter`` with optional ``value2`` (for "between") and ``axis``."""

    value2: float  # upper bound for "between"
    axis: str  # "rows" | "columns" (default "rows")


class MemberGroup(TypedDict):
    """A named bucket that folds specific dimension members into a single label.

    ``members`` stores the **resolved-string** form of each member — the same
    canonical string produced by ``_resolve_dim_value_series`` for that field
    (e.g. ``"2024-01-01"`` for a date-grain dim, ``"(null)"`` for null-handled
    values, ``"2024"`` for an integer Year column).

    Members not found in the DataFrame are silently ignored so the API stays
    robust when data changes between runs.  Set the module-level log level to
    DEBUG (``logging.getLogger("streamlit_pivot").setLevel(logging.DEBUG)``) to
    surface unmatched members during development.
    """

    field: str  # dimension field, e.g. "Region"
    name: str  # bucket display name, e.g. "East Coast"
    members: list[str]  # resolved-string member keys, e.g. ["Northeast", "Southeast"]


class RegionStyle(TypedDict, total=False):
    """Style properties for a single visual region of the pivot table.

    All fields are optional; absent fields inherit from the table-wide cascade.
    """

    background_color: str
    text_color: str
    font_weight: str  # "normal" | "bold"
    vertical_align: str  # "top" | "middle" | "bottom"


class PivotStyle(TypedDict, total=False):
    """Region-based visual styling for the pivot table.

    API naming note — ``row_total`` vs ``column_total``:

    - ``row_total`` = grand total *of* each row → rendered in the rightmost
      column (``.totalsCol`` CSS class).
    - ``column_total`` = grand total *of* each column → rendered in the bottom
      row (``.totalsRow`` CSS class).

    Precedence stack (highest to lowest):
      conditional_formatting > data_cell_by_measure > region overrides
      > table-wide cascade > Streamlit theme (``--st-*`` vars).
    """

    # Table-wide controls
    density: str  # "compact" | "default" | "comfortable"
    font_size: str  # e.g. "13px", "0.875rem"
    background_color: str  # cascades to all regions
    text_color: str  # cascades to all regions
    stripe_color: str | None  # row banding; None = disable
    row_hover_color: str | None  # hover highlight; None = disable
    borders: str  # "all" | "outer" | "rows" | "columns" | "none"
    border_color: str  # overrides --pivot-border-color
    # Region overrides
    column_header: RegionStyle  # column label cells (incl. multi-level)
    row_header: RegionStyle  # row dimension cells ("the stub")
    data_cell: RegionStyle  # measure value cells (applies to all, non-total)
    row_total: RegionStyle  # grand total per row → .totalsCol cells
    column_total: RegionStyle  # grand total per column → .totalsRow cells
    subtotal: RegionStyle  # subtotal cells
    # Per-measure overrides for non-total data cells
    data_cell_by_measure: dict[str, RegionStyle]


# ---------------------------------------------------------------------------
# Built-in style presets (theme-aware — no raw hex)
# ---------------------------------------------------------------------------

#: Built-in presets available as preset-name strings in the ``style`` param.
#: All color values reference ``var(--st-*)`` tokens via ``color-mix`` so
#: presets automatically adapt to Streamlit light/dark themes and custom
#: ``[theme]`` configs.
PIVOT_STYLE_PRESETS: dict[str, PivotStyle] = {
    # No overrides; tracks Streamlit theme defaults. Passing "default" is
    # equivalent to style=None.
    "default": PivotStyle(),
    # Visible alternating-row banding using the secondary background color.
    "striped": PivotStyle(
        stripe_color="var(--st-secondary-background-color)",
    ),
    # Flat layout: no borders, no hover, no stripes. Good for static output.
    "minimal": PivotStyle(
        borders="none",
        row_hover_color=None,
        stripe_color=None,
    ),
    # Tight padding + reduced virtualized row height.
    "compact": PivotStyle(
        density="compact",
    ),
    # Generous padding — easier to scan on large monitors or in reports.
    "comfortable": PivotStyle(
        density="comfortable",
    ),
    # Power BI "Contrast"-style: emphasized header band, bold totals, stripe.
    "contrast": PivotStyle(
        column_header=RegionStyle(
            background_color="color-mix(in srgb, var(--st-text-color) 20%, var(--st-background-color))",
            font_weight="bold",
        ),
        row_header=RegionStyle(
            background_color="color-mix(in srgb, var(--st-text-color) 12%, var(--st-background-color))",
            font_weight="bold",
        ),
        row_total=RegionStyle(font_weight="bold"),
        column_total=RegionStyle(font_weight="bold"),
        stripe_color="color-mix(in srgb, var(--st-text-color) 6%, var(--st-background-color))",
    ),
}

_VALID_DENSITIES = frozenset(("compact", "default", "comfortable"))
_VALID_BORDERS = frozenset(("all", "outer", "rows", "columns", "none"))
_VALID_FONT_WEIGHTS = frozenset(("normal", "bold"))
_VALID_VERTICAL_ALIGNS = frozenset(("top", "middle", "bottom"))
_FONT_SIZE_RE = re.compile(
    r"^\d+(\.\d+)?(px|rem|em|%|pt)$"  # simple unit values: 13px, 0.875rem …
    r"|^(calc|clamp|min|max)\(.+\)$",  # CSS function calls: calc(1rem + 2px) …
    re.DOTALL,
)
_REGION_KEYS = frozenset(
    (
        "column_header",
        "row_header",
        "data_cell",
        "row_total",
        "column_total",
        "subtotal",
    )
)
_TABLE_WIDE_KEYS = frozenset(
    (
        "density",
        "font_size",
        "background_color",
        "text_color",
        "stripe_color",
        "row_hover_color",
        "borders",
        "border_color",
        "data_cell_by_measure",
    )
)
_ALL_PIVOT_STYLE_KEYS = _TABLE_WIDE_KEYS | _REGION_KEYS


def _validate_color(value: Any, context: str) -> None:
    """Permissive color validation: reject empty/whitespace; accept CSS strings."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{context}: color must be a non-empty string, got {value!r}")


def _validate_region_style(region: Any, context: str) -> None:
    """Validate a RegionStyle dict."""
    if not isinstance(region, dict):
        raise TypeError(f"{context} must be a dict, got {type(region).__name__}")
    for k, v in region.items():
        if k in ("background_color", "text_color"):
            _validate_color(v, f"{context}[{k!r}]")
        elif k == "font_weight":
            if v not in _VALID_FONT_WEIGHTS:
                raise ValueError(
                    f"{context}['font_weight'] must be one of "
                    f"{sorted(_VALID_FONT_WEIGHTS)}, got {v!r}"
                )
        elif k == "vertical_align":
            if v not in _VALID_VERTICAL_ALIGNS:
                raise ValueError(
                    f"{context}['vertical_align'] must be one of "
                    f"{sorted(_VALID_VERTICAL_ALIGNS)}, got {v!r}"
                )
        else:
            warn_key = f"region_key:{context}:{k}"
            if warn_key not in _warned_keys:
                _warned_keys.add(warn_key)
                warnings.warn(
                    f"{context}: unknown key {k!r} will be ignored",
                    stacklevel=5,
                )


def _merge_region_style(base: RegionStyle, override: RegionStyle) -> RegionStyle:
    """Shallow-merge two RegionStyle dicts; override wins on conflict."""
    merged = RegionStyle(**base)
    merged.update(override)  # type: ignore[arg-type]
    return merged


def _merge_pivot_styles(base: PivotStyle, override: PivotStyle) -> PivotStyle:
    """3-level merge: top-level shallow, region-level shallow, data_cell_by_measure field-level."""
    merged = PivotStyle(**base)
    for k, v in override.items():
        if k in _REGION_KEYS:
            existing = merged.get(k)  # type: ignore[literal-required]
            if existing is None:
                merged[k] = v  # type: ignore[literal-required]
            else:
                merged[k] = _merge_region_style(existing, v)  # type: ignore[literal-required]
        elif k == "data_cell_by_measure":
            existing_by_measure = merged.get("data_cell_by_measure") or {}
            incoming = v or {}
            result: dict[str, RegionStyle] = dict(existing_by_measure)
            for field, region in incoming.items():
                if field in result:
                    result[field] = _merge_region_style(result[field], region)
                else:
                    result[field] = region
            merged["data_cell_by_measure"] = result
        else:
            merged[k] = v  # type: ignore[literal-required]
    return merged


def _resolve_style(
    style: str | PivotStyle | list[str | PivotStyle] | None,
) -> PivotStyle | None:
    """Resolve the raw ``style`` argument to a validated PivotStyle dict.

    Handles preset lookup, list composition (3-level merge), and structural
    validation.  Returns None when style=None or an empty resolved dict.
    Data-cell-by-measure measure-name warnings are emitted separately in
    st_pivot_table after values are resolved.
    """
    if style is None:
        return None

    items: list[str | PivotStyle]
    if isinstance(style, (str, dict)):
        items = [style]
    elif isinstance(style, list):
        items = style
    else:
        raise TypeError(
            f"style must be str, dict, list, or None, got {type(style).__name__}"
        )

    resolved = PivotStyle()
    for item in items:
        if isinstance(item, str):
            if item not in PIVOT_STYLE_PRESETS:
                raise ValueError(
                    f"style: unknown preset {item!r}. "
                    f"Valid presets: {sorted(PIVOT_STYLE_PRESETS)}"
                )
            piece = PIVOT_STYLE_PRESETS[item]
        elif isinstance(item, dict):
            piece = item  # type: ignore[assignment]
        else:
            raise TypeError(
                f"style list items must be str or dict, got {type(item).__name__}"
            )
        resolved = _merge_pivot_styles(resolved, piece)

    # Validate the fully merged dict
    for k in list(resolved.keys()):
        if k not in _ALL_PIVOT_STYLE_KEYS:
            warn_key = f"pivot_style_top:{k}"
            if warn_key not in _warned_keys:
                _warned_keys.add(warn_key)
                warnings.warn(
                    f"style: unknown key {k!r} will be ignored",
                    stacklevel=4,
                )

    if "density" in resolved and resolved["density"] not in _VALID_DENSITIES:
        raise ValueError(
            f"style['density'] must be one of {sorted(_VALID_DENSITIES)}, "
            f"got {resolved['density']!r}"
        )
    if "borders" in resolved and resolved["borders"] not in _VALID_BORDERS:
        raise ValueError(
            f"style['borders'] must be one of {sorted(_VALID_BORDERS)}, "
            f"got {resolved['borders']!r}"
        )
    if "font_size" in resolved:
        fs = resolved["font_size"]
        if not isinstance(fs, str) or not _FONT_SIZE_RE.match(fs):
            raise ValueError(
                f"style['font_size'] must be a CSS size value "
                f"(e.g. '13px', '0.875rem', 'calc(1rem + 2px)'), "
                f"got {fs!r}"
            )
    for color_key in ("background_color", "text_color", "border_color"):
        if color_key in resolved:
            _validate_color(resolved[color_key], f"style['{color_key}']")  # type: ignore[literal-required]
    # stripe_color and row_hover_color may be None (disable sentinel) or a string
    for color_key in ("stripe_color", "row_hover_color"):
        val = resolved.get(color_key)  # type: ignore[literal-required]
        if val is not None:
            _validate_color(val, f"style['{color_key}']")
    for region_key in _REGION_KEYS:
        region = resolved.get(region_key)  # type: ignore[literal-required]
        if region is not None:
            _validate_region_style(region, f"style['{region_key}']")
    if "data_cell_by_measure" in resolved:
        dcbm = resolved["data_cell_by_measure"]
        if not isinstance(dcbm, dict):
            raise TypeError("style['data_cell_by_measure'] must be a dict")
        for field, region in dcbm.items():
            _validate_region_style(region, f"style['data_cell_by_measure'][{field!r}]")

    return resolved if resolved else None


class PivotConfig(TypedDict, total=False):
    """Versioned configuration schema for the pivot table (v1).

    Persisted via setStateValue("config", ...) and round-tripped through
    Python session state.  Every field has an explicit default so partial
    configs are safe.
    """

    version: int  # always 1 for this schema
    rows: list[str]
    columns: list[str]
    values: list[str]
    auto_date_hierarchy: bool
    date_grains: dict[str, str | None]
    synthetic_measures: list[dict[str, Any]]
    aggregation: dict[str, str]
    show_totals: bool
    show_row_totals: bool | list[str]
    show_column_totals: bool | list[str]
    empty_cell_value: str
    interactive: bool
    row_sort: list[SortConfig] | SortConfig
    col_sort: list[SortConfig] | SortConfig
    subtotal_position: str
    show_subtotals: bool | list[str]
    repeat_row_labels: bool
    row_layout: str
    collapsed_groups: list[str]
    collapsed_col_groups: list[str]
    collapsed_temporal_groups: dict[str, list[str]]
    collapsed_temporal_row_groups: dict[str, list[str]]
    sticky_headers: bool
    show_values_as: dict[str, str]
    conditional_formatting: list[dict[str, Any]]
    number_format: dict[str, str]
    dimension_format: dict[str, str]
    column_alignment: dict[str, str]
    field_labels: dict[str, str]
    field_help: dict[str, str]
    field_widths: dict[str, int | str]
    field_renderers: dict[str, dict[str, Any]]
    style: PivotStyle
    filters: dict[str, dict[str, list[Any]]]
    filter_fields: list[str]
    show_sections: bool
    top_n_filters: list[TopNFilterFull]
    value_filters: list[ValueFilterFull]
    values_axis: str
    member_groups: list[MemberGroup]
    hierarchies: dict[str, list[str]]


VALID_AGGREGATIONS = frozenset(
    (
        "sum",
        "avg",
        "count",
        "min",
        "max",
        "count_distinct",
        "median",
        "percentile_90",
        "first",
        "last",
    )
)
VALID_TOP_N_DIRECTIONS = frozenset(("top", "bottom"))
VALID_VALUE_FILTER_OPERATORS = frozenset(
    ("gt", "gte", "lt", "lte", "eq", "neq", "between")
)
VALID_FILTER_AXES = frozenset(("rows", "columns"))

VALID_SHOW_VALUES_AS = frozenset(
    (
        "raw",
        "pct_of_total",
        "pct_of_row",
        "pct_of_col",
        "diff_from_prev",
        "pct_diff_from_prev",
        "diff_from_prev_year",
        "pct_diff_from_prev_year",
        # 0.5.0 analytical modes (computed client-side, Python only validates the string)
        "running_total",
        "pct_running_total",
        "rank",
        "pct_of_parent",
        "index",
    )
)
PERIOD_COMPARISON_SHOW_VALUES_AS = frozenset(
    (
        "diff_from_prev",
        "pct_diff_from_prev",
        "diff_from_prev_year",
        "pct_diff_from_prev_year",
    )
)
VALID_DATE_GRAINS = frozenset(("year", "quarter", "month", "week", "day"))
_VALID_VALUES_AXIS = frozenset(("columns", "rows"))
VALID_ALIGNMENTS = frozenset(("left", "center", "right"))
VALID_COND_FMT_TYPES = frozenset(("color_scale", "data_bars", "threshold"))
VALID_NULL_MODES = frozenset(("exclude", "zero", "separate"))
_HYBRID_PANDAS_AGGFUNC: dict[str, str | None] = {
    "sum": "sum",
    "count": "count",
    "min": "min",
    "max": "max",
    "avg": None,
    "count_distinct": "nunique",
    "median": "median",
    "percentile_90": "percentile_90",
    "first": "first",
    "last": "last",
}

_SIDECAR_REQUIRED_AGGS = frozenset(
    ("avg", "count_distinct", "median", "percentile_90", "first", "last")
)

_FULLY_DECOMPOSABLE_AGGS = frozenset(("sum", "min", "max"))

_NUMERIC_COERCE_AGGS = frozenset(
    ("sum", "avg", "min", "max", "median", "percentile_90", "first", "last")
)


_warned_keys: set[str] = set()
_PYTHON_CONFIG_STATE_PREFIX = "__streamlit_pivot_python_config__:"
_DRILLDOWN_PAGE_SIZE = 500
_DEFAULT_AUTO_DATE_GRAIN = "month"
# Hard row ceiling for threshold_hybrid selection.  Any dataset at or above this
# size is always pre-aggregated server-side, regardless of cardinality.  This
# fixes the low-cardinality large-dataset bug where the compound AND condition
# in the legacy heuristic would fall back to client_only and ship ~100MB payloads.
_HARD_HYBRID_CEILING = 500_000
# Payload threshold (MB) for the second auto-selection check.  Uses shallow
# memory_usage (deep=False) so it is O(columns) even on string DataFrames.
_PAYLOAD_MB_THRESHOLD = 50
# Row-reduction check (fourth auto-selection check).  Client-side aggregation
# cost grows with the number of *rows* shipped, not with the pivot shape, so a
# large dataset that aggregates to a small pivot (e.g. 200k rows -> a few
# hundred hierarchy nodes) is still slow in the browser: every row is
# transferred, decoded and aggregated there.  Above _ROW_REDUCTION_MIN_ROWS
# rows, pre-aggregate whenever grouping shrinks the data at least
# _ROW_REDUCTION_RATIO-fold.
_ROW_REDUCTION_MIN_ROWS = 100_000
_ROW_REDUCTION_RATIO = 10
# Dictionary encoding of client_only payloads (see _dictionary_encode_strings):
# applied to frames of at least _DICT_ENCODE_MIN_ROWS rows, for string columns
# with at most _DICT_ENCODE_MAX_UNIQUE_RATIO distinct values per row.
_DICT_ENCODE_MIN_ROWS = 10_000
_DICT_ENCODE_MAX_UNIQUE_RATIO = 0.5


def _dictionary_encode_strings(df: Any) -> Any:
    """Send repetitive string columns as categoricals (Arrow dictionaries).

    In client_only mode every row is shipped to the browser, which reads each
    dimension value of every row while aggregating. A plain Arrow string
    column is decoded from UTF-8 on every read there; a dictionary column is
    decoded once per distinct value. Dictionary encoding also shrinks the
    payload (200k rows over a few hundred org units: 24.6 MB -> 5.9 MB) and
    speeds up Arrow serialization.

    Returns ``df`` itself when nothing qualifies, otherwise a shallow copy with
    the qualifying columns converted; ``df`` is never modified. Only columns
    whose non-null values are all strings are converted, so values, nulls and
    column types reach the frontend unchanged.
    """
    n_rows = len(df)
    if n_rows < _DICT_ENCODE_MIN_ROWS:
        return df
    max_unique = n_rows * _DICT_ENCODE_MAX_UNIQUE_RATIO
    converted: dict[Any, Any] = {}
    for col in df.columns:
        series = df[col]
        if not isinstance(series, pd.Series):
            continue  # duplicate column labels
        dtype = series.dtype
        if isinstance(dtype, pd.CategoricalDtype) or not (
            dtype == object or pd.api.types.is_string_dtype(dtype)
        ):
            continue
        if pd.api.types.infer_dtype(series, skipna=True) != "string":
            continue
        categorical = series.astype("category")
        if len(categorical.cat.categories) <= max_unique:
            converted[col] = categorical
    if not converted:
        return df
    encoded = df.copy(deep=False)
    for col, categorical in converted.items():
        encoded[col] = categorical
    return encoded


def _get_temporal_hierarchy_levels(grain: str) -> list[str]:
    """Return the hierarchy levels (outermost to leaf) for a given grain."""
    if grain == "year":
        return ["year"]
    if grain == "quarter":
        return ["year", "quarter"]
    if grain == "month":
        return ["year", "quarter", "month"]
    if grain == "day":
        return ["year", "month", "day"]
    if grain == "week":
        return ["year", "week"]
    return [grain]


def _rebucket_temporal_string(leaf_bucket: str, parent_grain: str) -> str:
    """Derive a parent-grain bucket from an already-bucketed leaf string.

    Works on the canonical bucket strings produced by ``_bucket_temporal_key``
    (e.g. "2024-03", "2024-Q2", "2024-03-15", "2024-W12") rather than raw
    datetime values, so it is safe to call after dimension stringification.
    Returns "" for null/empty sentinels.
    """
    if not leaf_bucket or leaf_bucket in ("(null)", ""):
        return ""
    if parent_grain == "year":
        return leaf_bucket[:4]
    if parent_grain == "quarter":
        # Leaf could be month ("2024-03") or day ("2024-03-15")
        month_str = leaf_bucket[5:7]
        try:
            month = int(month_str)
        except (ValueError, IndexError):
            return leaf_bucket[:4]
        q = (month - 1) // 3 + 1
        return f"{leaf_bucket[:4]}-Q{q}"
    if parent_grain == "month":
        # Leaf is day ("2024-03-15") → "2024-03"
        return leaf_bucket[:7]
    return leaf_bucket


def _compute_adaptive_date_grain(series: "pd.Series[Any]") -> str:
    """Pick the best default grain for a temporal series based on its date span.

    Only returns grains on the standard drill path (year/quarter/month/day).
    Week is available via the header menu but is never auto-selected, consistent
    with Excel, Power BI, Tableau, and Sigma.
    """
    clean = series.dropna()
    if clean.empty:
        return _DEFAULT_AUTO_DATE_GRAIN
    span = clean.max() - clean.min()
    if span > pd.Timedelta(days=730):
        return "year"
    if span > pd.Timedelta(days=365):
        return "quarter"
    if span > pd.Timedelta(days=60):
        return "month"
    return "day"


def _compute_adaptive_date_grains(
    df: Any,
    column_types: dict[str, str],
) -> dict[str, str]:
    """Build a map of field -> adaptive grain for all temporal columns."""
    result: dict[str, str] = {}
    for field, ctype in column_types.items():
        if ctype not in {"date", "datetime"} or field not in df.columns:
            continue
        series = pd.to_datetime(df[field], errors="coerce")
        result[field] = _compute_adaptive_date_grain(series)
    return result


def _validate_hierarchies(
    hierarchies: Any, df_cols: set[str]
) -> dict[str, list[str]] | None:
    """Validate the ``hierarchies`` parameter and return a normalized copy.

    Each hierarchy maps a name to 2+ distinct level columns, top to bottom.
    Names must not collide with DataFrame columns (they stand in for their
    levels in ``rows``/``columns``), and a level belongs to at most one
    hierarchy so the UI can unambiguously show a run of levels as one chip.
    """
    if hierarchies is None:
        return None
    if not isinstance(hierarchies, dict):
        raise TypeError(
            "hierarchies must be a dict mapping a name to a list of level "
            f"columns, got {type(hierarchies).__name__}"
        )
    normalized: dict[str, list[str]] = {}
    owner: dict[str, str] = {}
    for name, levels in hierarchies.items():
        if not isinstance(name, str) or not name.strip():
            raise TypeError("hierarchies keys must be non-empty strings")
        if name in df_cols:
            raise ValueError(
                f"hierarchies: name {name!r} is also a DataFrame column. "
                "Choose a hierarchy name that is not a column name."
            )
        if (
            not isinstance(levels, (list, tuple))
            or len(levels) < 2
            or not all(isinstance(level, str) for level in levels)
        ):
            raise ValueError(
                f"hierarchies[{name!r}] must be a list of at least 2 column names"
            )
        levels = list(levels)
        if len(set(levels)) != len(levels):
            raise ValueError(f"hierarchies[{name!r}] contains duplicate levels")
        missing = [level for level in levels if level not in df_cols]
        if missing:
            raise ValueError(
                f"hierarchies[{name!r}] contains columns not in DataFrame: {missing}"
            )
        for level in levels:
            if level in owner:
                raise ValueError(
                    f"hierarchies: column {level!r} is a level of both "
                    f"{owner[level]!r} and {name!r}; a column can belong to "
                    "only one hierarchy"
                )
            owner[level] = name
        normalized[name] = levels
    return normalized or None


def _expand_hierarchy_fields(
    fields: list[str] | None, hierarchies: dict[str, list[str]] | None
) -> list[str] | None:
    """Replace hierarchy names with their level columns (first occurrence wins)."""
    if fields is None or not hierarchies:
        return fields
    out: list[str] = []
    for field in fields:
        for part in hierarchies.get(field, [field]):
            if part not in out:
                out.append(part)
    return out


def _hierarchies_on_axis(
    fields: list[str], hierarchies: dict[str, list[str]] | None
) -> list[str]:
    """Names of hierarchies whose full level run appears, in order, in ``fields``."""
    if not hierarchies:
        return []
    found = []
    for name, levels in hierarchies.items():
        n = len(levels)
        if any(fields[i : i + n] == levels for i in range(len(fields) - n + 1)):
            found.append(name)
    return found


def _estimate_group_count(
    df: Any,
    fields: list[str],
    _nunique_cache: dict | None = None,
    hierarchies: dict[str, list[str]] | None = None,
) -> int:
    if not fields:
        return 1
    # Build a fingerprint that covers the common "same schema, same size" case.
    # False hits are safe — this is only an input to the threshold heuristic.
    fingerprint = (
        id(df),
        len(df),
        tuple(df.columns.tolist()),
        str(df.dtypes.to_dict()),
    )
    distinct_counts = []
    # Hierarchy levels are nested, so multiplying per-level distinct counts
    # vastly overestimates (10 divisions x 100 departments x 2,000 teams is
    # 2,000,000, while the real number of teams is 2,000). Count the actual
    # level combinations once per hierarchy instead.
    remaining = list(fields)
    for name in _hierarchies_on_axis(fields, hierarchies):
        levels = hierarchies[name]  # type: ignore[index]
        cache_key = (fingerprint, tuple(levels))
        if _nunique_cache is not None and cache_key in _nunique_cache:
            count = _nunique_cache[cache_key]
        else:
            count = int(
                df.groupby(levels, dropna=False, observed=True, sort=False).ngroups
            )
            if _nunique_cache is not None:
                _nunique_cache[cache_key] = count
        distinct_counts.append(count)
        remaining = [f for f in remaining if f not in levels]
    for field in remaining:
        cache_key = (fingerprint, field)
        if _nunique_cache is not None and cache_key in _nunique_cache:
            distinct_counts.append(_nunique_cache[cache_key])
        else:
            count = int(df[field].nunique(dropna=False))
            if _nunique_cache is not None:
                _nunique_cache[cache_key] = count
            distinct_counts.append(count)
    return min(len(df), int(prod(distinct_counts)))


def _match_source_filter_values(series: Any, values: list[Any]) -> Any:
    """Match raw source-filter values with explicit null handling.

    ``None`` in the filter list matches null-like pandas values via ``isna()``.
    Other values use raw ``isin()`` comparison with no type coercion.
    """
    has_null = any(v is None for v in values)
    non_null = [v for v in values if v is not None]
    mask = pd.Series(False, index=series.index)
    if non_null:
        mask |= series.isin(non_null)
    if has_null:
        mask |= series.isna()
    return mask


def _apply_source_filters(
    df: Any,
    source_filters: dict[str, dict[str, list[Any]]] | None,
) -> Any:
    """Apply server-only raw-value filters to the source DataFrame.

    Semantics intentionally differ from ``_resolve_and_filter``:
    - raw Python values, not resolved frontend keys
    - ``None`` matches null-like pandas values
    - ``""`` matches only literal empty strings
    - no type coercion is performed
    - include takes precedence over exclude
    """
    if not source_filters:
        return df
    mask = pd.Series(True, index=df.index)
    for field, filt in source_filters.items():
        if field not in df.columns:
            raise ValueError(
                f"source_filters contains column not in DataFrame: {field!r}. "
                f"Available columns: {sorted(df.columns.tolist())}"
            )
        col = df[field]
        include = filt.get("include")
        exclude = filt.get("exclude")
        if include:
            mask &= _match_source_filter_values(col, include)
        elif exclude:
            mask &= ~_match_source_filter_values(col, exclude)
    return df[mask]


def _apply_member_groups(
    df: Any,
    member_groups: list[MemberGroup] | None,
    column_types: dict[str, str] | None = None,
    null_handling: Any = None,
    rows: list[str] | None = None,
    columns: list[str] | None = None,
    date_grains: dict[str, str | None] | None = None,
    adaptive_grains: dict[str, str] | None = None,
) -> tuple[Any, set[str]]:
    """Remap dimension column values according to ``member_groups``.

    Produces a **copy** of ``df`` where each grouped member value is replaced by
    its group name.  Ungrouped values are also resolved to their canonical
    string form so that downstream ``_resolve_dim_value_series`` calls (for
    date-grain dimensions) do not fail when they encounter string group names
    mixed with raw temporal values.

    Returns ``(remapped_df, remapped_fields)`` where ``remapped_fields`` is the
    set of column names that were resolved to strings. The call site must remove
    these fields from ``column_types`` before passing to helpers that would
    otherwise re-apply temporal resolution (e.g. ``_prepare_threshold_hybrid_frame``).

    Returns ``(df, set())`` unchanged (not a copy) when ``member_groups`` is
    empty or None.

    The lookup keys are the canonical resolved-string form produced by
    ``_resolve_dim_value_series`` for each field — the same strings that appear
    in the filter checklist and drilldown path filters.  This ensures that
    date-grain fields, integer dimensions, and null-containing dimensions all
    resolve consistently in both hybrid and client-only modes.

    Unrecognised member values (members present in the group definition but not
    found in the DataFrame) are silently ignored; ``mapping.get(v, v)`` returns
    ``v`` unchanged so the row is left as-is.  A ``DEBUG``-level log line is
    emitted per unmatched (field, member, group_name) triple so developers can
    diagnose typos without any Streamlit UI surface.
    """
    if not member_groups:
        return df, set()

    # Build {field -> {resolved_member_key -> group_name}} lookup.
    field_mappings: dict[str, dict[str, str]] = {}
    for group in member_groups:
        field = group["field"]
        name = group["name"]
        if field not in field_mappings:
            field_mappings[field] = {}
        for member in group["members"]:
            field_mappings[field][member] = name

    # Only copy the columns that will change.
    changed_cols = [f for f in field_mappings if f in df.columns]
    if not changed_cols:
        return df, set()

    df_copy = df.copy()
    remapped_fields: set[str] = set()
    for field in changed_cols:
        mapping = field_mappings[field]
        mode = _get_null_mode(field, null_handling)
        col_type = column_types.get(field) if column_types else None
        grain = _get_effective_date_grain(
            field,
            rows,
            columns,
            date_grains,
            auto_date_hierarchy=True,
            column_types=column_types,
            adaptive_grains=adaptive_grains,
        )
        # Fully resolve the column to canonical strings using the same logic as
        # _resolve_and_filter.  This is necessary for date-grain fields where
        # the raw values are datetime objects — group names (strings) and
        # resolved date strings must both appear in the output column so that
        # downstream helpers that call _resolve_dim_value_series on the column
        # do not fail on mixed datetime/string values.
        resolved_series = _resolve_dim_value_series(
            df_copy[field], col_type, mode, grain
        )
        # Emit DEBUG diagnostics for member keys not present in the column.
        if _logger.isEnabledFor(logging.DEBUG):
            present_keys = set(resolved_series.unique())
            for member_key, group_name in mapping.items():
                if member_key not in present_keys:
                    _logger.debug(
                        "_apply_member_groups: unmatched member %r in field %r "
                        "for group %r — value not found in DataFrame column",
                        member_key,
                        field,
                        group_name,
                    )
        df_copy[field] = resolved_series.map(lambda v, m=mapping: m.get(v, v))
        remapped_fields.add(field)
    return df_copy, remapped_fields


def _can_use_threshold_hybrid(config: PivotConfig) -> tuple[bool, str]:
    # Off-axis filters are applied server-side by _resolve_and_filter inside
    # _prepare_threshold_hybrid_frame before the groupby. No restriction needed.
    #
    # A field that appears in both rows/columns AND values cannot be expressed
    # in a flat pre-aggregated DataFrame without duplicate column names
    # (reset_index restores the dimension column while .agg() produces an agg
    # column with the same name, raising ValueError).  Fall back to client_only
    # so the frontend handles the aggregation itself — it already does this
    # correctly in client_only mode.
    dim_fields = set(config.get("rows", [])) | set(config.get("columns", []))
    # Include synthetic measure source fields: _prepare_threshold_hybrid_frame
    # aggregates config["values"] + synth_sources, so a synth source that is
    # also a row/column dimension causes the same reset_index() column collision.
    value_fields = set(config.get("values", [])) | set(
        _get_synthetic_source_fields(config.get("synthetic_measures"))
    )
    overlap = dim_fields & value_fields
    if overlap:
        names = ", ".join(sorted(overlap))
        return False, (
            f"incompatible:dim_value_overlap — field(s) [{names}] appear in both "
            "rows/columns and values/synthetic-sources; hybrid pre-aggregation "
            "would produce duplicate column names after reset_index()"
        )
    return True, "compatible — config has no dim/value field overlap"


def _should_use_threshold_hybrid(
    df: Any,
    config: PivotConfig,
    execution_mode: str,
    _nunique_cache: dict | None = None,
) -> tuple[bool, str]:
    """Decide whether to use server-side pre-aggregation (threshold_hybrid mode).

    Returns ``(use_hybrid, reason)`` where ``reason`` always starts with one of
    the following machine-readable prefixes for debuggability:

    * ``forced:client_only``      — caller explicitly requested client_only
    * ``forced:threshold_hybrid`` — caller explicitly requested threshold_hybrid
    * ``incompatible:*``          — config cannot safely use hybrid (dim/value clash)
    * ``auto:row_ceiling``        — dataset rows ≥ _HARD_HYBRID_CEILING
    * ``auto:payload``            — estimated Arrow payload ≥ _PAYLOAD_MB_THRESHOLD MB
    * ``auto:pivot_shape``        — visible cells or pivot groups exceed budget
    * ``auto:row_reduction``      — large dataset that aggregates to far fewer
      groups, so pre-aggregating shrinks the payload substantially
    * ``auto:client_only``        — dataset stays within all budgets
    """
    compatible, compat_reason = _can_use_threshold_hybrid(config)

    # ── Explicit mode overrides ──────────────────────────────────────────────
    if execution_mode == "client_only":
        return (
            False,
            "forced:client_only — execution_mode explicitly set to client_only",
        )
    if execution_mode == "threshold_hybrid":
        if not compatible:
            # Incompatibility takes precedence even over explicit threshold_hybrid.
            return False, compat_reason
        return True, (
            "forced:threshold_hybrid — execution_mode explicitly set to threshold_hybrid "
            "(automatic row-count and payload thresholds are not applied)"
        )

    # ── Compatibility guard (auto mode only) ─────────────────────────────────
    if not compatible:
        return False, compat_reason

    # ── Check 1: row ceiling (O(1)) ──────────────────────────────────────────
    # Always pre-aggregate when the dataset is very large regardless of
    # cardinality.  Placed before the O(N) nunique() calls below.
    if len(df) >= _HARD_HYBRID_CEILING:
        return True, (
            f"auto:row_ceiling — dataset has {len(df):,} rows which meets or exceeds "
            f"the {_HARD_HYBRID_CEILING:,}-row ceiling; pre-aggregating regardless of cardinality"
        )

    # ── Check 2: payload size (O(columns)) ───────────────────────────────────
    # Estimate the Arrow payload that would be shipped to the frontend.
    # deep=False is used so this is O(columns) even on string DataFrames;
    # it counts numpy array overhead for object columns, not string content.
    estimated_mb = df.memory_usage(deep=False).sum() / 1_000_000
    if estimated_mb >= _PAYLOAD_MB_THRESHOLD:
        return True, (
            f"auto:payload — estimated Arrow payload is {estimated_mb:.1f} MB "
            f"(≥ {_PAYLOAD_MB_THRESHOLD} MB threshold); pre-aggregating to reduce transfer cost"
        )

    # ── Check 3: pivot shape budget (O(N) via nunique) ───────────────────────
    # Only reached when row count and payload are both within budget.
    row_groups = _estimate_group_count(
        df,
        config.get("rows", []),
        _nunique_cache=_nunique_cache,
        hierarchies=config.get("hierarchies"),
    )
    col_groups = _estimate_group_count(
        df,
        config.get("columns", []),
        _nunique_cache=_nunique_cache,
        hierarchies=config.get("hierarchies"),
    )
    rendered_values = max(1, len(config.get("values", [])))
    visible_cells = row_groups * min(col_groups, 200) * rendered_values
    estimated_pivot_groups = row_groups * col_groups
    if visible_cells > 5_000 or estimated_pivot_groups > 10_000:
        return True, (
            f"auto:pivot_shape — estimated pivot shape ({row_groups:,} row groups × "
            f"{col_groups:,} col groups = {estimated_pivot_groups:,} groups, "
            f"{visible_cells:,} visible cells) exceeds client-side comfort budget"
        )

    # ── Check 4: row reduction (O(1) given the estimates above) ─────────────
    # A small pivot shape doesn't make a large dataset cheap on the client:
    # transfer, decode and aggregation all scale with rows. The group estimate
    # is an upper bound (row groups x col groups), so the real reduction is at
    # least this large.
    if (
        len(df) >= _ROW_REDUCTION_MIN_ROWS
        and len(df) >= estimated_pivot_groups * _ROW_REDUCTION_RATIO
    ):
        return True, (
            f"auto:row_reduction — dataset has {len(df):,} rows but aggregates to "
            f"an estimated {estimated_pivot_groups:,} pivot groups or fewer "
            f"(≥ {_ROW_REDUCTION_RATIO}× fewer than rows); pre-aggregating "
            "server-side avoids shipping and aggregating every row in the browser"
        )

    return False, (
        f"auto:client_only — dataset ({len(df):,} rows, {estimated_mb:.1f} MB, "
        f"{estimated_pivot_groups:,} pivot groups) stays within all budgets"
    )


def _prepare_threshold_hybrid_frame(
    df: Any,
    config: PivotConfig,
    null_handling: Any = None,
    column_types: dict[str, str] | None = None,
    adaptive_grains: dict[str, str] | None = None,
) -> Any:
    group_fields = [*config.get("rows", []), *config.get("columns", [])]
    date_grains = config.get("date_grains", {})
    auto_date_hierarchy = config.get("auto_date_hierarchy", True)
    aggregation = dict(config.get("aggregation", {}))
    synth_sources = _get_synthetic_source_fields(config.get("synthetic_measures"))
    df_cols = set(df.columns)
    value_fields = [
        f
        for f in dict.fromkeys(list(config.get("values", [])) + synth_sources)
        if f in df_cols
    ]

    if not value_fields:
        if not group_fields:
            return df.iloc[0:0].copy()
        return pd.DataFrame(columns=group_fields)

    named: dict[str, pd.NamedAgg] = {}
    avg_fields: list[str] = []
    numeric_coerce_fields: list[str] = []
    count_like_fields: list[str] = []

    for vf in value_fields:
        agg = aggregation.get(vf, "sum")
        if agg in _NUMERIC_COERCE_AGGS:
            numeric_coerce_fields.append(vf)
        if agg in ("count", "count_distinct"):
            count_like_fields.append(vf)
        if agg == "avg":
            avg_fields.append(vf)
            named[f"{vf}__sum"] = pd.NamedAgg(column=vf, aggfunc="sum")
            named[f"{vf}__cnt"] = pd.NamedAgg(column=vf, aggfunc="count")
        elif agg == "percentile_90":
            named[vf] = pd.NamedAgg(column=vf, aggfunc=lambda x: x.quantile(0.9))
        elif agg in ("first", "last"):
            named[vf] = pd.NamedAgg(column=vf, aggfunc=agg)
        elif agg == "count_distinct":
            named[vf] = pd.NamedAgg(column=vf, aggfunc="nunique")
        else:
            named[vf] = pd.NamedAgg(column=vf, aggfunc=agg)

    filtered_df = _resolve_and_filter(
        df,
        config.get("filters", {}),
        null_handling,
        column_types,
        rows=config.get("rows", []),
        columns=config.get("columns", []),
        auto_date_hierarchy=auto_date_hierarchy,
        date_grains=date_grains,
        adaptive_grains=adaptive_grains,
    )

    if not group_fields:
        row: dict[str, Any] = {}
        for vf in value_fields:
            agg = aggregation.get(vf, "sum")
            ser = filtered_df[vf]
            if agg in _NUMERIC_COERCE_AGGS:
                ser = _coerce_measure_series(ser, vf, null_handling)
            elif agg in ("count", "count_distinct"):
                ser = _resolve_count_series(ser, vf, null_handling)
            if agg == "avg":
                cnt = int(ser.count())
                row[vf] = float(ser.sum() / cnt) if cnt else float("nan")
            elif agg == "percentile_90":
                row[vf] = ser.quantile(0.9)
            elif agg == "count_distinct":
                row[vf] = ser.nunique()
            elif agg in ("first", "last"):
                numeric_ser = ser.dropna()
                row[vf] = (
                    numeric_ser.iloc[0]
                    if agg == "first" and len(numeric_ser) > 0
                    else (
                        numeric_ser.iloc[-1]
                        if agg == "last" and len(numeric_ser) > 0
                        else float("nan")
                    )
                )
            else:
                row[vf] = ser.agg(agg)
        return pd.DataFrame([row])

    working = filtered_df.copy()
    for dim in group_fields:
        grain = _get_effective_date_grain(
            dim,
            config.get("rows", []),
            config.get("columns", []),
            date_grains,
            auto_date_hierarchy,
            column_types,
            adaptive_grains=adaptive_grains,
        )
        if not grain or dim not in working.columns:
            continue
        mode = _get_null_mode(dim, null_handling)
        col_type = column_types.get(dim) if column_types else None
        working[dim] = _resolve_dim_value_series(working[dim], col_type, mode, grain)
    for vf in numeric_coerce_fields:
        working[vf] = _coerce_measure_series(working[vf], vf, null_handling)
    for vf in count_like_fields:
        working[vf] = _resolve_count_series(working[vf], vf, null_handling)

    out = (
        working.groupby(group_fields, dropna=False, observed=True, sort=False)
        .agg(**named)
        .reset_index()
    )

    for vf in avg_fields:
        sum_col = f"{vf}__sum"
        cnt_col = f"{vf}__cnt"
        cnt = out[cnt_col].astype("float64")
        sm = out[sum_col].astype("float64")
        out[vf] = sm.div(cnt).where(cnt > 0)
        out = out.drop(columns=[sum_col, cnt_col])

    return out


def _compute_filter_field_values(
    df: Any,  # filtered_data: after source_filters, before config.filters
    config: PivotConfig,
    null_handling: Any,
    column_types: dict[str, str] | None = None,
    adaptive_grains: dict[str, str] | None = None,
) -> dict[str, list[str]] | None:
    """Unique resolved values for off-axis filter fields, for the FilterBar picker in hybrid mode.

    Uses df before config.filters so all possible values are shown regardless of current
    filter state — matching the semantics of the header-menu picker in client-only mode.
    On-axis fields (also in rows/columns) are skipped; the frontend indexes them client-side.
    """
    filter_fields = config.get("filter_fields", [])
    if not filter_fields:
        return None
    row_col_set = set(config.get("rows", []) + config.get("columns", []))
    date_grains = config.get("date_grains", {})
    auto_date_hierarchy = config.get("auto_date_hierarchy", True)
    df_cols = set(df.columns)
    result: dict[str, list[str]] = {}
    for field in filter_fields:
        if field in row_col_set or field not in df_cols:
            continue  # on-axis fields are indexed client-side; missing fields skipped
        col_type = column_types.get(field) if column_types else None
        mode = _get_null_mode(field, null_handling)
        grain = _get_effective_date_grain(
            field,
            config.get("rows", []),
            config.get("columns", []),
            date_grains,
            auto_date_hierarchy,
            column_types,
            adaptive_grains=adaptive_grains,
        )
        resolved = _resolve_dim_value_series(df[field], col_type, mode, grain)
        result[field] = sorted(resolved.dropna().astype(str).unique().tolist())
    return result or None


def _build_hybrid_agg_remap(aggregation: dict[str, str]) -> dict[str, str]:
    """Map fields whose client-side aggregation must change for correct leaf cells."""
    remap: dict[str, str] = {}
    for field, agg in aggregation.items():
        if agg in ("count", "count_distinct"):
            remap[field] = "sum"
    return remap


# ---------------------------------------------------------------------------
# Temporal key canonicalization + column type detection
# ---------------------------------------------------------------------------

_ISO_DATE_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2})?(\.\d+)?(Z|[+-]\d{2}:?\d{2})?)?$"
)
_ISO_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _classify_temporal_value(v: Any) -> str | None:
    """Classify a single value as 'date', 'datetime', or None (not temporal)."""
    if isinstance(v, date) and not isinstance(v, datetime):
        return "date"
    if isinstance(v, (pd.Timestamp, datetime)):
        return "datetime"
    if isinstance(v, str):
        if _ISO_DATE_ONLY_RE.match(v):
            return "date"
        if _ISO_DATE_RE.match(v):
            return "datetime"
    return None


def _build_original_column_types(df: Any) -> dict[str, str]:
    """Build a column name -> semantic type map from the DataFrame.

    Uses pandas.api.types checks plus sample-based detection for object
    columns. Distinguishes 'date' from 'datetime' for both Python temporal
    instances and ISO-format date strings.
    """
    result: dict[str, str] = {}
    for col in df.columns:
        dtype = df[col].dtype
        if pd.api.types.is_datetime64_any_dtype(dtype):
            result[col] = "datetime"
        elif pd.api.types.is_integer_dtype(dtype):
            result[col] = "integer"
        elif pd.api.types.is_float_dtype(dtype):
            result[col] = "float"
        elif pd.api.types.is_bool_dtype(dtype):
            result[col] = "boolean"
        elif pd.api.types.is_object_dtype(dtype) or pd.api.types.is_string_dtype(dtype):
            sample = df[col].dropna().head(20)
            if len(sample) > 0:
                classifications = [_classify_temporal_value(v) for v in sample]
                if all(c is not None for c in classifications):
                    if "datetime" in classifications:
                        result[col] = "datetime"
                    else:
                        result[col] = "date"
                else:
                    result[col] = "string"
            else:
                result[col] = "string"
        else:
            result[col] = "string"
    return result


def _validate_period_comparison_config(
    show_values_as: dict[str, str] | None,
    rows: list[str] | None,
    columns: list[str] | None,
    date_grains: dict[str, str | None] | None,
    auto_date_hierarchy: bool,
    column_types: dict[str, str],
    adaptive_grains: dict[str, str] | None = None,
) -> None:
    """Require a grain-enabled temporal axis before allowing period comparisons."""
    if not show_values_as:
        return
    has_period_mode = any(
        mode in PERIOD_COMPARISON_SHOW_VALUES_AS for mode in show_values_as.values()
    )
    if not has_period_mode:
        return
    grouped_dims = set(rows or []) | set(columns or [])
    for field in grouped_dims:
        grain = _get_effective_date_grain(
            field,
            rows or [],
            columns or [],
            date_grains,
            auto_date_hierarchy,
            column_types,
            adaptive_grains=adaptive_grains,
        )
        if grain and column_types.get(field) in {"date", "datetime"}:
            return
    raise ValueError(
        "period comparison show_values_as modes require either auto_date_hierarchy=True "
        "or an explicit date_grains override on a date/datetime field used in rows or columns"
    )


def _get_effective_date_grain(
    field: str,
    rows: list[str] | None,
    columns: list[str] | None,
    date_grains: dict[str, str | None] | None,
    auto_date_hierarchy: bool,
    column_types: dict[str, str] | None,
    adaptive_grains: dict[str, str] | None = None,
) -> str | None:
    if date_grains and field in date_grains:
        grain = date_grains[field]
        return grain if grain in VALID_DATE_GRAINS else None
    if not auto_date_hierarchy:
        return None
    if field not in set(rows or []) | set(columns or []):
        return None
    if (column_types or {}).get(field) not in {"date", "datetime"}:
        return None
    if adaptive_grains:
        return adaptive_grains.get(field, _DEFAULT_AUTO_DATE_GRAIN)
    return _DEFAULT_AUTO_DATE_GRAIN


def _canonical_temporal_key(value: Any, col_type: str) -> str:
    """Convert a temporal value to the canonical key matching the frontend."""
    if pd.isna(value):
        return ""
    ts = pd.Timestamp(value)
    if col_type == "datetime":
        if ts.tzinfo is not None:
            ts = ts.tz_convert("UTC")
        else:
            ts = ts.tz_localize("UTC")
        return ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"
    if col_type == "date":
        return ts.strftime("%Y-%m-%d")
    return str(value)


def _bucket_temporal_key(value: Any, col_type: str, grain: str | None) -> str:
    """Convert a temporal value to a grouped canonical key matching the frontend."""
    if not grain:
        return _canonical_temporal_key(value, col_type)
    if pd.isna(value):
        return ""
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC")
    else:
        ts = ts.tz_localize("UTC")
    if grain == "year":
        return f"{ts.year}"
    if grain == "quarter":
        return f"{ts.year}-Q{((ts.month - 1) // 3) + 1}"
    if grain == "month":
        return f"{ts.year}-{ts.month:02d}"
    if grain == "week":
        iso = ts.isocalendar()
        return f"{int(iso.year)}-W{int(iso.week):02d}"
    return ts.strftime("%Y-%m-%d")


def _resolve_dim_value_series(
    series: Any,
    col_type: str | None,
    null_handling_mode: str,
    date_grain: str | None = None,
) -> Any:
    """Resolve a dimension column to canonical string keys matching the frontend."""
    if col_type in ("datetime", "date"):
        return series.apply(
            lambda v: _bucket_temporal_key(v, col_type, date_grain)
            if pd.notna(v)
            else ("(null)" if null_handling_mode == "separate" else "")
        )
    # Cast to object first: filling a numeric dtype with a string is deprecated
    # in pandas, and casting straight to str would turn nulls into "nan".
    obj = series.astype(object)
    if null_handling_mode == "separate":
        return obj.fillna("(null)").replace("", "(null)").astype(str)
    return obj.fillna("").astype(str)


def _coerce_measure_series(series: Any, field: str, null_handling: Any) -> Any:
    """Coerce measure values and zero-fill nulls when requested."""
    numeric = pd.to_numeric(series, errors="coerce")
    if _get_null_mode(field, null_handling) == "zero":
        return numeric.fillna(0)
    return numeric


def _resolve_count_series(series: Any, field: str, null_handling: Any) -> Any:
    """Preserve values for count-like aggs, zero-filling nulls when requested."""
    if _get_null_mode(field, null_handling) == "zero":
        return series.fillna(0)
    return series


def _extract_styler_formats(
    styler: Any,
) -> tuple[dict[str, str], dict[str, str]]:
    """Extract format patterns from a pandas Styler's _display_funcs.

    Probes each column's formatter with representative values to reverse-
    engineer the format pattern. Returns (number_format, dimension_format)
    dicts. Unrecognizable formatters are silently skipped.
    """
    number_fmts: dict[str, str] = {}
    dimension_fmts: dict[str, str] = {}

    display_funcs = getattr(styler, "_display_funcs", {})
    if not display_funcs:
        return number_fmts, dimension_fmts

    probe_value = 1234.5678

    for (row_idx, col_idx), func in display_funcs.items():
        if row_idx != 0:
            continue
        try:
            col_name = styler.data.columns[col_idx]
        except (IndexError, AttributeError):
            continue
        try:
            result = func(probe_value)
        except Exception:
            continue
        if not isinstance(result, str):
            continue

        # Try to reverse-engineer the format pattern
        pattern = _guess_format_pattern(result, probe_value)
        if pattern:
            number_fmts[col_name] = pattern

    return number_fmts, dimension_fmts


def _guess_format_pattern(formatted: str, probe: float) -> str | None:
    """Reverse-engineer a d3-style format pattern from a formatted probe value."""
    stripped = formatted.strip()
    if not stripped:
        return None

    # Detect currency prefix
    prefix = ""
    for symbol in ("$", "€", "£", "¥"):
        if stripped.startswith(symbol):
            prefix = symbol
            stripped = stripped[len(symbol) :].strip()
            break

    # Detect percent suffix
    if stripped.endswith("%"):
        # The probe was already a fraction; detect decimal places
        stripped = stripped[:-1].strip()
        try:
            float(stripped.replace(",", ""))
            # Determine decimal places from the formatted string
            if "." in stripped:
                decimals = len(stripped.split(".")[-1])
            else:
                decimals = 0
            return f".{decimals}%"
        except ValueError:
            return None

    # Detect grouping (commas)
    has_grouping = (
        "," in stripped
        and stripped.replace(",", "").replace(".", "").replace("-", "").isdigit()
    )

    # Detect decimal places
    if "." in stripped:
        decimal_part = stripped.split(".")[-1]
        decimals = len(decimal_part)
    else:
        decimals = 0

    grouping = "," if has_grouping else ""
    result = f"{prefix}{grouping}.{decimals}f"
    return result


# ---------------------------------------------------------------------------
# column_config translation
# ---------------------------------------------------------------------------

# Keys we consume from a column_config entry. See SKILL.md / README.md for
# the documented support matrix.
_COLUMN_CONFIG_READ_KEYS = frozenset(
    (
        "format",
        "type",
        "type_config",
        "label",
        "help",
        "pinned",
        "width",
        "alignment",
        # Tier 2 renderer keys (LinkColumn / ImageColumn / CheckboxColumn /
        # TextColumn.max_chars). min_value / max_value are reserved for
        # ProgressColumn (Tier 2 PR-T2B); accepted silently here so that a
        # st.column_config.ProgressColumn spec doesn't trip unknown-key
        # warnings on the intermediate release.
        "display_text",
        "max_chars",
        "min_value",
        "max_value",
    )
)

# Streamlit's column_config objects (e.g. st.column_config.NumberColumn) are
# dicts with these additional defaults. They're always present but usually
# unset; reading them would be noise, so we silently ignore rather than warn.
# Note: `alignment` is intentionally NOT in this set — it's a supported
# user-facing key (see _COLUMN_CONFIG_READ_KEYS) and absent values simply
# contribute nothing.
_COLUMN_CONFIG_STREAMLIT_DEFAULTS = frozenset(("disabled", "required", "default"))

# Tier 3 column types that we explicitly do not support. Hitting one of these
# emits a one-shot warning so users aren't left wondering why nothing rendered.
_COLUMN_CONFIG_UNSUPPORTED_TYPES = frozenset(
    (
        "line_chart",
        "bar_chart",
        "area_chart",
        "selectbox",
        "list",
        "json",
        # ProgressColumn is planned for a later Tier 2 increment but is not
        # yet wired. We still accept `min_value` / `max_value` as known keys
        # (see ``_COLUMN_CONFIG_READ_KEYS``) so users don't see stray
        # ``unrecognized key`` warnings, but we explicitly warn on the type
        # itself so it doesn't silently drop on the current release.
        "progress",
    )
)

_VALID_WIDTH_PRESETS = frozenset(("small", "medium", "large"))
_WIDTH_PX_MIN = 20
_WIDTH_PX_MAX = 2000

# Streamlit column_config `type` strings that map to a Tier 2 cell renderer.
# `text` only produces a renderer entry when `max_chars` is set (otherwise it's
# equivalent to default text rendering).
_COLUMN_CONFIG_RENDERER_TYPES = frozenset(("link", "image", "checkbox", "text"))


class _ColumnConfigTranslation(TypedDict, total=False):
    """Result of translating Streamlit column_config into pivot config dicts."""

    number_format: dict[str, str]
    dimension_format: dict[str, str]
    field_labels: dict[str, str]
    field_help: dict[str, str]
    field_widths: dict[str, int | str]
    pinned_fields: list[str]
    column_alignment: dict[str, str]
    field_renderers: dict[str, dict[str, Any]]


def _translate_column_config(
    column_config: dict[str, Any],
    df: Any,
) -> _ColumnConfigTranslation:
    """Translate Streamlit column_config into pivot config dicts.

    Returns a dict with optional keys:
        number_format, dimension_format, field_labels, field_help,
        field_widths, pinned_fields, column_alignment, field_renderers.

    Keys absent from the column_config entry are absent from the result;
    callers merge these into the broader config with explicit-override
    precedence.

    Unknown top-level keys in a dict-literal spec trigger a one-shot warning
    per (field, key). Unknown keys from Streamlit object-style specs
    (recognized by the presence of the Streamlit-defaults keys) are silently
    ignored. Recognized but unsupported column types (e.g. LineChartColumn)
    emit a one-shot warning per (field, type).

    Tier 2 cell renderers (LinkColumn / ImageColumn / CheckboxColumn /
    TextColumn.max_chars) are emitted as ``field_renderers[field]`` entries
    with a tagged shape: ``{"type": "link", "display_text"?: str}``,
    ``{"type": "image"}``, ``{"type": "checkbox"}``,
    ``{"type": "text", "max_chars": int}``. ``TextColumn`` without a valid
    ``max_chars`` produces no renderer entry (default text rendering
    applies). Invalid ``max_chars`` values warn-and-skip, consistent with
    the ``width`` / ``alignment`` policies.
    """
    number_additions: dict[str, str] = {}
    dimension_additions: dict[str, str] = {}
    label_additions: dict[str, str] = {}
    help_additions: dict[str, str] = {}
    width_additions: dict[str, int | str] = {}
    pinned_fields: list[str] = []
    alignment_additions: dict[str, str] = {}
    renderer_additions: dict[str, dict[str, Any]] = {}

    # Per-call dedupe for warn-and-skip messages. Keyed by (field, key/topic)
    # so the same invalid spec surfacing on multiple reruns/fields warns only
    # once per distinct case within a single st_pivot_table call.
    warned: set[tuple[str, str]] = set()

    def _warn_once(field: str, topic: str, message: str) -> None:
        key = (field, topic)
        if key in warned:
            return
        warned.add(key)
        warnings.warn(message, stacklevel=3)

    for col_name, col_spec in column_config.items():
        # Track whether the spec was provided as a Streamlit `st.column_config.*`
        # object (expanded here via to_dict/__dict__) vs a user-typed dict
        # literal. Object-style specs carry internal defaults the user never
        # set; dict literals do not. This distinction is what drives the
        # unknown-key warning policy — we must decide it at the expansion
        # site, not later from the resulting shape (a user may legitimately
        # include `type_config` in a dict literal).
        is_object_style = False
        if not isinstance(col_spec, dict):
            if hasattr(col_spec, "to_dict"):
                col_spec = col_spec.to_dict()
                is_object_style = True
            elif hasattr(col_spec, "__dict__"):
                col_spec = col_spec.__dict__
                is_object_style = True
            else:
                continue

        if not is_object_style:
            for key in col_spec:
                if (
                    key in _COLUMN_CONFIG_READ_KEYS
                    or key in _COLUMN_CONFIG_STREAMLIT_DEFAULTS
                ):
                    continue
                _warn_once(
                    col_name,
                    f"unknown_key:{key}",
                    f"column_config[{col_name!r}]: ignoring unrecognized key "
                    f"{key!r}. Supported keys: "
                    f"{sorted(_COLUMN_CONFIG_READ_KEYS)}.",
                )

        type_config = col_spec.get("type_config")
        type_config = type_config if isinstance(type_config, dict) else {}
        col_type = col_spec.get("type") or type_config.get("type") or ""

        # Warn once per (field, type) on recognized-but-unsupported types so
        # the user knows why nothing rendered.
        if col_type in _COLUMN_CONFIG_UNSUPPORTED_TYPES:
            _warn_once(
                col_name,
                f"unsupported_type:{col_type}",
                f"column_config[{col_name!r}]: column type {col_type!r} is "
                f"not supported by st_pivot_table and will be ignored.",
            )

        # ---------------- format → number_format / dimension_format
        fmt = col_spec.get("format")
        if not isinstance(fmt, str) or not fmt:
            fmt_nested = type_config.get("format")
            fmt = fmt_nested if isinstance(fmt_nested, str) and fmt_nested else None
        if isinstance(fmt, str) and fmt:
            if col_type in ("date", "datetime", "time"):
                dimension_additions[col_name] = fmt
            else:
                translated = fmt[1:] if fmt.startswith("%") else fmt
                number_additions[col_name] = translated

        # ---------------- label
        label = col_spec.get("label")
        if isinstance(label, str):
            label_additions[col_name] = label

        # ---------------- help
        help_text = col_spec.get("help")
        if isinstance(help_text, str) and help_text:
            help_additions[col_name] = help_text

        # ---------------- width
        width = col_spec.get("width")
        if width is not None:
            if isinstance(width, str) and width in _VALID_WIDTH_PRESETS:
                width_additions[col_name] = width
            elif (
                isinstance(width, int)
                and not isinstance(width, bool)
                and _WIDTH_PX_MIN <= width <= _WIDTH_PX_MAX
            ):
                width_additions[col_name] = width
            else:
                _warn_once(
                    col_name,
                    "width_invalid",
                    f"column_config[{col_name!r}]: invalid width {width!r}; "
                    f"expected one of {sorted(_VALID_WIDTH_PRESETS)} or an "
                    f"int in [{_WIDTH_PX_MIN}, {_WIDTH_PX_MAX}]. Leaving "
                    f"column at default width.",
                )

        # ---------------- pinned
        pinned = col_spec.get("pinned")
        if pinned is True or pinned == "left":
            pinned_fields.append(col_name)
        elif pinned == "right":
            _warn_once(
                col_name,
                "pinned_right",
                f"column_config[{col_name!r}]: pinned='right' is not "
                f"supported; st_pivot_table only supports left-side field "
                f"locking. Field will not be locked.",
            )

        # ---------------- alignment
        # Streamlit's column_config objects always carry an `alignment` key
        # (default None); only contribute when the user set an actual value.
        # Invalid values warn-and-skip rather than raise, matching the width
        # policy (and so a stray `dict(st.column_config.Column())` without
        # alignment just no-ops).
        alignment = col_spec.get("alignment")
        if alignment is not None:
            if isinstance(alignment, str) and alignment in VALID_ALIGNMENTS:
                alignment_additions[col_name] = alignment
            else:
                _warn_once(
                    col_name,
                    "alignment_invalid",
                    f"column_config[{col_name!r}]: invalid alignment "
                    f"{alignment!r}; expected one of "
                    f"{sorted(VALID_ALIGNMENTS)}. Leaving column at default "
                    f"alignment.",
                )

        # ---------------- Tier 2 cell renderer types
        # link / image / checkbox always produce a renderer spec; text only
        # does so when a valid positive max_chars is provided (otherwise it's
        # indistinguishable from default text rendering). All renderer-specific
        # sub-keys accept both top-level (dict-literal friendly) and
        # type_config-nested (st.column_config.* object friendly) locations.
        if col_type in _COLUMN_CONFIG_RENDERER_TYPES:
            if col_type == "link":
                display_text = col_spec.get("display_text")
                if not (isinstance(display_text, str) and display_text):
                    nested = type_config.get("display_text")
                    display_text = (
                        nested if isinstance(nested, str) and nested else None
                    )
                spec: dict[str, Any] = {"type": "link"}
                if display_text is not None:
                    spec["display_text"] = display_text
                renderer_additions[col_name] = spec
            elif col_type == "image":
                renderer_additions[col_name] = {"type": "image"}
            elif col_type == "checkbox":
                renderer_additions[col_name] = {"type": "checkbox"}
            elif col_type == "text":
                max_chars = col_spec.get("max_chars")
                if max_chars is None:
                    max_chars = type_config.get("max_chars")
                if (
                    isinstance(max_chars, int)
                    and not isinstance(max_chars, bool)
                    and max_chars > 0
                ):
                    renderer_additions[col_name] = {
                        "type": "text",
                        "max_chars": max_chars,
                    }
                elif max_chars is not None:
                    _warn_once(
                        col_name,
                        "max_chars_invalid",
                        f"column_config[{col_name!r}]: invalid max_chars "
                        f"{max_chars!r}; expected a positive int. Leaving "
                        f"column at default text rendering.",
                    )

    result: _ColumnConfigTranslation = {}
    if number_additions:
        result["number_format"] = number_additions
    if dimension_additions:
        result["dimension_format"] = dimension_additions
    if label_additions:
        result["field_labels"] = label_additions
    if help_additions:
        result["field_help"] = help_additions
    if width_additions:
        result["field_widths"] = width_additions
    if pinned_fields:
        result["pinned_fields"] = pinned_fields
    if alignment_additions:
        result["column_alignment"] = alignment_additions
    if renderer_additions:
        result["field_renderers"] = renderer_additions
    return result


def _get_null_mode(field: str, null_handling: Any) -> str:
    """Resolve per-field null handling mode (mirrors frontend getNullMode)."""
    if null_handling is None:
        return "exclude"
    if isinstance(null_handling, str):
        return null_handling
    if isinstance(null_handling, dict):
        return null_handling.get(field, "exclude")
    return "exclude"


def _normalize_dim_values(
    df: Any,
    dims: list[str],
    null_handling: Any,
    column_types: dict[str, str] | None = None,
    rows: list[str] | None = None,
    columns: list[str] | None = None,
    auto_date_hierarchy: bool = True,
    date_grains: dict[str, str | None] | None = None,
    adaptive_grains: dict[str, str] | None = None,
) -> Any:
    """Rewrite null/empty dimension values to match frontend _resolveDimKey."""
    df = df.copy()
    for dim in dims:
        if dim not in df.columns:
            continue
        mode = _get_null_mode(dim, null_handling)
        col_type = column_types.get(dim) if column_types else None
        grain = _get_effective_date_grain(
            dim,
            rows,
            columns,
            date_grains,
            auto_date_hierarchy,
            column_types,
            adaptive_grains=adaptive_grains,
        )
        df[dim] = _resolve_dim_value_series(df[dim], col_type, mode, grain)
    return df


def _resolve_and_filter(
    df: Any,
    filters: dict[str, dict] | None,
    null_handling: Any,
    column_types: dict[str, str] | None = None,
    rows: list[str] | None = None,
    columns: list[str] | None = None,
    auto_date_hierarchy: bool = True,
    date_grains: dict[str, str | None] | None = None,
    adaptive_grains: dict[str, str] | None = None,
) -> Any:
    """Apply dimension filters to a raw DataFrame using resolved-value semantics.

    Mirrors PivotData._shouldIncludeRow + _resolveDimKey: for every filter
    field, resolve null/empty values via per-field _get_null_mode, then compare.
    """
    if not filters:
        return df
    mask = pd.Series(True, index=df.index)
    for field, filt in filters.items():
        if field not in df.columns:
            continue
        mode = _get_null_mode(field, null_handling)
        col_type = column_types.get(field) if column_types else None
        grain = _get_effective_date_grain(
            field,
            rows,
            columns,
            date_grains,
            auto_date_hierarchy,
            column_types,
            adaptive_grains=adaptive_grains,
        )
        resolved = _resolve_dim_value_series(df[field], col_type, mode, grain)
        inc = filt.get("include")
        exc = filt.get("exclude")
        if inc:
            mask &= resolved.isin(inc)
        elif exc:
            mask &= ~resolved.isin(exc)
    return df[mask]


def _normalize_sidecar_value(v: Any) -> int | float | None:
    """Coerce numpy scalars/NaN to JSON-compatible Python types."""
    import math
    import numpy as np

    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.floating):
        val = float(v)
        return None if math.isnan(val) else val
    if isinstance(v, (int, float)):
        if isinstance(v, float) and math.isnan(v):
            return None
        return v
    return v


def _normalize_null_handling(nh: Any) -> Any:
    """Canonicalize null_handling: sort keys when it's a per-field dict."""
    if isinstance(nh, dict):
        return dict(sorted(nh.items()))
    return nh


def _normalize_show_subtotals(st: Any) -> Any:
    """Canonicalize show_subtotals: sort when it's a string list (set semantics)."""
    if isinstance(st, list):
        return sorted(st)
    return st


@dataclasses.dataclass
class _AggCacheEntry:
    """Cached output of all three server-side aggregation calls.

    Cache entries hold the original DataFrame instances.  Downstream code
    must treat ``materialized_data`` as read-only; in-place mutation would
    corrupt later cache hits.
    """

    materialized_data: Any  # pre-aggregated DataFrame
    hybrid_totals: dict | None  # sidecar grand/subtotals
    filter_field_values: dict | None  # sidecar filter-dropdown values


def _build_sidecar_fingerprint(
    config: PivotConfig,
    null_handling: Any,
    adaptive_date_grains: dict[str, str] | None = None,
) -> str:
    """Deterministic canonical JSON string for staleness detection."""
    agg = config.get("aggregation", {})
    filters = config.get("filters", {})
    obj: dict[str, Any] = {
        "adaptive_date_grains": dict(sorted(adaptive_date_grains.items()))
        if adaptive_date_grains
        else {},
        "aggregation": dict(sorted(agg.items())) if agg else {},
        "auto_date_hierarchy": config.get("auto_date_hierarchy", True),
        "columns": config.get("columns", []),
        "date_grains": dict(sorted(config.get("date_grains", {}).items()))
        if config.get("date_grains")
        else {},
        "filters": {
            k: {
                "exclude": sorted(v.get("exclude", [])),
                "include": sorted(v.get("include", [])),
            }
            for k, v in sorted(filters.items())
        }
        if filters
        else {},
        "null_handling": _normalize_null_handling(null_handling),
        "rows": config.get("rows", []),
        "show_subtotals": _normalize_show_subtotals(
            config.get("show_subtotals", False)
        ),
        "values": config.get("values", []),
    }
    # Include aggregation-relevant synthetic measure fields.  label and format
    # are display-only and deliberately excluded.  Sorted by (id, operation)
    # for a stable canonical ordering.  .get() is used for defensive access
    # since persisted configs may not have passed full normalization.
    synth = config.get("synthetic_measures") or []
    obj["synthetic_measures"] = sorted(
        [
            {
                "id": s.get("id") or "",
                "operation": s.get("operation") or "",
                "formula": s.get("formula", ""),
                "numerator": s.get("numerator", ""),
                "denominator": s.get("denominator", ""),
            }
            for s in synth
        ],
        key=lambda x: (x["id"], x["operation"]),
    )
    # member_groups affects groupby keys just like rows/columns/filters.
    # Serialize in a stable order: sort groups by (field, name), members sorted.
    member_groups_list = config.get("member_groups") or []
    obj["member_groups"] = sorted(
        [
            {
                "field": g.get("field", ""),
                "name": g.get("name", ""),
                "members": sorted(g.get("members") or []),
            }
            for g in member_groups_list
        ],
        key=lambda x: (x["field"], x["name"]),
    )
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def _make_agg_cache_key(
    df: Any,
    config: "PivotConfig",
    null_handling: Any,
    adaptive_date_grains: dict[str, str] | None = None,
) -> tuple:
    """Compute a cache key for the aggregation result cache.

    Hashes only the columns that drive aggregation results (rows + columns +
    values + synthetic source fields).  This is O(n × relevant_cols) on every
    call — a deliberate correctness choice.  A memo keyed on id(df) would be
    unsafe for two reasons: (1) in-place DataFrame mutation would produce a
    stale hash while id/len/schema are unchanged, and (2) CPython recycles
    object ids after GC, so a later unrelated DataFrame could collide with a
    cached entry.  The O(n) cost is acceptable because the groupby this key
    protects is 10–20× more expensive.

    The full row-hash array is digested as a byte string (not .sum()) to
    preserve row order, which matters for first/last aggregations: same rows
    in different order must produce different keys.

    Unlike the nunique heuristic cache (where a false hit only affects
    threshold estimation), a false hit here serves stale aggregation results
    directly.  The content hash over relevant columns makes false hits
    effectively impossible under normal usage (they would require a blake2b
    collision on actual cell values).

    Fingerprint scope: ``filtered_data`` is passed in (source filters already
    applied), so the hash naturally reflects upstream filter changes.
    ``original_column_types`` is derived from the same frame; if
    ``_build_original_column_types`` is ever changed to produce different
    results from the same frame, re-evaluate whether it needs an explicit term.

    Only relevant column schema is included, not the full df schema.  Including
    all df.columns / df.dtypes would cause cache misses when unrelated columns
    are added or changed — a common pattern in Streamlit apps that build or
    annotate DataFrames incrementally.
    """
    synth_sources = _get_synthetic_source_fields(config.get("synthetic_measures"))
    agg_cols = list(
        dict.fromkeys(
            (config.get("rows") or [])
            + (config.get("columns") or [])
            + (config.get("values") or [])
            + synth_sources
        )
    )
    relevant = [c for c in agg_cols if c in df.columns]
    subset = df[relevant] if relevant else df
    content_hash = hashlib.blake2b(
        pd.util.hash_pandas_object(subset, index=False).to_numpy().tobytes(),
        digest_size=8,
    ).hexdigest()
    data_fp = (
        len(df),
        tuple(relevant),
        str({c: str(df[c].dtype) for c in relevant}),
        content_hash,
    )
    config_fp = _build_sidecar_fingerprint(config, null_handling, adaptive_date_grains)
    return (data_fp, config_fp)


_MAX_AGG_CACHE = 5


def _materialize_threshold_hybrid_cached(
    filtered_data: Any,
    config: "PivotConfig",
    null_handling: Any,
    original_column_types: dict | None,
    adaptive_date_grains: dict[str, str] | None,
    agg_cache: "OrderedDict[tuple, _AggCacheEntry]",
    remapped_data: Any | None = None,
    remapped_column_types: dict | None = None,
) -> _AggCacheEntry:
    """Lookup or compute all three server-side aggregation results.

    On a cache miss, runs all three computations and stores the combined entry.
    On a hit, refreshes LRU order and returns the cached entry immediately.

    ``remapped_data`` is the output of ``_apply_member_groups`` — the DataFrame
    with grouped member values replaced by group names.  When provided,
    ``_prepare_threshold_hybrid_frame`` and ``_compute_hybrid_totals`` operate
    on it instead of ``filtered_data``.  ``remapped_column_types`` is a copy of
    ``original_column_types`` with date types removed for any field that was
    fully resolved to strings by ``_apply_member_groups``, so those helpers do
    not attempt to re-apply temporal bucketing to group-name strings.

    INVARIANT: must only be called when use_threshold_hybrid is True.
    Calling on a client_only path would store pre-aggregated frames and risk
    returning them on a later hybrid run that shares the same cache key.

    Cache entries hold the original DataFrame instances.  Downstream code must
    treat ``materialized_data`` as read-only; in-place mutation would corrupt
    later cache hits.
    """
    key = _make_agg_cache_key(
        filtered_data, config, null_handling, adaptive_date_grains
    )
    entry = agg_cache.get(key)
    if entry is not None:
        agg_cache.move_to_end(key)
        return entry
    agg_df = remapped_data if remapped_data is not None else filtered_data
    agg_types = (
        remapped_column_types
        if remapped_column_types is not None
        else original_column_types
    )
    materialized = _prepare_threshold_hybrid_frame(
        agg_df,
        config,
        null_handling,
        agg_types,
        adaptive_grains=adaptive_date_grains,
    )
    totals = _compute_hybrid_totals(
        agg_df,
        config,
        null_handling,
        agg_types,
        adaptive_grains=adaptive_date_grains,
    )
    filter_vals = _compute_filter_field_values(
        filtered_data,
        config,
        null_handling,
        original_column_types,
        adaptive_grains=adaptive_date_grains,
    )
    if len(agg_cache) >= _MAX_AGG_CACHE:
        agg_cache.popitem(last=False)  # evict oldest (LRU)
    entry = _AggCacheEntry(
        materialized_data=materialized,
        hybrid_totals=totals,
        filter_field_values=filter_vals,
    )
    agg_cache[key] = entry
    return entry


def _sidecar_agg_func(
    agg: str,
    series: Any,
    field: str | None = None,
    null_handling: Any = None,
) -> Any:
    """Compute a single aggregate on a pandas Series for sidecar totals.

    Applies pd.to_numeric coercion for numeric aggs to match the frontend's
    toNumber() semantics (non-numeric strings are dropped).
    """
    if agg == "count_distinct":
        if field is not None and _get_null_mode(field, null_handling) == "zero":
            return series.fillna(0).nunique()
        return series.nunique()
    numeric = (
        _coerce_measure_series(series, field, null_handling)
        if field is not None
        else pd.to_numeric(series, errors="coerce")
    )
    if agg == "avg":
        return numeric.mean()
    if agg == "median":
        return numeric.median()
    if agg == "percentile_90":
        return numeric.quantile(0.9)
    if agg == "first":
        clean = numeric.dropna()
        return clean.iloc[0] if len(clean) > 0 else None
    if agg == "last":
        clean = numeric.dropna()
        return clean.iloc[-1] if len(clean) > 0 else None
    return None


def _first_valid(x: Any) -> Any:
    """Return first non-NaN element of a Series, or NaN if empty after dropna."""
    clean = x.dropna()
    return clean.iloc[0] if len(clean) else float("nan")


def _last_valid(x: Any) -> Any:
    """Return last non-NaN element of a Series, or NaN if empty after dropna."""
    clean = x.dropna()
    return clean.iloc[-1] if len(clean) else float("nan")


def _build_sidecar_named_agg(
    group_cols: list[str],
    sidecar_fields: dict[str, str],
    df: Any,
    null_handling: Any,
) -> tuple[Any, dict, list[str], dict[str, str]]:
    """Build a NamedAgg dict for vectorised sidecar aggregation.

    Returns ``(working_df, named_agg_dict, avg_fields, output_map)``.

    *working_df* contains group_cols + pre-processed value columns.
    *avg_fields* tracks the **output** column names for avg pairs (after
    aliasing); callers pass this to ``_apply_avg_cols``.
    *output_map* maps each original ``vf`` to its internal output column
    name in the aggregated DataFrame.  When ``vf`` appears in both
    ``group_cols`` and ``sidecar_fields``, ``reset_index()`` would produce
    two columns with the same name and raise ``ValueError: cannot insert
    <vf>, already exists``.  The alias ``{vf}__val`` avoids the collision.
    Callers must use ``output_map[vf]`` to read the aggregated value for
    field ``vf`` rather than ``vf`` directly.
    """
    collision_set = frozenset(group_cols) & frozenset(sidecar_fields)
    needed_cols = list(dict.fromkeys([*group_cols, *sidecar_fields]))
    working = df[needed_cols].copy()
    named: dict = {}
    avg_fields: list[str] = []  # output names (post-alias)
    output_map: dict[str, str] = {}  # vf → internal output column name

    for vf, agg in sidecar_fields.items():
        # Alias output when this field is also a groupby dimension to avoid
        # the duplicate-column ValueError from reset_index().
        out = f"{vf}__val" if vf in collision_set else vf
        output_map[vf] = out

        if agg == "avg":
            working[vf] = _coerce_measure_series(working[vf], vf, null_handling)
            named[f"{out}__sum"] = pd.NamedAgg(column=vf, aggfunc="sum")
            named[f"{out}__cnt"] = pd.NamedAgg(column=vf, aggfunc="count")
            avg_fields.append(out)  # track the output alias, not vf
        elif agg == "median":
            working[vf] = _coerce_measure_series(working[vf], vf, null_handling)
            named[out] = pd.NamedAgg(column=vf, aggfunc="median")
        elif agg == "percentile_90":
            working[vf] = _coerce_measure_series(working[vf], vf, null_handling)
            named[out] = pd.NamedAgg(column=vf, aggfunc=lambda x: x.quantile(0.9))
        elif agg == "first":
            working[vf] = _coerce_measure_series(working[vf], vf, null_handling)
            named[out] = pd.NamedAgg(column=vf, aggfunc=_first_valid)
        elif agg == "last":
            working[vf] = _coerce_measure_series(working[vf], vf, null_handling)
            named[out] = pd.NamedAgg(column=vf, aggfunc=_last_valid)
        elif agg == "count_distinct":
            working[vf] = _resolve_count_series(working[vf], vf, null_handling)
            named[out] = pd.NamedAgg(column=vf, aggfunc="nunique")

    return working, named, avg_fields, output_map


def _apply_avg_cols(agg_df: Any, avg_fields: list[str]) -> Any:
    """Post-process avg sum/count pairs into a single average column.

    *avg_fields* contains the **output** (possibly aliased) column names
    produced by ``_build_sidecar_named_agg`` — i.e. ``{vf}__val`` for
    collision fields, ``{vf}`` otherwise.
    """
    for out in avg_fields:
        cnt = agg_df[f"{out}__cnt"].astype("float64")
        agg_df[out] = agg_df[f"{out}__sum"].astype("float64").div(cnt).where(cnt > 0)
        agg_df = agg_df.drop(columns=[f"{out}__sum", f"{out}__cnt"])
    return agg_df


def _sidecar_groupby_agg(
    df: Any,
    group_cols: list[str],
    sidecar_fields: dict[str, str],
    null_handling: Any = None,
) -> list[dict[str, Any]]:
    """Vectorised groupby + aggregate for sidecar total entries.

    Uses ``_build_sidecar_named_agg`` for C-extension speed instead of
    iterating groups in Python.  ``to_dict("records")`` is used for
    key extraction so that column names with spaces, punctuation, or other
    unusual characters are handled safely.
    """
    if not group_cols or not sidecar_fields:
        return []
    working, named, avg_fields, output_map = _build_sidecar_named_agg(
        group_cols, sidecar_fields, df, null_handling
    )
    agg_df = (
        working.groupby(group_cols, dropna=False, observed=True, sort=False)
        .agg(**named)
        .reset_index()
    )
    agg_df = _apply_avg_cols(agg_df, avg_fields)
    out_cols = [output_map[vf] for vf in sidecar_fields]
    entries: list[dict[str, Any]] = []
    for record in agg_df[group_cols + out_cols].to_dict("records"):
        key = [str(record[c]) for c in group_cols]
        values = {
            vf: _normalize_sidecar_value(record[output_map[vf]])
            for vf in sidecar_fields
        }
        entries.append({"key": key, "values": values})
    return entries


def _compute_hybrid_totals(
    df: Any,
    config: PivotConfig,
    null_handling: Any,
    column_types: dict[str, str] | None = None,
    adaptive_grains: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """Build the hybrid_totals sidecar dict with pre-computed totals."""
    aggregation = config.get("aggregation", {})
    rows = config.get("rows", [])
    columns = config.get("columns", [])
    synth_sources = _get_synthetic_source_fields(config.get("synthetic_measures"))
    df_cols = set(df.columns)
    all_value_fields = [
        f
        for f in dict.fromkeys(list(config.get("values", [])) + synth_sources)
        if f in df_cols
    ]
    show_subtotals = config.get("show_subtotals", False)
    date_grains = config.get("date_grains", {})
    auto_date_hierarchy = config.get("auto_date_hierarchy", True)

    sidecar_fields = {
        vf: agg
        for vf in all_value_fields
        if (agg := aggregation.get(vf, "sum")) in _SIDECAR_REQUIRED_AGGS
    }
    remap_only_fields = {
        vf: agg
        for vf in all_value_fields
        if (agg := aggregation.get(vf, "sum")) in ("count", "count_distinct")
        and vf not in sidecar_fields
    }

    if not sidecar_fields and not remap_only_fields:
        return None

    if not sidecar_fields:
        return {
            "sidecar_fingerprint": _build_sidecar_fingerprint(
                config,
                null_handling,
                adaptive_date_grains=adaptive_grains,
            ),
            "grand": {},
            "row": [],
            "col": [],
        }

    all_dims = rows + columns
    working = _normalize_dim_values(
        df,
        all_dims,
        null_handling,
        column_types,
        rows=rows,
        columns=columns,
        auto_date_hierarchy=auto_date_hierarchy,
        date_grains=date_grains,
        adaptive_grains=adaptive_grains,
    )
    working = _resolve_and_filter(
        working,
        config.get("filters", {}),
        null_handling,
        column_types,
        rows=rows,
        columns=columns,
        auto_date_hierarchy=auto_date_hierarchy,
        date_grains=date_grains,
        adaptive_grains=adaptive_grains,
    )

    fingerprint = _build_sidecar_fingerprint(
        config,
        null_handling,
        adaptive_date_grains=adaptive_grains,
    )

    grand: dict[str, int | float | None] = {}
    for field, agg in sidecar_fields.items():
        val = _sidecar_agg_func(agg, working[field], field, null_handling)
        grand[field] = _normalize_sidecar_value(val)

    row_entries = (
        _sidecar_groupby_agg(working, rows, sidecar_fields, null_handling)
        if rows
        else []
    )
    col_entries = (
        _sidecar_groupby_agg(working, columns, sidecar_fields, null_handling)
        if columns
        else []
    )

    result: dict[str, Any] = {
        "sidecar_fingerprint": fingerprint,
        "grand": grand,
        "row": row_entries,
        "col": col_entries,
    }

    if len(columns) >= 2:
        col_prefix = columns[:1]
        col_prefix_entries: list[dict[str, Any]] = []
        col_prefix_grand_entries: list[dict[str, Any]] = []

        if rows:
            grp_cols_cp = rows + col_prefix
            wk_cp, named_cp, avg_cp, omap_cp = _build_sidecar_named_agg(
                grp_cols_cp, sidecar_fields, working, null_handling
            )
            agg_cp = (
                wk_cp.groupby(grp_cols_cp, dropna=False, observed=True, sort=False)
                .agg(**named_cp)
                .reset_index()
            )
            agg_cp = _apply_avg_cols(agg_cp, avg_cp)
            out_cols_cp = [omap_cp[vf] for vf in sidecar_fields]
            for rec in agg_cp[grp_cols_cp + out_cols_cp].to_dict("records"):
                parts = [str(rec[c]) for c in grp_cols_cp]
                row_key = parts[: len(rows)]
                cp_key = parts[len(rows) :]
                vals = {
                    vf: _normalize_sidecar_value(rec[omap_cp[vf]])
                    for vf in sidecar_fields
                }
                col_prefix_entries.append(
                    {"key": cp_key, "row": row_key, "values": vals}
                )

        wk_cpg, named_cpg, avg_cpg, omap_cpg = _build_sidecar_named_agg(
            col_prefix, sidecar_fields, working, null_handling
        )
        agg_cpg = (
            wk_cpg.groupby(col_prefix, dropna=False, observed=True, sort=False)
            .agg(**named_cpg)
            .reset_index()
        )
        agg_cpg = _apply_avg_cols(agg_cpg, avg_cpg)
        out_cols_cpg = [omap_cpg[vf] for vf in sidecar_fields]
        for rec in agg_cpg[col_prefix + out_cols_cpg].to_dict("records"):
            cp_key = [str(rec[c]) for c in col_prefix]
            vals_grand = {
                vf: _normalize_sidecar_value(rec[omap_cpg[vf]]) for vf in sidecar_fields
            }
            col_prefix_grand_entries.append({"key": cp_key, "values": vals_grand})

        result["col_prefix"] = col_prefix_entries
        result["col_prefix_grand"] = col_prefix_grand_entries

    # Temporal parent sidecar entries for collapsed hierarchy aggregation.
    # For each temporal column field with hierarchy (grain finer than year),
    # compute parent-bucket aggregates preserving sibling column dimensions.
    if columns:
        temporal_parent_entries: list[dict[str, Any]] = []
        temporal_parent_grand_entries: list[dict[str, Any]] = []
        for temporal_idx, col_field in enumerate(columns):
            col_type = (column_types or {}).get(col_field)
            if col_type not in ("date", "datetime"):
                continue
            effective_grain = _get_effective_date_grain(
                col_field,
                rows,
                columns,
                date_grains,
                auto_date_hierarchy,
                column_types,
                adaptive_grains,
            )
            if not effective_grain or effective_grain == "year":
                continue
            hierarchy_levels = _get_temporal_hierarchy_levels(effective_grain)
            for parent_grain in hierarchy_levels[:-1]:
                groupby_cols = list(columns)
                parent_series = working[col_field].apply(
                    lambda v, _pg=parent_grain: _rebucket_temporal_string(
                        str(v) if not pd.isna(v) else "",
                        _pg,
                    )
                )
                tp_col_name = f"__tp_{col_field}_{parent_grain}__"
                working[tp_col_name] = parent_series
                groupby_cols[temporal_idx] = tp_col_name

                if rows:
                    grp_tp = rows + groupby_cols
                    wk_tp, named_tp, avg_tp, omap_tp = _build_sidecar_named_agg(
                        grp_tp, sidecar_fields, working, null_handling
                    )
                    agg_tp = (
                        wk_tp.groupby(grp_tp, dropna=False, observed=True, sort=False)
                        .agg(**named_tp)
                        .reset_index()
                    )
                    agg_tp = _apply_avg_cols(agg_tp, avg_tp)
                    out_cols_tp = [omap_tp[vf] for vf in sidecar_fields]
                    for rec in agg_tp[grp_tp + out_cols_tp].to_dict("records"):
                        parts = [str(rec[c]) for c in grp_tp]
                        row_key = parts[: len(rows)]
                        col_key = parts[len(rows) :]
                        col_key[temporal_idx] = (
                            f"tp:{col_field}:{col_key[temporal_idx]}"
                        )
                        vals_tp = {
                            vf: _normalize_sidecar_value(rec[omap_tp[vf]])
                            for vf in sidecar_fields
                        }
                        temporal_parent_entries.append(
                            {
                                "row": row_key,
                                "col": col_key,
                                "field": col_field,
                                "grain": parent_grain,
                                "values": vals_tp,
                            }
                        )

                wk_tpg, named_tpg, avg_tpg, omap_tpg = _build_sidecar_named_agg(
                    groupby_cols, sidecar_fields, working, null_handling
                )
                agg_tpg = (
                    wk_tpg.groupby(
                        groupby_cols, dropna=False, observed=True, sort=False
                    )
                    .agg(**named_tpg)
                    .reset_index()
                )
                agg_tpg = _apply_avg_cols(agg_tpg, avg_tpg)
                out_cols_tpg = [omap_tpg[vf] for vf in sidecar_fields]
                for rec in agg_tpg[groupby_cols + out_cols_tpg].to_dict("records"):
                    col_key_g = [str(rec[c]) for c in groupby_cols]
                    col_key_g[temporal_idx] = (
                        f"tp:{col_field}:{col_key_g[temporal_idx]}"
                    )
                    vals_tp_g = {
                        vf: _normalize_sidecar_value(rec[omap_tpg[vf]])
                        for vf in sidecar_fields
                    }
                    temporal_parent_grand_entries.append(
                        {
                            "col": col_key_g,
                            "field": col_field,
                            "grain": parent_grain,
                            "values": vals_tp_g,
                        }
                    )

                working = working.drop(columns=[tp_col_name])

        if temporal_parent_entries:
            result["temporal_parent"] = temporal_parent_entries
        if temporal_parent_grand_entries:
            result["temporal_parent_grand"] = temporal_parent_grand_entries

    if rows:
        temporal_row_parent_entries: list[dict[str, Any]] = []
        temporal_row_parent_grand_entries: list[dict[str, Any]] = []
        for temporal_idx, row_field in enumerate(rows):
            col_type = (column_types or {}).get(row_field)
            if col_type not in ("date", "datetime"):
                continue
            effective_grain = _get_effective_date_grain(
                row_field,
                rows,
                columns,
                date_grains,
                auto_date_hierarchy,
                column_types,
                adaptive_grains,
            )
            if not effective_grain or effective_grain == "year":
                continue
            hierarchy_levels = _get_temporal_hierarchy_levels(effective_grain)
            for parent_grain in hierarchy_levels[:-1]:
                groupby_rows = list(rows)
                parent_series = working[row_field].apply(
                    lambda v, _pg=parent_grain: _rebucket_temporal_string(
                        str(v) if not pd.isna(v) else "",
                        _pg,
                    )
                )
                tp_col_name = f"__trp_{row_field}_{parent_grain}__"
                working[tp_col_name] = parent_series
                groupby_rows[temporal_idx] = tp_col_name

                def _vec_row_parent_entries(
                    group_cols: list[str],
                    col_key_transform: Any = None,
                ) -> None:
                    """Vectorised row-parent aggregation into temporal_row_parent_entries."""
                    wk_trp, named_trp, avg_trp, omap_trp = _build_sidecar_named_agg(
                        group_cols, sidecar_fields, working, null_handling
                    )
                    agg_trp = (
                        wk_trp.groupby(
                            group_cols, dropna=False, observed=True, sort=False
                        )
                        .agg(**named_trp)
                        .reset_index()
                    )
                    agg_trp = _apply_avg_cols(agg_trp, avg_trp)
                    out_cols_trp = [omap_trp[vf] for vf in sidecar_fields]
                    for rec in agg_trp[group_cols + out_cols_trp].to_dict("records"):
                        parts = [str(rec[c]) for c in group_cols]
                        row_key = parts[: len(rows)]
                        row_key[temporal_idx] = (
                            f"tp:{row_field}:{row_key[temporal_idx]}"
                        )
                        raw_col = parts[len(rows) :]
                        col_key = (
                            col_key_transform(raw_col) if col_key_transform else raw_col
                        )
                        vals_trp = {
                            vf: _normalize_sidecar_value(rec[omap_trp[vf]])
                            for vf in sidecar_fields
                        }
                        temporal_row_parent_entries.append(
                            {
                                "row": row_key,
                                "col": col_key,
                                "field": row_field,
                                "grain": parent_grain,
                                "values": vals_trp,
                            }
                        )

                _vec_row_parent_entries(groupby_rows + columns)

                if len(columns) >= 2:
                    for depth in range(1, len(columns)):
                        _vec_row_parent_entries(groupby_rows + columns[:depth])

                for col_temporal_idx, col_field in enumerate(columns):
                    col_type = (column_types or {}).get(col_field)
                    if col_type not in ("date", "datetime"):
                        continue
                    col_effective_grain = _get_effective_date_grain(
                        col_field,
                        rows,
                        columns,
                        date_grains,
                        auto_date_hierarchy,
                        column_types,
                        adaptive_grains,
                    )
                    if not col_effective_grain or col_effective_grain == "year":
                        continue
                    col_hierarchy_levels = _get_temporal_hierarchy_levels(
                        col_effective_grain
                    )
                    for col_parent_grain in col_hierarchy_levels[:-1]:
                        groupby_cols = list(columns)
                        parent_col_series = working[col_field].apply(
                            lambda v, _pg=col_parent_grain: _rebucket_temporal_string(
                                str(v) if not pd.isna(v) else "",
                                _pg,
                            )
                        )
                        col_tp_name = f"__trp_col_{col_field}_{col_parent_grain}__"
                        working[col_tp_name] = parent_col_series
                        groupby_cols[col_temporal_idx] = col_tp_name
                        _vec_row_parent_entries(
                            groupby_rows + groupby_cols,
                            col_key_transform=lambda col_parts,
                            _idx=col_temporal_idx,
                            _field=col_field: [
                                *col_parts[:_idx],
                                f"tp:{_field}:{col_parts[_idx]}",
                                *col_parts[_idx + 1 :],
                            ],
                        )
                        working = working.drop(columns=[col_tp_name])

                # Temporal row-parent grand totals (no column dimension)
                wk_trpg, named_trpg, avg_trpg, omap_trpg = _build_sidecar_named_agg(
                    groupby_rows, sidecar_fields, working, null_handling
                )
                agg_trpg = (
                    wk_trpg.groupby(
                        groupby_rows, dropna=False, observed=True, sort=False
                    )
                    .agg(**named_trpg)
                    .reset_index()
                )
                agg_trpg = _apply_avg_cols(agg_trpg, avg_trpg)
                out_cols_trpg = [omap_trpg[vf] for vf in sidecar_fields]
                for rec in agg_trpg[groupby_rows + out_cols_trpg].to_dict("records"):
                    row_key_g = [str(rec[c]) for c in groupby_rows]
                    row_key_g[temporal_idx] = (
                        f"tp:{row_field}:{row_key_g[temporal_idx]}"
                    )
                    vals_trp_g = {
                        vf: _normalize_sidecar_value(rec[omap_trpg[vf]])
                        for vf in sidecar_fields
                    }
                    temporal_row_parent_grand_entries.append(
                        {
                            "row": row_key_g,
                            "field": row_field,
                            "grain": parent_grain,
                            "values": vals_trp_g,
                        }
                    )

                working = working.drop(columns=[tp_col_name])

        if temporal_row_parent_entries:
            result["temporal_row_parent"] = temporal_row_parent_entries
        if temporal_row_parent_grand_entries:
            result["temporal_row_parent_grand"] = temporal_row_parent_grand_entries

    if show_subtotals and len(rows) >= 2:
        subtotal_entries: list[dict[str, Any]] = []
        cross_subtotal_entries: list[dict[str, Any]] = []

        for depth in range(1, len(rows)):
            row_prefix = rows[:depth]

            if columns:
                grp_sub = row_prefix + columns
                wk_sub, named_sub, avg_sub, omap_sub = _build_sidecar_named_agg(
                    grp_sub, sidecar_fields, working, null_handling
                )
                agg_sub = (
                    wk_sub.groupby(grp_sub, dropna=False, observed=True, sort=False)
                    .agg(**named_sub)
                    .reset_index()
                )
                agg_sub = _apply_avg_cols(agg_sub, avg_sub)
                out_cols_sub = [omap_sub[vf] for vf in sidecar_fields]
                for rec in agg_sub[grp_sub + out_cols_sub].to_dict("records"):
                    parts = [str(rec[c]) for c in grp_sub]
                    rp = parts[:depth]
                    ck = parts[depth:]
                    vals_sub = {
                        vf: _normalize_sidecar_value(rec[omap_sub[vf]])
                        for vf in sidecar_fields
                    }
                    subtotal_entries.append({"key": rp, "col": ck, "values": vals_sub})

            wk_rt, named_rt, avg_rt, omap_rt = _build_sidecar_named_agg(
                row_prefix, sidecar_fields, working, null_handling
            )
            agg_rt = (
                wk_rt.groupby(row_prefix, dropna=False, observed=True, sort=False)
                .agg(**named_rt)
                .reset_index()
            )
            agg_rt = _apply_avg_cols(agg_rt, avg_rt)
            out_cols_rt = [omap_rt[vf] for vf in sidecar_fields]
            for rec in agg_rt[row_prefix + out_cols_rt].to_dict("records"):
                parts_rt = [str(rec[c]) for c in row_prefix]
                vals_rt = {
                    vf: _normalize_sidecar_value(rec[omap_rt[vf]])
                    for vf in sidecar_fields
                }
                subtotal_entries.append({"key": parts_rt, "col": [], "values": vals_rt})

            if len(columns) >= 2:
                col_prefix = columns[:1]
                grp_cross = row_prefix + col_prefix
                wk_cross, named_cross, avg_cross, omap_cross = _build_sidecar_named_agg(
                    grp_cross, sidecar_fields, working, null_handling
                )
                agg_cross = (
                    wk_cross.groupby(grp_cross, dropna=False, observed=True, sort=False)
                    .agg(**named_cross)
                    .reset_index()
                )
                agg_cross = _apply_avg_cols(agg_cross, avg_cross)
                out_cols_cross = [omap_cross[vf] for vf in sidecar_fields]
                for rec in agg_cross[grp_cross + out_cols_cross].to_dict("records"):
                    parts_c = [str(rec[c]) for c in grp_cross]
                    rp_c = parts_c[:depth]
                    cp_c = parts_c[depth:]
                    vals_cross = {
                        vf: _normalize_sidecar_value(rec[omap_cross[vf]])
                        for vf in sidecar_fields
                    }
                    cross_subtotal_entries.append(
                        {"key": rp_c, "col_prefix": cp_c, "values": vals_cross}
                    )

        result["subtotals"] = subtotal_entries
        result["cross_subtotals"] = cross_subtotal_entries

    return result


def _compute_hybrid_drilldown(
    df: Any,
    drilldown_request: DrilldownRequest,
    null_handling: Any = None,
    dims: list[str] | None = None,
    config_filters: dict[str, dict] | None = None,
    page_size: int = _DRILLDOWN_PAGE_SIZE,
    column_types: dict[str, str] | None = None,
    rows: list[str] | None = None,
    columns: list[str] | None = None,
    auto_date_hierarchy: bool = True,
    date_grains: dict[str, str | None] | None = None,
    adaptive_grains: dict[str, str] | None = None,
    member_groups: list[MemberGroup] | None = None,
) -> tuple[list[dict[str, Any]], list[str], int, int]:
    """Filter the original DataFrame for a hybrid-mode drill-down request.

    Uses resolved-dimension semantics (matching _resolveDimKey on the
    frontend) so that filter values like "(null)" align correctly with
    null_handling modes.  Applies config-level dimension filters first
    (matching _shouldIncludeRow), then cell-click filters.

    When ``member_groups`` is provided, uses the positional-mask approach so
    that the drilldown panel shows the original raw member values (e.g.
    "Northeast", "Southeast") rather than the group name ("East Coast"):
      1. Build ``remapped`` from ``df`` via ``_apply_member_groups``.
      2. Apply ``_resolve_and_filter`` on ``remapped`` (config-level filters
         reference group names, which are already in the remapped column).
      3. Apply the cell-path filter mask on the remapped frame to locate
         matching row *positions*.
      4. Return ``df.iloc[kept_positions]`` — raw original rows — so raw
         member values appear in the drilldown panel.
    This avoids ``isin`` expansion and is safe for non-unique DataFrame indices.

    Returns (records_list, column_names, total_matching_count, page).
    """
    filters: dict[str, str] = drilldown_request.get("filters", {})
    page: int = max(0, int(drilldown_request.get("page", 0)))
    sort_column = drilldown_request.get("sortColumn")
    sort_direction = drilldown_request.get("sortDirection")

    if member_groups:
        # --- Positional-mask approach ---
        # remapped is a copy; df is not mutated.
        remapped, remapped_fields = _apply_member_groups(
            df,
            member_groups,
            column_types=column_types,
            null_handling=null_handling,
            rows=rows,
            columns=columns,
            date_grains=date_grains,
            adaptive_grains=adaptive_grains,
        )
        # Build column_types view with date types removed for remapped fields
        # so _resolve_and_filter doesn't fail on group-name strings.
        remapped_col_types = (
            {k: v for k, v in column_types.items() if k not in remapped_fields}
            if column_types and remapped_fields
            else column_types
        )
        # Attach positional index BEFORE filtering so positions stay aligned.
        pos_range = pd.RangeIndex(len(df))
        remapped_with_pos = remapped.assign(__row_pos__=pos_range.values)

        # Apply config-level filters on remapped (filter values reference group names).
        remapped_filtered = _resolve_and_filter(
            remapped_with_pos,
            config_filters or {},
            null_handling,
            column_types=remapped_col_types,
            rows=rows,
            columns=columns,
            auto_date_hierarchy=auto_date_hierarchy,
            date_grains=date_grains,
            adaptive_grains=adaptive_grains,
        )

        # Apply cell-path mask on remapped_filtered.
        cell_mask = pd.Series(True, index=remapped_filtered.index)
        for col, val in filters.items():
            if col not in remapped_filtered.columns:
                continue
            mode = _get_null_mode(col, null_handling)
            # Use remapped_col_types so group-name string cols are not re-bucketed.
            col_type = remapped_col_types.get(col) if remapped_col_types else None
            grain = _get_effective_date_grain(
                col,
                rows,
                columns,
                date_grains,
                auto_date_hierarchy,
                remapped_col_types,
                adaptive_grains=adaptive_grains,
            )
            resolved = _resolve_dim_value_series(
                remapped_filtered[col], col_type, mode, grain
            )
            cell_mask &= resolved == str(val)

        matched = remapped_filtered[cell_mask]
        kept_positions = matched["__row_pos__"].values.astype(int)
        total_count = len(kept_positions)

        # Return raw rows from df using positional indexing (safe for any index).
        filtered = df.iloc[kept_positions].reset_index(drop=True)

        # Sort on the raw filtered frame (raw values, not group names).
        if (
            sort_column
            and sort_direction in ("asc", "desc")
            and sort_column in filtered.columns
        ):
            sort_key = sort_column
            temp_sort_column: str | None = None
            raw_col_type = column_types.get(sort_column) if column_types else None
            if raw_col_type in ("date", "datetime"):
                temp_sort_column = "__drilldown_sort_key__"
                while temp_sort_column in filtered.columns:
                    temp_sort_column += "_"
                filtered = filtered.assign(
                    **{
                        temp_sort_column: pd.to_datetime(
                            filtered[sort_column], errors="coerce"
                        )
                    }
                )
                sort_key = temp_sort_column
            elif raw_col_type in ("integer", "float"):
                temp_sort_column = "__drilldown_sort_key__"
                while temp_sort_column in filtered.columns:
                    temp_sort_column += "_"
                filtered = filtered.assign(
                    **{
                        temp_sort_column: pd.to_numeric(
                            filtered[sort_column], errors="coerce"
                        )
                    }
                )
                sort_key = temp_sort_column
            filtered = filtered.sort_values(
                by=sort_key,
                ascending=sort_direction == "asc",
                kind="mergesort",
                na_position="last",
            )
            if temp_sort_column is not None:
                filtered = filtered.drop(columns=[temp_sort_column])

        offset = page * page_size
        page_slice = filtered.iloc[offset : offset + page_size]
        records = json.loads(page_slice.to_json(orient="records", date_format="iso"))
        return records, list(page_slice.columns), total_count, page

    # --- Standard (no member_groups) path ---
    working = _resolve_and_filter(
        df,
        config_filters or {},
        null_handling,
        column_types=column_types,
        rows=rows,
        columns=columns,
        auto_date_hierarchy=auto_date_hierarchy,
        date_grains=date_grains,
        adaptive_grains=adaptive_grains,
    )

    mask = pd.Series(True, index=working.index)
    for col, val in filters.items():
        if col not in working.columns:
            continue
        mode = _get_null_mode(col, null_handling)
        col_type = column_types.get(col) if column_types else None
        grain = _get_effective_date_grain(
            col,
            rows,
            columns,
            date_grains,
            auto_date_hierarchy,
            column_types,
            adaptive_grains=adaptive_grains,
        )
        resolved = _resolve_dim_value_series(working[col], col_type, mode, grain)
        mask &= resolved == str(val)
    filtered = working[mask]
    total_count = len(filtered)
    if (
        sort_column
        and sort_direction in ("asc", "desc")
        and sort_column in filtered.columns
    ):
        sort_key = sort_column
        temp_sort_column: str | None = None
        col_type = column_types.get(sort_column) if column_types else None
        if col_type in ("date", "datetime"):
            temp_sort_column = "__drilldown_sort_key__"
            while temp_sort_column in filtered.columns:
                temp_sort_column += "_"
            filtered = filtered.assign(
                **{
                    temp_sort_column: pd.to_datetime(
                        filtered[sort_column], errors="coerce"
                    )
                }
            )
            sort_key = temp_sort_column
        elif col_type in ("integer", "float"):
            temp_sort_column = "__drilldown_sort_key__"
            while temp_sort_column in filtered.columns:
                temp_sort_column += "_"
            filtered = filtered.assign(
                **{
                    temp_sort_column: pd.to_numeric(
                        filtered[sort_column], errors="coerce"
                    )
                }
            )
            sort_key = temp_sort_column

        filtered = filtered.sort_values(
            by=sort_key,
            ascending=sort_direction == "asc",
            kind="mergesort",
            na_position="last",
        )
        if temp_sort_column is not None:
            filtered = filtered.drop(columns=[temp_sort_column])
    offset = page * page_size
    page_slice = filtered.iloc[offset : offset + page_size]
    records = json.loads(page_slice.to_json(orient="records", date_format="iso"))
    return records, list(page_slice.columns), total_count, page


_FORMULA_KNOWN_FUNCTIONS: dict[str, tuple[int, int]] = {
    "abs": (1, 1),
    "min": (2, 2),
    "max": (2, 2),
    "round": (1, 2),
    "if": (3, 3),
}

_FORMULA_TOKEN_RE = re.compile(
    r"""
    \s+                          |  # whitespace
    "([^"]*)"                    |  # quoted field ref (group 1)
    (\d+(?:\.\d+)?)              |  # number literal (group 2)
    ([a-zA-Z_]\w*)               |  # identifier/function (group 3)
    ([+\-*/%<>=!&|^~?:,()]+)    |  # operators/punctuation (group 4)
    (.)                             # anything else → error (group 5)
    """,
    re.VERBOSE,
)

_FORMULA_ALLOWED_IDENTS = {"true", "false", "E", "PI"}
_FORMULA_OPERATOR_IDENTS = {"and", "or", "not"}
_BINARY_ONLY_OPS = {"*", "/", "%", "^", "==", "!=", "<=", ">="}

_OP_SPLIT_RE = re.compile(r"[!=<>]=|.")


def _split_op_tokens(ops: str) -> list[str]:
    """Split a run of operator characters into meaningful tokens like ** or <=."""
    return _OP_SPLIT_RE.findall(ops)


def _validate_formula(formula: str) -> list[str]:
    """Validate formula syntax and return extracted field references.

    Raises ValueError on syntax errors, unknown identifiers, or wrong arity.
    """
    stripped = formula.strip()
    if not stripped:
        raise ValueError("Formula is empty")

    refs: list[str] = []
    paren_depth = 0
    prev_is_op = True
    func_call_stack: list[tuple[str, int]] = []
    pending_func: str | None = None

    for m in _FORMULA_TOKEN_RE.finditer(stripped):
        if m.group(0).isspace():
            continue

        if m.group(5) is not None:
            raise ValueError(f"Unexpected character: {m.group(5)!r}")

        if m.group(1) is not None:
            refs.append(m.group(1))
            prev_is_op = False
            pending_func = None
            continue

        if m.group(2) is not None:
            prev_is_op = False
            pending_func = None
            continue

        if m.group(3) is not None:
            name = m.group(3)
            if name in _FORMULA_KNOWN_FUNCTIONS:
                pending_func = name
                prev_is_op = False
            elif name in _FORMULA_OPERATOR_IDENTS:
                if name in ("and", "or"):
                    if prev_is_op:
                        raise ValueError(f"Unexpected '{name}' — missing operand")
                prev_is_op = True
                pending_func = None
            elif name in _FORMULA_ALLOWED_IDENTS:
                pending_func = None
                prev_is_op = False
            else:
                raise ValueError(
                    f"Unknown identifier '{name}'. Wrap field names in quotes"
                    f" or use a supported function: {sorted(_FORMULA_KNOWN_FUNCTIONS)}"
                )
            continue

        ops = m.group(4)
        if ops is not None:
            op_tokens = _split_op_tokens(ops)
            for tok in op_tokens:
                if tok == "(":
                    paren_depth += 1
                    if pending_func is not None:
                        func_call_stack.append((pending_func, 0))
                        pending_func = None
                    else:
                        func_call_stack.append(("", 0))
                    prev_is_op = True
                elif tok == ")":
                    if paren_depth <= 0:
                        raise ValueError("Unmatched closing parenthesis")
                    paren_depth -= 1
                    if func_call_stack:
                        fn_name, arg_count = func_call_stack.pop()
                        if not prev_is_op:
                            arg_count += 1
                        if fn_name and fn_name in _FORMULA_KNOWN_FUNCTIONS:
                            min_a, max_a = _FORMULA_KNOWN_FUNCTIONS[fn_name]
                            if arg_count < min_a or arg_count > max_a:
                                expected = (
                                    f"exactly {min_a}"
                                    if min_a == max_a
                                    else f"{min_a}\u2013{max_a}"
                                )
                                raise ValueError(
                                    f"{fn_name}() expects {expected}"
                                    f" argument(s), got {arg_count}"
                                )
                    prev_is_op = False
                elif tok == ",":
                    if func_call_stack:
                        fn_name, arg_count = func_call_stack[-1]
                        if not prev_is_op:
                            arg_count += 1
                        func_call_stack[-1] = (fn_name, arg_count)
                    prev_is_op = True
                    pending_func = None
                    continue
                elif tok in _BINARY_ONLY_OPS:
                    if prev_is_op:
                        raise ValueError(
                            f"Unexpected operator '{tok}' — missing operand"
                        )
                    prev_is_op = True
                else:
                    prev_is_op = True
                pending_func = None
            continue

    if paren_depth != 0:
        raise ValueError("Unmatched opening parenthesis")

    if prev_is_op:
        raise ValueError("Formula ends with an operator — missing operand")

    if not refs:
        raise ValueError(
            'Formula must reference at least one field (e.g. \'"Revenue" / "Cost"\')'
        )

    return list(dict.fromkeys(refs))


def _get_synthetic_source_fields(
    synthetic_measures: list[dict[str, Any]] | None,
) -> list[str]:
    """Extract all source fields from synthetic measures (including formula refs)."""
    fields: list[str] = []
    for item in synthetic_measures or []:
        if item.get("operation") == "formula" and item.get("formula"):
            try:
                fields.extend(_validate_formula(item["formula"]))
            except ValueError:
                fields.extend(re.findall(r'"([^"]+)"', item["formula"]))
        else:
            num = item.get("numerator")
            den = item.get("denominator")
            if isinstance(num, str):
                fields.append(num)
            if isinstance(den, str):
                fields.append(den)
    return fields


def _normalize_aggregation_config(
    aggregation: str | dict[str, str] | None,
    values: list[str],
) -> dict[str, str]:
    """Normalize aggregation input to a canonical per-value map."""
    if not values:
        return {}
    if aggregation is None:
        return {value: "sum" for value in values}
    if isinstance(aggregation, str):
        if aggregation not in VALID_AGGREGATIONS:
            raise ValueError(
                f"aggregation must be one of {sorted(VALID_AGGREGATIONS)}, got {aggregation!r}"
            )
        return {value: aggregation for value in values}
    if not isinstance(aggregation, dict):
        raise TypeError(
            f"aggregation must be a str, dict[str, str], or None, got {type(aggregation).__name__}"
        )
    normalized: dict[str, str] = {}
    for value in values:
        agg = aggregation.get(value, "sum")
        if not isinstance(agg, str):
            raise TypeError(
                f"aggregation[{value!r}] must be a string, got {type(agg).__name__}"
            )
        if agg not in VALID_AGGREGATIONS:
            raise ValueError(
                f"aggregation[{value!r}] must be one of {sorted(VALID_AGGREGATIONS)}, got {agg!r}"
            )
        normalized[value] = agg
    return normalized


def _normalize_config_aggregation(config: Any) -> Any:
    """Normalize a config object's aggregation field in-place-compatible form."""
    if not isinstance(config, dict):
        return config
    values = config.get("values")
    value_list = (
        [v for v in values if isinstance(v, str)] if isinstance(values, list) else []
    )
    synth_fields = _get_synthetic_source_fields(config.get("synthetic_measures"))
    all_agg_fields = list(dict.fromkeys(value_list + synth_fields))
    normalized = dict(config)
    normalized["aggregation"] = _normalize_aggregation_config(
        normalized.get("aggregation"),
        all_agg_fields,
    )
    return normalized


def _stable_config_json(config: Any) -> str:
    """Serialize a config deterministically after aggregation normalization."""
    return json.dumps(
        _normalize_config_aggregation(config),
        sort_keys=True,
        separators=(",", ":"),
    )


def _resolve_config_to_send(
    session_state: Any,
    key: str,
    initial_config: PivotConfig,
) -> PivotConfig:
    """Resolve Python config vs persisted frontend config precedence.

    Preserve persisted user config across normal reruns, but when Python sends a
    new config for the same component key, prefer that new Python config.
    """
    tracker_key = f"{_PYTHON_CONFIG_STATE_PREFIX}{key}"
    initial_json = _stable_config_json(initial_config)

    previous_python_json = None
    try:
        previous_python_json = session_state.get(tracker_key)
    except (AttributeError, TypeError):
        previous_python_json = None

    persisted_config = None
    try:
        persisted_config = session_state.get(key, {}).get("config")
    except (AttributeError, TypeError):
        persisted_config = None

    normalized_persisted = (
        _normalize_config_aggregation(persisted_config)
        if persisted_config is not None
        else None
    )
    python_config_changed = (
        previous_python_json is not None and previous_python_json != initial_json
    )

    try:
        session_state[tracker_key] = initial_json
    except Exception:
        pass

    if normalized_persisted is None or python_config_changed:
        return initial_config
    return normalized_persisted


def _validate_list_field(
    items: list[str],
    valid: list[str],
    param_name: str,
    valid_label: str,
) -> bool | list[str]:
    """Filter list to valid members, warn once per unknown entry, normalize."""
    filtered: list[str] = []
    for item in items:
        if item in valid:
            filtered.append(item)
        else:
            warn_key = f"{param_name}:{item}"
            if warn_key not in _warned_keys:
                _warned_keys.add(warn_key)
                warnings.warn(
                    f"{param_name}: ignoring unknown entry {item!r} "
                    f"— valid {valid_label} are {valid}",
                    stacklevel=4,
                )
    if len(filtered) == 0:
        return False
    if len(filtered) == len(valid):
        return True
    return filtered


def _normalize_string_list_param(param_name: str, value: Any) -> list[str] | None:
    """Normalize numpy-backed string lists to plain Python string lists."""
    if value is None:
        return None

    original_type_name = type(value).__name__
    if not isinstance(value, list):
        try:
            import numpy as np

            if isinstance(value, np.ndarray):
                value = value.tolist()
        except ImportError:
            pass

    if not isinstance(value, list):
        raise TypeError(
            f"{param_name} must be a list of strings, got {original_type_name}"
        )

    normalized: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise TypeError(
                f"{param_name} must be a list of strings, got {original_type_name}"
            )
        normalized.append(str(item))

    return normalized


def _default_config(
    rows: list[str] | None = None,
    columns: list[str] | None = None,
    values: list[str] | None = None,
    auto_date_hierarchy: bool = True,
    date_grains: dict[str, str | None] | None = None,
    synthetic_measures: list[dict[str, Any]] | None = None,
    aggregation: str | dict[str, str] = "sum",
    show_totals: bool = True,
    show_row_totals: bool | list[str] | None = None,
    show_column_totals: bool | list[str] | None = None,
    empty_cell_value: str = "-",
    interactive: bool = True,
    row_sort: list[SortConfig] | SortConfig | None = None,
    col_sort: list[SortConfig] | SortConfig | None = None,
    sticky_headers: bool = True,
    show_subtotals: bool | list[str] = False,
    subtotal_position: Literal["top", "bottom"] = "bottom",
    repeat_row_labels: bool = False,
    row_layout: Literal["table", "hierarchy"] = "table",
    show_values_as: dict[str, str] | None = None,
    conditional_formatting: list[dict[str, Any]] | None = None,
    number_format: str | dict[str, str] | None = None,
    column_alignment: dict[str, str] | None = None,
    dimension_format: dict[str, str] | None = None,
    field_labels: dict[str, str] | None = None,
    field_help: dict[str, str] | None = None,
    field_widths: dict[str, int | str] | None = None,
    field_renderers: dict[str, dict[str, Any]] | None = None,
    style: PivotStyle | None = None,
    # Report-level filtering
    filters: dict[str, dict[str, list[Any]]] | None = None,
    filter_fields: list[str] | None = None,
    show_sections: bool | None = None,
    top_n_filters: list[TopNFilterFull] | None = None,
    value_filters: list[ValueFilterFull] | None = None,
    values_axis: Literal["columns", "rows"] = "columns",
    member_groups: list[MemberGroup] | None = None,
    collapse_row_groups: bool = False,
    hierarchies: dict[str, list[str]] | None = None,
) -> PivotConfig:
    _rows = rows or []
    _values = values or []
    cfg = PivotConfig(
        version=CONFIG_SCHEMA_VERSION,
        rows=_rows,
        columns=columns or [],
        values=_values,
        auto_date_hierarchy=auto_date_hierarchy,
        synthetic_measures=synthetic_measures or [],
        aggregation=_normalize_aggregation_config(
            aggregation,
            list(
                dict.fromkeys(
                    _values + _get_synthetic_source_fields(synthetic_measures)
                )
            ),
        ),
        show_totals=show_totals,
        show_row_totals=show_row_totals if show_row_totals is not None else show_totals,
        show_column_totals=show_column_totals
        if show_column_totals is not None
        else show_totals,
        empty_cell_value=empty_cell_value,
        interactive=interactive,
        row_layout=row_layout,
    )
    if isinstance(cfg["show_row_totals"], list):
        cfg["show_row_totals"] = _validate_list_field(
            cfg["show_row_totals"],
            _values,
            "show_row_totals",
            "values",
        )
    if isinstance(cfg["show_column_totals"], list):
        cfg["show_column_totals"] = _validate_list_field(
            cfg["show_column_totals"],
            _values,
            "show_column_totals",
            "values",
        )
    if row_sort is not None:
        cfg["row_sort"] = row_sort
    if col_sort is not None:
        cfg["col_sort"] = col_sort
    if subtotal_position != "bottom":
        cfg["subtotal_position"] = subtotal_position
    if date_grains is not None:
        cfg["date_grains"] = dict(sorted(date_grains.items()))
    if not sticky_headers:
        cfg["sticky_headers"] = False
    effective_subtotals: bool | list[str] = show_subtotals
    if row_layout == "hierarchy" and not show_subtotals:
        effective_subtotals = True
    # A hierarchy on an axis opens at its top level and drills down one node
    # at a time, which needs collapsible groups (subtotals on rows).
    rows_hierarchies = _hierarchies_on_axis(_rows, hierarchies)
    cols_hierarchies = _hierarchies_on_axis(columns or [], hierarchies)
    if rows_hierarchies and not show_subtotals:
        effective_subtotals = True
    if effective_subtotals:
        validated: bool | list[str] = effective_subtotals
        if isinstance(validated, list):
            validated = _validate_list_field(
                validated, _rows[:-1], "show_subtotals", "rows"
            )
        cfg["show_subtotals"] = validated
    # Seed collapsed state only when groups exist (2+ row dims, subtotals on).
    if (
        (collapse_row_groups or rows_hierarchies)
        and len(_rows) >= 2
        and effective_subtotals
    ):
        cfg["collapsed_groups"] = ["__ALL__"]
    if cols_hierarchies and len(columns or []) >= 2:
        cfg["collapsed_col_groups"] = ["__ALL__"]
    if hierarchies:
        cfg["hierarchies"] = {name: list(lv) for name, lv in hierarchies.items()}
    if repeat_row_labels:
        cfg["repeat_row_labels"] = True
    if show_values_as is not None:
        cfg["show_values_as"] = show_values_as
    if conditional_formatting is not None:
        cfg["conditional_formatting"] = conditional_formatting
    if number_format is not None:
        nf = (
            {"__all__": number_format}
            if isinstance(number_format, str)
            else number_format
        )
        cfg["number_format"] = nf
    if column_alignment is not None:
        cfg["column_alignment"] = column_alignment
    if dimension_format is not None:
        cfg["dimension_format"] = dimension_format
    if field_labels:
        cfg["field_labels"] = field_labels
    if field_help:
        cfg["field_help"] = field_help
    if field_widths:
        cfg["field_widths"] = field_widths
    if field_renderers:
        cfg["field_renderers"] = field_renderers
    if style is not None:
        cfg["style"] = style
    if filters:
        cfg["filters"] = filters
    # Auto-promote any filters key that is not already visible in the UI.
    # A filter for a field that is neither in rows/columns nor in filter_fields
    # would be an invisible active filter — silently changing results with no
    # way to inspect or clear it. We add those fields to filter_fields so every
    # active filter always has a corresponding chip in the FilterBar.
    effective_filter_fields: list[str] = list(filter_fields) if filter_fields else []
    if filters:
        layout_set = set(cfg["rows"]) | set(cfg.get("columns") or [])
        ff_set = set(effective_filter_fields)
        for field in filters:
            if field not in layout_set and field not in ff_set:
                effective_filter_fields.append(field)
                ff_set.add(field)
    if effective_filter_fields:
        cfg["filter_fields"] = effective_filter_fields
    if show_sections is not None:
        cfg["show_sections"] = show_sections
    if top_n_filters:
        cfg["top_n_filters"] = top_n_filters
    if value_filters:
        cfg["value_filters"] = value_filters
    if values_axis != "columns":
        cfg["values_axis"] = values_axis
    if member_groups:
        cfg["member_groups"] = member_groups
    return cfg


# ---------------------------------------------------------------------------
# Event payload schemas
# ---------------------------------------------------------------------------


class CellClickPayload(TypedDict):
    """Payload fired by setTriggerValue("cell_click", ...).

    Canonical schema -- both frontend and Python must agree on this shape.
    """

    rowKey: list[str]
    colKey: list[str]
    value: float | None
    filters: dict[str, str]
    valueField: str


class DrilldownRequest(CellClickPayload, total=False):
    """Frontend-owned drilldown request state mirrored through session_state."""

    page: int
    sortColumn: str
    sortDirection: Literal["asc", "desc"]
    requestId: str


class PerfActionMeasurement(TypedDict, total=False):
    """Payload fired by setStateValue("perf_metrics", ...)."""

    kind: str
    elapsedMs: float
    axis: str
    field: str
    totalCount: int


class PivotPerfMetrics(TypedDict, total=False):
    """Performance metrics published by the frontend for the current pivot view."""

    parseMs: float
    pivotComputeMs: float
    renderMs: float
    firstMountMs: float
    sourceRows: int
    sourceCols: int
    totalRows: int
    totalCols: int
    totalCells: int
    executionMode: str
    needsVirtualization: bool
    columnsTruncated: bool
    truncatedColumnCount: int
    warnings: list[str]
    lastAction: PerfActionMeasurement


# ---------------------------------------------------------------------------
# Return type
# ---------------------------------------------------------------------------


class PivotTableResult(TypedDict, total=False):
    """Value returned by st_pivot_table() to the caller."""

    config: PivotConfig
    perf_metrics: PivotPerfMetrics


# ---------------------------------------------------------------------------
# CCv2 component registration
# ---------------------------------------------------------------------------

# Registration key follows the CCv2 packaged-component convention:
#   "<project.name>.<component.name>"
# where both segments come from the in-package manifest at
# streamlit_pivot/pyproject.toml:
#   [project] name = "streamlit-pivot"                 -> project.name
#   [[tool.streamlit.component.components]] name = ... -> component.name
# See component_manifest_handler.py line 65 for the join logic.
_component = st.components.v2.component(
    "streamlit-pivot.streamlit_pivot",
    js="index.js",
    css="index.css",
    html='<div class="react-root"></div>',
)


def _noop_callback(*_args: Any, **_kwargs: Any) -> None:
    """No-op callback supplied at mount when user omits on_config_change."""


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def st_pivot_table(
    data: Any,
    *,
    key: str,
    rows: list[str] | None = None,
    columns: list[str] | None = None,
    values: list[str] | None = None,
    auto_date_hierarchy: bool = True,
    date_grains: dict[str, str | None] | None = None,
    synthetic_measures: list[dict[str, Any]] | None = None,
    aggregation: str | dict[str, str] = "sum",
    show_totals: bool = True,
    show_row_totals: bool | list[str] | None = None,
    show_column_totals: bool | list[str] | None = None,
    empty_cell_value: str = "-",
    interactive: bool = True,
    height: int | None = None,
    max_height: int = 500,
    on_cell_click: Callable[[], None] | None = None,
    on_config_change: Callable[[], None] | None = None,
    # Phase 2 parameters
    null_handling: str | dict[str, str] | None = None,
    hidden_attributes: list[str] | None = None,
    hidden_from_aggregators: list[str] | None = None,
    frozen_columns: list[str] | None = None,
    hidden_from_drag_drop: list[str]
    | None = None,  # deprecated alias for frozen_columns
    sorters: dict[str, list[str]] | None = None,
    locked: bool = False,
    menu_limit: int | None = None,
    row_sort: list[SortConfig] | SortConfig | None = None,
    col_sort: list[SortConfig] | SortConfig | None = None,
    # Phase 3 parameters
    sticky_headers: bool = True,
    show_subtotals: bool | list[str] = False,
    subtotal_position: Literal["top", "bottom"] = "bottom",
    repeat_row_labels: bool = False,
    row_layout: Literal["table", "hierarchy"] | None = None,
    show_values_as: dict[str, str] | None = None,
    conditional_formatting: list[dict[str, Any]] | None = None,
    number_format: str | dict[str, str] | None = None,
    column_alignment: dict[str, str] | None = None,
    # Phase 4 parameters
    enable_drilldown: bool = True,
    suppress_warnings: bool = False,
    export_filename: str | None = None,
    execution_mode: str = "auto",
    # Report-level filtering (server-side developer-owned)
    source_filters: dict[str, dict[str, list[Any]]] | None = None,
    # Report-level filtering (user-owned initial config)
    filters: dict[str, dict[str, list[Any]]] | None = None,
    filter_fields: list[str] | None = None,
    show_sections: bool | None = None,
    # 0.5.0: analytical filtering
    top_n_filters: list[TopNFilterFull] | None = None,
    value_filters: list[ValueFilterFull] | None = None,
    # 0.5.0: values axis placement
    values_axis: Literal["columns", "rows"] = "columns",
    # 0.6.0: custom member grouping
    member_groups: list[MemberGroup] | None = None,
    # Format hints from Streamlit column_config / dimension_format
    column_config: dict[str, Any] | None = None,
    dimension_format: str | dict[str, str] | None = None,
    # Phase 5: region-based styling
    style: str | PivotStyle | list[str | PivotStyle] | None = None,
    collapse_row_groups: bool = False,
    # Named dimension hierarchies (drill down one level at a time)
    hierarchies: dict[str, list[str]] | None = None,
) -> PivotTableResult:
    """Create a pivot table component.

    Parameters
    ----------
    data : DataFrame-like
        Source data for the pivot table. Accepts the same data types as
        ``st.dataframe``: Pandas DataFrame/Series, Polars DataFrame/Series,
        NumPy arrays, dicts, lists of dicts, pyarrow Tables, and any object
        supporting the DataFrame Interchange Protocol or ``to_pandas()``.
    key : str
        **Required.** A unique string that identifies this component
        instance.  Used for state persistence: user config changes made
        via the frontend are hydrated from ``st.session_state[key]`` on
        rerun.  Each pivot table on a page must have a distinct key.
    rows : list[str] or None
        Column names from *data* to use as row dimensions.
    columns : list[str] or None
        Column names from *data* to use as column dimensions.
    values : list[str] or None
        Column names from *data* to aggregate as measures.
    auto_date_hierarchy : bool
        When True (default), typed date/datetime fields placed on rows or
        columns automatically use a default month grain and become hierarchy-
        capable without explicit Python config.
    date_grains : dict[str, str | None] or None
        Optional per-field temporal grouping override. Maps date/datetime
        dimensions to one of ``"year"``, ``"quarter"``, ``"month"``,
        ``"week"``, or ``"day"``. Set a field to ``None`` to explicitly opt
        out and keep the raw/original temporal values for that field.
    aggregation : str or dict[str, str]
        Aggregation setting for raw value fields. A single string applies to all
        measures, while a dict maps each value field to its aggregation.
    show_totals : bool
        Whether to display grand total rows and columns. Acts as default
        for ``show_row_totals`` and ``show_column_totals`` when unset.
    show_row_totals : bool, list[str], or None
        Show row totals column. ``True`` = all measures, ``False`` = none,
        ``["Revenue"]`` = only listed measures (others show ``–``).
        Defaults to ``show_totals`` when None.
    show_column_totals : bool, list[str], or None
        Show column totals row. Same semantics as ``show_row_totals``.
        Defaults to ``show_totals`` when None.
    empty_cell_value : str
        Display string for cells with no data.
    interactive : bool
        If True, the user can reconfigure the pivot via toolbar controls and
        header-menu actions. If False, the toolbar is hidden and header-menu
        sort/filter/show-values-as actions are disabled.
    height : int or None
        .. deprecated:: Use ``max_height`` instead.
        If provided, treated as ``max_height``.  Kept for backwards
        compatibility.
    max_height : int
        Maximum height in pixels.  The table auto-sizes up to this limit
        and becomes scrollable with sticky headers once content exceeds it.
        Default 500.
    on_cell_click : callable or None
        Called (with no arguments) when a user clicks a data cell. Read the
        payload from ``st.session_state[key]`` after the callback fires.
        Mapped internally to ``on_cell_click_change`` at mount time.
    on_config_change : callable or None
        Called (with no arguments) when the user changes the pivot config
        via the toolbar. Read the updated config from
        ``st.session_state[key]`` after the callback fires.
        If None, a no-op is supplied at mount to satisfy the CCv2 contract
        (every ``default={}`` key needs a matching ``on_<key>_change``).
    source_filters : dict[str, dict[str, list[Any]]] or None
        Server-only report-level filters applied to the source DataFrame
        before any pivot processing. Unlike interactive ``config.filters``,
        these filters are not sent to the frontend and are not tied to the
        current row/column layout. ``include`` takes precedence over
        ``exclude``. ``None`` matches null-like values, while ``""`` matches
        only literal empty strings. No type coercion is performed.
    filters : dict[str, dict[str, list[Any]]] or None
        Initial user-facing dimension filters. Maps field name to a filter
        dict with an ``"include"`` or ``"exclude"`` key. ``"include"`` takes
        precedence when both keys are present. Values are matched using the
        same **resolved-value semantics** as the interactive header-menu
        filters: null/empty cells are normalised per ``null_handling``, date
        fields are compared at their effective grain, and the comparison is
        performed against the *display* representation rather than the raw
        cell value. For simple string/numeric dimensions the resolved value
        equals the raw cell value; for date dimensions or custom null buckets
        use the string the picker shows (e.g. ``"2023 Q1"``, ``"(empty)"``).
        These filters are stored in the frontend config, are visible as chips
        in the FilterBar above the table, and survive interactive
        reconfigurations. Any filter key not already in ``filter_fields`` or
        the current ``rows``/``columns`` layout is automatically added to
        ``filter_fields`` so there is never a hidden active filter.
        Use ``source_filters`` instead for server-only filters that should
        never be exposed to the user.
        Example: ``filters={"Category": {"include": ["Electronics", "Furniture"]}}``.
    filter_fields : list[str] or None
        Ordered list of dimension fields to place in the Filters zone. Fields
        in this list appear as interactive chips in the FilterBar above the
        pivot table (when ``show_sections`` is not ``False``) and in the
        Settings panel's Filters zone. A field can simultaneously appear in
        ``rows`` or ``columns`` and in ``filter_fields`` (dual-role): its
        shared ``filters`` entry then drives both the header-menu filter and
        the FilterBar chip. Example: ``filter_fields=["Category", "Region"]``.
    show_sections : bool or None
        Controls whether the toolbar sections (Rows, Columns, Values cards
        and the FilterBar) are expanded or collapsed. ``True`` (default) shows
        all sections. ``False`` collapses them into a compact single-line
        summary that still shows the total number of active filters (both
        FilterBar filters and header-menu filters on row/column dimensions),
        so filter activity is always signalled in the compact view. Users can
        toggle the state interactively with the collapse/expand button in the
        toolbar. Pass ``False`` to start in the compact view when screen
        real-estate is limited.
    null_handling : str or dict[str, str] or None
        How to treat null/NaN values. Global mode ("exclude", "zero",
        "separate") or per-field dict mapping column names to modes.
        Defaults to None ("exclude").
    hidden_attributes : list[str] or None
        Column names to hide entirely from the UI.
    hidden_from_aggregators : list[str] or None
        Column names hidden from the values/aggregators dropdown only.
    frozen_columns : list[str] or None
        Column names that cannot be removed from their toolbar zone and
        cannot be reordered or moved between zones via drag-and-drop.
        Frozen chips render without a drag handle.
    hidden_from_drag_drop : list[str] or None
        Deprecated alias for ``frozen_columns``. Use ``frozen_columns``
        instead.
    sorters : dict[str, list[str]] or None
        Custom sort orderings per dimension. Maps column name to a list
        of values in the desired order.
    locked : bool
        If True, toolbar config controls are disabled. Data export plus
        header-menu sorting, filtering, and show-values-as remain available.
        Defaults to False.
    menu_limit : int or None
        Max items to show in the header-menu filter checklist. Defaults
        to 50 when None.
    row_sort : dict or list[dict] or None
        Initial sort configuration for rows. A single dict or a list of
        dicts for multi-field sorting (secondary, tertiary, …). Each dict
        has keys ``by`` ("key" or "value"), ``direction`` ("asc" or
        "desc"), and optionally ``value_field`` (str), ``col_key``
        (list[str]), and ``dimension`` (str).  When ``dimension`` is set
        and subtotals are enabled, only the targeted level and below sort
        — parent groups keep their existing order (scoped sorting).
        Multiple configs are applied as a chained comparator: ties from
        the primary config are broken by the secondary, and so on.
    col_sort : dict or list[dict] or None
        Initial sort configuration for columns. Same shape as row_sort
        (without ``col_key``). Accepts a single dict or a list of dicts.
    sticky_headers : bool
        If True (default), column headers stick to the top of the
        scrolling container so they remain visible when scrolling
        down through large tables.
    show_subtotals : bool or list[str]
        ``True`` = subtotal rows at every parent level, ``False`` = none,
        ``["Region"]`` = only Region-level subtotals. Requires 2+ row
        dimensions. Defaults to False.
    subtotal_position : {"top", "bottom"}
        Controls where subtotal rows appear relative to their group
        members. ``"bottom"`` (default) places the subtotal after all
        group members — consistent with Excel's default pivot behavior.
        ``"top"`` places the subtotal before group members, acting as a
        group header row. Has no effect when ``show_subtotals`` is
        False or when ``row_layout="hierarchy"`` (hierarchy mode always
        renders subtotals above children). Defaults to ``"bottom"``.
    repeat_row_labels : bool
        If True, row dimension labels are repeated on every row
        instead of being merged/spanned. Defaults to False.
    row_layout : {"table", "hierarchy"} or None
        Controls the row-header layout. ``"table"`` shows row dimensions in
        separate visible columns. ``"hierarchy"`` renders a compact
        tree-style first column with indentation and inline expand/collapse
        controls. ``None`` (default) picks ``"hierarchy"`` when a named
        hierarchy (see ``hierarchies``) is on ``rows``, else ``"table"``.
    collapse_row_groups : bool
        If ``True``, the pivot starts with all top-level row groups
        collapsed (same state as clicking **Collapse All** in the toolbar).
        Users can still expand groups interactively; persisted state is
        restored on reruns as normal. Has no effect when fewer than 2 row
        dimensions are configured or when collapsible groups do not exist
        (i.e. ``show_subtotals`` is ``False`` and ``row_layout`` is not
        ``"hierarchy"``). Defaults to ``False``.
    show_values_as : dict[str, str] or None
        Per-field display mode. Maps value field names to one of
        ``"raw"``, ``"pct_of_total"``, ``"pct_of_row"``, ``"pct_of_col"``,
        ``"running_total"``, ``"pct_running_total"``, ``"rank"``,
        ``"pct_of_parent"``, ``"index"``, ``"diff_from_prev"``,
        ``"pct_diff_from_prev"``, ``"diff_from_prev_year"``, or
        ``"pct_diff_from_prev_year"``.
        Period-comparison modes require at least one grain-enabled temporal
        dimension on rows or columns. Omitted fields default to ``"raw"``.
    top_n_filters : list[TopNFilterFull] or None
        Top N / Bottom N filters applied to row or column dimension members.
        Each filter is a dict with required keys ``field`` (the dimension to
        trim), ``n`` (how many members to keep), ``by`` (the measure to rank
        by), and ``direction`` (``"top"`` or ``"bottom"``), plus an optional
        ``axis`` (``"rows"`` or ``"columns"``, default ``"rows"``).
        Filtering is **per-parent**: for a two-level hierarchy ``[Region,
        Product]``, "Top 3 Products by Revenue" keeps the 3 highest-revenue
        products **within each Region** independently. Ranking always uses the
        grand-total column context (contextual col_key scoping is deferred to
        0.6.0). Grand totals and subtotals are **not** recalculated — they
        reflect the full unfiltered dataset. Members with a null aggregated
        measure are ranked last / excluded before the top-N cutoff.
    value_filters : list[ValueFilterFull] or None
        Predicate filters that suppress dimension members based on their
        aggregated measure value at the grand-total column context. Each
        filter is a dict with required keys ``field`` (dimension to filter),
        ``by`` (measure to evaluate), ``operator`` (``"gt"``, ``"gte"``,
        ``"lt"``, ``"lte"``, ``"eq"``, ``"neq"``, or ``"between"``), and
        ``value`` (threshold). ``"between"`` additionally requires
        ``value2`` (upper bound, inclusive). Optional ``axis``
        (``"rows"`` or ``"columns"``, default ``"rows"``).
        Like Top N, evaluation is **per-parent**: for ``[Region, Product]``,
        "Revenue > 500" is tested independently within each Region. Members
        with a null measure value are treated as failing the predicate and
        excluded. Grand totals and subtotals always reflect unfiltered data.
    values_axis : {"columns", "rows"}
        Which axis the Values pseudo-dimension is placed on. Default
        ``"columns"`` (standard pivot: value fields appear as the innermost
        column header row). Use ``"rows"`` for an income-statement layout
        where each value field occupies its own row and dimension members
        become column headers. All configured value fields move together —
        you cannot split them across axes. Incompatible with period
        comparison ``show_values_as`` modes and with temporal hierarchy
        (``auto_date_hierarchy=True`` or ``date_grains`` targeting an axis
        field) when those features would actively expand a date/datetime
        field on rows or columns.
    hierarchies : dict[str, list[str]] or None
        Named dimension hierarchies, each mapping a name to its level columns
        from top to bottom, e.g.
        ``{"Org": ["org_level1", "org_level2", "org_level3"]}``. A hierarchy
        name can be used in ``rows`` or ``columns`` in place of its levels,
        and the interactive UI shows it as a single draggable field. A
        hierarchy on rows opens at its top level and expands one node at a
        time (subtotals are switched on and groups start collapsed). Names
        must not be DataFrame columns, each needs at least 2 distinct
        levels, and a column can belong to only one hierarchy. Ragged
        hierarchies are supported in the tree layout: a node whose deeper
        levels are all empty (``None``, ``NaN`` or ``""``) is shown as a leaf
        without an expand toggle, e.g. a "CEO Office" with no department.
        This applies to the hierarchy placed last on ``rows``.
    member_groups : list[dict] or None
        Group specific dimension members into named buckets. Each dict must
        contain ``"field"`` (a dimension in ``rows`` or ``columns``),
        ``"name"`` (the bucket display label), and ``"members"`` (a list of
        canonical resolved-string member values to fold into the bucket —
        use the same string keys that appear in the filter checklist, e.g.
        ``"(null)"`` for null values, ISO date strings for date-grain dims).
        Multiple groups for the same field are allowed. Within a field,
        member values may not appear in more than one group and group names
        may not duplicate each other.

        Member values not found in the DataFrame are silently ignored so
        the API stays robust when data changes between runs. Enable
        ``DEBUG`` logging on the ``streamlit_pivot`` logger to surface
        unmatched members during development.

        Users can also create and remove groups interactively via the
        column header menu when ``interactive=True`` (default).

        Example::

            member_groups=[
                {"field": "Region", "name": "East Coast",
                 "members": ["Northeast", "Southeast"]},
                {"field": "Region", "name": "West Coast",
                 "members": ["Northwest", "Southwest"]},
            ]
    conditional_formatting : list[dict] or None
        List of conditional formatting rules applied to value cells.
        Each rule is a dict with ``"type"`` (``"color_scale"``,
        ``"data_bars"``, or ``"threshold"``), ``"apply_to"`` (list of
        field names, empty = all), and type-specific keys.
        ``color_scale`` rules accept optional ``"mid_color"`` and
        ``"mid_value"`` keys. When ``"mid_value"`` is provided (a finite
        number, and only valid alongside ``"mid_color"``), the gradient
        is anchored at that midpoint for a smooth Excel-like diverging
        scale (for example, ``mid_value=0`` for PnL columns). ``mid_value``
        is interpreted in the same numeric space as the underlying
        aggregated cell values (the raw ``agg.value()`` that feeds all
        conditional formatting rules), not as a post-``show_values_as``
        display value. Values outside the observed column range clamp
        to the endpoint colors.
        ``"scope"`` controls the min/max range for ``color_scale`` and
        ``data_bars`` rules in XLSX export. Has no effect on
        ``"threshold"`` rules.

        When ``values_axis="columns"``: omitting ``"scope"`` (or setting it
        to ``"per_column"``) gives each data column its own independent
        min/max, so the gradient ranks values relative to their own time
        period or category. Set ``"scope": "global"`` to use a single scale
        spanning all target columns.

        When ``values_axis="rows"``: omitting ``"scope"`` gives each value
        field its own independent scale (one XLSX CF entry per measure). This
        is the correct default when ``apply_to`` covers multiple fields with
        different units (Revenue, Units, Margin, …) — they are never
        normalised together. Set ``"scope": "global"`` to force a single
        scale across all selected measure rows and data columns (only
        appropriate when all targeted fields share the same units).
        ``"scope": "per_column"`` gives one scale per data column.
    number_format : str or dict[str, str] or None
        Number format pattern(s). A single string applies to all
        value fields; a dict maps field names to patterns. Use
        ``"__all__"`` as a key for a default pattern. Patterns
        follow a lightweight d3-style syntax, e.g. ``"$,.0f"``
        for currency integers, ``",.2f"`` for grouped 2-decimal.
    column_alignment : dict[str, str] or None
        Per-field text alignment override. Maps value field names
        to ``"left"``, ``"center"``, or ``"right"``.
    column_config : dict[str, dict] or None
        Per-field display overrides keyed by column name. Supported keys:

        * ``"label"`` (str) — display name shown in header cells. Does not
          rename the underlying field id used in ``rows``, ``columns``, or
          ``values``.
        * ``"help"`` (str) — tooltip text shown when hovering the column
          header. Applied as a native ``title`` attribute on every header
          cell that represents the field: the row-dim corner, individual
          column-value cells (single col dim), the col-dim-label corner
          (2+ col dims), temporal parent bucket cells (date hierarchies),
          and measure header cells.
        * ``"width"`` (int or str) — column width in pixels (20–2000) or a
          preset string: ``"small"`` (100 px), ``"medium"`` (120 px),
          ``"large"`` (200 px).
        * ``"pinned"`` (bool or ``"left"``) — lock the field in its toolbar
          zone so it cannot be removed or reordered. ``"right"`` is not
          supported and emits a warning.
        * ``"alignment"`` (str) — ``"left"``, ``"center"``, or ``"right"``;
          same effect as ``column_alignment`` but scoped to this field.
        * ``"type"`` (str) and type-specific keys — cell renderer for
          dimension fields:

          - ``{"type": "link", "display_text": "Visit {}"}`` — renders the
            value as an ``<a>`` tag. ``{}`` in ``display_text`` is
            substituted with the cell value.
          - ``{"type": "image"}`` — renders the value as an ``<img>`` tag.
          - ``{"type": "checkbox"}`` — renders boolean values as ☑/☐.
          - ``{"type": "text", "max_chars": N}`` — truncates long values
            with an ellipsis; full text remains available on hover.

        Dict-literal specs warn on unrecognized keys. Streamlit
        ``st.column_config.*`` object specs are also accepted.
    style : str, PivotStyle dict, list, or None
        Region-based visual styling. Pass a preset name (``"default"``,
        ``"striped"``, ``"minimal"``, ``"compact"``, ``"comfortable"``,
        ``"contrast"``), a ``PivotStyle`` dict, or a list that composes
        presets and overrides
        (merged left-to-right). Controls density, font size, colors, borders,
        striping, hover, and per-region / per-measure overrides. See the
        Styling section in the README for full documentation. Defaults to
        None (tracks Streamlit theme automatically).
    enable_drilldown : bool
        If True (default), clicking a data cell opens an inline
        drill-down panel below the pivot table showing the
        contributing source records. Set to False to disable.
    suppress_warnings : bool
        If True, hides informational warning banners shown inside the
        component: DOM-budget / virtualization notices, compute/render
        time warnings, and the hybrid execution-mode reason.  Banners
        that indicate the table is showing incomplete data — row
        truncation ("Showing X of Y rows…") and column-cardinality
        cap — are always shown regardless of this flag.  Python
        ``warnings.warn`` diagnostics emitted for invalid API usage
        are not affected.  Warning text is still collected in
        ``result["perf_metrics"]["warnings"]`` for debugging.
    export_filename : str or None
        Base filename (without extension) used when exporting data
        (.xlsx, .csv, .tsv). The date and file extension are appended
        automatically. Defaults to ``"pivot-table"`` when not set.
    execution_mode : str
        Performance execution mode. ``"auto"`` (default) keeps the client-side
        path unless the dataset is large enough to trigger the threshold_hybrid
        pre-aggregation path. ``"client_only"`` always ships raw rows to the
        frontend. ``"threshold_hybrid"`` forces server-side pre-aggregation when
        the current config is compatible with the prototype.

    Returns
    -------
    PivotTableResult
        A dict containing the current ``config`` state.
    """
    if not isinstance(key, str) or not key:
        raise TypeError(
            "key is required: pass a unique string that identifies this "
            "pivot table instance (e.g. key='my_pivot')"
        )

    # --- Styler extraction (Phase 3): detect before conversion strips it ---
    styler_number_formats: dict[str, str] = {}
    styler_dimension_formats: dict[str, str] = {}
    try:
        from pandas.io.formats.style import Styler as _PandasStyler

        if isinstance(data, _PandasStyler):
            styler_number_formats, styler_dimension_formats = _extract_styler_formats(
                data
            )
            data = data.data
    except ImportError:
        pass

    # --- Convert data to pandas DataFrame ---
    try:
        data = convert_anything_to_pandas_df(data)
    except (ValueError, TypeError) as exc:
        raise TypeError(
            f"data must be a DataFrame-like object (Pandas/Polars DataFrame, "
            f"dict, list, NumPy array, etc.), got {type(data).__name__}: {exc}"
        ) from exc
    rows = _normalize_string_list_param("rows", rows)
    columns = _normalize_string_list_param("columns", columns)
    values = _normalize_string_list_param("values", values)
    if not isinstance(show_totals, bool):
        raise TypeError(f"show_totals must be a bool, got {type(show_totals).__name__}")
    if execution_mode not in {"auto", "client_only", "threshold_hybrid"}:
        raise ValueError(
            "execution_mode must be one of: 'auto', 'client_only', 'threshold_hybrid'"
        )
    if show_row_totals is not None and not isinstance(show_row_totals, (bool, list)):
        raise TypeError(
            f"show_row_totals must be bool, list[str], or None, got {type(show_row_totals).__name__}"
        )
    if isinstance(show_row_totals, list) and not all(
        isinstance(s, str) for s in show_row_totals
    ):
        raise TypeError("show_row_totals list items must be strings")
    if show_column_totals is not None and not isinstance(
        show_column_totals, (bool, list)
    ):
        raise TypeError(
            f"show_column_totals must be bool, list[str], or None, got {type(show_column_totals).__name__}"
        )
    if isinstance(show_column_totals, list) and not all(
        isinstance(s, str) for s in show_column_totals
    ):
        raise TypeError("show_column_totals list items must be strings")
    if not isinstance(empty_cell_value, str):
        raise TypeError(
            f"empty_cell_value must be a str, got {type(empty_cell_value).__name__}"
        )
    if not isinstance(interactive, bool):
        raise TypeError(f"interactive must be a bool, got {type(interactive).__name__}")

    # --- Phase 2 type validation ---
    if null_handling is not None:
        if isinstance(null_handling, str):
            if null_handling not in VALID_NULL_MODES:
                raise ValueError(
                    f"null_handling must be one of {sorted(VALID_NULL_MODES)}, got {null_handling!r}"
                )
        elif isinstance(null_handling, dict):
            for k, v in null_handling.items():
                if not isinstance(k, str) or not isinstance(v, str):
                    raise TypeError(
                        "null_handling dict keys and values must be strings"
                    )
                if v not in VALID_NULL_MODES:
                    raise ValueError(
                        f"null_handling[{k!r}] must be one of {sorted(VALID_NULL_MODES)}, got {v!r}"
                    )
        else:
            raise TypeError(
                f"null_handling must be str, dict, or None, got {type(null_handling).__name__}"
            )

    for param_name, hidden_list in [
        ("hidden_attributes", hidden_attributes),
        ("hidden_from_aggregators", hidden_from_aggregators),
        ("frozen_columns", frozen_columns or hidden_from_drag_drop),
    ]:
        if hidden_list is not None:
            if not isinstance(hidden_list, list) or not all(
                isinstance(c, str) for c in hidden_list
            ):
                raise TypeError(f"{param_name} must be a list of strings")

    if sorters is not None:
        if not isinstance(sorters, dict):
            raise TypeError(f"sorters must be a dict, got {type(sorters).__name__}")
        for sorter_key, sorter_values in sorters.items():
            if not isinstance(sorter_key, str):
                raise TypeError(
                    f"sorters keys must be strings, got {type(sorter_key).__name__}"
                )
            if not isinstance(sorter_values, list) or not all(
                isinstance(s, str) for s in sorter_values
            ):
                raise TypeError(f"sorters[{sorter_key!r}] must be a list of strings")

    if not isinstance(locked, bool):
        raise TypeError(f"locked must be a bool, got {type(locked).__name__}")

    if not isinstance(suppress_warnings, bool):
        raise TypeError(
            f"suppress_warnings must be a bool, got {type(suppress_warnings).__name__}"
        )

    if filter_fields is not None:
        if not isinstance(filter_fields, list) or not all(
            isinstance(f, str) for f in filter_fields
        ):
            raise TypeError("filter_fields must be a list of strings")

    if show_sections is not None and not isinstance(show_sections, bool):
        raise TypeError(
            f"show_sections must be a bool or None, got {type(show_sections).__name__}"
        )

    if not isinstance(collapse_row_groups, bool):
        raise TypeError(
            f"collapse_row_groups must be a bool, got {type(collapse_row_groups).__name__}"
        )

    if filters is not None:
        if not isinstance(filters, dict):
            raise TypeError(
                f"filters must be a dict or None, got {type(filters).__name__}"
            )
        for field, filt in filters.items():
            if not isinstance(field, str):
                raise TypeError("filters keys must be strings")
            if not isinstance(filt, dict):
                raise TypeError(f"filters[{field!r}] must be a dict")
            extra_keys = [k for k in filt if k not in {"include", "exclude"}]
            if extra_keys:
                raise ValueError(
                    f"filters[{field!r}] contains unsupported keys: {extra_keys}. "
                    "Only 'include' and 'exclude' are allowed."
                )
            for op_name in ("include", "exclude"):
                vals = filt.get(op_name)
                if vals is None:
                    continue
                if not isinstance(vals, list):
                    raise TypeError(f"filters[{field!r}]['{op_name}'] must be a list")
                for idx, value in enumerate(vals):
                    if not pd.api.types.is_scalar(value):
                        raise TypeError(
                            f"filters[{field!r}]['{op_name}'][{idx}] must be a scalar value"
                        )

    # --- Sort config validation ---
    _VALID_SORT_BY = frozenset(("key", "value"))
    _VALID_SORT_DIR = frozenset(("asc", "desc"))

    def _validate_single_sort_cfg(sc: dict, param_name: str) -> None:
        if not isinstance(sc, dict):
            raise TypeError(
                f"{param_name} must be a dict or list of dicts, got {type(sc).__name__}"
            )
        if sc.get("by") not in _VALID_SORT_BY:
            raise ValueError(f"{param_name}['by'] must be 'key' or 'value'")
        if sc.get("direction") not in _VALID_SORT_DIR:
            raise ValueError(f"{param_name}['direction'] must be 'asc' or 'desc'")
        if sc.get("by") == "value":
            vf = sc.get("value_field")
            if vf is not None and not isinstance(vf, str):
                raise TypeError(f"{param_name}['value_field'] must be a string")
        ck = sc.get("col_key")
        if ck is not None:
            if not isinstance(ck, list) or not all(isinstance(s, str) for s in ck):
                raise TypeError(f"{param_name}['col_key'] must be a list of strings")

    for param_name, sort_cfg in [("row_sort", row_sort), ("col_sort", col_sort)]:
        if sort_cfg is not None:
            if isinstance(sort_cfg, list):
                if len(sort_cfg) == 0:
                    raise ValueError(f"{param_name} list must not be empty")
                for idx, sc in enumerate(sort_cfg):
                    _validate_single_sort_cfg(sc, f"{param_name}[{idx}]")
            else:
                _validate_single_sort_cfg(sort_cfg, param_name)

    # --- Subtotal position validation ---
    _VALID_SUBTOTAL_POS = frozenset(("top", "bottom"))
    if subtotal_position not in _VALID_SUBTOTAL_POS:
        raise ValueError(
            f"subtotal_position must be 'top' or 'bottom', got {subtotal_position!r}"
        )

    # --- Values axis validation ---
    if values_axis not in _VALID_VALUES_AXIS:
        raise ValueError(
            f"values_axis must be 'columns' or 'rows', got {values_axis!r}"
        )

    # --- Column list type + membership validation ---
    df_cols = set(data.columns)
    if not isinstance(auto_date_hierarchy, bool):
        raise TypeError(
            "auto_date_hierarchy must be a bool, "
            f"got {type(auto_date_hierarchy).__name__}"
        )

    normalized_date_grains: dict[str, str | None] | None = None

    if date_grains is not None:
        if not isinstance(date_grains, dict):
            raise TypeError(
                f"date_grains must be a dict or None, got {type(date_grains).__name__}"
            )
        normalized_date_grains = {}
        for field, grain in sorted(date_grains.items()):
            if not isinstance(field, str) or field not in df_cols:
                raise ValueError(
                    f"date_grains contains column not in DataFrame: {field!r}. "
                    f"Available columns: {sorted(df_cols)}"
                )
            if grain is not None and grain not in VALID_DATE_GRAINS:
                raise ValueError(
                    f"date_grains[{field!r}] must be one of "
                    f"{sorted(VALID_DATE_GRAINS)} or None, got {grain!r}"
                )
            normalized_date_grains[field] = grain

    if source_filters is not None:
        if not isinstance(source_filters, dict):
            raise TypeError(
                f"source_filters must be a dict or None, got {type(source_filters).__name__}"
            )
        if not source_filters:
            source_filters = None
        else:
            for field, filt in source_filters.items():
                if not isinstance(field, str):
                    raise TypeError("source_filters keys must be strings")
                if field not in df_cols:
                    raise ValueError(
                        f"source_filters contains column not in DataFrame: {field!r}. "
                        f"Available columns: {sorted(df_cols)}"
                    )
                if not isinstance(filt, dict):
                    raise TypeError(f"source_filters[{field!r}] must be a dict")
                extra_keys = [k for k in filt if k not in {"include", "exclude"}]
                if extra_keys:
                    raise ValueError(
                        f"source_filters[{field!r}] contains unsupported keys: {extra_keys}. "
                        "Only 'include' and 'exclude' are allowed."
                    )
                for op_name in ("include", "exclude"):
                    vals = filt.get(op_name)
                    if vals is None:
                        continue
                    if not isinstance(vals, list):
                        raise TypeError(
                            f"source_filters[{field!r}]['{op_name}'] must be a list"
                        )
                    for idx, value in enumerate(vals):
                        if not pd.api.types.is_scalar(value):
                            raise TypeError(
                                f"source_filters[{field!r}]['{op_name}'][{idx}] must be a scalar value"
                            )

    # Hierarchy names stand in for their level columns on rows/columns.
    normalized_hierarchies = _validate_hierarchies(hierarchies, df_cols)
    if normalized_hierarchies:
        for param_name, col_list in [
            ("values", values),
            ("filter_fields", filter_fields),
        ]:
            used = [c for c in col_list or [] if c in normalized_hierarchies]
            if used:
                raise ValueError(
                    f"{param_name} can't contain hierarchies {used}; "
                    "hierarchies can only be used in rows or columns"
                )
        rows = _expand_hierarchy_fields(rows, normalized_hierarchies)
        columns = _expand_hierarchy_fields(columns, normalized_hierarchies)
        overlap = sorted(set(rows or []) & set(columns or []))
        if overlap:
            raise ValueError(
                f"rows and columns share columns {overlap} after expanding "
                "hierarchies; a column can be on only one axis"
            )

    for param_name, col_list in [
        ("rows", rows),
        ("columns", columns),
        ("values", values),
    ]:
        if col_list is not None:
            if not isinstance(col_list, list) or not all(
                isinstance(c, str) for c in col_list
            ):
                raise TypeError(
                    f"{param_name} must be a list of strings, got {type(col_list).__name__}"
                )
            missing = [c for c in col_list if c not in df_cols]
            if missing:
                raise ValueError(
                    f"{param_name} contains columns not in DataFrame: {missing}. "
                    f"Available columns: {sorted(df_cols)}"
                )

    filtered_data = _apply_source_filters(data, source_filters)

    # --- Auto-detect dimensions/measures when not specified ---
    resolved_rows = rows
    resolved_columns = columns
    resolved_values = values

    if resolved_rows is None and resolved_columns is None and resolved_values is None:
        numeric_cols = filtered_data.select_dtypes(include="number").columns.tolist()
        categorical_cols = [c for c in filtered_data.columns if c not in numeric_cols]
        # Heuristic: numeric columns with few unique values (<=20) likely
        # represent dimensions (e.g. Year) rather than measures.
        likely_measures = [c for c in numeric_cols if filtered_data[c].nunique() > 20]
        likely_numeric_dims = [
            c for c in numeric_cols if filtered_data[c].nunique() <= 20
        ]
        # Treat low-cardinality numerics as dimensions alongside categoricals
        all_dims = categorical_cols + likely_numeric_dims
        resolved_rows = all_dims[:1] if all_dims else []
        resolved_columns = all_dims[1:2] if len(all_dims) > 1 else []
        resolved_values = likely_measures[:2] if likely_measures else numeric_cols[:1]

    normalized_synthetic_measures: list[dict[str, Any]] = []
    if synthetic_measures is not None:
        if not isinstance(synthetic_measures, list):
            raise TypeError("synthetic_measures must be a list of dicts")
        seen_ids: set[str] = set()
        seen_labels: set[str] = set()
        valid_ops = {"sum_over_sum", "difference", "formula"}
        for i, item in enumerate(synthetic_measures):
            if not isinstance(item, dict):
                raise TypeError(f"synthetic_measures[{i}] must be a dict")
            sid = item.get("id")
            label = item.get("label")
            op = item.get("operation")
            if not isinstance(sid, str) or sid == "":
                raise ValueError(
                    f"synthetic_measures[{i}]['id'] must be a non-empty string"
                )
            if not isinstance(label, str) or label == "":
                raise ValueError(
                    f"synthetic_measures[{i}]['label'] must be a non-empty string"
                )
            if sid in seen_ids:
                raise ValueError(f"duplicate synthetic_measures id: {sid!r}")
            if label in seen_labels:
                raise ValueError(f"duplicate synthetic_measures label: {label!r}")
            seen_ids.add(sid)
            seen_labels.add(label)
            if op not in valid_ops:
                raise ValueError(
                    f"synthetic_measures[{i}]['operation'] must be one of"
                    f" {sorted(valid_ops)}"
                )
            if op == "formula":
                formula_str = item.get("formula")
                if not isinstance(formula_str, str) or formula_str.strip() == "":
                    raise ValueError(
                        f"synthetic_measures[{i}]['formula'] must be a non-empty"
                        f" string when operation is 'formula'"
                    )
                try:
                    refs = _validate_formula(formula_str)
                except ValueError as exc:
                    raise ValueError(
                        f"synthetic_measures[{i}]['formula'] is invalid: {exc}"
                    ) from exc
                missing_refs = [r for r in refs if r not in df_cols]
                if missing_refs:
                    raise ValueError(
                        f"synthetic_measures[{i}]['formula'] references unknown"
                        f" columns: {missing_refs}."
                        f" Available: {sorted(df_cols)}"
                    )
                normalized_synthetic_measures.append(
                    {
                        "id": sid,
                        "label": label,
                        "operation": op,
                        "numerator": "",
                        "denominator": "",
                        "formula": formula_str,
                        "format": item.get("format"),
                    }
                )
            else:
                numerator = item.get("numerator")
                denominator = item.get("denominator")
                if not isinstance(numerator, str) or numerator not in df_cols:
                    raise ValueError(
                        f"synthetic_measures[{i}]['numerator'] must be a"
                        f" DataFrame column name"
                    )
                if not isinstance(denominator, str) or denominator not in df_cols:
                    raise ValueError(
                        f"synthetic_measures[{i}]['denominator'] must be a"
                        f" DataFrame column name"
                    )
                normalized_synthetic_measures.append(
                    {
                        "id": sid,
                        "label": label,
                        "operation": op,
                        "numerator": numerator,
                        "denominator": denominator,
                        "format": item.get("format"),
                    }
                )

    _synth_source_fields = _get_synthetic_source_fields(
        normalized_synthetic_measures or None
    )
    _all_agg_fields = list(
        dict.fromkeys((resolved_values or []) + _synth_source_fields)
    )
    normalized_aggregation = _normalize_aggregation_config(aggregation, _all_agg_fields)

    # --- Semantic filter validation (requires resolved dims + measures) ---
    # NOTE: structural type-checking runs later (Phase 3); this block runs
    # only after confirming each filter is a dict with the required string
    # keys, so we use .get() with defaults to avoid AttributeError/KeyError
    # on malformed inputs — those raise TypeError/ValueError in Phase 3.
    _synth_ids = [m.get("id") for m in (normalized_synthetic_measures or [])]
    _available_measures = list(resolved_values or []) + [
        sid for sid in _synth_ids if sid
    ]
    _row_dims = resolved_rows or []
    _col_dims = resolved_columns or []

    if top_n_filters is not None and isinstance(top_n_filters, list):
        for i, f in enumerate(top_n_filters):
            if not isinstance(f, dict):
                continue  # structural error — Phase 3 will catch it
            field = f.get("field")
            by = f.get("by")
            if not isinstance(field, str) or not isinstance(by, str):
                continue  # structural error — Phase 3 will catch it
            axis = f.get("axis", "rows")
            dim_list = _row_dims if axis == "rows" else _col_dims
            if field not in dim_list:
                raise ValueError(
                    f"top_n_filters[{i}]['field'] {field!r} is not in the {axis} "
                    f"dimension list {dim_list}"
                )
            if by not in _available_measures:
                raise ValueError(
                    f"top_n_filters[{i}]['by'] {by!r} is not in the available "
                    f"measures {_available_measures}"
                )

    if value_filters is not None and isinstance(value_filters, list):
        for i, f in enumerate(value_filters):
            if not isinstance(f, dict):
                continue  # structural error — Phase 3 will catch it
            field = f.get("field")
            by = f.get("by")
            if not isinstance(field, str) or not isinstance(by, str):
                continue  # structural error — Phase 3 will catch it
            axis = f.get("axis", "rows")
            dim_list = _row_dims if axis == "rows" else _col_dims
            if field not in dim_list:
                raise ValueError(
                    f"value_filters[{i}]['field'] {field!r} is not in the {axis} "
                    f"dimension list {dim_list}"
                )
            if by not in _available_measures:
                raise ValueError(
                    f"value_filters[{i}]['by'] {by!r} is not in the available "
                    f"measures {_available_measures}"
                )

    # --- Phase 3 validation ---
    if not isinstance(show_subtotals, (bool, list)):
        raise TypeError(
            f"show_subtotals must be bool or list[str], got {type(show_subtotals).__name__}"
        )
    if isinstance(show_subtotals, list) and not all(
        isinstance(s, str) for s in show_subtotals
    ):
        raise TypeError("show_subtotals list items must be strings")
    if not isinstance(repeat_row_labels, bool):
        raise TypeError(
            f"repeat_row_labels must be a bool, got {type(repeat_row_labels).__name__}"
        )
    if row_layout is not None and row_layout not in ("table", "hierarchy"):
        raise ValueError(
            f'row_layout must be "table" or "hierarchy", got {row_layout!r}'
        )

    if show_values_as is not None:
        if not isinstance(show_values_as, dict):
            raise TypeError(
                f"show_values_as must be a dict or None, got {type(show_values_as).__name__}"
            )
        for k, v in show_values_as.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise TypeError("show_values_as keys and values must be strings")
            if v not in VALID_SHOW_VALUES_AS:
                raise ValueError(
                    f"show_values_as[{k!r}] must be one of {sorted(VALID_SHOW_VALUES_AS)}, got {v!r}"
                )

    if top_n_filters is not None:
        if not isinstance(top_n_filters, list):
            raise TypeError(
                f"top_n_filters must be a list or None, got {type(top_n_filters).__name__}"
            )
        for i, f in enumerate(top_n_filters):
            if not isinstance(f, dict):
                raise TypeError(f"top_n_filters[{i}] must be a dict")
            if not isinstance(f.get("field"), str):
                raise TypeError(f"top_n_filters[{i}]['field'] must be a string")
            if not isinstance(f.get("by"), str):
                raise TypeError(f"top_n_filters[{i}]['by'] must be a string")
            if f.get("direction") not in VALID_TOP_N_DIRECTIONS:
                raise ValueError(
                    f"top_n_filters[{i}]['direction'] must be one of "
                    f"{sorted(VALID_TOP_N_DIRECTIONS)}, got {f.get('direction')!r}"
                )
            n = f.get("n")
            if not isinstance(n, int) or isinstance(n, bool) or n < 1:
                raise TypeError(
                    f"top_n_filters[{i}]['n'] must be a positive integer, got {n!r}"
                )
            axis = f.get("axis", "rows")
            if axis not in VALID_FILTER_AXES:
                raise ValueError(
                    f"top_n_filters[{i}]['axis'] must be one of "
                    f"{sorted(VALID_FILTER_AXES)}, got {axis!r}"
                )

    if value_filters is not None:
        if not isinstance(value_filters, list):
            raise TypeError(
                f"value_filters must be a list or None, got {type(value_filters).__name__}"
            )
        for i, f in enumerate(value_filters):
            if not isinstance(f, dict):
                raise TypeError(f"value_filters[{i}] must be a dict")
            if not isinstance(f.get("field"), str):
                raise TypeError(f"value_filters[{i}]['field'] must be a string")
            if not isinstance(f.get("by"), str):
                raise TypeError(f"value_filters[{i}]['by'] must be a string")
            if f.get("operator") not in VALID_VALUE_FILTER_OPERATORS:
                raise ValueError(
                    f"value_filters[{i}]['operator'] must be one of "
                    f"{sorted(VALID_VALUE_FILTER_OPERATORS)}, got {f.get('operator')!r}"
                )
            val = f.get("value")
            if not isinstance(val, (int, float)) or isinstance(val, bool):
                raise TypeError(
                    f"value_filters[{i}]['value'] must be a number, got {val!r}"
                )
            if f.get("operator") == "between":
                val2 = f.get("value2")
                if val2 is None:
                    raise ValueError(
                        f"value_filters[{i}]: operator 'between' requires 'value2'"
                    )
                if not isinstance(val2, (int, float)) or isinstance(val2, bool):
                    raise TypeError(
                        f"value_filters[{i}]['value2'] must be a number, got {val2!r}"
                    )
            axis = f.get("axis", "rows")
            if axis not in VALID_FILTER_AXES:
                raise ValueError(
                    f"value_filters[{i}]['axis'] must be one of "
                    f"{sorted(VALID_FILTER_AXES)}, got {axis!r}"
                )

    # --- member_groups validation (basic checks; ambiguous-name check runs later
    #     after original_column_types and adaptive_date_grains are available) ---
    if member_groups is not None:
        if not isinstance(member_groups, list):
            raise TypeError(
                f"member_groups must be a list or None, got {type(member_groups).__name__}"
            )
        _dim_fields = set(resolved_rows or []) | set(resolved_columns or [])
        for i, g in enumerate(member_groups):
            if not isinstance(g, dict):
                raise TypeError(f"member_groups[{i}] must be a dict")
            _mg_field = g.get("field")
            _mg_name = g.get("name")
            _mg_members = g.get("members")
            if not isinstance(_mg_field, str) or not _mg_field.strip():
                raise ValueError(
                    f"member_groups[{i}]['field'] must be a non-empty string"
                )
            if _mg_field not in _dim_fields:
                raise ValueError(
                    f"member_groups[{i}]['field'] {_mg_field!r} must be in rows or columns. "
                    f"Available dimension fields: {sorted(_dim_fields)}"
                )
            if not isinstance(_mg_name, str) or not _mg_name.strip():
                raise ValueError(
                    f"member_groups[{i}]['name'] must be a non-empty string"
                )
            if not isinstance(_mg_members, list) or len(_mg_members) < 2:
                raise ValueError(
                    f"member_groups[{i}]['members'] must have at least 2 members"
                )
            if not all(isinstance(m, str) for m in _mg_members):
                raise TypeError(f"member_groups[{i}]['members'] items must be strings")
        # Cross-group validation per field: no member overlap, no duplicate names.
        from collections import defaultdict as _defaultdict

        _groups_by_field: dict[str, list[dict]] = _defaultdict(list)
        for g in member_groups:
            _groups_by_field[g["field"]].append(g)
        for _mg_field, _field_groups in _groups_by_field.items():
            _seen_names: set[str] = set()
            _seen_members: dict[str, str] = {}
            for g in _field_groups:
                _mg_name = g["name"]
                unique_members = list(dict.fromkeys(g["members"]))
                if _mg_name in _seen_names:
                    raise ValueError(
                        f"member_groups: duplicate group name {_mg_name!r} for field {_mg_field!r}"
                    )
                _seen_names.add(_mg_name)
                for member in unique_members:
                    if member in _seen_members:
                        raise ValueError(
                            f"member_groups: member {member!r} appears in more than one "
                            f"group for field {_mg_field!r} "
                            f"(groups {_seen_members[member]!r} and {_mg_name!r})"
                        )
                    _seen_members[member] = _mg_name

    if conditional_formatting is not None:
        if not isinstance(conditional_formatting, list):
            raise TypeError(
                f"conditional_formatting must be a list or None, got {type(conditional_formatting).__name__}"
            )
        for i, rule in enumerate(conditional_formatting):
            if not isinstance(rule, dict):
                raise TypeError(f"conditional_formatting[{i}] must be a dict")
            rtype = rule.get("type")
            if rtype not in VALID_COND_FMT_TYPES:
                raise ValueError(
                    f"conditional_formatting[{i}]['type'] must be one of "
                    f"{sorted(VALID_COND_FMT_TYPES)}, got {rtype!r}"
                )
            apply_to = rule.get("apply_to", [])
            if not isinstance(apply_to, list) or not all(
                isinstance(a, str) for a in apply_to
            ):
                raise TypeError(
                    f"conditional_formatting[{i}]['apply_to'] must be a list of strings"
                )
            scope = rule.get("scope")
            if scope is not None and scope not in ("global", "per_column"):
                raise ValueError(
                    f"conditional_formatting[{i}]['scope'] must be "
                    f'"global" or "per_column", got {scope!r}'
                )
            if rtype == "color_scale":
                for color_key in ("min_color", "max_color"):
                    if not isinstance(rule.get(color_key, ""), str):
                        raise TypeError(
                            f"conditional_formatting[{i}][{color_key!r}] must be a string"
                        )
                if not rule.get("min_color") or not rule.get("max_color"):
                    raise ValueError(
                        f"conditional_formatting[{i}]: color_scale requires 'min_color' and 'max_color'"
                    )
                if "mid_color" in rule and not isinstance(
                    rule.get("mid_color", ""), str
                ):
                    raise TypeError(
                        f"conditional_formatting[{i}]['mid_color'] must be a string"
                    )
                if "mid_value" in rule and rule["mid_value"] is not None:
                    mv = rule["mid_value"]
                    if not rule.get("mid_color"):
                        raise ValueError(
                            f"conditional_formatting[{i}]: 'mid_value' requires 'mid_color'"
                        )
                    if (
                        isinstance(mv, bool)
                        or not isinstance(mv, (int, float))
                        or not math.isfinite(mv)
                    ):
                        raise TypeError(
                            f"conditional_formatting[{i}]['mid_value'] must be a finite number"
                        )
            elif rtype == "threshold":
                conditions = rule.get("conditions")
                if not isinstance(conditions, list) or len(conditions) == 0:
                    raise ValueError(
                        f"conditional_formatting[{i}]: threshold requires non-empty 'conditions' list"
                    )
                valid_ops = {"gt", "gte", "lt", "lte", "eq", "between"}
                for j, cond in enumerate(conditions):
                    if not isinstance(cond, dict):
                        raise TypeError(
                            f"conditional_formatting[{i}]['conditions'][{j}] must be a dict"
                        )
                    op = cond.get("operator")
                    if op not in valid_ops:
                        raise ValueError(
                            f"conditional_formatting[{i}]['conditions'][{j}]['operator'] "
                            f"must be one of {sorted(valid_ops)}, got {op!r}"
                        )
                    if "value" not in cond:
                        raise ValueError(
                            f"conditional_formatting[{i}]['conditions'][{j}] requires 'value'"
                        )

    if number_format is not None:
        if isinstance(number_format, str):
            pass  # global format string
        elif isinstance(number_format, dict):
            for k, v in number_format.items():
                if not isinstance(k, str) or not isinstance(v, str):
                    raise TypeError("number_format keys and values must be strings")
        else:
            raise TypeError(
                f"number_format must be str, dict, or None, got {type(number_format).__name__}"
            )

    if column_alignment is not None:
        if not isinstance(column_alignment, dict):
            raise TypeError(
                f"column_alignment must be a dict or None, got {type(column_alignment).__name__}"
            )
        for k, v in column_alignment.items():
            if not isinstance(k, str) or v not in VALID_ALIGNMENTS:
                raise ValueError(
                    f"column_alignment[{k!r}] must be one of {sorted(VALID_ALIGNMENTS)}, got {v!r}"
                )

    if dimension_format is not None:
        if isinstance(dimension_format, str):
            dimension_format = {"__all__": dimension_format}
        elif isinstance(dimension_format, dict):
            for k, v in dimension_format.items():
                if not isinstance(k, str) or not isinstance(v, str):
                    raise TypeError("dimension_format keys and values must be strings")
        else:
            raise TypeError(
                f"dimension_format must be str, dict, or None, got {type(dimension_format).__name__}"
            )

    # Merge Styler formats (lowest precedence): fill gaps only
    if styler_number_formats:
        if number_format is None:
            number_format = styler_number_formats
        elif isinstance(number_format, dict):
            merged_snf = dict(styler_number_formats)
            merged_snf.update(number_format)
            number_format = merged_snf
    if styler_dimension_formats:
        if dimension_format is None:
            dimension_format = styler_dimension_formats
        elif isinstance(dimension_format, dict):
            merged_sdf = dict(styler_dimension_formats)
            merged_sdf.update(dimension_format)
            dimension_format = merged_sdf

    cc_field_labels: dict[str, str] | None = None
    cc_field_help: dict[str, str] | None = None
    cc_field_widths: dict[str, int | str] | None = None
    cc_field_renderers: dict[str, dict[str, Any]] | None = None
    cc_pinned_fields: list[str] = []
    if column_config is not None:
        translated = _translate_column_config(column_config, filtered_data)
        cc_number = translated.get("number_format") or {}
        cc_dimension = translated.get("dimension_format") or {}
        if cc_number:
            if number_format is None:
                number_format = dict(cc_number)
            elif isinstance(number_format, dict):
                merged_nf = dict(cc_number)
                merged_nf.update(number_format)
                number_format = merged_nf
        if cc_dimension:
            if dimension_format is None:
                dimension_format = dict(cc_dimension)
            elif isinstance(dimension_format, dict):
                merged_df = dict(cc_dimension)
                merged_df.update(dimension_format)
                dimension_format = merged_df
        # Merge column_config.alignment with explicit column_alignment kwarg.
        # Explicit wins (same precedence as number_format above). The explicit
        # kwarg has already been validated by the column_alignment validator
        # above; values sourced from column_config were already filtered to
        # VALID_ALIGNMENTS by _translate_column_config (warn-and-skip).
        cc_alignment = translated.get("column_alignment") or {}
        if cc_alignment:
            if column_alignment is None:
                column_alignment = dict(cc_alignment)
            elif isinstance(column_alignment, dict):
                merged_ca = dict(cc_alignment)
                merged_ca.update(column_alignment)
                column_alignment = merged_ca
        cc_field_labels = translated.get("field_labels") or None
        cc_field_help = translated.get("field_help") or None
        cc_field_widths = translated.get("field_widths") or None
        cc_field_renderers = translated.get("field_renderers") or None
        cc_pinned_fields = translated.get("pinned_fields") or []

    # Normalize number_format: str -> {"__all__": str}
    if isinstance(number_format, str):
        number_format = {"__all__": number_format}

    # --- Style validation and resolution ---
    resolved_style = _resolve_style(style)
    # Warn about data_cell_by_measure keys that don't match any resolved value field
    if resolved_style and "data_cell_by_measure" in resolved_style:
        known_values = set(resolved_values or [])
        for measure_key in resolved_style["data_cell_by_measure"]:
            if measure_key not in known_values:
                warn_key = f"dcbm_field:{measure_key}"
                if warn_key not in _warned_keys:
                    _warned_keys.add(warn_key)
                    warnings.warn(
                        f"style['data_cell_by_measure']: key {measure_key!r} does not match "
                        f"any value field. Known value fields: {sorted(known_values)}",
                        stacklevel=2,
                    )

    original_column_types = _build_original_column_types(filtered_data)
    adaptive_date_grains = _compute_adaptive_date_grains(
        filtered_data, original_column_types
    )

    # --- values_axis cross-feature compatibility ---
    # Run before _validate_period_comparison_config so the values_axis error
    # is reported first when both constraints are violated simultaneously.
    if values_axis == "rows":
        # Incompatible with period comparison show_values_as modes
        if show_values_as:
            bad = [
                f"{field!r}: {mode!r}"
                for field, mode in show_values_as.items()
                if mode in PERIOD_COMPARISON_SHOW_VALUES_AS
            ]
            if bad:
                raise ValueError(
                    "values_axis='rows' is incompatible with period comparison "
                    f"show_values_as modes: {', '.join(bad)}"
                )
        # Incompatible when temporal hierarchy would actively expand a field on
        # rows or columns: either date_grains targets an axis field, or
        # auto_date_hierarchy=True and a date/datetime field is on an axis.
        axis_fields = set(resolved_rows or []) | set(resolved_columns or [])
        if normalized_date_grains:
            active_date_grain_fields = {
                f for f in normalized_date_grains if f in axis_fields
            }
            if active_date_grain_fields:
                raise ValueError(
                    "values_axis='rows' is incompatible with date_grains targeting "
                    f"axis fields: {sorted(active_date_grain_fields)}"
                )
        if auto_date_hierarchy:
            temporal_axis_fields = [
                f
                for f in axis_fields
                if f in original_column_types
                and original_column_types[f] in ("date", "datetime")
            ]
            if temporal_axis_fields:
                raise ValueError(
                    "values_axis='rows' is incompatible with auto_date_hierarchy "
                    "when date/datetime fields are on rows or columns: "
                    f"{sorted(temporal_axis_fields)}"
                )

    _validate_period_comparison_config(
        show_values_as,
        resolved_rows,
        resolved_columns,
        normalized_date_grains,
        auto_date_hierarchy,
        original_column_types,
        adaptive_grains=adaptive_date_grains,
    )

    # --- member_groups ambiguous-name check ---
    # Requires original_column_types and adaptive_date_grains (computed above).
    if member_groups:
        from collections import defaultdict as _defaultdict2

        _mg_by_field: dict[str, list[dict]] = _defaultdict2(list)
        for g in member_groups:
            _mg_by_field[g["field"]].append(g)
        for _mg_field, _field_groups in _mg_by_field.items():
            if _mg_field not in filtered_data.columns:
                continue
            _all_group_members: set[str] = set()
            for g in _field_groups:
                _all_group_members.update(g["members"])
            _mode = _get_null_mode(_mg_field, null_handling)
            _col_type = original_column_types.get(_mg_field)
            _grain = _get_effective_date_grain(
                _mg_field,
                resolved_rows,
                resolved_columns,
                normalized_date_grains,
                auto_date_hierarchy,
                original_column_types,
                adaptive_grains=adaptive_date_grains,
            )
            _resolved = _resolve_dim_value_series(
                filtered_data[_mg_field], _col_type, _mode, _grain
            )
            _all_resolved: set[str] = set(_resolved.unique())
            _ungrouped_resolved = _all_resolved - _all_group_members
            for g in _field_groups:
                if g["name"] in _ungrouped_resolved:
                    raise ValueError(
                        f"member_groups: group name {g['name']!r} for field {_mg_field!r} "
                        f"is ambiguous — it matches an ungrouped member value. "
                        f"Choose a group name that does not appear as a raw member in the data."
                    )

    initial_config = _default_config(
        rows=resolved_rows,
        columns=resolved_columns,
        values=resolved_values,
        auto_date_hierarchy=auto_date_hierarchy,
        date_grains=normalized_date_grains,
        synthetic_measures=normalized_synthetic_measures,
        aggregation=normalized_aggregation,
        show_totals=show_totals,
        show_row_totals=show_row_totals,
        show_column_totals=show_column_totals,
        empty_cell_value=empty_cell_value,
        interactive=interactive,
        row_sort=row_sort,
        col_sort=col_sort,
        sticky_headers=sticky_headers,
        show_subtotals=show_subtotals,
        subtotal_position=subtotal_position,
        repeat_row_labels=repeat_row_labels,
        row_layout=row_layout
        if row_layout is not None
        else (
            "hierarchy"
            if _hierarchies_on_axis(resolved_rows or [], normalized_hierarchies)
            else "table"
        ),
        show_values_as=show_values_as,
        conditional_formatting=conditional_formatting,
        number_format=number_format,
        column_alignment=column_alignment,
        dimension_format=dimension_format
        if isinstance(dimension_format, dict)
        else None,
        member_groups=member_groups,
        field_labels=cc_field_labels,
        field_help=cc_field_help,
        field_widths=cc_field_widths,
        field_renderers=cc_field_renderers,
        style=resolved_style,
        filters=filters,
        filter_fields=filter_fields,
        show_sections=show_sections,
        top_n_filters=top_n_filters,
        value_filters=value_filters,
        values_axis=values_axis,
        collapse_row_groups=collapse_row_groups,
        hierarchies=normalized_hierarchies,
    )

    # Controlled-state hydration: preserve persisted user config across normal
    # reruns, but let explicit Python config changes take precedence.
    config_to_send = _resolve_config_to_send(st.session_state, key, initial_config)
    if normalized_hierarchies:
        config_to_send = {**config_to_send, "hierarchies": initial_config["hierarchies"]}
    elif "hierarchies" in config_to_send:
        config_to_send = {
            k: v for k, v in config_to_send.items() if k != "hierarchies"
        }

    # Retrieve (or create) the per-pivot nunique() cache from session_state.
    # Cache is keyed by a best-effort DataFrame fingerprint + field name.
    # False hits are safe — they only affect the threshold estimation, not output.
    _nc_key = f"_pivot_nc_{key}"
    if _nc_key not in st.session_state:
        st.session_state[_nc_key] = {}
    _nc = st.session_state[_nc_key]
    # Cap cache size to prevent unbounded growth across long-running sessions.
    if len(_nc) > 200:
        _nc.clear()
    use_threshold_hybrid, threshold_reason = _should_use_threshold_hybrid(
        filtered_data, config_to_send, execution_mode, _nunique_cache=_nc
    )
    if use_threshold_hybrid:
        drill_note = (
            " Drill-down uses a server round-trip to fetch matching rows "
            "from the original dataset."
        )
        if drill_note not in threshold_reason:
            threshold_reason = f"{threshold_reason}{drill_note}"
    # Session-state key for this pivot instance's aggregation result cache.
    _agg_ss_key = f"_pivot_agg_{key}"
    if _agg_ss_key not in st.session_state:
        st.session_state[_agg_ss_key] = OrderedDict()
    _agg_cache: OrderedDict[tuple, _AggCacheEntry] = st.session_state[_agg_ss_key]

    # Compute remapped_data once for member_groups.  In hybrid mode this is
    # passed to the aggregation helpers.  In client_only mode the raw
    # filtered_data is sent to the frontend which applies groups itself via
    # _buildMemberGroupLookup.
    _active_member_groups: list[MemberGroup] | None = (
        config_to_send.get("member_groups") or None
    )
    if _active_member_groups and use_threshold_hybrid:
        _remapped_data, _remapped_fields = _apply_member_groups(
            filtered_data,
            _active_member_groups,
            column_types=original_column_types,
            null_handling=null_handling,
            rows=config_to_send.get("rows"),
            columns=config_to_send.get("columns"),
            date_grains=config_to_send.get("date_grains"),
            adaptive_grains=adaptive_date_grains,
        )
        # Remove date/datetime classification for fields that were fully resolved
        # to strings by _apply_member_groups so that downstream helpers do not
        # try to re-apply temporal bucketing to group-name strings.
        _remapped_column_types: dict[str, str] | None = (
            {
                k: v
                for k, v in original_column_types.items()
                if k not in _remapped_fields
            }
            if original_column_types and _remapped_fields
            else original_column_types
        )
    else:
        _remapped_data = None
        _remapped_fields = set()
        _remapped_column_types = None

    # INVARIANT: _materialize_threshold_hybrid_cached is called only when
    # use_threshold_hybrid is True.  Must not be hoisted above
    # _should_use_threshold_hybrid — a client_only rerun sharing a cache key
    # would incorrectly receive a pre-aggregated frame.
    if use_threshold_hybrid:
        _entry = _materialize_threshold_hybrid_cached(
            filtered_data,
            config_to_send,
            null_handling,
            original_column_types,
            adaptive_date_grains,
            _agg_cache,
            remapped_data=_remapped_data,
            remapped_column_types=_remapped_column_types,
        )
        materialized_data = _entry.materialized_data
        totals_sidecar = _entry.hybrid_totals
        filter_val_sidecar = _entry.filter_field_values
    else:
        materialized_data = _dictionary_encode_strings(filtered_data)
        totals_sidecar = None
        filter_val_sidecar = None
    effective_execution_mode = (
        "threshold_hybrid" if use_threshold_hybrid else "client_only"
    )

    effective_max_height = height if height is not None else max_height
    data_payload: dict[str, Any] = {
        "dataframe": materialized_data,
        "height": None,
        "max_height": effective_max_height,
        "config": config_to_send,
        "execution_mode": effective_execution_mode,
        "server_mode_reason": threshold_reason,
        "original_column_types": original_column_types,
        "adaptive_date_grains": adaptive_date_grains,
        # Forwarded so the frontend can namespace localStorage entries per pivot
        # instance using the user-supplied key rather than the auto-generated
        # frontend key (which can change if no key= is passed in Python).
        "instance_key": key,
    }

    if use_threshold_hybrid:
        data_payload["source_row_count"] = len(filtered_data)
        agg_dict = config_to_send.get("aggregation", {})
        agg_remap = _build_hybrid_agg_remap(agg_dict)
        if agg_remap:
            data_payload["hybrid_agg_remap"] = agg_remap
        if totals_sidecar:
            data_payload["hybrid_totals"] = totals_sidecar
        if filter_val_sidecar:
            data_payload["filter_field_values"] = filter_val_sidecar

    if null_handling is not None:
        data_payload["null_handling"] = null_handling
    if hidden_attributes is not None:
        data_payload["hidden_attributes"] = hidden_attributes
    if hidden_from_aggregators is not None:
        data_payload["hidden_from_aggregators"] = hidden_from_aggregators
    _frozen_base = frozen_columns or hidden_from_drag_drop
    _frozen: list[str] | None = None
    if _frozen_base is not None or cc_pinned_fields:
        merged_frozen: list[str] = []
        seen_frozen: set[str] = set()
        for src in (_frozen_base or [], cc_pinned_fields):
            for field in src:
                if field not in seen_frozen:
                    seen_frozen.add(field)
                    merged_frozen.append(field)
        _frozen = merged_frozen
    if _frozen:
        data_payload["hidden_from_drag_drop"] = _frozen
    if sorters is not None:
        data_payload["sorters"] = sorters
    if locked:
        data_payload["locked"] = True
    if menu_limit is not None:
        if (
            isinstance(menu_limit, bool)
            or not isinstance(menu_limit, int)
            or menu_limit < 1
        ):
            raise ValueError(
                f"menu_limit must be a positive integer, got {menu_limit!r}"
            )
        data_payload["menu_limit"] = menu_limit
    if not enable_drilldown:
        data_payload["enable_drilldown"] = False
    if suppress_warnings:
        data_payload["suppress_warnings"] = True
    if export_filename is not None:
        data_payload["export_filename"] = export_filename

    # Server-side drill-down for hybrid mode: read the pending request from
    # session state, filter the *original* (un-aggregated) DataFrame, and
    # ship the matching rows back as JSON records.
    if use_threshold_hybrid and enable_drilldown:
        drilldown_request: dict[str, Any] | None = None
        try:
            state = st.session_state.get(key, {})
            drilldown_request = (
                state.get("drilldown_request") if isinstance(state, dict) else None
            )
        except (AttributeError, TypeError):
            drilldown_request = None

        if isinstance(drilldown_request, dict) and "filters" in drilldown_request:
            all_dims = list(config_to_send.get("rows", [])) + list(
                config_to_send.get("columns", [])
            )
            records, columns, total, page = _compute_hybrid_drilldown(
                filtered_data,
                drilldown_request,
                null_handling=null_handling,
                dims=all_dims,
                config_filters=config_to_send.get("filters"),
                column_types=original_column_types,
                rows=config_to_send.get("rows"),
                columns=config_to_send.get("columns"),
                auto_date_hierarchy=config_to_send.get("auto_date_hierarchy", True),
                date_grains=config_to_send.get("date_grains"),
                adaptive_grains=adaptive_date_grains,
                member_groups=_active_member_groups or None,
            )
            data_payload["drilldown_records"] = records
            data_payload["drilldown_columns"] = columns
            data_payload["drilldown_total_count"] = total
            data_payload["drilldown_page"] = page
            data_payload["drilldown_page_size"] = _DRILLDOWN_PAGE_SIZE
            data_payload["drilldown_request_id"] = drilldown_request.get("requestId")

    mount_kwargs: dict[str, Any] = {
        "key": key,
        "default": {
            "config": config_to_send,
            "perf_metrics": None,
            "drilldown_request": None,
        },
        "data": data_payload,
        "on_config_change": on_config_change or _noop_callback,
        "on_perf_metrics_change": _noop_callback,
        "on_drilldown_request_change": _noop_callback,
    }

    if on_cell_click is not None:
        mount_kwargs["on_cell_click_change"] = on_cell_click

    return cast(PivotTableResult, _component(**mount_kwargs))
