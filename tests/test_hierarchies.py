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

"""Named dimension hierarchies (``hierarchies=`` parameter)."""

from __future__ import annotations

import pandas as pd
import pytest

ORG = ["org1", "org2", "org3"]


@pytest.fixture
def org_df():
    return pd.DataFrame(
        {
            "org1": ["Sales", "Sales", "Sales", "R&D", "R&D"],
            "org2": ["EMEA", "EMEA", "APAC", "Core", "Core"],
            "org3": ["Nordics", "DACH", "Japan", "Engine", "UI"],
            "region": ["N", "S", "N", "S", "N"],
            "year": [2023, 2024, 2023, 2024, 2023],
            "revenue": [10.0, 20.0, 30.0, 40.0, 50.0],
        }
    )


def _mount(pivot_module, df, **kwargs):
    kwargs.setdefault("key", "pivot")
    kwargs.setdefault("values", ["revenue"])
    return pivot_module.st_pivot_table(df, **kwargs)


# ---------------------------------------------------------------------------
# Expansion and config
# ---------------------------------------------------------------------------


def test_hierarchy_name_in_rows_expands_to_levels(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    result = _mount(
        pivot_module, org_df, rows=["region", "Org"], hierarchies={"Org": ORG}
    )
    cfg = result["config"]
    assert cfg["rows"] == ["region", *ORG]
    assert cfg["hierarchies"] == {"Org": ORG}


def test_hierarchy_on_rows_opens_at_top_level_in_tree_layout(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    cfg = _mount(pivot_module, org_df, rows=["Org"], hierarchies={"Org": ORG})[
        "config"
    ]
    assert cfg["row_layout"] == "hierarchy"
    assert cfg["show_subtotals"] is True
    assert cfg["collapsed_groups"] == ["__ALL__"]


def test_explicit_table_layout_still_gets_collapsible_groups(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    cfg = _mount(
        pivot_module,
        org_df,
        rows=["Org"],
        hierarchies={"Org": ORG},
        row_layout="table",
    )["config"]
    assert cfg["row_layout"] == "table"
    assert cfg["show_subtotals"] is True
    assert cfg["collapsed_groups"] == ["__ALL__"]


def test_hierarchy_on_columns_collapses_column_groups(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    cfg = _mount(
        pivot_module,
        org_df,
        rows=["region"],
        columns=["Org"],
        hierarchies={"Org": ORG},
    )["config"]
    assert cfg["columns"] == ORG
    assert cfg["collapsed_col_groups"] == ["__ALL__"]
    assert cfg["row_layout"] == "table"
    assert "collapsed_groups" not in cfg


def test_defined_but_unused_hierarchy_changes_nothing(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    cfg = _mount(
        pivot_module, org_df, rows=["region"], hierarchies={"Org": ORG}
    )["config"]
    assert cfg["rows"] == ["region"]
    assert cfg["row_layout"] == "table"
    assert "collapsed_groups" not in cfg
    # Still sent so the UI can offer the hierarchy as a field.
    assert cfg["hierarchies"] == {"Org": ORG}


def test_row_layout_default_without_hierarchies_is_table(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    cfg = _mount(pivot_module, org_df, rows=["region"])["config"]
    assert cfg["row_layout"] == "table"
    assert "hierarchies" not in cfg


def test_hierarchies_always_come_from_python(org_df, pivot_module, mount_recorder):
    """A persisted config keeps user state but not stale hierarchy definitions."""
    persisted = {
        "version": 1,
        "rows": ["org1", "org2"],
        "columns": [],
        "values": ["revenue"],
        "hierarchies": {"Old": ["org1", "org2"]},
    }
    session_state = {"pivot": {"config": persisted}}
    mount_recorder(session_state)
    cfg = _mount(pivot_module, org_df, rows=["Org"], hierarchies={"Org": ORG})[
        "config"
    ]
    assert cfg["hierarchies"] == {"Org": ORG}


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("hierarchies", "error", "match"),
    [
        (["org1"], TypeError, "must be a dict"),
        ({"Org": ["org1"]}, ValueError, "at least 2"),
        ({"Org": ["org1", "org1"]}, ValueError, "duplicate levels"),
        ({"Org": ["org1", "nope"]}, ValueError, "not in DataFrame"),
        ({"region": ["org1", "org2"]}, ValueError, "is also a DataFrame column"),
        (
            {"A": ["org1", "org2"], "B": ["org2", "org3"]},
            ValueError,
            "only one hierarchy",
        ),
    ],
)
def test_invalid_hierarchies_raise(
    org_df, pivot_module, mount_recorder, hierarchies, error, match
):
    mount_recorder()
    with pytest.raises(error, match=match):
        _mount(pivot_module, org_df, rows=["region"], hierarchies=hierarchies)


def test_hierarchy_not_allowed_in_values_or_filter_fields(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    with pytest.raises(ValueError, match="only be used in rows or columns"):
        _mount(
            pivot_module,
            org_df,
            rows=["region"],
            filter_fields=["Org"],
            hierarchies={"Org": ORG},
        )


def test_hierarchy_and_its_level_on_both_axes_rejected(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    with pytest.raises(ValueError, match="only one axis"):
        _mount(
            pivot_module,
            org_df,
            rows=["Org"],
            columns=["org2"],
            hierarchies={"Org": ORG},
        )


def test_unknown_hierarchy_name_without_definition_is_missing_column(
    org_df, pivot_module, mount_recorder
):
    mount_recorder()
    with pytest.raises(ValueError, match="not in DataFrame"):
        _mount(pivot_module, org_df, rows=["Org"])


# ---------------------------------------------------------------------------
# Efficient aggregation for large hierarchies
# ---------------------------------------------------------------------------


def _large_org_df(n_teams=2_000, rows_per_team=3):
    """10 divisions x 10 departments x 20 teams: 2,000 leaves in total."""
    teams = [
        (f"Div{d}", f"Dep{d}-{p}", f"Team{d}-{p}-{t}")
        for d in range(10)
        for p in range(10)
        for t in range(n_teams // 100)
    ]
    records = [
        {"org1": a, "org2": b, "org3": c, "revenue": 1.0}
        for a, b, c in teams
        for _ in range(rows_per_team)
    ]
    return pd.DataFrame(records)


def test_group_estimate_counts_real_leaves_not_level_product(pivot_module):
    df = _large_org_df()
    product = pivot_module._estimate_group_count(df, ORG)
    exact = pivot_module._estimate_group_count(df, ORG, hierarchies={"Org": ORG})
    assert exact == 2_000
    assert product > exact  # 10 x 100 x 2,000, capped at len(df)


def test_group_estimate_combines_hierarchy_with_other_fields(pivot_module):
    df = _large_org_df()
    df["region"] = ["N", "S", "E"] * (len(df) // 3)
    est = pivot_module._estimate_group_count(
        df, ["region", *ORG], hierarchies={"Org": ORG}
    )
    assert est == min(len(df), 3 * 2_000)


def test_group_estimate_uses_cache(pivot_module):
    df = _large_org_df()
    cache: dict = {}
    first = pivot_module._estimate_group_count(
        df, ORG, _nunique_cache=cache, hierarchies={"Org": ORG}
    )
    assert any(isinstance(k[1], tuple) for k in cache)
    again = pivot_module._estimate_group_count(
        df, ORG, _nunique_cache=cache, hierarchies={"Org": ORG}
    )
    assert first == again == 2_000


def test_hierarchy_aware_estimate_avoids_needless_server_mode(
    pivot_module, monkeypatch
):
    """2,000 leaves fit the client; the level product would force hybrid mode."""
    monkeypatch.setattr(pivot_module, "_HARD_HYBRID_CEILING", 1_000_000)
    monkeypatch.setattr(pivot_module, "_PAYLOAD_MB_THRESHOLD", 1_000)
    df = _large_org_df()
    cfg = {
        "rows": ORG,
        "columns": [],
        "values": ["revenue"],
        "aggregation": {"revenue": "sum"},
        "synthetic_measures": [],
    }
    use_plain, reason_plain = pivot_module._should_use_threshold_hybrid(
        df, cfg, "auto"
    )
    use_h, reason_h = pivot_module._should_use_threshold_hybrid(
        df, {**cfg, "hierarchies": {"Org": ORG}}, "auto"
    )
    assert use_plain is True and reason_plain.startswith("auto:pivot_shape")
    assert use_h is False, reason_h


def test_hybrid_mode_preaggregates_hierarchy_leaves(pivot_module, mount_recorder):
    calls = mount_recorder()
    df = _large_org_df()
    _mount(
        pivot_module,
        df,
        rows=["Org"],
        hierarchies={"Org": ORG},
        execution_mode="threshold_hybrid",
    )
    payload = calls[0]["data"]
    assert payload["execution_mode"] == "threshold_hybrid"
    # One pre-aggregated row per leaf team instead of 3 raw rows per team.
    assert len(payload["dataframe"]) == 2_000
