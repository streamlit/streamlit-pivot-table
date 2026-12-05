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

"""Standalone demo of named dimension hierarchies (``hierarchies=``).

Extracted from Section 25 of streamlit_app.py.

    streamlit run streamlit_hierarchy_demo.py
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import streamlit as st

from streamlit_pivot import st_pivot_table

st.set_page_config(page_title="Pivot Table — Dimension Hierarchies", layout="wide")
st.title("Dimension Hierarchies")

_ORG_HIERARCHY = ["org_level1", "org_level2", "org_level3"]
_GEO_HIERARCHY = ["country", "city"]


@st.cache_data
def _section_hierarchy_data(n_rows: int) -> pd.DataFrame:
    """Synthetic org chart: divisions > departments > teams, plus geography.

    Includes ragged branches: the CEO Office has no departments or teams, and
    each division has a "Direct" department without teams.
    """
    rng = np.random.default_rng(7)
    divisions = ["Sales", "Engineering", "Operations", "Finance"]
    paths: list[tuple[str, str | None, str | None]] = [("CEO Office", None, None)]
    for div in divisions:
        paths.append((div, f"{div} Direct", None))
        for d in range(1, 5):
            dept = f"{div} Dept {d}"
            for t in range(1, 6):
                paths.append((div, dept, f"{dept} / Team {t}"))
    geo = [
        ("Finland", "Helsinki"),
        ("Finland", "Tampere"),
        ("Germany", "Berlin"),
        ("Germany", "Munich"),
        ("USA", "New York"),
        ("USA", "Austin"),
    ]
    path_idx = rng.integers(0, len(paths), n_rows)
    geo_idx = rng.integers(0, len(geo), n_rows)
    org = pd.DataFrame([paths[i] for i in path_idx], columns=_ORG_HIERARCHY)
    places = pd.DataFrame([geo[i] for i in geo_idx], columns=_GEO_HIERARCHY)
    return pd.concat(
        [
            org,
            places,
            pd.DataFrame(
                {
                    "Year": rng.choice([2023, 2024, 2025], n_rows),
                    "Revenue": rng.gamma(2.0, 500.0, n_rows).round(2),
                    "Headcount": rng.integers(1, 4, n_rows),
                }
            ),
        ],
        axis=1,
    )


@st.fragment
def section_dimension_hierarchies():
    st.markdown(
        """
`hierarchies` groups several level columns under one name, e.g.
`{"Org": ["org_level1", "org_level2", "org_level3"]}`. Use the name in `rows` or
`columns` in place of its levels: the hierarchy becomes **one draggable field**, and
users **drill down node by node** without dragging each level to Rows.

**Try it:**
- The table opens at the top level. Click **+** next to a division to reveal its
  departments, then expand a department to see its teams. Only the node you expand opens.
- **CEO Office** has no departments, and each "Direct" department has no teams. These
  nodes show as leaves without an expand toggle (a *ragged* hierarchy).
- Open the **Settings Panel**. **Org** and **Geo** appear in Available Fields with a tree
  icon. Drag **Geo** to Columns, or move **Org** from Rows to Columns.
- Try dragging `org_level2` onto Rows while **Org** is there. The drop is blocked
  because the hierarchy already includes that level.
- Tick **Use 200k rows** to see a large dataset. In `auto` mode the 200k rows are
  pre-aggregated in Python to one row per org unit and year (85 org units), so the
  browser stays fast. Smaller datasets with large hierarchies stay client-side, because
  the size estimate counts the org units that actually exist instead of multiplying each
  level's distinct values.

**API parameters used:** `hierarchies`
"""
    )

    large = st.checkbox("Use 200k rows", key="hierarchy_demo_large")
    df_org = _section_hierarchy_data(200_000 if large else 2_000)

    st_pivot_table(
        df_org,
        key="dimension_hierarchies",
        rows=["Org"],
        columns=["Year"],
        values=["Revenue", "Headcount"],
        aggregation={"Revenue": "sum", "Headcount": "sum"},
        number_format={"Revenue": "$,.0f", "Headcount": ",.0f"},
        hierarchies={"Org": _ORG_HIERARCHY, "Geo": _GEO_HIERARCHY},
    )

    with st.expander("View Code"):
        st.code(
            """
st_pivot_table(
    df,
    key="dimension_hierarchies",
    rows=["Org"],                  # a hierarchy name stands in for its levels
    columns=["Year"],
    values=["Revenue", "Headcount"],
    hierarchies={
        "Org": ["org_level1", "org_level2", "org_level3"],
        "Geo": ["country", "city"],   # defined but unused: available in the UI
    },
)

# Build level columns from a single path column such as "Sales/EMEA/Nordics":
levels = df["org_path"].str.split("/", expand=True)
df[["org_level1", "org_level2", "org_level3"]] = levels.reindex(columns=range(3))
""",
            language="python",
        )


section_dimension_hierarchies()
