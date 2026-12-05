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

"""Dictionary encoding of repetitive string columns in client_only payloads."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

N = 12_000


@pytest.fixture
def large_df():
    rng = np.random.default_rng(3)
    region = rng.choice(["North", "South", "East", "West"], N).astype(object)
    region[::50] = None
    return pd.DataFrame(
        {
            "region": region,
            "segment": pd.array(rng.choice(["A", "B", ""], N), dtype="string"),
            "order_id": [f"ord-{i}" for i in range(N)],  # all distinct
            "mixed": [1 if i % 2 else "x" for i in range(N)],
            "year": rng.choice([2023, 2024], N),
            "revenue": rng.random(N),
        }
    )


def test_repetitive_string_columns_become_categoricals(pivot_module, large_df):
    encoded = pivot_module._dictionary_encode_strings(large_df)
    assert isinstance(encoded["region"].dtype, pd.CategoricalDtype)
    assert isinstance(encoded["segment"].dtype, pd.CategoricalDtype)
    # High-cardinality, mixed-type and non-string columns are left alone.
    assert encoded["order_id"].dtype == large_df["order_id"].dtype
    assert encoded["mixed"].dtype == object
    assert encoded["year"].dtype == large_df["year"].dtype
    assert encoded["revenue"].dtype == large_df["revenue"].dtype


def test_values_and_nulls_are_unchanged(pivot_module, large_df):
    encoded = pivot_module._dictionary_encode_strings(large_df)
    for col in ["region", "segment"]:
        before = large_df[col].astype(object).where(large_df[col].notna(), None)
        after = encoded[col].astype(object).where(encoded[col].notna(), None)
        assert before.tolist() == after.tolist()
    assert encoded["region"].isna().sum() == large_df["region"].isna().sum()
    assert "" in encoded["segment"].tolist()


def test_input_frame_is_not_modified(pivot_module, large_df):
    dtypes = large_df.dtypes.copy()
    pivot_module._dictionary_encode_strings(large_df)
    pd.testing.assert_series_equal(large_df.dtypes, dtypes)


def test_arrow_payload_uses_dictionaries(pivot_module, large_df):
    # pyarrow can't convert the mixed int/str column whether encoded or not.
    encoded = pivot_module._dictionary_encode_strings(large_df.drop(columns="mixed"))
    schema = pa.Table.from_pandas(encoded, preserve_index=False).schema
    assert pa.types.is_dictionary(schema.field("region").type)
    assert pa.types.is_dictionary(schema.field("segment").type)
    assert not pa.types.is_dictionary(schema.field("order_id").type)


def test_small_frames_are_returned_as_is(pivot_module, large_df):
    small = large_df.head(100)
    assert pivot_module._dictionary_encode_strings(small) is small


def test_frame_without_qualifying_columns_is_returned_as_is(pivot_module):
    df = pd.DataFrame({"id": [f"id-{i}" for i in range(N)], "v": np.ones(N)})
    assert pivot_module._dictionary_encode_strings(df) is df


def test_client_only_payload_is_encoded(pivot_module, mount_recorder, large_df):
    calls = mount_recorder()
    pivot_module.st_pivot_table(
        large_df,
        key="enc",
        rows=["region"],
        values=["revenue"],
        execution_mode="client_only",
    )
    payload = calls[0]["data"]
    assert payload["execution_mode"] == "client_only"
    assert isinstance(payload["dataframe"]["region"].dtype, pd.CategoricalDtype)
    # Column types reported to the frontend are unchanged.
    assert payload["original_column_types"].get("region") in (None, "string")
