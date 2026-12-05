/**
 * Copyright 2025 Snowflake Inc.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Dictionary-encoded Arrow columns (pandas categoricals, which Python sends
 * for repetitive string columns) are read through a once-decoded lookup
 * instead of Arrow's per-read UTF-8 decoding.
 */

import { describe, expect, it } from "vitest";
import {
  Dictionary,
  Int32,
  Table,
  Utf8,
  tableFromIPC,
  tableToIPC,
  vectorFromArray,
} from "apache-arrow";
import { ArrowDataSource, createArrowDataSource } from "./parseArrow";
import { PivotData } from "./PivotData";
import { makeConfig } from "../test-utils";

const REGIONS = ["East", null, "West", "East", "", "West", "North", "East"];
const YEARS = ["2023", "2024", "2023", null, "2024", "2023", "2024", "2024"];
const REVENUE = [10, 20, 30, 40, 50, 60, 70, 80];

function dictionaryTable(regions = REGIONS, years = YEARS, revenue = REVENUE) {
  const dict = () => new Dictionary(new Utf8(), new Int32());
  return new Table({
    region: vectorFromArray(regions, dict()),
    year: vectorFromArray(years, dict()),
    revenue: vectorFromArray(revenue),
  });
}

function plainTable() {
  return new Table({
    region: vectorFromArray(REGIONS, new Utf8()),
    year: vectorFromArray(YEARS, new Utf8()),
    revenue: vectorFromArray(REVENUE),
  });
}

function readColumn(source: ArrowDataSource, field: string, n: number) {
  return Array.from({ length: n }, (_, i) => source.getValue(i, field));
}

describe("ArrowDataSource with dictionary-encoded columns", () => {
  it("reads the same values as Arrow, nulls and empty strings included", () => {
    const table = dictionaryTable();
    const source = new ArrowDataSource(table);
    expect(readColumn(source, "region", REGIONS.length)).toEqual(REGIONS);
    expect(readColumn(source, "year", YEARS.length)).toEqual(YEARS);
    expect(readColumn(source, "revenue", REVENUE.length)).toEqual(REVENUE);
  });

  it("decodes each dictionary entry once, not on every read", () => {
    const table = dictionaryTable();
    const dictionary = table.getChild("region")!.data[0]!.dictionary!;
    let decodes = 0;
    const originalGet = dictionary.get.bind(dictionary);
    dictionary.get = (i: number) => {
      decodes++;
      return originalGet(i);
    };
    const source = new ArrowDataSource(table);
    for (let pass = 0; pass < 5; pass++) {
      readColumn(source, "region", REGIONS.length);
    }
    expect(decodes).toBe(dictionary.length);
  });

  it("handles several chunks with their own dictionaries", () => {
    const first = dictionaryTable(["a", "b", null], ["x", "x", "y"], [1, 2, 3]);
    const second = dictionaryTable(["c", "a"], ["z", null], [4, 5]);
    const source = new ArrowDataSource(first.concat(second));
    expect(readColumn(source, "region", 5)).toEqual(["a", "b", null, "c", "a"]);
    expect(readColumn(source, "year", 5)).toEqual(["x", "x", "y", "z", null]);
  });

  it("survives an IPC round trip, as data arrives from Python", () => {
    const source = createArrowDataSource(tableToIPC(dictionaryTable()))!;
    expect(readColumn(source as ArrowDataSource, "region", 8)).toEqual(REGIONS);
  });

  it("reports dictionary columns with their value type", () => {
    const types = new ArrowDataSource(dictionaryTable()).getColumnTypes();
    expect(types.get("region")).toBe("string");
    expect(types.get("year")).toBe("string");
  });

  it("aggregates exactly like plain string columns", () => {
    const config = makeConfig({
      rows: ["region"],
      columns: ["year"],
      values: ["revenue"],
      show_subtotals: true,
    });
    const viaDictionary = new PivotData(
      new ArrowDataSource(tableFromIPC(tableToIPC(dictionaryTable()))),
      config,
    );
    const viaPlain = new PivotData(new ArrowDataSource(plainTable()), config);
    expect(viaDictionary.getRowKeys()).toEqual(viaPlain.getRowKeys());
    expect(viaDictionary.getColKeys()).toEqual(viaPlain.getColKeys());
    for (const rk of viaPlain.getRowKeys()) {
      for (const ck of viaPlain.getColKeys()) {
        expect(viaDictionary.getAggregator(rk, ck, "revenue").value()).toBe(
          viaPlain.getAggregator(rk, ck, "revenue").value(),
        );
      }
      expect(viaDictionary.getRowTotal(rk, "revenue").value()).toBe(
        viaPlain.getRowTotal(rk, "revenue").value(),
      );
    }
  });
});
