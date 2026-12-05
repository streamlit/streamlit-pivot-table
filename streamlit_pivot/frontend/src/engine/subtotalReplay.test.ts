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
 * Row and column subtotals are built from the leaf cells recorded during the
 * main pass, not by re-reading every record's dimension values (each read
 * decodes a string on Arrow data). These tests pin that, and that the replay
 * gives the same results a direct pass would: filters, member groups and
 * order-sensitive aggregations included.
 */

import { describe, expect, it } from "vitest";
import { PivotData, type DataRecord } from "./PivotData";
import { DataRecordSource } from "./parseArrow";
import { makeConfig } from "../test-utils";
import type { PivotConfigV1 } from "./types";

const RECORDS: DataRecord[] = [
  {
    div: "Sales",
    dept: "EMEA",
    team: "Nordics",
    year: "2023",
    q: "Q1",
    rev: 10,
  },
  { div: "Sales", dept: "EMEA", team: "DACH", year: "2023", q: "Q2", rev: 20 },
  { div: "Sales", dept: "APAC", team: "Japan", year: "2024", q: "Q1", rev: 30 },
  { div: "R&D", dept: "Core", team: "Engine", year: "2023", q: "Q1", rev: 40 },
  { div: "R&D", dept: "Core", team: "UI", year: "2024", q: "Q2", rev: 50 },
  { div: "R&D", dept: "Labs", team: "AI", year: "2024", q: "Q2", rev: 60 },
  {
    div: "Sales",
    dept: "EMEA",
    team: "Nordics",
    year: "2024",
    q: "Q2",
    rev: 5,
  },
];
const COLUMNS = Object.keys(RECORDS[0]!);

/** Data source that counts reads per field. */
class CountingSource extends DataRecordSource {
  reads = new Map<string, number>();
  constructor(records: DataRecord[]) {
    super(records, COLUMNS);
  }
  override getValue(rowIndex: number, fieldName: string): unknown {
    this.reads.set(fieldName, (this.reads.get(fieldName) ?? 0) + 1);
    return super.getValue(rowIndex, fieldName);
  }
  dimensionReads(fields: string[]): number {
    return fields.reduce((n, f) => n + (this.reads.get(f) ?? 0), 0);
  }
}

function config(overrides: Partial<PivotConfigV1> = {}): PivotConfigV1 {
  return makeConfig({
    rows: ["div", "dept", "team"],
    columns: ["year", "q"],
    values: ["rev"],
    show_subtotals: true,
    ...overrides,
  });
}

describe("subtotals replay recorded leaf cells", () => {
  it("builds subtotals without reading dimension values again", () => {
    const source = new CountingSource(RECORDS);
    const cfg = config();
    const pd = new PivotData(source, cfg);
    const dims = [...cfg.rows, ...cfg.columns];
    const afterConstruction = source.dimensionReads(dims);

    pd.getSubtotalAggregator(["Sales"], [], "rev");
    pd.getColGroupSubtotal(["Sales", "EMEA", "Nordics"], ["2023"], "rev");
    pd.getSubtotalColGroupAgg(["Sales"], ["2023"], "rev");

    expect(source.dimensionReads(dims)).toBe(afterConstruction);
  });

  it("row subtotals: cells and row totals", () => {
    const pd = new PivotData(RECORDS, config());
    const sub = (key: string[], col: string[]) =>
      pd.getSubtotalAggregator(key, col, "rev").value();
    expect(sub(["Sales"], [])).toBe(65);
    expect(sub(["Sales", "EMEA"], [])).toBe(35);
    expect(sub(["R&D"], ["2024", "Q2"])).toBe(110);
    expect(sub(["Sales"], ["2023", "Q1"])).toBe(10);
  });

  it("column group and cross subtotals", () => {
    const pd = new PivotData(RECORDS, config());
    expect(
      pd.getColGroupSubtotal(["R&D", "Core", "UI"], ["2024"], "rev").value(),
    ).toBe(50);
    expect(pd.getColGroupGrandSubtotal(["2023"], "rev").value()).toBe(70);
    expect(pd.getSubtotalColGroupAgg(["Sales"], ["2024"], "rev").value()).toBe(
      35,
    );
    expect(
      pd.getSubtotalColGroupAgg(["R&D", "Core"], ["2024"], "rev").value(),
    ).toBe(50);
  });

  it("leaves out filtered records", () => {
    const pd = new PivotData(
      RECORDS,
      config({ filters: { team: { exclude: ["Nordics"] } } }),
    );
    expect(pd.getSubtotalAggregator(["Sales"], [], "rev").value()).toBe(50);
    expect(pd.getColGroupGrandSubtotal(["2024"], "rev").value()).toBe(140);
  });

  it("keeps record order for order-sensitive aggregations", () => {
    const cfg = config({ aggregation: { rev: "last" } });
    const pd = new PivotData(RECORDS, cfg);
    // Sales' last record (row 7) is rev 5, although its leaf cell
    // (Nordics) first appeared in row 1.
    expect(pd.getSubtotalAggregator(["Sales"], [], "rev").value()).toBe(5);
    const first = new PivotData(RECORDS, {
      ...cfg,
      aggregation: { rev: "first" },
    });
    expect(first.getSubtotalAggregator(["Sales"], [], "rev").value()).toBe(10);
    expect(first.getColGroupGrandSubtotal(["2024"], "rev").value()).toBe(30);
  });

  it("applies member groups", () => {
    const pd = new PivotData(
      RECORDS,
      config({
        member_groups: [
          { field: "dept", name: "Europe+Asia", members: ["EMEA", "APAC"] },
        ],
      }),
    );
    expect(
      pd.getSubtotalAggregator(["Sales", "Europe+Asia"], [], "rev").value(),
    ).toBe(65);
  });
});
