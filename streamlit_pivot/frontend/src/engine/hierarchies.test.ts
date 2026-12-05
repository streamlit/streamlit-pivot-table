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

import { describe, expect, it } from "vitest";
import {
  applyHierarchyDefaults,
  collapseHierarchyFields,
  expandHierarchyFields,
  findHierarchyForLevel,
  fromLogicalConfig,
  getHierarchies,
  getHierarchyConflict,
  removeHierarchyLevels,
  toLogicalConfig,
} from "./hierarchies";
import { makeConfig } from "../test-utils";
import { validatePivotConfigV1 } from "./types";
import { PivotData, type DataRecord } from "./PivotData";

const H = {
  Org: ["org1", "org2", "org3"],
  Geo: ["country", "city"],
};

describe("collapseHierarchyFields", () => {
  it("replaces a full in-order run with the hierarchy name", () => {
    expect(
      collapseHierarchyFields(["region", "org1", "org2", "org3"], H),
    ).toEqual(["region", "Org"]);
  });

  it("collapses several hierarchies", () => {
    expect(
      collapseHierarchyFields(["country", "city", "org1", "org2", "org3"], H),
    ).toEqual(["Geo", "Org"]);
  });

  it("leaves partial or reordered runs as plain fields", () => {
    expect(collapseHierarchyFields(["org1", "org2"], H)).toEqual([
      "org1",
      "org2",
    ]);
    expect(collapseHierarchyFields(["org2", "org1", "org3"], H)).toEqual([
      "org2",
      "org1",
      "org3",
    ]);
    expect(
      collapseHierarchyFields(["org1", "region", "org2", "org3"], H),
    ).toEqual(["org1", "region", "org2", "org3"]);
  });

  it("is the identity without hierarchies", () => {
    expect(collapseHierarchyFields(["a", "b"], {})).toEqual(["a", "b"]);
  });
});

describe("expandHierarchyFields", () => {
  it("replaces names with levels", () => {
    expect(expandHierarchyFields(["region", "Org"], H)).toEqual([
      "region",
      "org1",
      "org2",
      "org3",
    ]);
  });

  it("keeps a duplicated level only at its first position", () => {
    expect(expandHierarchyFields(["org2", "Org"], H)).toEqual([
      "org2",
      "org1",
      "org3",
    ]);
  });

  it("round-trips with collapse", () => {
    const logical = ["Geo", "region", "Org"];
    expect(
      collapseHierarchyFields(expandHierarchyFields(logical, H), H),
    ).toEqual(logical);
  });
});

describe("config views", () => {
  it("toLogicalConfig / fromLogicalConfig convert rows and columns", () => {
    const config = makeConfig({
      rows: ["org1", "org2", "org3"],
      columns: ["country", "city"],
      hierarchies: H,
    });
    const logical = toLogicalConfig(config);
    expect(logical.rows).toEqual(["Org"]);
    expect(logical.columns).toEqual(["Geo"]);
    expect(fromLogicalConfig(logical)).toEqual(config);
  });

  it("returns the same object when there are no hierarchies", () => {
    const config = makeConfig();
    expect(toLogicalConfig(config)).toBe(config);
    expect(fromLogicalConfig(config)).toBe(config);
  });

  it("getHierarchies ignores entries with fewer than 2 levels", () => {
    const config = makeConfig({
      hierarchies: { Org: ["org1", "org2"], Bad: ["x"] },
    });
    expect(getHierarchies(config)).toEqual({ Org: ["org1", "org2"] });
  });
});

describe("conflicts", () => {
  it("blocks a level whose hierarchy is already on the axis", () => {
    expect(getHierarchyConflict("org2", H, ["region", "Org"])).toBe(
      "org2 is already included in the Org hierarchy",
    );
  });

  it("allows a level when its hierarchy is not on the axis", () => {
    expect(getHierarchyConflict("org2", H, ["region"])).toBeNull();
    expect(getHierarchyConflict("region", H, ["Org"])).toBeNull();
  });

  it("removeHierarchyLevels drops individually placed levels", () => {
    expect(removeHierarchyLevels(["org2", "region", "org3"], H, "Org")).toEqual(
      ["region"],
    );
  });

  it("findHierarchyForLevel", () => {
    expect(findHierarchyForLevel(H, "city")).toBe("Geo");
    expect(findHierarchyForLevel(H, "region")).toBeUndefined();
  });
});

describe("applyHierarchyDefaults", () => {
  const base = makeConfig({ rows: ["region"], columns: [], hierarchies: H });

  it("turns on subtotals and collapses rows when a hierarchy is added to rows", () => {
    const next = { ...base, rows: ["region", "org1", "org2", "org3"] };
    const out = applyHierarchyDefaults(base, next);
    expect(out.show_subtotals).toBe(true);
    expect(out.collapsed_groups).toEqual(["__ALL__"]);
  });

  it("leaves subtotals alone in the tree layout", () => {
    const prev = { ...base, row_layout: "hierarchy" as const };
    const next = { ...prev, rows: ["org1", "org2", "org3"] };
    const out = applyHierarchyDefaults(prev, next);
    expect(out.show_subtotals).toBeUndefined();
    expect(out.collapsed_groups).toEqual(["__ALL__"]);
  });

  it("collapses column groups when a hierarchy is added to columns", () => {
    const next = { ...base, columns: ["country", "city"] };
    const out = applyHierarchyDefaults(base, next);
    expect(out.collapsed_col_groups).toEqual(["__ALL__"]);
    expect(out.collapsed_groups).toBeUndefined();
  });

  it("does nothing when the hierarchy was already on the axis", () => {
    const prev = { ...base, rows: ["org1", "org2", "org3"] };
    const next = { ...prev, collapsed_groups: ["A"] };
    expect(applyHierarchyDefaults(prev, next)).toBe(next);
  });

  it("does nothing for configs without hierarchies", () => {
    const prev = makeConfig({ rows: ["region"] });
    const next = { ...prev, rows: ["region", "year"] };
    expect(applyHierarchyDefaults(prev, next)).toBe(next);
  });
});

describe("config parsing", () => {
  it("keeps valid hierarchies", () => {
    const parsed = validatePivotConfigV1({
      version: 1,
      rows: ["org1", "org2"],
      columns: [],
      values: ["revenue"],
      hierarchies: { Org: ["org1", "org2"] },
    });
    expect(parsed.hierarchies).toEqual({ Org: ["org1", "org2"] });
  });

  it("rejects malformed hierarchies", () => {
    expect(() =>
      validatePivotConfigV1({
        version: 1,
        rows: [],
        columns: [],
        values: [],
        hierarchies: { Org: ["only_one"] },
      }),
    ).toThrow(/at least 2/);
    expect(() =>
      validatePivotConfigV1({
        version: 1,
        rows: [],
        columns: [],
        values: [],
        hierarchies: ["Org"],
      }),
    ).toThrow(/must be an object/);
  });
});

describe("ragged hierarchies (PivotData.isLeafGroup)", () => {
  const records: DataRecord[] = [
    { org1: "Sales", org2: "EMEA", org3: "Nordics", revenue: 10 },
    { org1: "Sales", org2: "EMEA", org3: "DACH", revenue: 20 },
    { org1: "Sales", org2: "Direct", org3: null, revenue: 5 },
    { org1: "CEO Office", org2: null, org3: null, revenue: 100 },
    { org1: "Ops", org2: "Facilities", org3: null, revenue: 7 },
    { org1: "Ops", org2: "Facilities", org3: null, revenue: 8 },
  ];
  const config = makeConfig({
    rows: ["org1", "org2", "org3"],
    columns: [],
    values: ["revenue"],
    row_layout: "hierarchy",
    hierarchies: { Org: ["org1", "org2", "org3"] },
  });

  it("marks nodes with only empty levels beneath them as leaves", () => {
    const pd = new PivotData(records, config);
    expect(pd.isLeafGroup(["CEO Office"])).toBe(true);
    expect(pd.isLeafGroup(["Sales", "Direct"])).toBe(true);
    // Two raw rows still collapse to one leaf key per group.
    expect(pd.isLeafGroup(["Ops", "Facilities"])).toBe(true);
    expect(pd.isLeafGroup(["Ops"])).toBe(false);
    expect(pd.isLeafGroup(["Sales"])).toBe(false);
    expect(pd.isLeafGroup(["Sales", "EMEA"])).toBe(false);
  });

  it("does not expand leaves in the tree row list", () => {
    const pd = new PivotData(records, config);
    const keys = pd
      .getHierarchyRowKeys(true)
      .map((r) => `${r.type}:${r.key.join(">")}`);
    expect(keys).toContain("subtotal:CEO Office");
    expect(keys.some((k) => k.startsWith("subtotal:CEO Office>"))).toBe(false);
    expect(keys.some((k) => k.startsWith("data:CEO Office>"))).toBe(false);
    expect(keys).toContain("subtotal:Sales>Direct");
    expect(keys.some((k) => k.startsWith("data:Sales>Direct>"))).toBe(false);
    // Regular branches are untouched.
    expect(keys).toContain("data:Sales>EMEA>Nordics");
  });

  it("keeps leaf values equal to their data", () => {
    const pd = new PivotData(records, config);
    expect(
      pd.getSubtotalAggregator(["CEO Office"], [], "revenue").value(),
    ).toBe(100);
  });

  it("does nothing without a trailing hierarchy", () => {
    const pd = new PivotData(records, { ...config, hierarchies: undefined });
    expect(pd.isLeafGroup(["CEO Office"])).toBe(false);
    const withOuter = new PivotData(records, {
      ...config,
      rows: ["org1", "org2", "org3", "revenue"],
    });
    expect(withOuter.isLeafGroup(["CEO Office"])).toBe(false);
  });
});
