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
 * row_layout="hierarchy" with no row fields (e.g. after removing the only
 * row hierarchy) must render like the table layout. It used to add an empty
 * "(empty)" tree cell before the Total label, shifting every value one
 * column to the right of its header.
 */

import { describe, expect, it } from "vitest";
import { render } from "@testing-library/react";
import TableRenderer from "./TableRenderer";
import VirtualizedTableRenderer from "./VirtualizedTableRenderer";
import { PivotData, type DataRecord } from "../engine/PivotData";
import { buildExportGrid } from "../engine/exportData";
import { isTreeRowLayout } from "../engine/types";
import { makeConfig } from "../test-utils";

const DATA: DataRecord[] = [
  { region: "US", year: "2023", revenue: 100, units: 1 },
  { region: "EU", year: "2024", revenue: 200, units: 2 },
];

function noRowsConfig(
  layout: "table" | "hierarchy",
  values: string[] = ["revenue", "units"],
) {
  return makeConfig({
    rows: [],
    columns: ["year"],
    values,
    row_layout: layout,
  });
}

/** Column count of each matching row, honouring colSpan. */
function rowWidths(container: HTMLElement, selector = "tr"): number[] {
  return [...container.querySelectorAll(selector)].map((tr) =>
    [...tr.children].reduce(
      (n, cell) => n + Number(cell.getAttribute("colspan") ?? 1),
      0,
    ),
  );
}

/**
 * Body rows span exactly as many columns as the header. (Lower header rows
 * can be narrower: the corner cell above them spans several rows.)
 */
function expectBodyAlignedWithHeader(container: HTMLElement) {
  const headerWidth = Math.max(...rowWidths(container, "thead tr"));
  const bodyWidths = rowWidths(container, "tbody tr");
  expect(bodyWidths.length).toBeGreaterThan(0);
  expect(bodyWidths.every((w) => w === headerWidth)).toBe(true);
}

function bodyCellTexts(container: HTMLElement): string[][] {
  return [...container.querySelectorAll("tbody tr")].map((tr) =>
    [...tr.children].map((c) => c.textContent?.trim() ?? ""),
  );
}

describe("tree row layout without row fields", () => {
  it("isTreeRowLayout needs both the setting and a row field", () => {
    expect(isTreeRowLayout({ row_layout: "hierarchy", rows: ["a"] })).toBe(
      true,
    );
    expect(isTreeRowLayout({ row_layout: "hierarchy", rows: [] })).toBe(false);
    expect(isTreeRowLayout({ row_layout: "table", rows: ["a"] })).toBe(false);
  });

  it.each([[["revenue"]], [["revenue", "units"]]])(
    "TableRenderer matches the table layout (values: %j)",
    (values) => {
      const renderLayout = (layout: "table" | "hierarchy") => {
        const config = noRowsConfig(layout, values);
        const { container, unmount } = render(
          <TableRenderer
            pivotData={new PivotData(DATA, config)}
            config={config}
          />,
        );
        expectBodyAlignedWithHeader(container);
        const result = {
          widths: rowWidths(container),
          body: bodyCellTexts(container),
        };
        unmount();
        return result;
      };
      const tree = renderLayout("hierarchy");
      expect(tree).toEqual(renderLayout("table"));
      expect(tree.body.flat()).not.toContain("(empty)");
    },
  );

  it("VirtualizedTableRenderer keeps body rows aligned with the header", () => {
    const config = noRowsConfig("hierarchy");
    const { container } = render(
      <VirtualizedTableRenderer
        pivotData={new PivotData(DATA, config)}
        config={config}
        containerHeight={400}
      />,
    );
    expectBodyAlignedWithHeader(container);
    expect(bodyCellTexts(container).flat()).not.toContain("(empty)");
  });

  it("export matches the table layout", () => {
    const grid = (layout: "table" | "hierarchy") => {
      const config = noRowsConfig(layout);
      return buildExportGrid(new PivotData(DATA, config), config, "raw");
    };
    expect(grid("hierarchy")).toEqual(grid("table"));
  });
});
