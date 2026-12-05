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

import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import Toolbar from "./Toolbar";
import { makeConfig } from "../test-utils";

const ORG = ["org1", "org2", "org3"];
const COLUMNS = [...ORG, "region", "year", "revenue"];
const NUMERIC = ["revenue"];

function renderToolbar(overrides: Parameters<typeof makeConfig>[0] = {}) {
  const onConfigChange = vi.fn();
  render(
    <Toolbar
      config={makeConfig({
        rows: ORG,
        columns: ["year"],
        values: ["revenue"],
        row_layout: "hierarchy",
        hierarchies: { Org: ORG },
        ...overrides,
      })}
      allColumns={COLUMNS}
      numericColumns={NUMERIC}
      onConfigChange={onConfigChange}
    />,
  );
  return onConfigChange;
}

describe("hierarchies in the toolbar", () => {
  it("shows a placed hierarchy as one chip with a hierarchy icon", () => {
    renderToolbar();
    expect(
      screen.getByTestId("toolbar-rows-hierarchy-icon-Org"),
    ).toBeInTheDocument();
    expect(screen.queryByTestId("toolbar-rows-remove-org2")).toBeNull();
  });

  it("removing the hierarchy chip removes every level", () => {
    const onConfigChange = renderToolbar({ rows: ["region", ...ORG] });
    fireEvent.click(screen.getByTestId("toolbar-rows-remove-Org"));
    expect(onConfigChange).toHaveBeenCalledTimes(1);
    expect(onConfigChange.mock.calls[0][0].rows).toEqual(["region"]);
  });

  it("shows partial or reordered levels as plain fields", () => {
    renderToolbar({ rows: ["org1", "org2"] });
    expect(screen.getByTestId("toolbar-rows-remove-org1")).toBeInTheDocument();
    expect(screen.queryByTestId("toolbar-rows-remove-Org")).toBeNull();
  });
});

describe("hierarchies in the settings panel", () => {
  it("lists the hierarchy as an available field", () => {
    renderToolbar({ rows: ["region"] });
    fireEvent.click(screen.getByTestId("toolbar-settings"));
    expect(screen.getByTestId("settings-available-Org")).toBeInTheDocument();
    expect(
      screen.getByTestId("settings-available-hierarchy-icon-Org"),
    ).toBeInTheDocument();
  });

  it("adding the hierarchy to rows places all levels, collapsed to the top", () => {
    const onConfigChange = renderToolbar({
      rows: ["region"],
      row_layout: "table",
    });
    fireEvent.click(screen.getByTestId("toolbar-settings"));
    fireEvent.click(screen.getByTestId("settings-available-Org"));
    fireEvent.click(screen.getByText("Add to Rows"));
    fireEvent.click(screen.getByTestId("settings-apply"));
    expect(onConfigChange).toHaveBeenCalledTimes(1);
    const next = onConfigChange.mock.calls[0][0];
    expect(next.rows).toEqual(["region", ...ORG]);
    expect(next.show_subtotals).toBe(true);
    expect(next.collapsed_groups).toEqual(["__ALL__"]);
  });

  it("adding the hierarchy replaces its individually placed levels", () => {
    const onConfigChange = renderToolbar({ rows: ["org2", "region"] });
    fireEvent.click(screen.getByTestId("toolbar-settings"));
    fireEvent.click(screen.getByTestId("settings-available-Org"));
    fireEvent.click(screen.getByText("Add to Rows"));
    fireEvent.click(screen.getByTestId("settings-apply"));
    expect(onConfigChange.mock.calls[0][0].rows).toEqual(["region", ...ORG]);
  });

  it("adding the hierarchy to columns collapses column groups", () => {
    const onConfigChange = renderToolbar({ rows: ["region"], columns: [] });
    fireEvent.click(screen.getByTestId("toolbar-settings"));
    fireEvent.click(screen.getByTestId("settings-available-Org"));
    fireEvent.click(screen.getByText("Add to Columns"));
    fireEvent.click(screen.getByTestId("settings-apply"));
    const next = onConfigChange.mock.calls[0][0];
    expect(next.columns).toEqual(ORG);
    expect(next.collapsed_col_groups).toEqual(["__ALL__"]);
  });

  it("does not offer to add a level whose hierarchy is already placed", () => {
    renderToolbar();
    fireEvent.click(screen.getByTestId("toolbar-settings"));
    fireEvent.click(screen.getByTestId("settings-available-org2"));
    expect(screen.queryByText("Add to Rows")).toBeNull();
    expect(screen.queryByText("Add to Columns")).toBeNull();
  });

  it("removing the hierarchy in the panel removes every level", () => {
    const onConfigChange = renderToolbar({ rows: ["region", ...ORG] });
    fireEvent.click(screen.getByTestId("toolbar-settings"));
    fireEvent.click(screen.getByTestId("settings-rows-remove-Org"));
    fireEvent.click(screen.getByTestId("settings-apply"));
    expect(onConfigChange.mock.calls[0][0].rows).toEqual(["region"]);
  });
});
