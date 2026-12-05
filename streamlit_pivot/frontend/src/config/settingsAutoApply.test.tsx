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

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { useState } from "react";
import Toolbar from "./Toolbar";
import { AUTO_APPLY_DELAY_MS } from "./SettingsPanel";
import type { PivotConfigV1 } from "../engine/types";
import { makeConfig } from "../test-utils";

const COLUMNS = ["region", "year", "revenue", "profit", "category"];
const NUMERIC = ["revenue", "profit"];
const STORAGE_KEY = "pivot-settings-autoapply-default";

function clearPref() {
  try {
    localStorage.removeItem(STORAGE_KEY);
  } catch {
    // localStorage unavailable in this environment
  }
}

/** Toolbar wired to state, so applied configs flow back like in the app. */
function Harness({ onChange }: { onChange: (c: PivotConfigV1) => void }) {
  const [config, setConfig] = useState(
    makeConfig({ rows: ["region"], columns: ["year"], values: ["revenue"] }),
  );
  return (
    <Toolbar
      config={config}
      allColumns={COLUMNS}
      numericColumns={NUMERIC}
      onConfigChange={(c) => {
        onChange(c);
        setConfig(c);
      }}
    />
  );
}

function setup() {
  const onChange = vi.fn();
  render(<Harness onChange={onChange} />);
  fireEvent.click(screen.getByTestId("toolbar-settings"));
  return onChange;
}

function addToRows(field: string) {
  fireEvent.click(screen.getByTestId(`settings-available-${field}`));
  fireEvent.click(screen.getByText("Add to Rows"));
}

function advance(ms = AUTO_APPLY_DELAY_MS) {
  act(() => {
    vi.advanceTimersByTime(ms);
  });
}

beforeEach(() => {
  clearPref();
  vi.useFakeTimers();
});

afterEach(() => {
  vi.useRealTimers();
  clearPref();
});

describe("settings auto-apply", () => {
  it("is off by default: changes wait for Apply", () => {
    const onChange = setup();
    const toggle = screen.getByTestId(
      "settings-auto-apply",
    ) as HTMLInputElement;
    expect(toggle.checked).toBe(false);
    addToRows("category");
    advance(AUTO_APPLY_DELAY_MS * 3);
    expect(onChange).not.toHaveBeenCalled();
    fireEvent.click(screen.getByTestId("settings-apply"));
    expect(onChange).toHaveBeenCalledTimes(1);
  });

  it("applies a change shortly after it's made and keeps the panel open", () => {
    const onChange = setup();
    fireEvent.click(screen.getByTestId("settings-auto-apply"));
    expect(screen.queryByTestId("settings-apply")).toBeNull();
    expect(screen.getByTestId("settings-done")).toBeInTheDocument();

    addToRows("category");
    advance(AUTO_APPLY_DELAY_MS - 1);
    expect(onChange).not.toHaveBeenCalled();
    advance(1);
    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange.mock.calls[0][0].rows).toEqual(["region", "category"]);
    expect(screen.getByTestId("settings-panel")).toBeInTheDocument();

    // The draft follows the applied config, so nothing is re-sent.
    advance(AUTO_APPLY_DELAY_MS * 3);
    expect(onChange).toHaveBeenCalledTimes(1);
  });

  it("batches a burst of changes into one update", () => {
    const onChange = setup();
    fireEvent.click(screen.getByTestId("settings-auto-apply"));
    addToRows("category");
    advance(AUTO_APPLY_DELAY_MS / 2);
    fireEvent.click(screen.getByTestId("settings-rows-remove-region"));
    advance(AUTO_APPLY_DELAY_MS);
    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange.mock.calls[0][0].rows).toEqual(["category"]);
  });

  it("sends nothing when a change is undone before it applies", () => {
    const onChange = setup();
    fireEvent.click(screen.getByTestId("settings-auto-apply"));
    addToRows("category");
    fireEvent.click(screen.getByTestId("settings-rows-remove-category"));
    advance(AUTO_APPLY_DELAY_MS * 3);
    expect(onChange).not.toHaveBeenCalled();
  });

  it("applies pending changes when switched on", () => {
    const onChange = setup();
    addToRows("category");
    fireEvent.click(screen.getByTestId("settings-auto-apply"));
    advance();
    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange.mock.calls[0][0].rows).toEqual(["region", "category"]);
  });

  it("keeps applying later changes", () => {
    const onChange = setup();
    fireEvent.click(screen.getByTestId("settings-auto-apply"));
    addToRows("category");
    advance();
    fireEvent.click(screen.getByTestId("settings-rows-remove-region"));
    advance();
    expect(onChange).toHaveBeenCalledTimes(2);
    expect(onChange.mock.calls[1][0].rows).toEqual(["category"]);
  });

  it("Close closes the panel without sending anything", () => {
    const onChange = setup();
    fireEvent.click(screen.getByTestId("settings-auto-apply"));
    fireEvent.click(screen.getByTestId("settings-done"));
    // Closing finishes on a timer/animation frame, which fake timers hold.
    advance(1_000);
    expect(screen.queryByTestId("settings-panel")).toBeNull();
    expect(onChange).not.toHaveBeenCalled();
  });
});
