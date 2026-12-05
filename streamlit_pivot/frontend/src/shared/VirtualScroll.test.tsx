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

import { describe, expect, it, vi, beforeEach } from "vitest";
import { render, screen, act, fireEvent } from "@testing-library/react";
import VirtualScroll from "./VirtualScroll";
import { ReactElement } from "react";

class MockResizeObserver {
  callback: ResizeObserverCallback;
  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }
  observe(target: Element) {
    this.callback(
      [{ contentRect: { width: 360 } } as unknown as ResizeObserverEntry],
      this as unknown as ResizeObserver,
    );
  }
  unobserve() {}
  disconnect() {}
}

beforeEach(() => {
  vi.stubGlobal("ResizeObserver", MockResizeObserver);
});

function makeProps(totalCols: number, colWidth: number = 120) {
  const headerCalls: [number, number][] = [];
  const rowCalls: { rowIndex: number; colRange: [number, number] }[] = [];

  return {
    headerCalls,
    rowCalls,
    props: {
      totalRows: 10,
      totalColumns: totalCols,
      rowHeight: 36,
      columnWidth: colWidth,
      containerHeight: 400,
      headerHeight: 72,
      renderHeader: (colRange: [number, number]): ReactElement[] => {
        headerCalls.push(colRange);
        return [
          <tr key="h">
            {Array.from({ length: colRange[1] - colRange[0] }, (_, i) => (
              <th key={i} data-testid="vs-header">
                Col {colRange[0] + i}
              </th>
            ))}
          </tr>,
        ];
      },
      renderRow: (
        rowIndex: number,
        colRange: [number, number],
      ): ReactElement => {
        rowCalls.push({ rowIndex, colRange });
        return (
          <tr key={rowIndex}>
            {Array.from({ length: colRange[1] - colRange[0] }, (_, i) => (
              <td key={i} data-testid="vs-cell">
                {rowIndex}-{colRange[0] + i}
              </td>
            ))}
          </tr>
        );
      },
    },
  };
}

// Horizontal windowing only engages above COLUMN_VIRTUALIZATION_THRESHOLD
// (200), so these cases use column counts comfortably past it.
const WIDE_COLS = 500;

describe("VirtualScroll - column windowing", () => {
  it("renders a subset of columns when content is wider than viewport", () => {
    const { props } = makeProps(WIDE_COLS, 120);

    render(<VirtualScroll {...props} />);

    const headers = screen.getAllByTestId("vs-header");
    expect(headers.length).toBeLessThan(WIDE_COLS);
    expect(headers.length).toBeGreaterThan(0);
  });

  it("renders every column below the virtualization threshold", () => {
    // A windowed colgroup declares fewer widths than the full-width table, and
    // `table-layout: fixed` would stretch the rendered columns to close the
    // gap. Narrow tables therefore render whole, viewport overflow or not.
    const { props } = makeProps(50, 120);

    render(<VirtualScroll {...props} />);

    expect(screen.getAllByTestId("vs-header").length).toBe(50);
  });

  it("starts at column 0 when not scrolled", () => {
    const { props, headerCalls } = makeProps(WIDE_COLS, 120);

    render(<VirtualScroll {...props} />);

    const lastCall = headerCalls[headerCalls.length - 1];
    expect(lastCall[0]).toBe(0);
  });

  it("shifts column range when scrolled horizontally", () => {
    const { props, rowCalls } = makeProps(WIDE_COLS, 120);

    const { container } = render(<VirtualScroll {...props} />);
    const scrollContainer = screen.getByTestId("virtual-scroll-container");

    rowCalls.length = 0;

    Object.defineProperty(scrollContainer, "scrollLeft", {
      value: 1200,
      writable: true,
    });
    Object.defineProperty(scrollContainer, "scrollTop", {
      value: 0,
      writable: true,
    });

    act(() => {
      fireEvent.scroll(scrollContainer);
    });

    const lastCall = rowCalls[rowCalls.length - 1];
    expect(lastCall.colRange[0]).toBeGreaterThan(0);
    expect(lastCall.colRange[1]).toBeLessThan(WIDE_COLS);
  });

  it("column headers progress correctly through scroll positions", () => {
    const { props, headerCalls } = makeProps(WIDE_COLS, 120);

    render(<VirtualScroll {...props} />);
    const scrollContainer = screen.getByTestId("virtual-scroll-container");

    const startRanges: [number, number][] = [];

    for (const scrollPos of [0, 600, 1200, 2400]) {
      headerCalls.length = 0;

      Object.defineProperty(scrollContainer, "scrollLeft", {
        value: scrollPos,
        writable: true,
        configurable: true,
      });
      Object.defineProperty(scrollContainer, "scrollTop", {
        value: 0,
        writable: true,
        configurable: true,
      });

      act(() => {
        fireEvent.scroll(scrollContainer);
      });

      if (headerCalls.length > 0) {
        startRanges.push(headerCalls[headerCalls.length - 1]);
      }
    }

    // Each scroll position should produce a strictly increasing start column
    for (let i = 1; i < startRanges.length; i++) {
      expect(startRanges[i][0]).toBeGreaterThanOrEqual(startRanges[i - 1][0]);
    }

    // The last scroll position should start at a significantly higher column
    if (startRanges.length >= 2) {
      expect(startRanges[startRanges.length - 1][0]).toBeGreaterThan(
        startRanges[0][0],
      );
    }
  });

  it("renders all columns when content fits viewport", () => {
    const { props } = makeProps(3, 120);

    render(<VirtualScroll {...props} />);

    const headers = screen.getAllByTestId("vs-header");
    expect(headers.length).toBe(3);
  });
});

describe("VirtualScroll - colgroup injection", () => {
  /** Builds a simple colgroup whose col count equals the visible range width. */
  function makeColgroup(colRange: [number, number]): ReactElement {
    return (
      <colgroup>
        {Array.from({ length: colRange[1] - colRange[0] }, (_, i) => (
          <col key={i} style={{ width: 120, minWidth: 120 }} />
        ))}
      </colgroup>
    );
  }

  it("injects colgroup into the header table when renderColgroup is provided", () => {
    const { props } = makeProps(5, 120);
    const { container } = render(
      <VirtualScroll {...props} renderColgroup={makeColgroup} />,
    );
    // Header table is always the first <table> in the scroll container.
    const tables = container.querySelectorAll("table");
    expect(tables.length).toBeGreaterThanOrEqual(2);
    expect(tables[0].querySelector("colgroup")).not.toBeNull();
  });

  it("injects colgroup into the body table when renderColgroup is provided", () => {
    const { props } = makeProps(5, 120);
    const { container } = render(
      <VirtualScroll {...props} renderColgroup={makeColgroup} />,
    );
    const tables = container.querySelectorAll("table");
    // Body table is the second <table>.
    expect(tables[1].querySelector("colgroup")).not.toBeNull();
  });

  it("injects colgroup into the totals table when renderColgroup and renderTotalsRow are both provided", () => {
    const { props } = makeProps(5, 120);
    const renderTotalsRow = (_colRange: [number, number]): ReactElement => (
      <tr>
        <td>Grand Total</td>
      </tr>
    );
    const { container } = render(
      <VirtualScroll
        {...props}
        renderColgroup={makeColgroup}
        renderTotalsRow={renderTotalsRow}
      />,
    );
    const tables = container.querySelectorAll("table");
    // Three tables: header, body, totals.
    expect(tables).toHaveLength(3);
    expect(tables[2].querySelector("colgroup")).not.toBeNull();
  });

  it("does not inject colgroup when renderColgroup is absent", () => {
    const { props } = makeProps(5, 120);
    const { container } = render(<VirtualScroll {...props} />);
    expect(container.querySelectorAll("colgroup")).toHaveLength(0);
  });

  it("applies table-layout: fixed to all tables when renderColgroup is provided", () => {
    const { props } = makeProps(5, 120);
    const { container } = render(
      <VirtualScroll {...props} renderColgroup={makeColgroup} />,
    );
    const tables = container.querySelectorAll("table");
    expect(tables.length).toBeGreaterThanOrEqual(2);
    for (const table of Array.from(tables)) {
      expect((table as HTMLElement).style.tableLayout).toBe("fixed");
    }
  });

  it("does not apply table-layout: fixed when renderColgroup is absent", () => {
    const { props } = makeProps(5, 120);
    const { container } = render(<VirtualScroll {...props} />);
    const tables = container.querySelectorAll("table");
    for (const table of Array.from(tables)) {
      expect((table as HTMLElement).style.tableLayout).not.toBe("fixed");
    }
  });

  it("passes the current colRange to every renderColgroup invocation", () => {
    const { props } = makeProps(5, 120);
    const capturedRanges: [number, number][] = [];
    const trackingRenderColgroup = (
      colRange: [number, number],
    ): ReactElement => {
      capturedRanges.push(colRange);
      return makeColgroup(colRange);
    };
    render(
      <VirtualScroll {...props} renderColgroup={trackingRenderColgroup} />,
    );
    expect(capturedRanges.length).toBeGreaterThan(0);
    // Not scrolled, so the first column in every call should be 0.
    for (const range of capturedRanges) {
      expect(range[0]).toBe(0);
      expect(range[1]).toBeGreaterThan(0);
      expect(range[1]).toBeLessThanOrEqual(5);
    }
  });

  it("all colgroups in all tables share the same col count", () => {
    const { props } = makeProps(5, 120);
    const renderTotalsRow = (_colRange: [number, number]): ReactElement => (
      <tr>
        <td>Total</td>
      </tr>
    );
    const { container } = render(
      <VirtualScroll
        {...props}
        renderColgroup={makeColgroup}
        renderTotalsRow={renderTotalsRow}
      />,
    );
    const colgroups = container.querySelectorAll("colgroup");
    expect(colgroups.length).toBe(3);
    const colCounts = Array.from(colgroups).map(
      (cg) => cg.querySelectorAll("col").length,
    );
    // All three colgroups must have the same number of <col> elements.
    expect(colCounts[0]).toBe(colCounts[1]);
    expect(colCounts[1]).toBe(colCounts[2]);
    expect(colCounts[0]).toBeGreaterThan(0);
  });
});

describe("VirtualScroll - variable column widths (prefix-sum)", () => {
  it("uses columnWidths to calculate visible range", () => {
    const { props, headerCalls } = makeProps(20, 120);
    const columnWidths = Array.from({ length: 20 }, (_, i) =>
      i < 5 ? 200 : 80,
    );

    render(<VirtualScroll {...props} columnWidths={columnWidths} />);

    const lastCall = headerCalls[headerCalls.length - 1];
    expect(lastCall[0]).toBe(0);
    expect(lastCall[1]).toBeGreaterThan(0);
    expect(lastCall[1]).toBeLessThanOrEqual(20);
  });

  it("adjusts visible range when scrolled with variable widths", () => {
    const { props, headerCalls } = makeProps(WIDE_COLS, 120);
    const columnWidths = Array.from({ length: WIDE_COLS }, () => 100);

    render(<VirtualScroll {...props} columnWidths={columnWidths} />);
    const scrollContainer = screen.getByTestId("virtual-scroll-container");

    headerCalls.length = 0;

    Object.defineProperty(scrollContainer, "scrollLeft", {
      value: 2000,
      writable: true,
      configurable: true,
    });
    Object.defineProperty(scrollContainer, "scrollTop", {
      value: 0,
      writable: true,
      configurable: true,
    });

    act(() => {
      fireEvent.scroll(scrollContainer);
    });

    const lastCall = headerCalls[headerCalls.length - 1];
    expect(lastCall[0]).toBeGreaterThan(0);
  });

  it("falls back to uniform columnWidth when columnWidths is undefined", () => {
    const { props, headerCalls } = makeProps(50, 120);

    render(<VirtualScroll {...props} columnWidths={undefined} />);

    const lastCall = headerCalls[headerCalls.length - 1];
    expect(lastCall[0]).toBe(0);
    expect(lastCall[1]).toBeGreaterThan(0);
  });

  it("places the totals row after the rows instead of over the first row", () => {
    render(
      <VirtualScroll
        totalRows={3}
        totalColumns={2}
        rowHeight={30}
        columnWidth={100}
        containerHeight={400}
        headerHeight={30}
        renderRow={(i) => (
          <tr key={i}>
            <td>row {i}</td>
          </tr>
        )}
        renderHeader={() => [
          <tr key="h">
            <th>h</th>
          </tr>,
        ]}
        renderTotalsRow={() => (
          <tr>
            <td>total</td>
          </tr>
        )}
      />,
    );
    const spacer = screen.getByTestId("virtual-scroll-totals-spacer");
    expect(spacer.style.height).toBe("90px");
    expect(spacer.nextElementSibling).toBe(
      screen.getByTestId("virtual-scroll-totals"),
    );
  });
});
