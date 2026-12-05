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

import { extractFieldRefs } from "./formulaParser";

/**
 * Pivot Table -- Config Schema v1 & Event Payload Contracts
 *
 * This file is the single source of truth for the data shapes that cross
 * the Python ↔ TypeScript boundary.  Both sides must agree on these types.
 *
 * COMPATIBILITY POLICY:
 *   - Adding an optional field is NOT a breaking change.
 *   - Removing a field, renaming a field, or changing a field's type IS breaking.
 *   - Breaking changes require a version bump (v1 → v2) and a migration
 *     function (migrateV1toV2).
 *   - Snapshot tests lock the serialised form of both PivotConfig and
 *     CellClickPayload.  Any structural change will fail CI until the
 *     snapshots are intentionally updated.
 */

// ---------------------------------------------------------------------------
// Config schema v1
// ---------------------------------------------------------------------------

export const CONFIG_SCHEMA_VERSION = 1;

export type RowLayout = "table" | "hierarchy";

// ---------------------------------------------------------------------------
// Styling types (Phase 5)
// ---------------------------------------------------------------------------

/**
 * Style properties for a single visual region of the pivot table.
 * All fields are optional; absent fields inherit from the table-wide cascade.
 */
export interface RegionStyle {
  background_color?: string;
  text_color?: string;
  /** Narrow enum matching the validation on the Python side. */
  font_weight?: "normal" | "bold";
  vertical_align?: "top" | "middle" | "bottom";
}

/**
 * Region-based styling for the pivot table.
 *
 * API naming note — `row_total` vs `column_total`:
 *   - `row_total`    = grand total *of* each row   → rendered in `.totalsCol` cells (rightmost column)
 *   - `column_total` = grand total *of* each column → rendered in `.totalsRow` cells (bottom row)
 *
 * Precedence stack (highest to lowest):
 *   conditional_formatting > data_cell_by_measure > region overrides > table-wide cascade > Streamlit theme
 */
export interface PivotStyle {
  /** Cell padding + virtualized row height. */
  density?: "compact" | "default" | "comfortable";
  /** Base font size for all cells, e.g. "13px" or "0.875rem". */
  font_size?: string;
  /** Table-wide background; cascades to all regions unless a region override is set. */
  background_color?: string;
  /** Table-wide text color; cascades to all regions unless a region override is set. */
  text_color?: string;
  /**
   * Alternating-row stripe color. Set to `null` to disable striping entirely.
   * When absent the theme default (subtle secondary-bg tint) is used.
   */
  stripe_color?: string | null;
  /**
   * Full-row hover highlight color. Set to `null` to disable hover entirely.
   * When absent the theme default is used.
   */
  row_hover_color?: string | null;
  /** Cell gridline direction. Defaults to "all" (current behavior). */
  borders?: "all" | "outer" | "rows" | "columns" | "none";
  /** Override the gridline color for all active borders. */
  border_color?: string;
  /** Column label cells (all levels of multi-level column headers). */
  column_header?: RegionStyle;
  /** Row dimension cells ("the stub"). */
  row_header?: RegionStyle;
  /** Measure value cells (all measures, non-total only). */
  data_cell?: RegionStyle;
  /**
   * Grand total per-row cells — rendered in the rightmost `.totalsCol` column.
   * (API name `row_total` maps to the `.totalsCol` CSS class.)
   */
  row_total?: RegionStyle;
  /**
   * Grand total per-column cells — rendered in the bottom `.totalsRow` row.
   * (API name `column_total` maps to the `.totalsRow` CSS class.)
   */
  column_total?: RegionStyle;
  /** Subtotal cells (regular subtotals; hierarchy subtotals are deferred to v2). */
  subtotal?: RegionStyle;
  /**
   * Per-measure background/text/weight overrides for non-total data cells.
   * Keys are value-field names (must match the `values` list).
   * Does NOT apply to totals cells — use row_total / column_total for those.
   */
  data_cell_by_measure?: Record<string, RegionStyle>;
}

// ---------------------------------------------------------------------------
// 0.5.0: Top N / Bottom N and Value Filters
// ---------------------------------------------------------------------------

export interface TopNFilter {
  /** Dimension field whose members are ranked and trimmed per parent group. */
  field: string;
  /** How many members to keep per parent group. */
  n: number;
  direction: "top" | "bottom";
  /** Measure field used to rank dimension members (at grand-total column context). */
  by: string;
  /** Axis to filter. Default "rows". */
  axis?: "rows" | "columns";
}

export interface ValueFilter {
  /** Dimension field whose members are suppressed when the predicate fails. */
  field: string;
  /** Measure field evaluated against the predicate (at grand-total column context). */
  by: string;
  operator: "gt" | "gte" | "lt" | "lte" | "eq" | "neq" | "between";
  /** Threshold value. For "between" this is the lower bound (inclusive). */
  value: number;
  /** Upper bound for "between" (inclusive). Required when operator is "between". */
  value2?: number;
  /** Axis to filter. Default "rows". */
  axis?: "rows" | "columns";
}

// ---------------------------------------------------------------------------
// 0.6.0: Custom Member Grouping
// ---------------------------------------------------------------------------

/**
 * A named bucket that folds specific dimension members into a single label.
 *
 * `members` stores the **resolved-string** canonical form of each member —
 * the same key produced by `_resolveDimKey` (TypeScript) or
 * `_resolve_dim_value_series` (Python). Use `"(null)"` for null-handled
 * values, ISO date strings for date-grain dimensions, etc.
 *
 * Members not found in the data are silently ignored, keeping the API robust
 * when the underlying data changes between runs.
 */
export interface MemberGroup {
  /** Dimension field this group belongs to (must be in rows or columns). */
  field: string;
  /** Display label shown in headers, filter checklists, and drilldown panels. */
  name: string;
  /**
   * Resolved-string canonical keys of the members to fold into this group.
   * Sort order within members is irrelevant — lookup uses a Map.
   */
  members: string[];
}

export interface PivotConfigV1 {
  version: 1;
  rows: string[];
  columns: string[];
  values: string[];
  /** Auto-apply a default hierarchy to temporal fields placed on rows/columns. */
  auto_date_hierarchy?: boolean;
  /** Per-field temporal grain override. Null explicitly opts out to Original/raw values. */
  date_grains?: Record<string, DateGrain | null>;
  synthetic_measures?: SyntheticMeasureConfig[];
  /**
   * Optional display order for the Values zone, interleaving real value fields
   * and synthetic measure ids. When absent, display order is
   * `[...values, ...synthetic_measures.map(m => m.id)]`.
   * TODO(v2): consider unifying `values` and `synthetic_measures` into a single
   * discriminated union rather than ordering an external array.
   */
  value_order?: string[];
  aggregation: AggregationConfig;
  show_totals: boolean;
  /** Independent row totals toggle. bool = all/none, string[] = only listed measures. */
  show_row_totals?: boolean | string[];
  /** Independent column totals toggle. bool = all/none, string[] = only listed measures. */
  show_column_totals?: boolean | string[];
  empty_cell_value: string;
  interactive: boolean;
  /** Phase 2: per-dimension value filters (include/exclude lists). */
  filters?: Record<string, DimensionFilter>;
  /** Phase 2: row sort config. Accepts a single SortConfig or an array for multi-field (chained) sorting. */
  row_sort?: SortConfig | SortConfig[];
  /** Phase 2: column sort config. Accepts a single SortConfig or an array for multi-field (chained) sorting. */
  col_sort?: SortConfig | SortConfig[];
  /** Phase 3a: show subtotal rows. bool = all/none dims, string[] = only listed dims. */
  show_subtotals?: boolean | string[];
  /**
   * Controls where subtotal rows appear relative to their group members.
   * "bottom" (default) places the subtotal after all group members.
   * "top" places the subtotal before group members, acting as a group header row.
   * Has no effect when show_subtotals is false or when row_layout="hierarchy".
   */
  subtotal_position?: "top" | "bottom";
  /** Phase 3a: repeat row labels on every row instead of spanning. */
  repeat_row_labels?: boolean;
  /** Row header presentation mode: multi-column table vs compact hierarchy tree. */
  row_layout?: RowLayout;
  /** Phase 3a: serialized group keys currently collapsed (managed by frontend). */
  collapsed_groups?: string[];
  /** Phase 3b: display mode per value field (raw, % of total/row/col). */
  show_values_as?: Record<string, ShowValuesAs>;
  /** Phase 3c: conditional formatting rules applied to value cells. */
  conditional_formatting?: AnyConditionalFormatRule[];
  /** Phase 3a: serialized column group keys currently collapsed. */
  collapsed_col_groups?: string[];
  /** Per-field collapsed temporal parent groups (stringified modified column keys). */
  collapsed_temporal_groups?: Record<string, string[]>;
  /** Per-field collapsed temporal parent groups on the row axis (stringified modified row keys). */
  collapsed_temporal_row_groups?: Record<string, string[]>;
  /** Phase 3d: toggle sticky (fixed) headers on/off. Default true. */
  sticky_headers?: boolean;
  /** Phase 3d: per-field number format patterns (e.g. {"Revenue": "$,.0f"}). */
  number_format?: Record<string, string>;
  /** Per-field dimension format patterns for date/datetime labels. */
  dimension_format?: Record<string, string>;
  /** Phase 3d: per-field alignment override. */
  column_alignment?: Record<string, "left" | "center" | "right">;
  /** Phase 5: region-based visual styling. See PivotStyle for the full shape. */
  style?: PivotStyle;
  /** Ordered list of dimension fields shown in the FilterBar above the table.
   *  A field here may or may not have an entry in `filters`.
   *  No entry = "All values" (no filtering). */
  filter_fields?: string[];
  /** Whether the toolbar sections (Rows/Columns/Values cards + FilterBar) are expanded.
   *  Defaults to true (expanded). Set to false to collapse to a compact one-line summary. */
  show_sections?: boolean;
  /**
   * 0.5.0: Top N / Bottom N filters applied to row or column dimension members.
   * Evaluated per-parent after member (include/exclude) filters.
   * Grand totals and subtotals always reflect the full unfiltered dataset.
   */
  top_n_filters?: TopNFilter[];
  /**
   * 0.5.0: Value-predicate filters that suppress dimension members based on
   * their aggregated measure value at grand-total column context.
   * Evaluated per-parent after member (include/exclude) filters.
   * Grand totals and subtotals always reflect the full unfiltered dataset.
   */
  value_filters?: ValueFilter[];
  /**
   * 0.5.0: Which axis the Values pseudo-dimension is placed on.
   * "columns" (default): value fields appear as the innermost column header row.
   * "rows": value fields become a virtual leaf row dimension; each value field
   *   occupies its own row and dimension members become column headers.
   * Incompatible with temporal hierarchy and period comparison show_values_as modes.
   */
  values_axis?: "columns" | "rows";
  /**
   * 0.6.0: Custom member groups — fold specific dimension members into named buckets.
   * Each group's `members` list contains resolved-string canonical keys (same format
   * as the filter checklist). Multiple groups for the same field are supported.
   * Groups are persisted in session state and round-tripped through Python.
   */
  member_groups?: MemberGroup[];
  /**
   * Named dimension hierarchies: hierarchy name -> ordered level fields, from
   * top to bottom (e.g. { Org: ["org_level1", "org_level2", "org_level3"] }).
   * Defined in Python and read-only in the UI. `rows`/`columns` always hold
   * the expanded level fields; the UI shows a full, in-order run of a
   * hierarchy's levels as a single draggable chip. See engine/hierarchies.ts.
   */
  hierarchies?: Record<string, string[]>;
  /**
   * Per-field display-label override. Populated from column_config.label.
   * Display-only: does NOT rewrite canonical field ids in rows/columns/values.
   * Empty or whitespace-only values fall back to the field id via
   * getDimensionLabel / getRenderedValueLabel.
   */
  field_labels?: Record<string, string>;
  /**
   * Per-field tooltip text. Populated from column_config.help. Rendered on
   * the corresponding dimension/measure header cells.
   */
  field_help?: Record<string, string>;
  /**
   * Per-field width override. Populated from column_config.width.
   * Value is either a size preset ("small" | "medium" | "large") or a pixel
   * int in the range [20, 2000] (frontend clamps as defense-in-depth).
   */
  field_widths?: Record<string, number | "small" | "medium" | "large">;
  /**
   * Per-field cell renderer override. Populated from column_config.type
   * (LinkColumn / ImageColumn / CheckboxColumn / TextColumn.max_chars in
   * Tier 2 PR-T2A; ProgressColumn lands in Tier 2 PR-T2B).
   *
   * Renderers apply to **dimension cells only** (row-axis). Measure cells
   * are always numeric aggregates and render through the number_format /
   * styler pipeline. On Total / Subtotal sentinel rows the dim cell value
   * is a label rather than data; Link/Image/Checkbox fall back to plain
   * text there, while TextColumn.max_chars still truncates.
   */
  field_renderers?: Record<string, CellRendererSpec>;
}

/**
 * Tagged union describing a per-field cell renderer. Populated from
 * Streamlit's column_config (translated on the Python side) and consumed by
 * `renderers/cellRenderer.ts`.
 */
export type CellRendererSpec =
  | LinkRendererSpec
  | ImageRendererSpec
  | CheckboxRendererSpec
  | TextRendererSpec;

export interface LinkRendererSpec {
  type: "link";
  /**
   * Optional display label. If omitted, the cell value is used as the
   * anchor text. Accepts a plain string or a template containing a single
   * `{}` placeholder (Streamlit's convention), which is substituted with
   * the cell value at render time.
   */
  display_text?: string;
}

export interface ImageRendererSpec {
  type: "image";
}

export interface CheckboxRendererSpec {
  type: "checkbox";
}

export interface TextRendererSpec {
  type: "text";
  /** Positive int; cells longer than this are truncated with an ellipsis. */
  max_chars: number;
}

export type SyntheticOperation = "sum_over_sum" | "difference" | "formula";

export interface SyntheticMeasureConfig {
  id: string;
  label: string;
  operation: SyntheticOperation;
  numerator: string;
  denominator: string;
  formula?: string;
  format?: string;
}

export interface DimensionFilter {
  include?: string[];
  exclude?: string[];
}

// ---------------------------------------------------------------------------
// Sort configuration
// ---------------------------------------------------------------------------

export interface SortConfig {
  /** "key" = alphabetical on labels, "value" = by aggregated measure */
  by: "key" | "value";
  direction: "asc" | "desc";
  /** Required when by="value": which value field to sort by */
  value_field?: string;
  /** Required when by="value" for row_sort: which column key to sort within */
  col_key?: string[];
  /** Which dimension the sort was triggered from (key sort only applies direction at this level). */
  dimension?: string;
}

/**
 * Legacy string type kept for backward compatibility with old configs.
 * `migrateSortDirection()` converts these to `SortConfig`.
 */
export type LegacySortDirection =
  | "key_asc"
  | "key_desc"
  | "value_asc"
  | "value_desc";

/** Convert a legacy SortDirection string to the new SortConfig object. */
export function migrateSortDirection(dir: LegacySortDirection): SortConfig {
  switch (dir) {
    case "key_asc":
      return { by: "key", direction: "asc" };
    case "key_desc":
      return { by: "key", direction: "desc" };
    case "value_asc":
      return { by: "value", direction: "asc" };
    case "value_desc":
      return { by: "value", direction: "desc" };
  }
}

/**
 * Extract the primary (first) SortConfig from a single config or array.
 * Returns `undefined` when the input is absent. Used by UI components that
 * need to display the sort direction indicator for the current primary sort.
 */
export function getPrimarySortConfig(
  sc: SortConfig | SortConfig[] | undefined,
): SortConfig | undefined {
  if (!sc) return undefined;
  return Array.isArray(sc) ? sc[0] : sc;
}

/**
 * Find the SortConfig that applies to a specific axis dimension.
 *
 * - In an array, returns the first element whose `dimension` matches `dim`.
 * - A config without a `dimension` field is a "global" sort treated as
 *   belonging to the first (outermost) axis dimension; it is returned only
 *   when `isFirstInAxis` is `true`.
 * - For a single SortConfig the same rules apply.
 *
 * Use this to determine per-dimension sort indicators and active menu state.
 */
export function findDimSortConfig(
  sort: SortConfig | SortConfig[] | undefined,
  dim: string,
  isFirstInAxis: boolean,
): SortConfig | undefined {
  if (!sort) return undefined;
  const configs = Array.isArray(sort) ? sort : [sort];
  const exact = configs.find((sc) => sc.dimension === dim);
  if (exact) return exact;
  if (isFirstInAxis) return configs.find((sc) => !sc.dimension);
  return undefined;
}

/**
 * Remove sort configs that reference a deleted dimension or value field.
 *
 * - For a single `SortConfig`: returns `undefined` if the config matches,
 *   otherwise returns it unchanged.
 * - For a `SortConfig[]`: filters out matching elements; returns `undefined`
 *   if the array becomes empty, or the single remaining element if only one
 *   survives (compacted for consistency with the single-config form).
 *
 * Pass `isFirstAxisDim: true` when the removed `dimensionField` was the first
 * dimension on its axis.  This ensures that global (undimensioned) sort configs
 * — which are owned by the first axis dimension — are also pruned alongside
 * the dimension-specific ones.
 *
 * Use for cleanup when a field is removed from rows/columns/values.
 */
export function pruneSortConfigByField(
  sc: SortConfig | SortConfig[] | undefined,
  opts: {
    dimensionField?: string;
    valueField?: string;
    isFirstAxisDim?: boolean;
  },
): SortConfig | SortConfig[] | undefined {
  if (!sc) return undefined;
  const matches = (c: SortConfig): boolean => {
    if (opts.dimensionField && c.dimension === opts.dimensionField) return true;
    // Global (undimensioned) sorts are owned by the first axis dimension; prune
    // them when that dimension is being removed.
    if (opts.dimensionField && opts.isFirstAxisDim && !c.dimension) return true;
    if (
      opts.valueField &&
      c.by === "value" &&
      c.value_field === opts.valueField
    )
      return true;
    return false;
  };
  if (Array.isArray(sc)) {
    const kept = sc.filter((c) => !matches(c));
    if (kept.length === 0) return undefined;
    // Compact a surviving single element back to a plain SortConfig.
    return kept.length === 1 ? kept[0] : kept;
  }
  return matches(sc) ? undefined : sc;
}

/**
 * Returns true when value fields are placed on the row axis.
 * Use this guard everywhere that row-key handling differs between the two axis modes.
 */
export function isValuesOnRows(
  config: Pick<PivotConfigV1, "values_axis">,
): boolean {
  return config.values_axis === "rows";
}

/**
 * Returns true when rows render as a single indented tree column.
 * `row_layout="hierarchy"` only takes effect with at least one row field: with
 * none there is no tree to draw, so the table falls back to the table layout
 * (otherwise an empty tree cell is rendered before the Total label, shifting
 * every value one column right). The stored `row_layout` is kept, so adding
 * row fields back restores the tree.
 */
export function isTreeRowLayout(
  config: Pick<PivotConfigV1, "row_layout" | "rows">,
): boolean {
  return config.row_layout === "hierarchy" && config.rows.length > 0;
}

/** Type guard: is the value a legacy string sort direction? */
function isLegacySortDirection(v: unknown): v is LegacySortDirection {
  return (
    typeof v === "string" &&
    ["key_asc", "key_desc", "value_asc", "value_desc"].includes(v)
  );
}

/** Validate and normalize a raw sort config value (handles both legacy strings and objects). */
function validateSortConfig(
  raw: unknown,
  fieldName: string,
): SortConfig | undefined {
  if (raw === undefined) return undefined;
  if (isLegacySortDirection(raw)) return migrateSortDirection(raw);
  if (typeof raw === "object" && raw !== null && !Array.isArray(raw)) {
    const o = raw as Record<string, unknown>;
    if (o.by !== "key" && o.by !== "value") {
      throw new Error(`'${fieldName}.by' must be "key" or "value"`);
    }
    if (o.direction !== "asc" && o.direction !== "desc") {
      throw new Error(`'${fieldName}.direction' must be "asc" or "desc"`);
    }
    const sc: SortConfig = { by: o.by, direction: o.direction };
    if (o.value_field !== undefined) {
      if (typeof o.value_field !== "string")
        throw new Error(`'${fieldName}.value_field' must be a string`);
      sc.value_field = o.value_field;
    }
    if (o.col_key !== undefined) {
      if (
        !Array.isArray(o.col_key) ||
        !o.col_key.every((v: unknown) => typeof v === "string")
      ) {
        throw new Error(`'${fieldName}.col_key' must be an array of strings`);
      }
      sc.col_key = o.col_key as string[];
    }
    if (o.dimension !== undefined) {
      if (typeof o.dimension !== "string")
        throw new Error(`'${fieldName}.dimension' must be a string`);
      sc.dimension = o.dimension;
    }
    return sc;
  }
  throw new Error(
    `'${fieldName}' must be a SortConfig object or a legacy sort direction string`,
  );
}

export type AggregationType =
  | "sum"
  | "avg"
  | "count"
  | "min"
  | "max"
  | "count_distinct"
  | "median"
  | "percentile_90"
  | "first"
  | "last";

export const AGGREGATION_TYPES: readonly AggregationType[] = [
  "sum",
  "avg",
  "count",
  "min",
  "max",
  "count_distinct",
  "median",
  "percentile_90",
  "first",
  "last",
] as const;

export type AggregationConfig = Record<string, AggregationType>;

export const DEFAULT_AGGREGATION: AggregationType = "sum";

function isAggregationType(value: unknown): value is AggregationType {
  return AGGREGATION_TYPES.includes(value as AggregationType);
}

export function normalizeAggregationConfig(
  raw: unknown,
  values: string[],
): AggregationConfig {
  if (raw === undefined || raw === null) {
    return Object.fromEntries(
      values.map((field) => [field, DEFAULT_AGGREGATION]),
    ) as AggregationConfig;
  }

  if (typeof raw === "string") {
    if (!isAggregationType(raw)) {
      throw new Error(
        `'aggregation' must be one of: ${AGGREGATION_TYPES.join(", ")}`,
      );
    }
    return Object.fromEntries(
      values.map((field) => [field, raw]),
    ) as AggregationConfig;
  }

  if (typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error(
      "'aggregation' must be an aggregation type or an object keyed by raw value fields",
    );
  }

  const provided = raw as Record<string, unknown>;
  return Object.fromEntries(
    values.map((field) => {
      const entry = provided[field];
      if (entry === undefined) return [field, DEFAULT_AGGREGATION];
      if (!isAggregationType(entry)) {
        throw new Error(
          `'aggregation["${field}"]' must be one of: ${AGGREGATION_TYPES.join(", ")}`,
        );
      }
      return [field, entry];
    }),
  ) as AggregationConfig;
}

export function getAggregationForField(
  valField: string,
  config: PivotConfigV1,
): AggregationType {
  return config.aggregation[valField] ?? DEFAULT_AGGREGATION;
}

export function stringifyPivotConfig(config: PivotConfigV1): string {
  const allAggFields = [
    ...new Set([
      ...config.values,
      ...getSyntheticSourceFields(config.synthetic_measures),
    ]),
  ];
  return JSON.stringify({
    ...config,
    auto_date_hierarchy: config.auto_date_hierarchy !== false,
    aggregation: normalizeAggregationConfig(config.aggregation, allAggFields),
    date_grains: config.date_grains
      ? Object.fromEntries(
          Object.entries(config.date_grains).sort(([a], [b]) =>
            a.localeCompare(b),
          ),
        )
      : undefined,
    collapsed_temporal_groups: config.collapsed_temporal_groups
      ? Object.fromEntries(
          Object.entries(config.collapsed_temporal_groups)
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([k, v]) => [k, [...v].sort()]),
        )
      : undefined,
    collapsed_temporal_row_groups: config.collapsed_temporal_row_groups
      ? Object.fromEntries(
          Object.entries(config.collapsed_temporal_row_groups)
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([k, v]) => [k, [...v].sort()]),
        )
      : undefined,
  });
}

// ---------------------------------------------------------------------------
// Show-values-as display mode (Phase 3b)
// ---------------------------------------------------------------------------

export type ShowValuesAs =
  | "raw"
  | "pct_of_total"
  | "pct_of_row"
  | "pct_of_col"
  | "diff_from_prev"
  | "pct_diff_from_prev"
  | "diff_from_prev_year"
  | "pct_diff_from_prev_year"
  // 0.5.0 analytical modes (computed client-side)
  | "running_total"
  | "pct_running_total"
  | "rank"
  | "pct_of_parent"
  | "index";

export type PeriodComparisonMode =
  | "diff_from_prev"
  | "pct_diff_from_prev"
  | "diff_from_prev_year"
  | "pct_diff_from_prev_year";

export type DateGrain = "year" | "quarter" | "month" | "week" | "day";
export type DateGrainOverride = DateGrain | null;
export type TemporalGroupingMode = "auto" | "explicit" | "original" | "none";

export const DATE_GRAINS: readonly DateGrain[] = [
  "year",
  "quarter",
  "month",
  "week",
  "day",
] as const;

export const DATE_GRAIN_LABELS: Record<DateGrain, string> = {
  year: "Year",
  quarter: "Quarter",
  month: "Month",
  week: "Week",
  day: "Day",
};

export const AUTO_DATE_HIERARCHY_DEFAULT = true;
export const DEFAULT_AUTO_DATE_GRAIN: DateGrain = "month";
export const DEFAULT_DATE_DRILL_SEQUENCE: readonly DateGrain[] = [
  "year",
  "quarter",
  "month",
  "day",
] as const;

/**
 * Returns the hierarchy levels (outermost to leaf) for a given effective grain.
 * Year grain produces a flat [year] (no hierarchy).
 * Quarter skipped for day grain to cap at 3 levels.
 */
export function getTemporalHierarchyLevels(grain: DateGrain): DateGrain[] {
  switch (grain) {
    case "year":
      return ["year"];
    case "quarter":
      return ["year", "quarter"];
    case "month":
      return ["year", "quarter", "month"];
    case "day":
      return ["year", "month", "day"];
    case "week":
      return ["year", "week"];
    default:
      return [grain];
  }
}

// ---------------------------------------------------------------------------
// Conditional formatting (Phase 3c)
// ---------------------------------------------------------------------------

export interface ConditionalFormatRule {
  type: "color_scale" | "data_bars" | "threshold";
  /** Which value fields this rule applies to. Empty array = all fields. */
  apply_to: string[];
  /** Also apply to subtotal/grand total cells? Default false. */
  include_totals?: boolean;
  /**
   * Color scale / data bar min–max scope for XLSX export.
   * Has no effect on `threshold` rules (conditions are absolute values).
   *
   * **When `values_axis="columns"`** (default `"per_column"`):
   * - `"per_column"` — each data column gets its own independent scale;
   *   the gradient ranks values relative to their own time period or category.
   * - `"global"` — one scale spans all target columns simultaneously.
   *
   * **When `values_axis="rows"`** (default is per-field when omitted):
   * - omitted — one CF entry per value field in `apply_to` (or all fields when
   *   `apply_to` is empty). Each measure gets its own independent scale so
   *   Revenue and Units are never normalised on the same gradient.
   * - `"global"` — one scale spanning all selected measure rows and all data
   *   columns. Use when all targeted fields share the same units and you want a
   *   single cross-measure comparison.
   * - `"per_column"` — one scale per data column (all measures within a column
   *   are normalised together).
   */
  scope?: "global" | "per_column";
}

export interface ColorScaleRule extends ConditionalFormatRule {
  type: "color_scale";
  min_color: string;
  max_color: string;
  mid_color?: string;
  /**
   * Explicit numeric midpoint for the diverging gradient. Requires `mid_color`.
   *
   * Interpreted in the same numeric space as the underlying aggregated cell
   * values (the raw `agg.value()` shared by all conditional formatting rules),
   * which is the same space as `min_color` / `max_color`. Conditional
   * formatting runs before any `show_values_as` transformation, so
   * `mid_value` is not aligned to a transformed display mode like
   * `"pct_of_total"`.
   *
   * When provided, produces a smooth diverging gradient anchored at this
   * value; the gradient clamps at the endpoint colors when a cell value falls
   * outside the column's observed range.
   */
  mid_value?: number;
}

export interface DataBarsRule extends ConditionalFormatRule {
  type: "data_bars";
  color?: string;
  fill: "gradient" | "solid";
}

export interface ThresholdCondition {
  operator: "gt" | "gte" | "lt" | "lte" | "eq" | "between";
  value: number;
  value2?: number;
  background?: string;
  color?: string;
  bold?: boolean;
}

export interface ThresholdRule extends ConditionalFormatRule {
  type: "threshold";
  conditions: ThresholdCondition[];
}

export type AnyConditionalFormatRule =
  | ColorScaleRule
  | DataBarsRule
  | ThresholdRule;

export const DEFAULT_CONFIG: PivotConfigV1 = {
  version: CONFIG_SCHEMA_VERSION,
  rows: [],
  columns: [],
  values: [],
  auto_date_hierarchy: AUTO_DATE_HIERARCHY_DEFAULT,
  synthetic_measures: [],
  aggregation: {},
  show_totals: true,
  show_row_totals: true,
  show_column_totals: true,
  empty_cell_value: "-",
  interactive: true,
  row_layout: "table",
};

/**
 * Normalize a `boolean | string[]` config field. Filters string[] to only
 * valid members, then normalizes: empty -> false, all items -> true.
 */
function normalizeBoolOrList(
  raw: unknown,
  validItems: string[],
  fallback: boolean | string[],
): boolean | string[] {
  if (typeof raw === "boolean") return raw;
  if (Array.isArray(raw)) {
    const filtered = (raw as unknown[]).filter(
      (v): v is string => typeof v === "string" && validItems.includes(v),
    );
    if (filtered.length === 0) return false;
    if (filtered.length === validItems.length) return true;
    return filtered;
  }
  return fallback;
}

function validateSyntheticMeasures(
  raw: unknown,
  allColumns?: string[],
): SyntheticMeasureConfig[] {
  if (raw === undefined) return [];
  if (!Array.isArray(raw)) {
    throw new Error("'synthetic_measures' must be an array");
  }
  const seenIds = new Set<string>();
  const seenLabels = new Set<string>();
  const validOps = new Set<SyntheticOperation>([
    "sum_over_sum",
    "difference",
    "formula",
  ]);
  const measures: SyntheticMeasureConfig[] = [];
  for (let i = 0; i < raw.length; i++) {
    const m = raw[i];
    if (typeof m !== "object" || m === null || Array.isArray(m)) {
      throw new Error(`'synthetic_measures[${i}]' must be an object`);
    }
    const obj = m as Record<string, unknown>;
    const id = obj.id;
    const label = obj.label;
    const operation = obj.operation;
    if (typeof id !== "string" || id.trim() === "") {
      throw new Error(
        `'synthetic_measures[${i}].id' must be a non-empty string`,
      );
    }
    if (typeof label !== "string" || label.trim() === "") {
      throw new Error(
        `'synthetic_measures[${i}].label' must be a non-empty string`,
      );
    }
    if (
      typeof operation !== "string" ||
      !validOps.has(operation as SyntheticOperation)
    ) {
      throw new Error(
        `'synthetic_measures[${i}].operation' must be "sum_over_sum", "difference", or "formula"`,
      );
    }
    if (seenIds.has(id)) {
      throw new Error(`Duplicate synthetic measure id: "${id}"`);
    }
    if (seenLabels.has(label)) {
      throw new Error(`Duplicate synthetic measure label: "${label}"`);
    }
    seenIds.add(id);
    seenLabels.add(label);

    if (operation === "formula") {
      const formula = obj.formula;
      if (typeof formula !== "string" || formula.trim() === "") {
        throw new Error(
          `'synthetic_measures[${i}].formula' must be a non-empty string when operation is "formula"`,
        );
      }
      let refs: string[];
      try {
        refs = extractFieldRefs(formula);
      } catch (e) {
        throw new Error(
          `'synthetic_measures[${i}].formula' is invalid: ${e instanceof Error ? e.message : String(e)}`,
        );
      }
      if (refs.length === 0) {
        throw new Error(
          `'synthetic_measures[${i}].formula' must reference at least one field`,
        );
      }
      measures.push({
        id,
        label,
        operation: operation as SyntheticOperation,
        numerator: "",
        denominator: "",
        formula,
        format: typeof obj.format === "string" ? obj.format : undefined,
      });
    } else {
      const numerator = obj.numerator;
      const denominator = obj.denominator;
      if (typeof numerator !== "string" || numerator.trim() === "") {
        throw new Error(
          `'synthetic_measures[${i}].numerator' must be a non-empty field name`,
        );
      }
      if (typeof denominator !== "string" || denominator.trim() === "") {
        throw new Error(
          `'synthetic_measures[${i}].denominator' must be a non-empty field name`,
        );
      }
      if (allColumns && allColumns.length > 0) {
        if (!allColumns.includes(numerator)) {
          throw new Error(
            `'synthetic_measures[${i}].numerator' must be a valid source field`,
          );
        }
        if (!allColumns.includes(denominator)) {
          throw new Error(
            `'synthetic_measures[${i}].denominator' must be a valid source field`,
          );
        }
      }
      measures.push({
        id,
        label,
        operation: operation as SyntheticOperation,
        numerator,
        denominator,
        format: typeof obj.format === "string" ? obj.format : undefined,
      });
    }
  }
  return measures;
}

/**
 * Collect all source fields from synthetic measures (numerator/denominator
 * for legacy ops, formula field refs for formula ops). Merged into the
 * aggregation normalization field list so formula-referenced fields that
 * aren't in `values` still get their configured aggregation preserved.
 */
export function getSyntheticSourceFields(
  measures: SyntheticMeasureConfig[] | undefined,
): string[] {
  return (measures ?? []).flatMap((m) => {
    if (m.operation === "formula" && m.formula) {
      try {
        return extractFieldRefs(m.formula);
      } catch {
        return [];
      }
    }
    return [m.numerator, m.denominator].filter(Boolean);
  });
}

export function getSyntheticMeasureMap(
  config: PivotConfigV1,
): Map<string, SyntheticMeasureConfig> {
  return new Map((config.synthetic_measures ?? []).map((m) => [m.id, m]));
}

/**
 * Default display order: real value fields first, then synthetic ids.
 */
function defaultValueOrder(config: PivotConfigV1): string[] {
  const syntheticIds = (config.synthetic_measures ?? []).map((m) => m.id);
  return [...config.values, ...syntheticIds];
}

/**
 * Reconcile a `value_order` list against the actual measures in the config:
 *   - Drop orphan ids (not present in `values` ∪ `synthetic_measures`).
 *   - Append any measures missing from the order (preserving default order).
 * Returns the canonical order for rendering.
 */
export function reconcileValueOrder(
  order: readonly string[] | undefined,
  config: PivotConfigV1,
): string[] {
  const defaults = defaultValueOrder(config);
  if (!order || order.length === 0) return defaults;
  const valid = new Set(defaults);
  const seen = new Set<string>();
  const reconciled: string[] = [];
  for (const id of order) {
    if (valid.has(id) && !seen.has(id)) {
      reconciled.push(id);
      seen.add(id);
    }
  }
  for (const id of defaults) {
    if (!seen.has(id)) reconciled.push(id);
  }
  return reconciled;
}

/**
 * Canonical list of measure ids to render, in display order. Resolves
 * `config.value_order` if set, else uses the default concatenation.
 */
export function getRenderedValueFields(config: PivotConfigV1): string[] {
  return reconcileValueOrder(config.value_order, config);
}

/**
 * Resolve a user-provided display override for `field`, with fallback rules:
 *   1. Missing / non-string → undefined (no override).
 *   2. Empty or whitespace-only → undefined (falls back to field id).
 *   3. Otherwise → the trimmed override.
 *
 * Centralizing the fallback here keeps every label consumer in sync.
 */
function resolveLabelOverride(
  config: PivotConfigV1,
  field: string,
): string | undefined {
  const override = config.field_labels?.[field];
  if (typeof override !== "string") return undefined;
  const trimmed = override.trim();
  return trimmed ? trimmed : undefined;
}

/**
 * Resolves the display label for a value field (measure).
 *
 * Precedence: `column_config.label` > synthetic measure label > field id.
 * Synthetic measures (e.g. calculated fields, running totals) carry their
 * own internal `label` property derived from their definition, but a
 * user-supplied `column_config.label` still wins so users can always rename
 * any visible column by id. Empty/whitespace-only overrides fall through.
 */
export function getRenderedValueLabel(
  config: PivotConfigV1,
  valueField: string,
): string {
  const synthetic = getSyntheticMeasureMap(config).get(valueField);
  const override = resolveLabelOverride(config, valueField);
  if (override !== undefined) return override;
  return synthetic?.label ?? valueField;
}

export function isSyntheticMeasure(
  config: PivotConfigV1,
  valueField: string,
): boolean {
  return getSyntheticMeasureMap(config).has(valueField);
}

/**
 * Resolves the display label for a dimension field, appending the active
 * temporal grain suffix (e.g. "Order Date (Month)") when applicable.
 *
 * Precedence: `column_config.label` > field id, then the grain suffix is
 * appended to whichever base was chosen. Empty / whitespace-only overrides
 * fall back to the field id via `resolveLabelOverride`.
 */
export function getDimensionLabel(
  config: PivotConfigV1,
  field: string,
  columnType?: ColumnType,
  adaptiveGrain?: DateGrain,
): string {
  const base = resolveLabelOverride(config, field) ?? field;
  const grain = getEffectiveDateGrain(config, field, columnType, adaptiveGrain);
  if (!grain) return base;
  return `${base} (${DATE_GRAIN_LABELS[grain]})`;
}

export function getExplicitDateGrain(
  config: PivotConfigV1,
  field: string,
): DateGrainOverride | undefined {
  return config.date_grains?.[field];
}

export function isTemporalAxisField(
  config: PivotConfigV1,
  field: string,
): boolean {
  return config.rows.includes(field) || config.columns.includes(field);
}

export function getTemporalGroupingMode(
  config: PivotConfigV1,
  field: string,
  columnType?: ColumnType,
): TemporalGroupingMode {
  const explicit = getExplicitDateGrain(config, field);
  if (explicit === null) return "original";
  if (explicit !== undefined) return "explicit";
  if (
    config.auto_date_hierarchy !== false &&
    isTemporalAxisField(config, field) &&
    (columnType === "date" || columnType === "datetime")
  ) {
    return "auto";
  }
  return "none";
}

export function getEffectiveDateGrain(
  config: PivotConfigV1,
  field: string,
  columnType?: ColumnType,
  adaptiveGrain?: DateGrain,
): DateGrain | undefined {
  const explicit = getExplicitDateGrain(config, field);
  if (explicit === null) return undefined;
  if (explicit !== undefined) return explicit;
  if (
    config.auto_date_hierarchy !== false &&
    isTemporalAxisField(config, field) &&
    (columnType === "date" || columnType === "datetime")
  ) {
    return adaptiveGrain ?? DEFAULT_AUTO_DATE_GRAIN;
  }
  return undefined;
}

export function getDateDrillSequence(
  grain: DateGrain | undefined,
): readonly DateGrain[] | undefined {
  if (!grain) return DEFAULT_DATE_DRILL_SEQUENCE;
  return DEFAULT_DATE_DRILL_SEQUENCE.includes(grain)
    ? DEFAULT_DATE_DRILL_SEQUENCE
    : undefined;
}

export function getDrilledDateGrain(
  grain: DateGrain | undefined,
  direction: "up" | "down",
): DateGrain | undefined {
  const sequence = getDateDrillSequence(grain);
  if (!sequence) return undefined;
  const current = grain ?? DEFAULT_AUTO_DATE_GRAIN;
  const idx = sequence.indexOf(current);
  if (idx === -1) return undefined;
  const nextIdx = direction === "up" ? idx - 1 : idx + 1;
  return nextIdx >= 0 && nextIdx < sequence.length
    ? sequence[nextIdx]
    : undefined;
}

export function isPeriodComparisonMode(
  mode: ShowValuesAs | undefined,
): mode is PeriodComparisonMode {
  return (
    mode === "diff_from_prev" ||
    mode === "pct_diff_from_prev" ||
    mode === "diff_from_prev_year" ||
    mode === "pct_diff_from_prev_year"
  );
}

export function getPeriodComparisonMode(
  config: PivotConfigV1,
  valueField: string,
): PeriodComparisonMode | undefined {
  const mode = config.show_values_as?.[valueField];
  return isPeriodComparisonMode(mode) ? mode : undefined;
}

function hasGroupedTemporalComparisonAxis(
  config: PivotConfigV1,
  columnTypes?: ColumnTypeMap,
  adaptiveDateGrains?: Record<string, DateGrain>,
): boolean {
  return [...config.rows, ...config.columns].some((field) => {
    const columnType = columnTypes?.get(field);
    return (
      (columnType === "date" || columnType === "datetime") &&
      !!getEffectiveDateGrain(
        config,
        field,
        columnType,
        adaptiveDateGrains?.[field],
      )
    );
  });
}

export function validatePivotConfigRuntime(
  config: PivotConfigV1,
  columnTypes?: ColumnTypeMap,
  adaptiveDateGrains?: Record<string, DateGrain>,
): PivotConfigV1 {
  const hasPeriodMode = Object.values(config.show_values_as ?? {}).some(
    (mode) => isPeriodComparisonMode(mode),
  );
  if (
    hasPeriodMode &&
    !hasGroupedTemporalComparisonAxis(config, columnTypes, adaptiveDateGrains)
  ) {
    throw new Error(
      "period comparison show_values_as modes require a grouped date/datetime field on rows or columns",
    );
  }

  // Validate analytical filter field/by references against the config's declared
  // dimensions and measures. Catches stale or imported configs with dangling refs
  // before PivotData silently scores them as null.
  if (
    (config.top_n_filters && config.top_n_filters.length > 0) ||
    (config.value_filters && config.value_filters.length > 0)
  ) {
    const syntheticIds = new Set(
      (config.synthetic_measures ?? []).map((m) => m.id),
    );
    const allMeasures = new Set([...config.values, ...syntheticIds]);

    for (const [i, f] of (config.top_n_filters ?? []).entries()) {
      const axis = f.axis ?? "rows";
      const dimList = axis === "columns" ? config.columns : config.rows;
      if (!dimList.includes(f.field)) {
        throw new Error(
          `top_n_filters[${i}].field "${f.field}" is not present in ${axis} dimensions`,
        );
      }
      if (!allMeasures.has(f.by)) {
        throw new Error(
          `top_n_filters[${i}].by "${f.by}" is not a declared measure or synthetic measure`,
        );
      }
    }

    for (const [i, f] of (config.value_filters ?? []).entries()) {
      const axis = f.axis ?? "rows";
      const dimList = axis === "columns" ? config.columns : config.rows;
      if (!dimList.includes(f.field)) {
        throw new Error(
          `value_filters[${i}].field "${f.field}" is not present in ${axis} dimensions`,
        );
      }
      if (!allMeasures.has(f.by)) {
        throw new Error(
          `value_filters[${i}].by "${f.by}" is not a declared measure or synthetic measure`,
        );
      }
    }
  }

  // values_axis="rows" cross-feature checks (TypeScript-side guard for imported configs).
  if (config.values_axis === "rows") {
    const hasPeriodModeForValuesAxis = Object.values(
      config.show_values_as ?? {},
    ).some((mode) => isPeriodComparisonMode(mode));
    if (hasPeriodModeForValuesAxis) {
      throw new Error(
        "values_axis='rows' is incompatible with period comparison show_values_as modes",
      );
    }
    const hasActiveTemporalAxis = hasGroupedTemporalComparisonAxis(
      config,
      columnTypes,
      adaptiveDateGrains,
    );
    if (hasActiveTemporalAxis) {
      throw new Error(
        "values_axis='rows' is incompatible with temporal hierarchy on rows or columns",
      );
    }
  }

  return config;
}

export function getSyntheticMeasureFormat(
  config: PivotConfigV1,
  valueField: string,
): string | undefined {
  return getSyntheticMeasureMap(config).get(valueField)?.format;
}

/**
 * Runtime validation for imported JSON configs.
 * Returns the config if valid, or throws with a descriptive message.
 */
export function validatePivotConfigV1(obj: unknown): PivotConfigV1 {
  if (typeof obj !== "object" || obj === null) {
    throw new Error("Config must be a JSON object");
  }
  const o = obj as Record<string, unknown>;
  if (o.version !== 1) throw new Error("Config version must be 1");

  for (const field of ["rows", "columns", "values"] as const) {
    if (!Array.isArray(o[field]))
      throw new Error(`'${field}' must be an array`);
    if (!(o[field] as unknown[]).every((v) => typeof v === "string")) {
      throw new Error(`'${field}' must contain only strings`);
    }
  }

  if (o.show_totals !== undefined && typeof o.show_totals !== "boolean") {
    throw new Error("'show_totals' must be a boolean");
  }
  if (o.interactive !== undefined && typeof o.interactive !== "boolean") {
    throw new Error("'interactive' must be a boolean");
  }
  if (
    o.auto_date_hierarchy !== undefined &&
    typeof o.auto_date_hierarchy !== "boolean"
  ) {
    throw new Error("'auto_date_hierarchy' must be a boolean");
  }
  if (
    o.empty_cell_value !== undefined &&
    typeof o.empty_cell_value !== "string"
  ) {
    throw new Error("'empty_cell_value' must be a string");
  }

  if (
    o.filters !== undefined &&
    (typeof o.filters !== "object" ||
      o.filters === null ||
      Array.isArray(o.filters))
  ) {
    throw new Error(
      "'filters' must be an object mapping field names to {include?, exclude?}",
    );
  }

  const rowSort = Array.isArray(o.row_sort)
    ? (() => {
        if ((o.row_sort as unknown[]).length === 0)
          throw new Error("'row_sort' array must not be empty");
        return (o.row_sort as unknown[])
          .map((sc, i) => validateSortConfig(sc, `row_sort[${i}]`))
          .filter((sc): sc is SortConfig => sc !== undefined);
      })()
    : validateSortConfig(o.row_sort, "row_sort");
  const colSort = Array.isArray(o.col_sort)
    ? (() => {
        if ((o.col_sort as unknown[]).length === 0)
          throw new Error("'col_sort' array must not be empty");
        return (o.col_sort as unknown[])
          .map((sc, i) => validateSortConfig(sc, `col_sort[${i}]`))
          .filter((sc): sc is SortConfig => sc !== undefined);
      })()
    : validateSortConfig(o.col_sort, "col_sort");

  const showTotals =
    typeof o.show_totals === "boolean"
      ? o.show_totals
      : DEFAULT_CONFIG.show_totals;
  const rows = o.rows as string[];
  const columns = o.columns as string[];
  const values = o.values as string[];
  const syntheticMeasures = validateSyntheticMeasures(o.synthetic_measures);

  const allAggFields = [
    ...new Set([...values, ...getSyntheticSourceFields(syntheticMeasures)]),
  ];

  const result: PivotConfigV1 = {
    version: 1,
    rows,
    columns,
    values,
    auto_date_hierarchy:
      typeof o.auto_date_hierarchy === "boolean"
        ? o.auto_date_hierarchy
        : AUTO_DATE_HIERARCHY_DEFAULT,
    synthetic_measures: syntheticMeasures,
    aggregation: normalizeAggregationConfig(o.aggregation, allAggFields),
    show_totals: showTotals,
    show_row_totals: normalizeBoolOrList(o.show_row_totals, values, showTotals),
    show_column_totals: normalizeBoolOrList(
      o.show_column_totals,
      values,
      showTotals,
    ),
    empty_cell_value:
      typeof o.empty_cell_value === "string"
        ? o.empty_cell_value
        : DEFAULT_CONFIG.empty_cell_value,
    interactive:
      typeof o.interactive === "boolean"
        ? o.interactive
        : DEFAULT_CONFIG.interactive,
  };
  if (
    o.date_grains !== undefined &&
    typeof o.date_grains === "object" &&
    o.date_grains !== null &&
    !Array.isArray(o.date_grains)
  ) {
    const rawDateGrains = o.date_grains as Record<string, unknown>;
    const normalizedDateGrains = Object.fromEntries(
      Object.entries(rawDateGrains).sort(([a], [b]) => a.localeCompare(b)),
    );
    for (const [field, grain] of Object.entries(normalizedDateGrains)) {
      if (typeof field !== "string") {
        throw new Error("'date_grains' keys must be strings");
      }
      if (grain !== null && !DATE_GRAINS.includes(grain as DateGrain)) {
        throw new Error(
          `'date_grains["${field}"]' must be one of: ${DATE_GRAINS.join(", ")}, or null`,
        );
      }
    }
    result.date_grains = normalizedDateGrains as Record<
      string,
      DateGrain | null
    >;
  }
  if (o.filters !== undefined)
    result.filters = o.filters as Record<string, DimensionFilter>;
  if (rowSort && (!Array.isArray(rowSort) || rowSort.length > 0))
    result.row_sort = rowSort;
  if (colSort && (!Array.isArray(colSort) || colSort.length > 0))
    result.col_sort = colSort;
  if (o.subtotal_position !== undefined) {
    if (o.subtotal_position !== "top" && o.subtotal_position !== "bottom") {
      throw new Error(
        `'subtotal_position' must be "top" or "bottom", got ${JSON.stringify(o.subtotal_position)}`,
      );
    }
    result.subtotal_position = o.subtotal_position;
  }
  const subtotals = normalizeBoolOrList(
    o.show_subtotals,
    rows.slice(0, -1),
    false,
  );
  if (subtotals !== false) result.show_subtotals = subtotals;
  if (typeof o.repeat_row_labels === "boolean")
    result.repeat_row_labels = o.repeat_row_labels;
  if (o.row_layout !== undefined) {
    if (o.row_layout !== "table" && o.row_layout !== "hierarchy") {
      throw new Error('\'row_layout\' must be "table" or "hierarchy"');
    }
    result.row_layout = o.row_layout;
  }
  if (Array.isArray(o.collapsed_groups))
    result.collapsed_groups = o.collapsed_groups as string[];
  if (Array.isArray(o.collapsed_col_groups))
    result.collapsed_col_groups = o.collapsed_col_groups as string[];
  if (
    o.collapsed_temporal_groups &&
    typeof o.collapsed_temporal_groups === "object" &&
    !Array.isArray(o.collapsed_temporal_groups)
  )
    result.collapsed_temporal_groups = o.collapsed_temporal_groups as Record<
      string,
      string[]
    >;
  if (
    o.collapsed_temporal_row_groups &&
    typeof o.collapsed_temporal_row_groups === "object" &&
    !Array.isArray(o.collapsed_temporal_row_groups)
  )
    result.collapsed_temporal_row_groups =
      o.collapsed_temporal_row_groups as Record<string, string[]>;
  if (typeof o.sticky_headers === "boolean")
    result.sticky_headers = o.sticky_headers;
  if (o.value_order !== undefined) {
    if (
      !Array.isArray(o.value_order) ||
      !o.value_order.every((v) => typeof v === "string")
    ) {
      throw new Error("'value_order' must be an array of strings");
    }
    const reconciled = reconcileValueOrder(
      o.value_order as string[],
      result as PivotConfigV1,
    );
    const defaults = defaultValueOrder(result as PivotConfigV1);
    const isDefault =
      reconciled.length === defaults.length &&
      reconciled.every((id, i) => id === defaults[i]);
    if (!isDefault) {
      result.value_order = reconciled;
    }
  }
  if (
    o.show_values_as !== undefined &&
    typeof o.show_values_as === "object" &&
    !Array.isArray(o.show_values_as)
  ) {
    const VALID_SHOW_AS = new Set<string>([
      "raw",
      "pct_of_total",
      "pct_of_row",
      "pct_of_col",
      "diff_from_prev",
      "pct_diff_from_prev",
      "diff_from_prev_year",
      "pct_diff_from_prev_year",
      // 0.5.0 analytical modes
      "running_total",
      "pct_running_total",
      "rank",
      "pct_of_parent",
      "index",
    ]);
    const syntheticIds = new Set(syntheticMeasures.map((m) => m.id));
    const sva = o.show_values_as as Record<string, unknown>;
    for (const [k, v] of Object.entries(sva)) {
      if (syntheticIds.has(k)) {
        continue;
      }
      if (typeof v !== "string" || !VALID_SHOW_AS.has(v)) {
        throw new Error(
          `'show_values_as["${k}"]' must be one of: ${[...VALID_SHOW_AS].join(", ")}`,
        );
      }
    }
    result.show_values_as = Object.fromEntries(
      Object.entries(sva).filter(([k]) => !syntheticIds.has(k)),
    ) as Record<string, ShowValuesAs>;
  }
  if (Array.isArray(o.conditional_formatting)) {
    const VALID_CF_TYPES = new Set<string>([
      "color_scale",
      "data_bars",
      "threshold",
    ]);
    const cfRules = o.conditional_formatting as Record<string, unknown>[];
    for (let i = 0; i < cfRules.length; i++) {
      const rule = cfRules[i];
      if (typeof rule !== "object" || rule === null || Array.isArray(rule)) {
        throw new Error(`'conditional_formatting[${i}]' must be an object`);
      }
      const ruleType = (rule as Record<string, unknown>).type;
      if (typeof ruleType !== "string" || !VALID_CF_TYPES.has(ruleType)) {
        throw new Error(
          `'conditional_formatting[${i}].type' must be one of: ${[...VALID_CF_TYPES].join(", ")}`,
        );
      }
      const applyTo = (rule as Record<string, unknown>).apply_to;
      if (
        applyTo !== undefined &&
        (!Array.isArray(applyTo) ||
          !applyTo.every((v: unknown) => typeof v === "string"))
      ) {
        throw new Error(
          `'conditional_formatting[${i}].apply_to' must be an array of strings`,
        );
      }
      const scope = (rule as Record<string, unknown>).scope;
      if (scope !== undefined && scope !== "global" && scope !== "per_column") {
        throw new Error(
          `'conditional_formatting[${i}].scope' must be "global" or "per_column"`,
        );
      }
      if (ruleType === "color_scale") {
        const midValue = (rule as Record<string, unknown>).mid_value;
        if (midValue !== undefined && midValue !== null) {
          if (typeof midValue !== "number" || !Number.isFinite(midValue)) {
            throw new Error(
              `'conditional_formatting[${i}].mid_value' must be a finite number`,
            );
          }
          const midColor = (rule as Record<string, unknown>).mid_color;
          if (typeof midColor !== "string" || midColor.length === 0) {
            throw new Error(
              `'conditional_formatting[${i}].mid_value' requires 'mid_color'`,
            );
          }
        }
      }
    }
    result.conditional_formatting =
      cfRules as unknown as AnyConditionalFormatRule[];
  }
  if (
    o.number_format !== undefined &&
    typeof o.number_format === "object" &&
    !Array.isArray(o.number_format)
  ) {
    const nf = o.number_format as Record<string, unknown>;
    for (const [k, v] of Object.entries(nf)) {
      if (typeof v !== "string") {
        throw new Error(`'number_format["${k}"]' must be a string`);
      }
    }
    result.number_format = nf as Record<string, string>;
  }
  if (
    o.dimension_format !== undefined &&
    typeof o.dimension_format === "object" &&
    !Array.isArray(o.dimension_format)
  ) {
    const df = o.dimension_format as Record<string, unknown>;
    for (const [k, v] of Object.entries(df)) {
      if (typeof v !== "string") {
        throw new Error(`'dimension_format["${k}"]' must be a string`);
      }
    }
    result.dimension_format = df as Record<string, string>;
  }
  if (
    o.column_alignment !== undefined &&
    typeof o.column_alignment === "object" &&
    !Array.isArray(o.column_alignment)
  ) {
    const VALID_ALIGNMENTS = new Set<string>(["left", "center", "right"]);
    const ca = o.column_alignment as Record<string, unknown>;
    for (const [k, v] of Object.entries(ca)) {
      if (typeof v !== "string" || !VALID_ALIGNMENTS.has(v)) {
        throw new Error(
          `'column_alignment["${k}"]' must be one of: ${[...VALID_ALIGNMENTS].join(", ")}`,
        );
      }
    }
    result.column_alignment = ca as Record<string, "left" | "center" | "right">;
  }
  if (
    o.field_labels !== undefined &&
    typeof o.field_labels === "object" &&
    !Array.isArray(o.field_labels) &&
    o.field_labels !== null
  ) {
    const fl = o.field_labels as Record<string, unknown>;
    for (const [k, v] of Object.entries(fl)) {
      if (typeof v !== "string") {
        throw new Error(`'field_labels["${k}"]' must be a string`);
      }
    }
    result.field_labels = fl as Record<string, string>;
  }
  if (
    o.field_help !== undefined &&
    typeof o.field_help === "object" &&
    !Array.isArray(o.field_help) &&
    o.field_help !== null
  ) {
    const fh = o.field_help as Record<string, unknown>;
    for (const [k, v] of Object.entries(fh)) {
      if (typeof v !== "string") {
        throw new Error(`'field_help["${k}"]' must be a string`);
      }
    }
    result.field_help = fh as Record<string, string>;
  }
  if (
    o.field_widths !== undefined &&
    typeof o.field_widths === "object" &&
    !Array.isArray(o.field_widths) &&
    o.field_widths !== null
  ) {
    const VALID_PRESETS = new Set<string>(["small", "medium", "large"]);
    const fw = o.field_widths as Record<string, unknown>;
    for (const [k, v] of Object.entries(fw)) {
      if (typeof v === "string") {
        if (!VALID_PRESETS.has(v)) {
          throw new Error(
            `'field_widths["${k}"]' must be a positive number or one of: ${[...VALID_PRESETS].join(", ")}`,
          );
        }
      } else if (typeof v !== "number" || !Number.isFinite(v) || v <= 0) {
        throw new Error(
          `'field_widths["${k}"]' must be a positive number or one of: ${[...VALID_PRESETS].join(", ")}`,
        );
      }
    }
    result.field_widths = fw as Record<
      string,
      number | "small" | "medium" | "large"
    >;
  }
  if (
    o.field_renderers !== undefined &&
    typeof o.field_renderers === "object" &&
    !Array.isArray(o.field_renderers) &&
    o.field_renderers !== null
  ) {
    const fr = o.field_renderers as Record<string, unknown>;
    const validated: Record<string, CellRendererSpec> = {};
    for (const [k, raw] of Object.entries(fr)) {
      if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
        throw new Error(`'field_renderers["${k}"]' must be an object`);
      }
      const spec = raw as Record<string, unknown>;
      const type = spec.type;
      if (type === "link") {
        const entry: LinkRendererSpec = { type: "link" };
        if (spec.display_text !== undefined) {
          if (typeof spec.display_text !== "string") {
            throw new Error(
              `'field_renderers["${k}"].display_text' must be a string`,
            );
          }
          entry.display_text = spec.display_text;
        }
        validated[k] = entry;
      } else if (type === "image") {
        validated[k] = { type: "image" };
      } else if (type === "checkbox") {
        validated[k] = { type: "checkbox" };
      } else if (type === "text") {
        if (
          typeof spec.max_chars !== "number" ||
          !Number.isFinite(spec.max_chars) ||
          !Number.isInteger(spec.max_chars) ||
          spec.max_chars <= 0
        ) {
          throw new Error(
            `'field_renderers["${k}"].max_chars' must be a positive integer`,
          );
        }
        validated[k] = { type: "text", max_chars: spec.max_chars };
      } else {
        throw new Error(
          `'field_renderers["${k}"].type' must be one of: link, image, checkbox, text`,
        );
      }
    }
    result.field_renderers = validated;
  }
  // style is a Python-only field — pass it through as-is (no frontend validation needed).
  if (
    o.style !== undefined &&
    o.style !== null &&
    typeof o.style === "object"
  ) {
    result.style = o.style as PivotStyle;
  }
  if (
    o.filter_fields !== undefined &&
    (!Array.isArray(o.filter_fields) ||
      !(o.filter_fields as unknown[]).every((v) => typeof v === "string"))
  ) {
    throw new Error("'filter_fields' must be an array of strings");
  }
  if (
    Array.isArray(o.filter_fields) &&
    (o.filter_fields as string[]).length > 0
  )
    result.filter_fields = o.filter_fields as string[];
  if (typeof o.show_sections === "boolean")
    result.show_sections = o.show_sections;

  // top_n_filters and value_filters: structural checks only here (types, enum values).
  // Semantic validation (field/by references against declared dims/measures) is done
  // by validatePivotConfigRuntime() and by Python at call time.
  if (o.top_n_filters !== undefined && !Array.isArray(o.top_n_filters)) {
    throw new Error("'top_n_filters' must be an array");
  }
  if (Array.isArray(o.top_n_filters)) {
    const VALID_DIRECTIONS = new Set<string>(["top", "bottom"]);
    const VALID_AXES = new Set<string>(["rows", "columns"]);
    const filters = o.top_n_filters as Record<string, unknown>[];
    for (let i = 0; i < filters.length; i++) {
      const f = filters[i];
      if (typeof f !== "object" || f === null)
        throw new Error(`'top_n_filters[${i}]' must be an object`);
      if (typeof f.field !== "string")
        throw new Error(`'top_n_filters[${i}].field' must be a string`);
      if (typeof f.by !== "string")
        throw new Error(`'top_n_filters[${i}].by' must be a string`);
      if (!VALID_DIRECTIONS.has(f.direction as string))
        throw new Error(
          `'top_n_filters[${i}].direction' must be "top" or "bottom"`,
        );
      if (
        typeof f.n !== "number" ||
        !Number.isInteger(f.n) ||
        (f.n as number) < 1
      )
        throw new Error(`'top_n_filters[${i}].n' must be a positive integer`);
      if (f.axis !== undefined && !VALID_AXES.has(f.axis as string))
        throw new Error(
          `'top_n_filters[${i}].axis' must be "rows" or "columns"`,
        );
    }
    result.top_n_filters = filters as unknown as TopNFilter[];
  }

  if (o.value_filters !== undefined && !Array.isArray(o.value_filters)) {
    throw new Error("'value_filters' must be an array");
  }
  if (Array.isArray(o.value_filters)) {
    const VALID_OPS = new Set<string>([
      "gt",
      "gte",
      "lt",
      "lte",
      "eq",
      "neq",
      "between",
    ]);
    const VALID_AXES = new Set<string>(["rows", "columns"]);
    const filters = o.value_filters as Record<string, unknown>[];
    for (let i = 0; i < filters.length; i++) {
      const f = filters[i];
      if (typeof f !== "object" || f === null)
        throw new Error(`'value_filters[${i}]' must be an object`);
      if (typeof f.field !== "string")
        throw new Error(`'value_filters[${i}].field' must be a string`);
      if (typeof f.by !== "string")
        throw new Error(`'value_filters[${i}].by' must be a string`);
      if (!VALID_OPS.has(f.operator as string))
        throw new Error(
          `'value_filters[${i}].operator' must be one of: ${[...VALID_OPS].join(", ")}`,
        );
      if (typeof f.value !== "number")
        throw new Error(`'value_filters[${i}].value' must be a number`);
      if (f.operator === "between" && typeof f.value2 !== "number") {
        throw new Error(
          `'value_filters[${i}].value2' must be a number when operator is "between"`,
        );
      }
      if (f.value2 !== undefined && typeof f.value2 !== "number") {
        throw new Error(`'value_filters[${i}].value2' must be a number`);
      }
      if (f.axis !== undefined && !VALID_AXES.has(f.axis as string))
        throw new Error(
          `'value_filters[${i}].axis' must be "rows" or "columns"`,
        );
    }
    result.value_filters = filters as unknown as ValueFilter[];
  }

  if (o.values_axis !== undefined) {
    if (o.values_axis !== "columns" && o.values_axis !== "rows") {
      throw new Error(
        `'values_axis' must be "columns" or "rows", got ${JSON.stringify(o.values_axis)}`,
      );
    }
    result.values_axis = o.values_axis;
  }

  // member_groups: structural validation only; semantic checks (field in dims, no
  // overlap, no duplicate names) are enforced on the Python side at call time.
  if (o.member_groups !== undefined) {
    if (!Array.isArray(o.member_groups)) {
      throw new Error("'member_groups' must be an array");
    }
    const parsedGroups: MemberGroup[] = [];
    for (let i = 0; i < o.member_groups.length; i++) {
      const g = (o.member_groups as unknown[])[i];
      if (typeof g !== "object" || g === null || Array.isArray(g)) {
        throw new Error(`'member_groups[${i}]' must be an object`);
      }
      const obj = g as Record<string, unknown>;
      if (typeof obj.field !== "string" || obj.field.trim() === "") {
        throw new Error(
          `'member_groups[${i}].field' must be a non-empty string`,
        );
      }
      if (typeof obj.name !== "string" || obj.name.trim() === "") {
        throw new Error(
          `'member_groups[${i}].name' must be a non-empty string`,
        );
      }
      if (
        !Array.isArray(obj.members) ||
        (obj.members as unknown[]).some((m) => typeof m !== "string")
      ) {
        throw new Error(
          `'member_groups[${i}].members' must be an array of strings`,
        );
      }
      if ((obj.members as string[]).length < 2) {
        throw new Error(
          `'member_groups[${i}].members' must have at least 2 members`,
        );
      }
      parsedGroups.push({
        field: obj.field,
        name: obj.name,
        members: obj.members as string[],
      });
    }
    if (parsedGroups.length > 0) {
      result.member_groups = parsedGroups;
    }
  }

  // hierarchies: structural validation only; semantic checks (levels exist in
  // the data, names don't collide with columns) are enforced in Python.
  if (o.hierarchies !== undefined) {
    if (
      typeof o.hierarchies !== "object" ||
      o.hierarchies === null ||
      Array.isArray(o.hierarchies)
    ) {
      throw new Error("'hierarchies' must be an object");
    }
    const parsed: Record<string, string[]> = {};
    for (const [name, levels] of Object.entries(
      o.hierarchies as Record<string, unknown>,
    )) {
      if (
        !Array.isArray(levels) ||
        levels.length < 2 ||
        levels.some((l) => typeof l !== "string")
      ) {
        throw new Error(
          `'hierarchies[${JSON.stringify(name)}]' must be an array of at least 2 field names`,
        );
      }
      parsed[name] = [...(levels as string[])];
    }
    if (Object.keys(parsed).length > 0) result.hierarchies = parsed;
  }

  return result;
}

// ---------------------------------------------------------------------------
// Aggregator classification
// ---------------------------------------------------------------------------

/**
 * Each aggregator declares its class for correct totals/subtotals computation
 * and test dispatch:
 *
 * - additive:     grand_total == sum(row_totals) == sum(col_totals)
 * - idempotent:   grand_total == agg(all_records);
 *                 Min: grand_total <= min(row_totals)
 *                 Max: grand_total >= max(row_totals)
 * - non-additive: grand_total == agg(all_records), recomputed from raw data
 */
export type AggregatorClass = "additive" | "idempotent" | "non-additive";

export const AGGREGATOR_CLASS: Record<AggregationType, AggregatorClass> = {
  sum: "additive",
  count: "additive",
  min: "idempotent",
  max: "idempotent",
  avg: "non-additive",
  count_distinct: "non-additive",
  median: "non-additive",
  percentile_90: "non-additive",
  first: "non-additive",
  last: "non-additive",
};

// ---------------------------------------------------------------------------
// Totals-visibility helpers (shared by Toolbar + renderers)
// ---------------------------------------------------------------------------

export function showRowTotals(config: PivotConfigV1): boolean {
  if (config.columns.length === 0) return false;
  const v = config.show_row_totals ?? config.show_totals;
  if (Array.isArray(v)) return v.length > 0;
  return v;
}

export function showColumnTotals(config: PivotConfigV1): boolean {
  if (config.rows.length === 0) return false;
  const v = config.show_column_totals ?? config.show_totals;
  if (Array.isArray(v)) return v.length > 0;
  return v;
}

/** Check if subtotals should show for a specific row dimension. */
export function showSubtotalForDim(
  config: PivotConfigV1,
  dimName: string,
): boolean {
  const v = config.show_subtotals;
  if (v === undefined || v === false) return false;
  if (v === true) return true;
  return v.includes(dimName);
}

/** Check if a specific measure should appear in total cells on a given axis. */
export function showTotalForMeasure(
  config: PivotConfigV1,
  measure: string,
  axis: "row" | "col" | "grand",
): boolean {
  if (axis === "row" || axis === "grand") {
    const v = config.show_row_totals ?? config.show_totals;
    if (Array.isArray(v)) {
      if (!v.includes(measure)) return false;
    } else if (!v) return false;
  }
  if (axis === "col" || axis === "grand") {
    const v = config.show_column_totals ?? config.show_totals;
    if (Array.isArray(v)) {
      if (!v.includes(measure)) return false;
    } else if (!v) return false;
  }
  return true;
}

/**
 * Toggle a single item in a `boolean | string[]` field.
 * Returns the normalized next value.
 */
export function normalizeToggleList(
  current: boolean | string[] | undefined,
  allItems: string[],
  toggleItem: string,
): boolean | string[] {
  let list: string[];
  if (current === true || current === undefined) {
    list = allItems.filter((item) => item !== toggleItem);
  } else if (current === false) {
    list = [toggleItem];
  } else {
    list = current.includes(toggleItem)
      ? current.filter((item) => item !== toggleItem)
      : [...current, toggleItem];
  }
  if (list.length === 0) return false;
  if (list.length === allItems.length) return true;
  return list;
}

// ---------------------------------------------------------------------------
// Event payloads
// ---------------------------------------------------------------------------

/**
 * Payload fired by setTriggerValue("cell_click", payload).
 *
 * This is the canonical shape -- Python's CellClickPayload TypedDict must
 * mirror it exactly.
 */
export interface CellClickPayload {
  rowKey: string[];
  colKey: string[];
  value: number | null;
  filters: Record<string, string>;
  valueField?: string;
}

export interface PivotPerfAction {
  kind: "initial_mount" | "sort" | "filter" | "drilldown";
  elapsedMs: number;
  axis?: "row" | "col";
  field?: string;
  totalCount?: number;
}

export interface PivotPerfMetrics {
  parseMs: number;
  pivotComputeMs: number;
  renderMs: number;
  firstMountMs: number;
  sourceRows: number;
  sourceCols: number;
  totalRows: number;
  totalCols: number;
  totalCells: number;
  executionMode: "client_only" | "threshold_hybrid";
  needsVirtualization: boolean;
  columnsTruncated: boolean;
  truncatedColumnCount?: number;
  warnings: string[];
  lastAction?: PivotPerfAction;
}

// ---------------------------------------------------------------------------
// Column type detection (Arrow schema + Python supplement)
// ---------------------------------------------------------------------------

export type ColumnType =
  | "datetime"
  | "date"
  | "integer"
  | "float"
  | "string"
  | "boolean";

export type ColumnTypeMap = Map<string, ColumnType>;

// ---------------------------------------------------------------------------
// Null handling (developer constraint, passed via data channel)
// ---------------------------------------------------------------------------

export type NullHandlingMode = "exclude" | "zero" | "separate";

export type NullHandlingConfig =
  | NullHandlingMode
  | Record<string, NullHandlingMode>;

// ---------------------------------------------------------------------------
// Hybrid mode: server-computed totals sidecar
// ---------------------------------------------------------------------------

export interface HybridTotalEntry {
  key: string[];
  row?: string[];
  col?: string[];
  col_prefix?: string[];
  values: Record<string, number | null>;
}

export interface TemporalParentEntry {
  row?: string[];
  col: string[];
  field: string;
  grain: string;
  values: Record<string, number | null>;
}

export interface TemporalRowParentEntry {
  row: string[];
  col?: string[];
  field: string;
  grain: string;
  values: Record<string, number | null>;
}

export interface HybridTotals {
  sidecar_fingerprint: string;
  grand: Record<string, number | null>;
  row: HybridTotalEntry[];
  col: HybridTotalEntry[];
  col_prefix?: HybridTotalEntry[];
  col_prefix_grand?: HybridTotalEntry[];
  subtotals?: HybridTotalEntry[];
  cross_subtotals?: HybridTotalEntry[];
  temporal_parent?: TemporalParentEntry[];
  temporal_parent_grand?: TemporalParentEntry[];
  temporal_row_parent?: TemporalRowParentEntry[];
  temporal_row_parent_grand?: TemporalRowParentEntry[];
}

// ---------------------------------------------------------------------------
// Data shape passed from Python via `data={...}`
// ---------------------------------------------------------------------------

export interface PivotTableData {
  /** Arrow-serialized DataFrame (handled by CCv2 framework) */
  dataframe: unknown;
  /** Optional fixed height in pixels */
  height: number | null;
  /** Max height when height is null. Table scrolls once content exceeds this. */
  max_height?: number;
  /** Initial config from Python (also sent via default for state round-trip) */
  config: PivotConfigV1;
  /** Phase 2: null handling policy. Defaults to "exclude". */
  null_handling?: NullHandlingConfig;
  /** Phase 2: columns hidden from all UI. */
  hidden_attributes?: string[];
  /** Phase 2: columns hidden from the values/aggregators dropdown only. */
  hidden_from_aggregators?: string[];
  /** Phase 2: columns that cannot be reassigned between zones. */
  hidden_from_drag_drop?: string[];
  /** Phase 2: custom sort orderings per dimension. */
  sorters?: Record<string, string[]>;
  /** Phase 2: lock config controls while keeping header-menu exploration enabled. */
  locked?: boolean;
  /** Phase 2: max items shown in header-menu filter checklist. */
  menu_limit?: number;
  /** Phase 4: enable drill-down detail panel on cell click. */
  enable_drilldown?: boolean;
  /** When true, informational warning banners (virtualization, perf, hybrid reason) are hidden.
   *  Data-integrity banners (row truncation, column-cap) are always shown. */
  suppress_warnings?: boolean;
  /** Base filename (without extension) for exported files. */
  export_filename?: string;
  /** Performance execution mode used for this render path. */
  execution_mode?: "client_only" | "threshold_hybrid";
  /** Human-readable reason why the threshold_hybrid path was selected. */
  server_mode_reason?: string;
  /** Server-computed totals sidecar for non-decomposable aggs in hybrid mode. */
  hybrid_totals?: HybridTotals;
  /** Aggregation type remap for count/count_distinct leaf cells in hybrid mode. */
  hybrid_agg_remap?: Record<string, AggregationType>;
  /** Pre-computed unique resolved values for off-axis filter fields in hybrid mode.
   *  Absent in client_only mode — FilterPickerPopover falls back to pivotData.getUniqueValues(). */
  filter_field_values?: Record<string, string[]>;
  /** Server-provided drill-down rows (hybrid mode round-trip). */
  drilldown_records?: Record<string, unknown>[];
  /** Column names for server drill-down rows, in display order. */
  drilldown_columns?: string[];
  /** Total matching rows across all pages (hybrid drill-down). */
  drilldown_total_count?: number;
  /** Zero-based page index for the current drill-down slice. */
  drilldown_page?: number;
  /** Number of rows per page (set by the server). */
  drilldown_page_size?: number;
  /** Opaque request id echoed back from the latest hybrid drill-down response. */
  drilldown_request_id?: string;
  /** Original row count before hybrid pre-aggregation. */
  source_row_count?: number;
  /** Python-detected column types (covers drilldown-only and object-dtype temporal columns). */
  original_column_types?: Record<string, ColumnType>;
  /** Per-field adaptive date grain computed from the source-filtered DataFrame's date range. */
  adaptive_date_grains?: Record<string, DateGrain>;
  /**
   * The Python-side `key=` value forwarded through data_payload so the
   * frontend can use it as a stable localStorage namespace. Unlike `args.key`
   * (the auto-generated frontend key), this value is exactly what the developer
   * wrote in Python and stays constant across reruns even when other arguments
   * change.
   */
  instance_key?: string;
}

// ---------------------------------------------------------------------------
// State shape (keys in default={...})
// ---------------------------------------------------------------------------

export interface PivotTableState {
  config: PivotConfigV1;
  perf_metrics?: PivotPerfMetrics;
}

/** Abstraction over row-oriented `DataRecord[]` and columnar Arrow table access. */
export interface ColumnarDataSource {
  readonly numRows: number;
  getValue(rowIndex: number, fieldName: string): unknown;
  getColumnNames(): string[];
  getFloat64Column?(fieldName: string): Float64Array | null;
  getColumnTypes?(): ColumnTypeMap;
}
