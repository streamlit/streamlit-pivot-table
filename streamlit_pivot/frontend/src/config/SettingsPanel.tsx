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

import {
  type FC,
  type ReactElement,
  type ReactNode,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { createPortal } from "react-dom";
import {
  DndContext,
  DragOverlay,
  PointerSensor,
  useSensor,
  useSensors,
  pointerWithin,
  useDraggable,
  useDroppable,
  type DragStartEvent,
  type DragOverEvent,
  type DragEndEvent,
} from "@dnd-kit/core";
import {
  SortableContext,
  horizontalListSortingStrategy,
  arrayMove,
  useSortable,
} from "@dnd-kit/sortable";
import { CSS } from "@dnd-kit/utilities";
import {
  getDimensionLabel,
  getRenderedValueLabel,
  normalizeAggregationConfig,
  reconcileValueOrder,
  stringifyPivotConfig,
  getSyntheticSourceFields,
  pruneSortConfigByField,
  isValuesOnRows,
  isPeriodComparisonMode,
  type AggregationConfig,
  type AggregationType,
  type DimensionFilter,
  type PivotConfigV1,
  type RowLayout,
  type ShowValuesAs,
  type SyntheticMeasureConfig,
  showRowTotals as resolveShowRowTotals,
  showColumnTotals as resolveShowColumnTotals,
} from "../engine/types";
import type { PivotData } from "../engine/PivotData";
import {
  formatWithPattern,
  isSupportedFormatPattern,
} from "../engine/formatters";
import { compileFormula as compileFormulaFn } from "../engine/formulaParser";
import { useClickOutside } from "../shared/useClickOutside";
import { useListboxKeyboard } from "../shared/useListboxKeyboard";
import { FilterPickerPopover } from "../shared/FilterPickerPopover";
import styles from "./SettingsPanel.module.css";
import {
  applyHierarchyDefaults,
  collapseHierarchyFields,
  expandHierarchyFields,
  findHierarchyForLevel,
  getHierarchies,
  getHierarchyConflict,
  isHierarchyName,
  removeHierarchyLevels,
} from "../engine/hierarchies";
import HierarchyIcon, { hierarchyTitle } from "../shared/HierarchyIcon";

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const FIELD_SEARCH_THRESHOLD = 8;

const AGG_ICONS: Record<AggregationType, string> = {
  sum: "+",
  avg: "Σ",
  count: "#",
  min: "↓",
  max: "↑",
  count_distinct: "∅",
  median: "M̃",
  percentile_90: "P₉₀",
  first: "⇤",
  last: "⇥",
};

const AGG_LABELS: Record<AggregationType, string> = {
  sum: "Sum",
  avg: "Avg",
  count: "Count",
  min: "Min",
  max: "Max",
  count_distinct: "Count Distinct",
  median: "Median",
  percentile_90: "90th Percentile",
  first: "First",
  last: "Last",
};

const BASIC_AGGS: readonly AggregationType[] = [
  "sum",
  "avg",
  "count",
  "min",
  "max",
];
const ADVANCED_AGGS: readonly AggregationType[] = [
  "count_distinct",
  "median",
  "percentile_90",
  "first",
  "last",
];

const SYNTHETIC_FORMAT_PRESETS = [
  { label: "Percent", value: ".1%" },
  { label: "Currency", value: "$,.0f" },
  { label: "Number", value: ",.2f" },
] as const;
const SYNTHETIC_OPERATION_OPTIONS = [
  { value: "sum_over_sum", label: "Ratio of sums" },
  { value: "difference", label: "Difference of sums" },
  { value: "formula", label: "Formula" },
] as const;
const SYNTHETIC_FORMAT_PREVIEW_NUMBER = 12345.678;
const SYNTHETIC_FORMAT_PREVIEW_PERCENT = 0.1234;
const ROW_LAYOUT_OPTIONS = [
  { value: "table", label: "Table" },
  { value: "hierarchy", label: "Hierarchy" },
] as const satisfies readonly BuilderSelectOption<RowLayout>[];

type ZoneKey = "rows" | "columns" | "values" | "filters";

// ---------------------------------------------------------------------------
// DnD routing logic (extracted for testability)
// ---------------------------------------------------------------------------

export interface DragEndParams {
  activeData: { zone?: string; field?: string } | undefined;
  overId: string | number;
  overData: { zone?: string; type?: string; field?: string } | undefined;
}

export type DragEndAction =
  | { type: "reorder"; zone: ZoneKey; field: string; overField: string }
  | { type: "cross-zone"; field: string; fromZone: ZoneKey; toZone: ZoneKey }
  | { type: "add-from-available"; field: string; toZone: ZoneKey }
  | null;

export interface CanDropFieldToZoneParams {
  field: string;
  fromZone?: ZoneKey;
  toZone: ZoneKey;
  numericFields: Set<string>;
  rowFields: string[];
  columnFields: string[];
}

export function resolveDragEnd(params: DragEndParams): DragEndAction {
  const { activeData, overId, overData } = params;
  const sourceZone = activeData?.zone as ZoneKey | undefined;
  const field = activeData?.field;
  if (!field) return null;

  let targetZone: ZoneKey | undefined;
  if (overData?.type === "container") {
    targetZone = String(overId).replace("sp-zone-", "") as ZoneKey;
  } else {
    targetZone = overData?.zone as ZoneKey | undefined;
  }
  if (!targetZone) return null;

  if (sourceZone && sourceZone === targetZone) {
    const overField = overData?.field;
    if (!overField || overField === field) return null;
    return { type: "reorder", zone: targetZone, field, overField };
  }
  if (sourceZone && sourceZone !== targetZone) {
    return {
      type: "cross-zone",
      field,
      fromZone: sourceZone,
      toZone: targetZone,
    };
  }
  return { type: "add-from-available", field, toZone: targetZone };
}

export function canDropFieldToZone({
  field,
  fromZone,
  toZone,
  numericFields,
  rowFields,
  columnFields,
}: CanDropFieldToZoneParams): boolean {
  if (toZone === "values" && !numericFields.has(field)) return false;
  if (
    toZone === "rows" &&
    fromZone !== "columns" &&
    columnFields.includes(field)
  )
    return false;
  if (toZone === "columns" && fromZone !== "rows" && rowFields.includes(field))
    return false;
  return true;
}

// ---------------------------------------------------------------------------
// Config cleanup utility
// ---------------------------------------------------------------------------

/**
 * Computes a cleaned config by diffing old and new zone assignments and
 * pruning stale derived config (aggregation, show_values_as, sorts, CF, etc).
 * This mirrors the cleanup logic in applyDragMove but works on bulk changes.
 */
export function cleanupConfigAfterFieldChanges(
  oldConfig: PivotConfigV1,
  newConfig: PivotConfigV1,
): PivotConfigV1 {
  let updated = { ...newConfig };

  // Normalize aggregation for current values + formula source fields
  const allAggFields = [
    ...new Set([
      ...updated.values,
      ...getSyntheticSourceFields(updated.synthetic_measures),
    ]),
  ];
  updated.aggregation = normalizeAggregationConfig(
    updated.aggregation,
    allAggFields,
  );

  // Synthetic measures removed — prune analytical filters whose "by" references
  // a removed synthetic ID. Must run before the values-removed loop so both raw
  // and synthetic by-refs are cleaned up in a single pass.
  const oldSyntheticIds = new Set(
    (oldConfig.synthetic_measures ?? []).map((m) => m.id),
  );
  const newSyntheticIds = new Set(
    (updated.synthetic_measures ?? []).map((m) => m.id),
  );
  const removedSyntheticIds = [...oldSyntheticIds].filter(
    (id) => !newSyntheticIds.has(id),
  );
  if (removedSyntheticIds.length > 0) {
    const removedSet = new Set(removedSyntheticIds);
    if (updated.top_n_filters) {
      updated.top_n_filters = updated.top_n_filters.filter(
        (f) => !removedSet.has(f.by),
      );
      if (updated.top_n_filters.length === 0) delete updated.top_n_filters;
    }
    if (updated.value_filters) {
      updated.value_filters = updated.value_filters.filter(
        (f) => !removedSet.has(f.by),
      );
      if (updated.value_filters.length === 0) delete updated.value_filters;
    }
  }

  // Fields removed from values
  const oldValues = new Set(oldConfig.values);
  const newValues = new Set(updated.values);
  const removedFromValues = [...oldValues].filter((f) => !newValues.has(f));

  for (const field of removedFromValues) {
    if (updated.show_values_as?.[field]) {
      updated.show_values_as = { ...updated.show_values_as };
      delete updated.show_values_as[field];
    }
    if (Array.isArray(updated.show_row_totals)) {
      const pruned = updated.show_row_totals.filter((f) => f !== field);
      updated.show_row_totals = pruned.length > 0 ? pruned : false;
    }
    if (Array.isArray(updated.show_column_totals)) {
      const pruned = updated.show_column_totals.filter((f) => f !== field);
      updated.show_column_totals = pruned.length > 0 ? pruned : false;
    }
    {
      const rs = pruneSortConfigByField(updated.row_sort, {
        valueField: field,
      });
      if (rs === undefined) delete updated.row_sort;
      else updated.row_sort = rs;
    }
    {
      const cs = pruneSortConfigByField(updated.col_sort, {
        valueField: field,
      });
      if (cs === undefined) delete updated.col_sort;
      else updated.col_sort = cs;
    }
    if (updated.conditional_formatting) {
      updated.conditional_formatting = updated.conditional_formatting
        .map((rule) => {
          if (!rule.apply_to.includes(field)) return rule;
          return {
            ...rule,
            apply_to: rule.apply_to.filter((f) => f !== field),
          };
        })
        .filter((rule) => rule.apply_to.length > 0);
    }
    // Prune analytical filters whose "by" measure was removed.
    if (updated.top_n_filters) {
      updated.top_n_filters = updated.top_n_filters.filter(
        (f) => f.by !== field,
      );
      if (updated.top_n_filters.length === 0) delete updated.top_n_filters;
    }
    if (updated.value_filters) {
      updated.value_filters = updated.value_filters.filter(
        (f) => f.by !== field,
      );
      if (updated.value_filters.length === 0) delete updated.value_filters;
    }
  }

  // Fields removed from rows
  const oldRows = new Set(oldConfig.rows);
  const newRows = new Set(updated.rows);
  const rowsChanged = oldConfig.rows.join(",") !== updated.rows.join(",");
  if (rowsChanged) {
    const removedFromRows = [...oldRows].filter((f) => !newRows.has(f));
    for (const field of removedFromRows) {
      const rs = pruneSortConfigByField(updated.row_sort, {
        dimensionField: field,
        isFirstAxisDim: oldConfig.rows[0] === field,
      });
      if (rs === undefined) delete updated.row_sort;
      else updated.row_sort = rs;
    }
    // Prune analytical filters on removed row dimension fields.
    if (removedFromRows.length > 0) {
      const removedRowSet = new Set(removedFromRows);
      if (updated.top_n_filters) {
        updated.top_n_filters = updated.top_n_filters.filter(
          (f) => !((f.axis ?? "rows") === "rows" && removedRowSet.has(f.field)),
        );
        if (updated.top_n_filters.length === 0) delete updated.top_n_filters;
      }
      if (updated.value_filters) {
        updated.value_filters = updated.value_filters.filter(
          (f) => !((f.axis ?? "rows") === "rows" && removedRowSet.has(f.field)),
        );
        if (updated.value_filters.length === 0) delete updated.value_filters;
      }
    }

    // Validate show_subtotals against the eligible dimensions (all rows
    // except the last, matching runtime normalization in types.ts).
    if (Array.isArray(updated.show_subtotals)) {
      const eligible = new Set(updated.rows.slice(0, -1));
      const pruned = (updated.show_subtotals as string[]).filter((f) =>
        eligible.has(f),
      );
      updated.show_subtotals = pruned.length > 0 ? pruned : false;
    }

    delete updated.collapsed_groups;
  }

  // Fields removed from columns
  const oldCols = new Set(oldConfig.columns);
  const newCols = new Set(updated.columns);
  const colsChanged = oldConfig.columns.join(",") !== updated.columns.join(",");
  if (colsChanged) {
    const removedFromCols = [...oldCols].filter((f) => !newCols.has(f));
    for (const field of removedFromCols) {
      const cs = pruneSortConfigByField(updated.col_sort, {
        dimensionField: field,
        isFirstAxisDim: oldConfig.columns[0] === field,
      });
      if (cs === undefined) delete updated.col_sort;
      else updated.col_sort = cs;
    }
    // Prune analytical filters on removed column dimension fields.
    if (removedFromCols.length > 0) {
      const removedColSet = new Set(removedFromCols);
      if (updated.top_n_filters) {
        updated.top_n_filters = updated.top_n_filters.filter(
          (f) => !(f.axis === "columns" && removedColSet.has(f.field)),
        );
        if (updated.top_n_filters.length === 0) delete updated.top_n_filters;
      }
      if (updated.value_filters) {
        updated.value_filters = updated.value_filters.filter(
          (f) => !(f.axis === "columns" && removedColSet.has(f.field)),
        );
        if (updated.value_filters.length === 0) delete updated.value_filters;
      }
    }
    delete updated.collapsed_col_groups;
  }

  // Fields removed from filter_fields — apply dual-role cleanup:
  // Only clear config.filters[field] if the field is not also in rows or columns.
  const oldFilterFields = new Set(oldConfig.filter_fields ?? []);
  const newFilterFields = new Set(updated.filter_fields ?? []);
  const removedFromFilters = [...oldFilterFields].filter(
    (f) => !newFilterFields.has(f),
  );
  if (removedFromFilters.length > 0 && updated.filters) {
    const rowColSet = new Set([...updated.rows, ...updated.columns]);
    let updatedFilters = { ...updated.filters };
    let changed = false;
    for (const field of removedFromFilters) {
      if (!rowColSet.has(field) && field in updatedFilters) {
        delete updatedFilters[field];
        changed = true;
      }
    }
    if (changed) {
      updated.filters =
        Object.keys(updatedFilters).length > 0 ? updatedFilters : undefined;
    }
  }

  return updated;
}

// ---------------------------------------------------------------------------
// Props
// ---------------------------------------------------------------------------

export interface SettingsPanelProps {
  /** Stable per-instance key forwarded from the component framework; used to namespace the localStorage entry for the available-fields container height. */
  instanceKey?: string;
  config: PivotConfigV1;
  allColumns: string[];
  numericColumns: string[];
  syntheticSourceColumns?: string[];
  onConfigChange: (config: PivotConfigV1) => void;
  locked?: boolean;
  frozenColumns?: Set<string>;
  showStickyToggle?: boolean;
  /** Externally controlled open state (managed by Toolbar). */
  open: boolean;
  onClose: () => void;
  /** Ref to an ancestor element that should NOT trigger click-outside close (e.g. the settings button wrapper). */
  excludeRef?: React.RefObject<HTMLElement | null>;
  /** PivotData instance — used to supply unique values to the filter picker in the Filters zone. */
  pivotData?: PivotData;
  /** Pre-computed unique values sidecar for off-axis fields (hybrid mode). */
  filterFieldValues?: Record<string, string[]>;
  /** Top-level portal target for picker popovers (should be PivotRoot's container so CSS vars
   *  are inherited and the picker escapes the Settings panel's stacking context). */
  pickerPortalTarget?: Element | null;
  /** Opens the GroupManagerDialog for the given row/col dimension field. */
  onOpenGroupManager?: (field: string) => void;
  /**
   * Render the panel docked beside the table (portaled into `dockTarget`)
   * instead of as a popover. A docked panel stays open on outside clicks and
   * Apply, and re-syncs its draft when the config changes externally.
   */
  docked?: boolean;
  /** Element the docked panel is portaled into (PivotRoot's dock slot). */
  dockTarget?: Element | null;
  /** Toggle docked/popover mode. When omitted, the dock toggle is hidden. */
  onToggleDocked?: () => void;
  /**
   * Apply every change as it's made instead of staging it until Apply. The
   * panel stays open and keeps its draft in sync with the applied config.
   */
  autoApply?: boolean;
  /** Toggle auto-apply. When omitted, the auto-apply checkbox is hidden. */
  onToggleAutoApply?: () => void;
}

/**
 * Delay before an auto-applied change is sent, so a burst of edits (several
 * checkbox clicks, a drag followed by a reorder) causes one update — and, in
 * threshold_hybrid mode, one server rerun.
 */
export const AUTO_APPLY_DELAY_MS = 300;

/**
 * Fingerprint of only the config fields the panel stages locally. A docked
 * panel re-syncs its draft when these change, but not on unrelated changes
 * such as sorting or expanding groups in the table.
 */
function panelFieldsFingerprint(config: PivotConfigV1): string {
  return JSON.stringify([
    config.rows,
    config.columns,
    config.values,
    config.aggregation,
    config.show_values_as ?? null,
    config.synthetic_measures ?? null,
    config.value_order ?? null,
    config.show_totals ?? null,
    config.show_row_totals ?? null,
    config.show_column_totals ?? null,
    config.show_subtotals ?? null,
    config.row_layout ?? null,
    config.repeat_row_labels ?? null,
    config.sticky_headers ?? null,
    config.values_axis ?? null,
    config.filter_fields ?? null,
    config.filters ?? null,
  ]);
}

// ---------------------------------------------------------------------------
// Sub-components
// ---------------------------------------------------------------------------

const ZONE_SEPARATOR = "::sp::";

function makeZoneItemId(zone: string, field: string): string {
  return `${zone}${ZONE_SEPARATOR}${field}`;
}

function parseZoneItemId(id: string): { zone: string; field: string } {
  const idx = id.indexOf(ZONE_SEPARATOR);
  if (idx === -1) return { zone: "", field: id };
  return {
    zone: id.slice(0, idx),
    field: id.slice(idx + ZONE_SEPARATOR.length),
  };
}

const GripDotsIcon: FC = () => (
  <svg
    className={styles.dragHandle}
    width="8"
    height="14"
    viewBox="0 0 8 14"
    fill="currentColor"
    aria-hidden="true"
  >
    <circle cx="2" cy="2" r="1.2" />
    <circle cx="6" cy="2" r="1.2" />
    <circle cx="2" cy="7" r="1.2" />
    <circle cx="6" cy="7" r="1.2" />
    <circle cx="2" cy="12" r="1.2" />
    <circle cx="6" cy="12" r="1.2" />
  </svg>
);

const PANEL_ICON_PROPS = {
  "aria-hidden": true,
  width: 14,
  height: 14,
  viewBox: "0 0 24 24",
  fill: "none",
  stroke: "currentColor",
  strokeWidth: 2,
  strokeLinecap: "round",
  strokeLinejoin: "round",
} as const;

/** Window with a right-hand sidebar: "dock beside table". */
const DockIcon: FC = () => (
  <svg {...PANEL_ICON_PROPS}>
    <rect x="3" y="4" width="18" height="16" rx="2" />
    <path d="M15 4v16" />
  </svg>
);

/** Window with a floating card: "show as popover". */
const UndockIcon: FC = () => (
  <svg {...PANEL_ICON_PROPS}>
    <rect x="3" y="4" width="18" height="16" rx="2" />
    <rect x="11" y="8" width="7" height="6" rx="1" />
  </svg>
);

const CloseIcon: FC = () => (
  <svg {...PANEL_ICON_PROPS}>
    <path d="M6 6l12 12M18 6L6 18" />
  </svg>
);

const DropdownIcon: FC = () => (
  <svg
    aria-hidden="true"
    width="14"
    height="14"
    viewBox="0 0 14 14"
    fill="none"
  >
    <path
      d="M3.5 5.25L7 8.75L10.5 5.25"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinecap="round"
      strokeLinejoin="round"
    />
  </svg>
);

// -- Sortable chip inside a zone --

interface ZoneChipProps {
  id: string;
  zone: ZoneKey;
  field: string;
  /** Optional display-name override (e.g. from column_config.label or
   * temporal-grain suffix). Falls back to `field` when absent/blank. */
  displayLabel?: string;
  isFrozen?: boolean;
  isValues?: boolean;
  aggLabel?: string;
  onRemove: (field: string) => void;
  menuItems: { label: string; action: () => void }[];
  aggregationControl?: ReactNode;
  /** Number of active groups for this dimension (>0 shows badge). */
  groupCount?: number;
  /** Opens the GroupManagerDialog for this field when the badge is clicked. */
  onOpenGroupManager?: () => void;
  /** Levels when this chip stands for a hierarchy (shows a tree icon). */
  hierarchyLevels?: readonly string[];
}

const ZoneChip: FC<ZoneChipProps> = ({
  id,
  zone,
  field,
  displayLabel,
  isFrozen,
  isValues,
  aggLabel,
  onRemove,
  menuItems,
  aggregationControl,
  groupCount,
  onOpenGroupManager,
  hierarchyLevels,
}): ReactElement => {
  const [menuOpen, setMenuOpen] = useState(false);
  const chipRef = useRef<HTMLSpanElement>(null);
  const isDragDisabled = !!isFrozen;
  const {
    attributes,
    listeners,
    setNodeRef,
    transform,
    transition,
    isDragging,
  } = useSortable({
    id,
    disabled: isDragDisabled,
    data: { zone, field },
  });

  const style: React.CSSProperties = {
    transform: CSS.Transform.toString(transform),
    transition,
    opacity: isDragging ? 0.3 : undefined,
  };

  useClickOutside(chipRef, () => setMenuOpen(false), menuOpen);

  return (
    <span
      ref={(node) => {
        setNodeRef(node);
        (chipRef as React.MutableRefObject<HTMLSpanElement | null>).current =
          node;
      }}
      className={`${styles.zoneChip} ${isDragging ? styles.zoneChipDragging : ""} ${isFrozen ? styles.zoneChipFrozen : ""}`}
      style={style}
      {...attributes}
      {...(isDragDisabled ? {} : listeners)}
      data-testid={`settings-${zone}-chip-${field}`}
      title={
        hierarchyLevels ? hierarchyTitle(field, hierarchyLevels) : undefined
      }
    >
      {!isFrozen && <GripDotsIcon />}
      {hierarchyLevels && (
        <HierarchyIcon testId={`settings-${zone}-hierarchy-icon-${field}`} />
      )}
      {displayLabel ?? field}
      {isValues && aggLabel && (
        <span className={styles.chipAggLabel}>({aggLabel})</span>
      )}
      {groupCount !== undefined && groupCount > 0 && (
        <button
          type="button"
          className={styles.chipGroupBadge}
          onClick={(e) => {
            e.stopPropagation();
            onOpenGroupManager?.();
          }}
          aria-label={`${groupCount} group${groupCount !== 1 ? "s" : ""} — click to manage`}
          data-testid={`settings-${zone}-groups-${field}`}
        >
          <span className={styles.chipGroupBadgeIcon}>⊞</span>
          <span className={styles.chipGroupBadgeCount}>{groupCount}</span>
        </button>
      )}
      {aggregationControl}
      {!isFrozen && menuItems.length > 0 && (
        <button
          type="button"
          className={styles.chipMenuBtn}
          onClick={(e) => {
            e.stopPropagation();
            setMenuOpen((v) => !v);
          }}
          aria-label={`Actions for ${field}`}
          data-testid={`settings-${zone}-menu-${field}`}
        >
          ▾
        </button>
      )}
      {!isFrozen && (
        <button
          type="button"
          className={styles.chipRemoveBtn}
          onClick={(e) => {
            e.stopPropagation();
            onRemove(field);
          }}
          aria-label={`Remove ${field}`}
          data-testid={`settings-${zone}-remove-${field}`}
        >
          ×
        </button>
      )}
      {menuOpen && menuItems.length > 0 && (
        <div className={styles.addMenu}>
          {menuItems.map((item) => (
            <button
              key={item.label}
              type="button"
              className={styles.addMenuItem}
              onClick={(e) => {
                e.stopPropagation();
                item.action();
                setMenuOpen(false);
              }}
            >
              {item.label}
            </button>
          ))}
        </div>
      )}
    </span>
  );
};

// -- Filter zone chip: full-chip picker trigger + × remove --

interface FilterZoneChipProps {
  id: string;
  field: string;
  displayLabel?: string;
  /** Staged filter for this field (from localFilters). */
  filter: DimensionFilter | undefined;
  uniqueValues: string[];
  onFilterChange: (field: string, filter: DimensionFilter | undefined) => void;
  onRemove: (field: string) => void;
  /** Element to portal the picker into (for CSS var inheritance). */
  portalTarget?: Element | null;
}

const FilterZoneChip: FC<FilterZoneChipProps> = ({
  id,
  field,
  displayLabel,
  filter,
  uniqueValues,
  onFilterChange,
  onRemove,
  portalTarget,
}): ReactElement => {
  const [pickerOpen, setPickerOpen] = useState(false);
  const [anchorRect, setAnchorRect] = useState<DOMRect | null>(null);
  const chipRef = useRef<HTMLSpanElement>(null);

  const {
    attributes,
    listeners,
    setNodeRef,
    transform,
    transition,
    isDragging,
  } = useSortable({ id, data: { zone: "filters", field } });

  const style: React.CSSProperties = {
    transform: CSS.Transform.toString(transform),
    transition,
    opacity: isDragging ? 0.3 : undefined,
  };

  const isActive = !!filter;

  const handleChipClick = useCallback(
    (e: React.MouseEvent<HTMLSpanElement>) => {
      if (pickerOpen) {
        setPickerOpen(false);
        setAnchorRect(null);
      } else {
        setPickerOpen(true);
        setAnchorRect(e.currentTarget.getBoundingClientRect());
      }
    },
    [pickerOpen],
  );

  // Keep picker anchored to the chip while scrolling — mirrors InlineAggPicker behavior.
  useEffect(() => {
    if (!pickerOpen || !chipRef.current) return;
    const el = chipRef.current;
    const update = () => {
      if (el.isConnected) setAnchorRect(el.getBoundingClientRect());
    };
    window.addEventListener("scroll", update, true);
    window.addEventListener("resize", update);
    return () => {
      window.removeEventListener("scroll", update, true);
      window.removeEventListener("resize", update);
    };
  }, [pickerOpen]);

  const handlePickerChange = useCallback(
    (newFilter: DimensionFilter | undefined) => {
      onFilterChange(field, newFilter);
    },
    [field, onFilterChange],
  );

  const handlePickerClose = useCallback(() => {
    setPickerOpen(false);
    setAnchorRect(null);
  }, []);

  return (
    <span
      ref={(node) => {
        setNodeRef(node);
        (chipRef as React.MutableRefObject<HTMLSpanElement | null>).current =
          node;
      }}
      className={`${styles.zoneChip} ${styles.zoneChipFilter} ${isDragging ? styles.zoneChipDragging : ""} ${isActive ? styles.zoneChipActive : ""}`}
      style={style}
      {...attributes}
      {...listeners}
      onClick={handleChipClick}
      data-testid={`settings-filters-chip-${field}`}
    >
      <GripDotsIcon />
      <span>{displayLabel ?? field}</span>
      {/* ▾ button — visually identical to chipMenuBtn on Values chips; clicks bubble to outer span */}
      <button
        type="button"
        className={styles.chipMenuBtn}
        tabIndex={-1}
        aria-hidden="true"
      >
        ▾
      </button>
      <button
        type="button"
        className={styles.chipRemoveBtn}
        onClick={(e) => {
          e.stopPropagation();
          onRemove(field);
        }}
        aria-label={`Remove ${field}`}
        data-testid={`settings-filters-remove-${field}`}
      >
        ×
      </button>
      {pickerOpen && anchorRect && (
        <FilterPickerPopover
          field={field}
          filter={filter}
          uniqueValues={uniqueValues}
          onFilterChange={handlePickerChange}
          onClose={handlePickerClose}
          anchorRect={anchorRect}
          portalTarget={portalTarget}
        />
      )}
    </span>
  );
};

// -- Sortable synthetic (fx) measure chip, preserving SettingsPanel visuals --

interface SortableSyntheticZoneChipProps {
  id: string;
  syntheticId: string;
  label: string;
  onEdit: () => void;
  onRemove: (syntheticId: string) => void;
}

const SortableSyntheticZoneChip: FC<SortableSyntheticZoneChipProps> = ({
  id,
  syntheticId,
  label,
  onEdit,
  onRemove,
}): ReactElement => {
  const {
    attributes,
    listeners,
    setNodeRef,
    transform,
    transition,
    isDragging,
  } = useSortable({
    id,
    data: { type: "synthetic", syntheticId },
  });

  const style: React.CSSProperties = {
    transform: CSS.Transform.toString(transform),
    transition,
    opacity: isDragging ? 0.3 : undefined,
  };

  return (
    <span
      ref={setNodeRef}
      className={`${styles.syntheticChip} ${isDragging ? styles.zoneChipDragging : ""}`}
      style={style}
      {...attributes}
      {...listeners}
      data-testid={`settings-synthetic-${syntheticId}`}
    >
      <GripDotsIcon />
      <span className={styles.syntheticIcon}>fx</span>
      {label}
      <button
        type="button"
        className={styles.chipMenuBtn}
        onMouseDown={(e) => e.stopPropagation()}
        onClick={(e) => {
          e.stopPropagation();
          onEdit();
        }}
        aria-label={`Edit ${label}`}
      >
        ✎
      </button>
      <button
        type="button"
        className={styles.chipRemoveBtn}
        onMouseDown={(e) => e.stopPropagation()}
        onClick={(e) => {
          e.stopPropagation();
          onRemove(syntheticId);
        }}
        aria-label={`Remove ${label}`}
      >
        ×
      </button>
    </span>
  );
};

// -- Droppable zone area --

interface DropZoneProps {
  zoneId: ZoneKey;
  children: React.ReactNode;
  isActive?: boolean;
  isInvalid?: boolean;
  invalidMessage?: string;
}

const DropZone: FC<DropZoneProps> = ({
  zoneId,
  children,
  isActive,
  isInvalid,
  invalidMessage,
}): ReactElement => {
  const { setNodeRef } = useDroppable({
    id: `sp-zone-${zoneId}`,
    data: { type: "container", zone: zoneId },
  });
  return (
    <div
      ref={setNodeRef}
      className={`${styles.zoneArea} ${isActive ? styles.zoneAreaActive : ""} ${isInvalid ? styles.zoneAreaInvalid : ""}`}
      data-testid={`settings-zone-${zoneId}`}
    >
      {children}
      {isInvalid && invalidMessage && (
        <span className={styles.zoneInvalidHint}>{invalidMessage}</span>
      )}
    </div>
  );
};

// -- Draggable chip for available fields pool --

interface DraggableAvailableChipProps {
  field: string;
  displayLabel?: string;
  onToggleMenu: () => void;
  chipRef?: (el: HTMLSpanElement | null) => void;
  isAssigned?: boolean;
  /** Levels when this chip stands for a hierarchy (shows a tree icon). */
  hierarchyLevels?: readonly string[];
}

const DraggableAvailableChip: FC<DraggableAvailableChipProps> = ({
  field,
  displayLabel,
  onToggleMenu,
  chipRef,
  isAssigned,
  hierarchyLevels,
}): ReactElement => {
  const { attributes, listeners, setNodeRef, isDragging } = useDraggable({
    id: `available-${field}`,
    data: { field },
  });
  return (
    <span
      ref={(node) => {
        setNodeRef(node);
        chipRef?.(node);
      }}
      className={`${styles.availableChip} ${isAssigned ? styles.availableChipAssigned : ""} ${isDragging ? styles.availableChipDragging : ""}`}
      onClick={onToggleMenu}
      data-testid={`settings-available-${field}`}
      title={
        hierarchyLevels ? hierarchyTitle(field, hierarchyLevels) : undefined
      }
      {...attributes}
      {...listeners}
    >
      <GripDotsIcon />
      {hierarchyLevels && (
        <HierarchyIcon testId={`settings-available-hierarchy-icon-${field}`} />
      )}
      {displayLabel ?? field}
    </span>
  );
};

// ---------------------------------------------------------------------------
// Shared singleton: ensures only one inline picker is open at a time.
// ---------------------------------------------------------------------------
let _activePicker: (() => void) | null = null;

function claimPickerFocus(closeSelf: () => void): void {
  if (_activePicker && _activePicker !== closeSelf) {
    _activePicker(); // close the currently open picker
  }
  _activePicker = closeSelf;
}

function releasePickerFocus(closeSelf: () => void): void {
  if (_activePicker === closeSelf) {
    _activePicker = null;
  }
}

// -- Inline aggregation picker for value chips --

export interface InlineAggPickerProps {
  field: string;
  value: AggregationType;
  onChange: (field: string, agg: AggregationType) => void;
  portalTarget?: HTMLElement | null;
  testIdPrefix?: string;
  triggerVariant?: "full" | "chevron";
}

export const InlineAggPicker: FC<InlineAggPickerProps> = ({
  field,
  value,
  onChange,
  portalTarget,
  testIdPrefix = "settings-agg",
  triggerVariant = "full",
}): ReactElement => {
  const [open, setOpen] = useState(false);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const dropdownRef = useRef<HTMLDivElement>(null);
  const [pos, setPos] = useState({ top: 0, left: 0 });
  const closeSelfAgg = useCallback(() => setOpen(false), []);

  useEffect(() => {
    if (!open) return;
    const handleClickOutside = (e: MouseEvent) => {
      if (
        dropdownRef.current &&
        !dropdownRef.current.contains(e.target as Node) &&
        triggerRef.current &&
        !triggerRef.current.contains(e.target as Node)
      ) {
        setOpen(false);
        releasePickerFocus(closeSelfAgg);
      }
    };
    const updatePosition = () => {
      if (triggerRef.current) {
        const rect = triggerRef.current.getBoundingClientRect();
        setPos({ top: rect.bottom + 2, left: rect.left });
      }
    };
    document.addEventListener("mousedown", handleClickOutside);
    window.addEventListener("scroll", updatePosition, true);
    window.addEventListener("resize", updatePosition);
    return () => {
      document.removeEventListener("mousedown", handleClickOutside);
      window.removeEventListener("scroll", updatePosition, true);
      window.removeEventListener("resize", updatePosition);
    };
  }, [open, closeSelfAgg]);

  const handleOpen = useCallback(
    (e: React.MouseEvent) => {
      e.stopPropagation();
      if (!open) {
        claimPickerFocus(closeSelfAgg);
        if (triggerRef.current) {
          const rect = triggerRef.current.getBoundingClientRect();
          setPos({ top: rect.bottom + 2, left: rect.left });
        }
        setOpen(true);
      } else {
        releasePickerFocus(closeSelfAgg);
        setOpen(false);
      }
    },
    [open, closeSelfAgg],
  );

  const handleTriggerMouseDown = useCallback((e: React.MouseEvent) => {
    e.stopPropagation();
  }, []);

  const selectAgg = useCallback(
    (opt: AggregationType) => {
      onChange(field, opt);
      setOpen(false);
      releasePickerFocus(closeSelfAgg);
    },
    [field, onChange, closeSelfAgg],
  );

  const dropdown = open ? (
    <div
      ref={dropdownRef}
      className={styles.aggPanel}
      style={{ position: "fixed", top: pos.top, left: pos.left }}
      onMouseDown={(e) => e.stopPropagation()}
      data-testid={`${testIdPrefix}-panel-${field}`}
    >
      <div className={styles.aggGroupLabel}>Basic</div>
      {BASIC_AGGS.map((opt) => (
        <button
          key={opt}
          type="button"
          className={`${styles.aggOption} ${opt === value ? styles.aggOptionActive : ""}`}
          onMouseDown={(e) => {
            e.preventDefault();
            e.stopPropagation();
            selectAgg(opt);
          }}
          onKeyDown={(e) => {
            if (e.key === "Enter" || e.key === " ") {
              e.preventDefault();
              selectAgg(opt);
            }
          }}
        >
          <span className={styles.aggIcon}>{AGG_ICONS[opt]}</span>
          {AGG_LABELS[opt]}
        </button>
      ))}
      <div className={styles.aggGroupDivider} />
      <div className={styles.aggGroupLabel}>Advanced</div>
      {ADVANCED_AGGS.map((opt) => (
        <button
          key={opt}
          type="button"
          className={`${styles.aggOption} ${opt === value ? styles.aggOptionActive : ""}`}
          onMouseDown={(e) => {
            e.preventDefault();
            e.stopPropagation();
            selectAgg(opt);
          }}
          onKeyDown={(e) => {
            if (e.key === "Enter" || e.key === " ") {
              e.preventDefault();
              selectAgg(opt);
            }
          }}
        >
          <span className={styles.aggIcon}>{AGG_ICONS[opt]}</span>
          {AGG_LABELS[opt]}
        </button>
      ))}
    </div>
  ) : null;

  return (
    <div className={styles.aggPicker}>
      <button
        ref={triggerRef}
        type="button"
        className={
          triggerVariant === "chevron" ? styles.chipMenuBtn : styles.aggTrigger
        }
        onMouseDown={handleTriggerMouseDown}
        onClick={handleOpen}
        onKeyDown={(e) => {
          if (e.key === "Escape" && open) {
            e.preventDefault();
            e.stopPropagation();
            setOpen(false);
          } else if (
            e.key === "ArrowDown" ||
            e.key === "Enter" ||
            e.key === " "
          ) {
            if (!open) {
              e.preventDefault();
              if (triggerRef.current) {
                const rect = triggerRef.current.getBoundingClientRect();
                setPos({ top: rect.bottom + 2, left: rect.left });
              }
              setOpen(true);
            }
          }
        }}
        aria-label={`Aggregation for ${field}: ${AGG_LABELS[value]}`}
        aria-expanded={open}
        aria-haspopup="listbox"
        data-testid={`${testIdPrefix}-${field}`}
      >
        {triggerVariant === "chevron" ? (
          "▾"
        ) : (
          <>
            <span className={`${styles.aggIcon} ${styles.aggTriggerIcon}`}>
              {AGG_ICONS[value]}
            </span>
            {AGG_LABELS[value]}
          </>
        )}
      </button>
      {portalTarget ? createPortal(dropdown, portalTarget) : dropdown}
    </div>
  );
};

// ---------------------------------------------------------------------------
// InlineDisplayPicker — badge button on value chips to pick Show Values As mode
// ---------------------------------------------------------------------------

const DISPLAY_MODE_OPTIONS: { value: ShowValuesAs; label: string }[] = [
  { value: "raw", label: "Raw values" },
  { value: "pct_of_total", label: "% of grand total" },
  { value: "pct_of_row", label: "% of row total" },
  { value: "pct_of_col", label: "% of column total" },
  { value: "running_total", label: "Running total" },
  { value: "pct_running_total", label: "% running total" },
  { value: "rank", label: "Rank" },
  { value: "pct_of_parent", label: "% of parent total" },
  { value: "index", label: "Index" },
];

export interface InlineDisplayPickerProps {
  field: string;
  value: ShowValuesAs;
  onChange: (field: string, mode: ShowValuesAs) => void;
  portalTarget?: HTMLElement | null;
  testIdPrefix?: string;
}

export const InlineDisplayPicker: FC<InlineDisplayPickerProps> = ({
  field,
  value,
  onChange,
  portalTarget,
  testIdPrefix = "display-picker",
}): ReactElement => {
  const [open, setOpen] = useState(false);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const dropdownRef = useRef<HTMLDivElement>(null);
  const [pos, setPos] = useState({ top: 0, left: 0 });
  const closeSelfDisplay = useCallback(() => setOpen(false), []);

  useEffect(() => {
    if (!open) return;
    const handleClickOutside = (e: MouseEvent) => {
      if (
        dropdownRef.current &&
        !dropdownRef.current.contains(e.target as Node) &&
        triggerRef.current &&
        !triggerRef.current.contains(e.target as Node)
      ) {
        setOpen(false);
        releasePickerFocus(closeSelfDisplay);
      }
    };
    const updatePosition = () => {
      if (triggerRef.current) {
        const rect = triggerRef.current.getBoundingClientRect();
        setPos({ top: rect.bottom + 2, left: rect.left });
      }
    };
    document.addEventListener("mousedown", handleClickOutside);
    window.addEventListener("scroll", updatePosition, true);
    window.addEventListener("resize", updatePosition);
    return () => {
      document.removeEventListener("mousedown", handleClickOutside);
      window.removeEventListener("scroll", updatePosition, true);
      window.removeEventListener("resize", updatePosition);
    };
  }, [open, closeSelfDisplay]);

  const handleOpen = useCallback(
    (e: React.MouseEvent) => {
      e.stopPropagation();
      if (!open) {
        claimPickerFocus(closeSelfDisplay);
        if (triggerRef.current) {
          const rect = triggerRef.current.getBoundingClientRect();
          setPos({ top: rect.bottom + 2, left: rect.left });
        }
        setOpen(true);
      } else {
        releasePickerFocus(closeSelfDisplay);
        setOpen(false);
      }
    },
    [open, closeSelfDisplay],
  );

  const handleTriggerMouseDown = useCallback((e: React.MouseEvent) => {
    e.stopPropagation();
  }, []);

  const selectMode = useCallback(
    (opt: ShowValuesAs) => {
      onChange(field, opt);
      setOpen(false);
      releasePickerFocus(closeSelfDisplay);
    },
    [field, onChange, closeSelfDisplay],
  );

  const dropdown = open ? (
    <div
      ref={dropdownRef}
      className={styles.aggPanel}
      style={{ position: "fixed", top: pos.top, left: pos.left }}
      onMouseDown={(e) => e.stopPropagation()}
      data-testid={`${testIdPrefix}-panel-${field}`}
    >
      {DISPLAY_MODE_OPTIONS.map((opt) => (
        <button
          key={opt.value}
          type="button"
          className={`${styles.aggOption} ${opt.value === value ? styles.aggOptionActive : ""}`}
          onMouseDown={(e) => {
            e.preventDefault();
            e.stopPropagation();
            selectMode(opt.value);
          }}
          onKeyDown={(e) => {
            if (e.key === "Enter" || e.key === " ") {
              e.preventDefault();
              selectMode(opt.value);
            }
          }}
        >
          <span className={styles.aggIcon}>
            {opt.value === "raw" ? "#" : "%"}
          </span>
          {opt.label}
        </button>
      ))}
    </div>
  ) : null;

  return (
    <div className={styles.aggPicker}>
      <button
        ref={triggerRef}
        type="button"
        className={`${styles.chipShowAsBadgeBtn} ${value === "raw" ? styles.chipShowAsBadgeBtnRaw : styles.chipShowAsBadgeBtnActive}`}
        onMouseDown={handleTriggerMouseDown}
        onClick={handleOpen}
        aria-label={`Display mode for ${field}`}
        aria-expanded={open}
        aria-haspopup="listbox"
        data-testid={`${testIdPrefix}-${field}`}
        onKeyDown={(e) => {
          if (e.key === "Escape" && open) {
            e.preventDefault();
            e.stopPropagation();
            setOpen(false);
            releasePickerFocus(closeSelfDisplay);
          } else if (
            e.key === "ArrowDown" ||
            e.key === "Enter" ||
            e.key === " "
          ) {
            if (!open) {
              e.preventDefault();
              claimPickerFocus(closeSelfDisplay);
              if (triggerRef.current) {
                const rect = triggerRef.current.getBoundingClientRect();
                setPos({ top: rect.bottom + 2, left: rect.left });
              }
              setOpen(true);
            }
          }
        }}
      >
        {value === "raw" ? "#" : "%"}
      </button>
      {portalTarget ? createPortal(dropdown, portalTarget) : dropdown}
    </div>
  );
};

interface BuilderSelectOption<T extends string> {
  value: T;
  label: string;
}

interface BuilderSelectProps<T extends string> {
  value: T;
  options: readonly BuilderSelectOption<T>[];
  onChange: (value: T) => void;
  testId: string;
  ariaLabel: string;
  portalTarget?: HTMLElement | null;
}

function BuilderSelect<T extends string>({
  value,
  options,
  onChange,
  testId,
  ariaLabel,
  portalTarget: portalTargetProp,
}: BuilderSelectProps<T>): ReactElement {
  const [open, setOpen] = useState(false);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const panelRef = useRef<HTMLDivElement>(null);
  const selectedOptionRef = useRef<HTMLButtonElement>(null);
  const [pos, setPos] = useState({ top: 0, left: 0, width: 0 });

  const selected =
    options.find((option) => option.value === value) ?? options[0];
  const portalTarget = useMemo(() => {
    if (portalTargetProp) return portalTargetProp;
    const root = triggerRef.current?.getRootNode();
    return root instanceof ShadowRoot ? root : document.body;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, portalTargetProp]);

  const close = useCallback(() => setOpen(false), []);

  const updatePosition = useCallback(() => {
    if (!triggerRef.current) return;
    const rect = triggerRef.current.getBoundingClientRect();
    setPos({
      top: rect.bottom + 4,
      left: rect.left,
      width: rect.width,
    });
  }, []);

  useEffect(() => {
    if (!open) return;

    updatePosition();

    const handlePointerDown = (e: MouseEvent) => {
      if (
        panelRef.current?.contains(e.target as Node) ||
        triggerRef.current?.contains(e.target as Node)
      ) {
        return;
      }
      close();
    };

    window.addEventListener("mousedown", handlePointerDown);
    window.addEventListener("scroll", updatePosition, true);
    window.addEventListener("resize", updatePosition);
    return () => {
      window.removeEventListener("mousedown", handlePointerDown);
      window.removeEventListener("scroll", updatePosition, true);
      window.removeEventListener("resize", updatePosition);
    };
  }, [close, open, updatePosition]);

  const handleToggle = useCallback(() => {
    if (!open) updatePosition();
    setOpen((prev) => !prev);
  }, [open, updatePosition]);

  const handleSelect = useCallback(
    (nextValue: T) => {
      onChange(nextValue);
      close();
      requestAnimationFrame(() => triggerRef.current?.focus());
    },
    [close, onChange],
  );

  const handleTriggerKeyDown = useCallback(
    (e: React.KeyboardEvent<HTMLButtonElement>) => {
      if (
        e.key === "ArrowDown" ||
        e.key === "ArrowUp" ||
        e.key === "Enter" ||
        e.key === " "
      ) {
        e.preventDefault();
        if (!open) {
          updatePosition();
          setOpen(true);
        }
      } else if (e.key === "Escape" && open) {
        e.preventDefault();
        close();
      }
    },
    [close, open, updatePosition],
  );

  const handleListboxKeyDown = useListboxKeyboard(
    panelRef,
    triggerRef,
    open,
    close,
    '[role="option"]',
    selectedOptionRef,
  );

  const panel = open ? (
    <div
      ref={panelRef}
      className={styles.builderSelectPanel}
      style={{
        position: "fixed",
        top: pos.top,
        left: pos.left,
        minWidth: pos.width,
      }}
      role="listbox"
      aria-label={ariaLabel}
      data-testid={`${testId}-panel`}
      onMouseDown={(e) => e.stopPropagation()}
      onKeyDown={handleListboxKeyDown}
    >
      {options.map((option) => {
        const isSelected = option.value === selected.value;
        return (
          <button
            key={option.value}
            ref={isSelected ? selectedOptionRef : undefined}
            type="button"
            role="option"
            aria-selected={isSelected}
            tabIndex={isSelected ? 0 : -1}
            className={`${styles.builderSelectOption} ${isSelected ? styles.builderSelectOptionActive : ""}`}
            data-testid={`${testId}-${option.value}`}
            onMouseDown={(e) => {
              e.preventDefault();
              e.stopPropagation();
              handleSelect(option.value);
            }}
            onClick={() => handleSelect(option.value)}
          >
            {option.label}
          </button>
        );
      })}
    </div>
  ) : null;

  return (
    <div className={styles.builderSelect}>
      <button
        ref={triggerRef}
        type="button"
        className={styles.builderSelectTrigger}
        data-testid={testId}
        aria-label={ariaLabel}
        aria-haspopup="listbox"
        aria-expanded={open}
        onClick={handleToggle}
        onKeyDown={handleTriggerKeyDown}
      >
        <span className={styles.builderSelectLabel}>{selected.label}</span>
        <span className={styles.builderSelectIcon}>
          <DropdownIcon />
        </span>
      </button>
      {typeof document !== "undefined"
        ? createPortal(panel, portalTarget)
        : null}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Locked mode view
// ---------------------------------------------------------------------------

function formatBooleanStatus(value: boolean): string {
  return value ? "On" : "Off";
}

function formatRowLayoutStatus(value: RowLayout | undefined): string {
  return value === "hierarchy" ? "Hierarchy" : "Table";
}

function formatTotalsStatus(
  isEnabled: boolean,
  isUnavailable: boolean,
  isPartial: boolean,
): string {
  if (isUnavailable) return "N/A";
  if (isPartial) return "Some";
  return formatBooleanStatus(isEnabled);
}

function formatSubtotalsStatus(value: PivotConfigV1["show_subtotals"]): string {
  if (Array.isArray(value)) {
    return value.length > 0 ? value.join(", ") : "Off";
  }
  return formatBooleanStatus(!!value);
}

const LockedView: FC<{
  config: PivotConfigV1;
  showStickyToggle?: boolean;
}> = ({ config, showStickyToggle }) => {
  const showRowTotals = resolveShowRowTotals(config);
  const showColTotals = resolveShowColumnTotals(config);
  const rawRowTotals = config.show_row_totals ?? config.show_totals;
  const rawColTotals = config.show_column_totals ?? config.show_totals;
  const rowTotalsPartial =
    Array.isArray(rawRowTotals) && rawRowTotals.length > 0;
  const colTotalsPartial =
    Array.isArray(rawColTotals) && rawColTotals.length > 0;

  return (
    <>
      <span className={styles.sectionTitle}>Current View</span>
      <div className={styles.statusList}>
        <div
          className={styles.statusRow}
          data-testid="settings-row-totals-status"
        >
          <span className={styles.statusLabel}>Row Totals</span>
          <span className={styles.statusValue}>
            {formatTotalsStatus(
              showRowTotals,
              config.columns.length === 0,
              rowTotalsPartial,
            )}
          </span>
        </div>
        <div
          className={styles.statusRow}
          data-testid="settings-col-totals-status"
        >
          <span className={styles.statusLabel}>Column Totals</span>
          <span className={styles.statusValue}>
            {formatTotalsStatus(
              showColTotals,
              config.rows.length === 0,
              colTotalsPartial,
            )}
          </span>
        </div>
        {config.rows.length >= 2 && (
          <div
            className={styles.statusRow}
            data-testid="settings-subtotals-status"
          >
            <span className={styles.statusLabel}>Subtotals</span>
            <span className={styles.statusValue}>
              {config.row_layout === "hierarchy"
                ? "Always On in Hierarchy"
                : formatSubtotalsStatus(config.show_subtotals)}
            </span>
          </div>
        )}
        {config.rows.length > 0 && (
          <div
            className={styles.statusRow}
            data-testid="settings-row-layout-status"
          >
            <span className={styles.statusLabel}>Row Layout</span>
            <span className={styles.statusValue}>
              {formatRowLayoutStatus(config.row_layout)}
            </span>
          </div>
        )}
        {config.rows.length >= 2 && (
          <div
            className={styles.statusRow}
            data-testid="settings-repeat-labels-status"
          >
            <span className={styles.statusLabel}>Repeat Labels</span>
            <span className={styles.statusValue}>
              {config.row_layout === "hierarchy"
                ? "N/A in Hierarchy"
                : formatBooleanStatus(!!config.repeat_row_labels)}
            </span>
          </div>
        )}
        {showStickyToggle && (
          <div
            className={styles.statusRow}
            data-testid="settings-sticky-status"
          >
            <span className={styles.statusLabel}>Sticky Headers</span>
            <span className={styles.statusValue}>
              {formatBooleanStatus(config.sticky_headers !== false)}
            </span>
          </div>
        )}
        {isValuesOnRows(config) && (
          <div
            className={styles.statusRow}
            data-testid="settings-values-axis-status"
          >
            <span className={styles.statusLabel}>Values on</span>
            <span className={styles.statusValue}>Rows</span>
          </div>
        )}
      </div>
    </>
  );
};

// ---------------------------------------------------------------------------
// Formula help tooltip — rich HTML content on hover
// ---------------------------------------------------------------------------

const FormulaHelpTooltip: FC = () => {
  const [show, setShow] = useState(false);
  const iconRef = useRef<HTMLSpanElement>(null);
  const [style, setStyle] = useState<React.CSSProperties>({});

  const handleEnter = useCallback(() => {
    const rect = iconRef.current?.getBoundingClientRect();
    if (rect) {
      setStyle({
        position: "fixed",
        bottom: `${window.innerHeight - rect.top + 6}px`,
        left: `${rect.left}px`,
      });
    }
    setShow(true);
  }, []);

  return (
    <span
      ref={iconRef}
      className={styles.formulaHelpIcon}
      onMouseEnter={handleEnter}
      onMouseLeave={() => setShow(false)}
    >
      ?
      {show && (
        <div className={styles.formulaTooltip} style={style}>
          <span className={styles.formulaTooltipHeading}>
            Supported Operations:
          </span>
          <ul className={styles.formulaTooltipList}>
            <li>
              <strong>Arithmetic:</strong> +, -, *, /, ^, %
            </li>
            <li>
              <strong>Comparison:</strong> {">"}, {">="}, {"<"}, {"<="}, ==, !=
            </li>
            <li>
              <strong>Logical:</strong> and, or, not
            </li>
            <li>
              <strong>Conditional:</strong> if(cond, then, else)
            </li>
            <li>
              <strong>Functions:</strong> abs(), min(), max(), round(x,
              decimals)
            </li>
          </ul>
          <div className={styles.formulaTooltipNote}>
            Division by zero or missing fields → null
          </div>
        </div>
      )}
    </span>
  );
};

// ---------------------------------------------------------------------------
// Formula field hint chips — clickable to insert a field reference
// ---------------------------------------------------------------------------

const FormulaFieldHints: FC<{
  formula: string;
  numericColumns: string[];
  onInsertField: (field: string) => void;
}> = ({ formula, numericColumns, onInsertField }) => {
  const lastQuoteIdx = formula.lastIndexOf('"');
  const partial =
    lastQuoteIdx >= 0 && lastQuoteIdx === formula.length - 1
      ? ""
      : lastQuoteIdx >= 0
        ? formula.slice(lastQuoteIdx + 1)
        : "";
  const filtered =
    partial.length > 0
      ? numericColumns.filter((c) =>
          c.toLowerCase().includes(partial.toLowerCase()),
        )
      : numericColumns;

  if (filtered.length === 0) return null;

  return (
    <div className={styles.formulaFieldHints}>
      {filtered.slice(0, 8).map((col) => (
        <button
          key={col}
          type="button"
          className={styles.formulaFieldHintBtn}
          onMouseDown={(e) => {
            e.preventDefault();
            onInsertField(col);
          }}
        >
          {col}
        </button>
      ))}
    </div>
  );
};

// ---------------------------------------------------------------------------
// Synthetic Measure Builder
// ---------------------------------------------------------------------------

interface SyntheticBuilderState {
  editing: boolean;
  editId: string | null;
  label: string;
  operation: "sum_over_sum" | "difference" | "formula";
  numerator: string;
  denominator: string;
  formula: string;
  format: string;
  error: string | null;
}

const initialSyntheticState: SyntheticBuilderState = {
  editing: false,
  editId: null,
  label: "",
  operation: "sum_over_sum",
  numerator: "",
  denominator: "",
  formula: "",
  format: "",
  error: null,
};

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Main Component
// ---------------------------------------------------------------------------

const SettingsPanel: FC<SettingsPanelProps> = ({
  instanceKey,
  config,
  allColumns,
  numericColumns,
  syntheticSourceColumns,
  onConfigChange,
  locked,
  frozenColumns,
  showStickyToggle,
  open,
  onClose,
  excludeRef,
  pivotData,
  filterFieldValues,
  pickerPortalTarget,
  onOpenGroupManager,
  docked = false,
  dockTarget,
  onToggleDocked,
  autoApply = false,
  onToggleAutoApply,
}): ReactElement | null => {
  const panelRef = useRef<HTMLDivElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);

  // -- Staged local state --
  // The draft holds rows/columns in the logical view: a hierarchy's full run
  // of levels appears as one token (its name) and is expanded again on Apply.
  const hierarchies = useMemo(() => getHierarchies(config), [config]);
  const [localRows, setLocalRows] = useState<string[]>(() =>
    collapseHierarchyFields(config.rows, getHierarchies(config)),
  );
  const [localCols, setLocalCols] = useState<string[]>(() =>
    collapseHierarchyFields(config.columns, getHierarchies(config)),
  );
  const [localVals, setLocalVals] = useState<string[]>(config.values);
  const [localAgg, setLocalAgg] = useState<AggregationConfig>(
    config.aggregation,
  );
  const [localShowAs, setLocalShowAs] = useState<Record<string, ShowValuesAs>>(
    config.show_values_as ?? {},
  );
  const [localSynthetics, setLocalSynthetics] = useState<
    SyntheticMeasureConfig[]
  >(config.synthetic_measures ?? []);
  // Unified display order for the Values zone (real fields + synthetic ids),
  // or undefined to mean "use default order".
  const [localValueOrder, setLocalValueOrder] = useState<string[] | undefined>(
    config.value_order,
  );
  const [localShowRowTotals, setLocalShowRowTotals] = useState(
    config.show_row_totals ?? config.show_totals,
  );
  const [localShowColTotals, setLocalShowColTotals] = useState(
    config.show_column_totals ?? config.show_totals,
  );
  const [localShowSubtotals, setLocalShowSubtotals] = useState(
    config.show_subtotals,
  );
  const [localRowLayout, setLocalRowLayout] = useState<RowLayout>(
    config.row_layout ?? "table",
  );
  const [localRepeatLabels, setLocalRepeatLabels] = useState(
    !!config.repeat_row_labels,
  );
  const [localStickyHeaders, setLocalStickyHeaders] = useState(
    config.sticky_headers !== false,
  );
  const [localValuesAxis, setLocalValuesAxis] = useState<"columns" | "rows">(
    config.values_axis ?? "columns",
  );

  // Filters zone state
  const [localFilterFields, setLocalFilterFields] = useState<string[]>(
    () => config.filter_fields ?? [],
  );
  const [localFilters, setLocalFilters] = useState<
    Record<string, DimensionFilter>
  >(() => config.filters ?? {});

  // Search for available fields
  const [searchQuery, setSearchQuery] = useState("");

  // Synthetic builder state
  const [synState, setSynState] = useState<SyntheticBuilderState>(
    initialSyntheticState,
  );

  // DnD state
  const [dragActiveZone, setDragActiveZone] = useState<string | null>(null);
  const [dragActiveZoneInvalid, setDragActiveZoneInvalid] = useState(false);
  // Specific explanation for the current invalid drop (hierarchy cases).
  const [dragInvalidReason, setDragInvalidReason] = useState<string | null>(
    null,
  );

  // External config change detection
  const configFingerprintRef = useRef(stringifyPivotConfig(config));

  // Copy every staged field from the current config into the draft.
  const latestConfigRef = useRef(config);
  latestConfigRef.current = config;
  const panelFingerprintRef = useRef(panelFieldsFingerprint(config));
  const syncDraftFromConfig = useCallback(() => {
    const current = latestConfigRef.current;
    const currentHierarchies = getHierarchies(current);
    setLocalRows(collapseHierarchyFields(current.rows, currentHierarchies));
    setLocalCols(collapseHierarchyFields(current.columns, currentHierarchies));
    setLocalVals(current.values);
    setLocalAgg(current.aggregation);
    setLocalShowAs(current.show_values_as ?? {});
    setLocalSynthetics(current.synthetic_measures ?? []);
    setLocalValueOrder(current.value_order);
    setLocalShowRowTotals(current.show_row_totals ?? current.show_totals);
    setLocalShowColTotals(current.show_column_totals ?? current.show_totals);
    setLocalShowSubtotals(current.show_subtotals);
    setLocalRowLayout(current.row_layout ?? "table");
    setLocalRepeatLabels(!!current.repeat_row_labels);
    setLocalStickyHeaders(current.sticky_headers !== false);
    setLocalValuesAxis(current.values_axis ?? "columns");
    setLocalFilterFields(current.filter_fields ?? []);
    setLocalFilters(current.filters ?? {});
    configFingerprintRef.current = stringifyPivotConfig(current);
    panelFingerprintRef.current = panelFieldsFingerprint(current);
  }, []);

  // Discard the draft, the field search and any open measure builder.
  const resetLocalState = useCallback(() => {
    syncDraftFromConfig();
    setSearchQuery("");
    setSynState(initialSyntheticState);
  }, [syncDraftFromConfig]);

  // Reset local state when panel opens
  useEffect(() => {
    if (open) resetLocalState();
  }, [open, resetLocalState]);

  // External config mutation (semantic change only). A popover closes; a
  // docked or auto-applying panel stays open and re-syncs its draft, but only
  // when a field it stages changed (sorting or expanding groups leaves the
  // draft alone). Auto-apply keeps the field search while re-syncing, since
  // it re-syncs after the user's own changes too.
  const isApplyingRef = useRef(false);
  const panelFingerprint = panelFieldsFingerprint(config);
  useEffect(() => {
    if (!open) return;
    if (docked || autoApply) {
      if (panelFingerprint !== panelFingerprintRef.current) {
        if (autoApply) syncDraftFromConfig();
        else resetLocalState();
      }
      // Track non-staged changes too, so undocking later doesn't mistake
      // them for an external mutation and close the popover.
      configFingerprintRef.current = stringifyPivotConfig(config);
      return;
    }
    if (isApplyingRef.current) return;
    const newFingerprint = stringifyPivotConfig(config);
    if (newFingerprint !== configFingerprintRef.current) {
      onClose();
    }
  }, [
    config,
    panelFingerprint,
    open,
    docked,
    autoApply,
    onClose,
    resetLocalState,
    syncDraftFromConfig,
  ]);

  // Click outside to close (excludeRef prevents the settings button from
  // racing). A docked panel is part of the layout, so it ignores outside clicks.
  useClickOutside(containerRef, onClose, open && !docked, excludeRef);

  // Focus panel on open
  useEffect(() => {
    if (open) {
      requestAnimationFrame(() => {
        const first = panelRef.current?.querySelector<HTMLElement>(
          "input, button:not([data-panel-header-btn])",
        );
        (first ?? panelRef.current)?.focus();
      });
    }
  }, [open]);

  // Keyboard: Escape closes a popover. A docked panel is part of the layout
  // and is closed with its close button or the toolbar settings button.
  const handleKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      if (e.key === "Escape" && !docked) {
        e.preventDefault();
        e.stopPropagation();
        onClose();
      }
    },
    [onClose, docked],
  );

  // -- Available fields computation --
  const numericSet = useMemo(() => new Set(numericColumns), [numericColumns]);

  const availableFields = useMemo(
    () => [...Object.keys(hierarchies), ...allColumns],
    [allColumns, hierarchies],
  );

  const showFieldSearch = availableFields.length > FIELD_SEARCH_THRESHOLD;
  const normalizedSearch = searchQuery.trim().toLowerCase();
  const filteredAvailable = useMemo(
    () =>
      !normalizedSearch
        ? availableFields
        : availableFields.filter((c) =>
            c.toLowerCase().includes(normalizedSearch),
          ),
    [availableFields, normalizedSearch],
  );

  // -- Filters zone context-sensitive removal --
  const removeFromFilterZone = useCallback(
    (field: string) => {
      setLocalFilterFields((prev) => prev.filter((f) => f !== field));
      const isDualRole = localRows.includes(field) || localCols.includes(field);
      if (!isDualRole) {
        // Field has no other UI surface — clear its filter selection
        setLocalFilters((prev) => {
          const next = { ...prev };
          delete next[field];
          return next;
        });
      }
    },
    [localRows, localCols],
  );

  // -- Update a staged filter value from the in-panel filter picker --
  const handleLocalFilterChange = useCallback(
    (field: string, filter: DimensionFilter | undefined) => {
      setLocalFilters((prev) => {
        const next = { ...prev };
        if (filter) {
          next[field] = filter;
        } else {
          delete next[field];
        }
        return next;
      });
    },
    [],
  );

  // -- Add field to zone --
  const addToZone = useCallback(
    (field: string, zone: ZoneKey) => {
      if (isHierarchyName(hierarchies, field)) {
        // Hierarchies live on rows or columns only, and take over any of their
        // levels that were placed there individually.
        if (zone !== "rows" && zone !== "columns") return;
        if ((zone === "rows" ? localCols : localRows).includes(field)) return;
        setLocalRows((r) => removeHierarchyLevels(r, hierarchies, field));
        setLocalCols((c) => removeHierarchyLevels(c, hierarchies, field));
        const setter = zone === "rows" ? setLocalRows : setLocalCols;
        setter((arr) => (arr.includes(field) ? arr : [...arr, field]));
        return;
      }
      if (
        (zone === "rows" || zone === "columns") &&
        getHierarchyConflict(field, hierarchies, [...localRows, ...localCols])
      )
        return;
      if (zone === "rows") {
        if (localCols.includes(field)) return;
        if (!localRows.includes(field)) setLocalRows((r) => [...r, field]);
      } else if (zone === "columns") {
        if (localRows.includes(field)) return;
        if (!localCols.includes(field)) setLocalCols((c) => [...c, field]);
      } else if (zone === "values") {
        if (!numericSet.has(field)) return;
        if (!localVals.includes(field)) {
          const nextVals = [...localVals, field];
          setLocalVals(nextVals);
          setLocalAgg((agg) => normalizeAggregationConfig(agg, nextVals));
        }
      } else if (zone === "filters") {
        // No mutual exclusion — filters zone allows dual-role fields
        if (!localFilterFields.includes(field))
          setLocalFilterFields((f) => [...f, field]);
      }
    },
    [
      localRows,
      localCols,
      localVals,
      localFilterFields,
      numericSet,
      hierarchies,
    ],
  );

  // A hierarchy chip is frozen when any of its levels is.
  const isFieldFrozen = useCallback(
    (field: string): boolean =>
      isHierarchyName(hierarchies, field)
        ? hierarchies[field].some((l) => frozenColumns?.has(l))
        : !!frozenColumns?.has(field),
    [frozenColumns, hierarchies],
  );

  const isLevelOfPlacedHierarchy = useCallback(
    (field: string): boolean => {
      const owner = findHierarchyForLevel(hierarchies, field);
      return (
        !!owner && (localRows.includes(owner) || localCols.includes(owner))
      );
    },
    [hierarchies, localRows, localCols],
  );

  // -- Remove from zone --
  const removeFromZone = useCallback(
    (field: string, zone: ZoneKey) => {
      if (isFieldFrozen(field)) return;
      if (zone === "rows") {
        setLocalRows((r) => r.filter((f) => f !== field));
      } else if (zone === "columns") {
        setLocalCols((c) => c.filter((f) => f !== field));
      } else if (zone === "values") {
        const nextVals = localVals.filter((f) => f !== field);
        setLocalVals(nextVals);
        setLocalAgg((agg) => normalizeAggregationConfig(agg, nextVals));
        setLocalShowAs((prev) => {
          if (!prev[field]) return prev;
          const next = { ...prev };
          delete next[field];
          return next;
        });
      } else if (zone === "filters") {
        removeFromFilterZone(field);
      }
    },
    [isFieldFrozen, localVals, removeFromFilterZone],
  );

  // -- Move between zones (validates constraints before mutating) --
  const moveToZone = useCallback(
    (field: string, fromZone: ZoneKey, toZone: ZoneKey) => {
      if (frozenColumns?.has(field) || fromZone === toZone) return;

      if (isHierarchyName(hierarchies, field)) {
        if (toZone !== "rows" && toZone !== "columns") return;
        // Rows <-> columns: the hierarchy takes over levels placed there.
        if (toZone === "rows") {
          setLocalCols((c) => c.filter((f) => f !== field));
          setLocalRows((r) => [
            ...removeHierarchyLevels(r, hierarchies, field),
            field,
          ]);
        } else {
          setLocalRows((r) => r.filter((f) => f !== field));
          setLocalCols((c) => [
            ...removeHierarchyLevels(c, hierarchies, field),
            field,
          ]);
        }
        return;
      }
      if (
        (toZone === "rows" || toZone === "columns") &&
        getHierarchyConflict(field, hierarchies, [...localRows, ...localCols])
      )
        return;

      if (toZone === "values" && !numericSet.has(field)) return;

      if (
        toZone === "rows" &&
        fromZone !== "columns" &&
        localCols.includes(field)
      )
        return;
      if (
        toZone === "columns" &&
        fromZone !== "rows" &&
        localRows.includes(field)
      )
        return;

      // Filters zone: add to filter_fields from source zone, but don't remove
      // from source zone (dual-role: field can be in both rows/cols AND filters).
      if (toZone === "filters") {
        setLocalFilterFields((arr) =>
          arr.includes(field) ? arr : [...arr, field],
        );
        return;
      }

      // Moving OUT of filters zone to another zone
      if (fromZone === "filters") {
        removeFromFilterZone(field);
        const setterTo =
          toZone === "rows"
            ? setLocalRows
            : toZone === "columns"
              ? setLocalCols
              : setLocalVals;
        setterTo((arr) => (arr.includes(field) ? arr : [...arr, field]));
        if (toZone === "values") {
          const nextVals = [...localVals, field];
          setLocalAgg((agg) => normalizeAggregationConfig(agg, nextVals));
        }
        return;
      }

      const setterFor = (z: ZoneKey) =>
        z === "rows"
          ? setLocalRows
          : z === "columns"
            ? setLocalCols
            : setLocalVals;

      setterFor(fromZone)((arr) => arr.filter((f) => f !== field));
      setterFor(toZone)((arr) => (arr.includes(field) ? arr : [...arr, field]));

      if (fromZone === "values") {
        const nextVals = localVals.filter((f) => f !== field);
        setLocalAgg((agg) => {
          const next = { ...agg };
          delete next[field];
          return normalizeAggregationConfig(next, nextVals);
        });
        setLocalShowAs((prev) => {
          if (!prev[field]) return prev;
          const next = { ...prev };
          delete next[field];
          return next;
        });
      }
      if (toZone === "values") {
        const nextVals = [...localVals, field];
        setLocalAgg((agg) => normalizeAggregationConfig(agg, nextVals));
      }
    },
    [
      frozenColumns,
      numericSet,
      localVals,
      localRows,
      localCols,
      removeFromFilterZone,
      hierarchies,
    ],
  );

  // -- Aggregation change --
  const handleAggChange = useCallback(
    (field: string, agg: AggregationType) => {
      setLocalAgg((prev) =>
        normalizeAggregationConfig({ ...prev, [field]: agg }, localVals),
      );
    },
    [localVals],
  );

  // -- Display mode change --
  const handleShowAsChange = useCallback(
    (field: string, mode: ShowValuesAs) => {
      setLocalShowAs((prev) => {
        const next = { ...prev };
        if (mode === "raw") {
          delete next[field];
        } else {
          next[field] = mode;
        }
        return next;
      });
    },
    [],
  );

  // -- Zone chip menu items (source-aware) --
  const getRowChipMenu = useCallback(
    (field: string) => {
      const items: { label: string; action: () => void }[] = [];
      items.push({
        label: "Move to Columns",
        action: () => moveToZone(field, "rows", "columns"),
      });
      if (numericSet.has(field) && !localVals.includes(field)) {
        items.push({
          label: "Also add to Values",
          action: () => addToZone(field, "values"),
        });
      }
      return items;
    },
    [moveToZone, addToZone, numericSet, localVals],
  );

  const getColChipMenu = useCallback(
    (field: string) => {
      const items: { label: string; action: () => void }[] = [];
      items.push({
        label: "Move to Rows",
        action: () => moveToZone(field, "columns", "rows"),
      });
      if (numericSet.has(field) && !localVals.includes(field)) {
        items.push({
          label: "Also add to Values",
          action: () => addToZone(field, "values"),
        });
      }
      return items;
    },
    [moveToZone, addToZone, numericSet, localVals],
  );

  const getValChipMenu = useCallback(
    (field: string) => {
      const items: { label: string; action: () => void }[] = [];
      const inRows = localRows.includes(field);
      const inCols = localCols.includes(field);
      if (!inRows && !inCols) {
        items.push({
          label: "Also add to Rows",
          action: () => addToZone(field, "rows"),
        });
        items.push({
          label: "Also add to Columns",
          action: () => addToZone(field, "columns"),
        });
      }
      if (!inCols) {
        items.push({
          label: "Move to Rows",
          action: () => moveToZone(field, "values", "rows"),
        });
      }
      if (!inRows) {
        items.push({
          label: "Move to Columns",
          action: () => moveToZone(field, "values", "columns"),
        });
      }
      return items;
    },
    [localRows, localCols, moveToZone, addToZone],
  );

  const getAvailableChipMenu = useCallback(
    (field: string) => {
      if (isFieldFrozen(field)) return [];

      // Hierarchies: rows/columns only (no Values, no Filters).
      if (isHierarchyName(hierarchies, field)) {
        if (localRows.includes(field))
          return [
            {
              label: "Move to Columns",
              action: () => moveToZone(field, "rows", "columns"),
            },
            {
              label: "Remove from Rows",
              action: () => removeFromZone(field, "rows"),
            },
          ];
        if (localCols.includes(field))
          return [
            {
              label: "Move to Rows",
              action: () => moveToZone(field, "columns", "rows"),
            },
            {
              label: "Remove from Columns",
              action: () => removeFromZone(field, "columns"),
            },
          ];
        return [
          { label: "Add to Rows", action: () => addToZone(field, "rows") },
          {
            label: "Add to Columns",
            action: () => addToZone(field, "columns"),
          },
        ];
      }

      const inRows = localRows.includes(field);
      const inCols = localCols.includes(field);
      const inVals = localVals.includes(field);
      const inFilters = localFilterFields.includes(field);

      // Field is only in the Filters zone
      if (inFilters && !inRows && !inCols && !inVals) {
        return [
          {
            label: "Remove from Filters",
            action: () => removeFromFilterZone(field),
          },
        ];
      }

      if (!inRows && !inCols && !inVals) {
        // A level whose hierarchy is already placed can't go on an axis.
        const items: { label: string; action: () => void }[] =
          isLevelOfPlacedHierarchy(field)
            ? []
            : [
                {
                  label: "Add to Rows",
                  action: () => addToZone(field, "rows"),
                },
                {
                  label: "Add to Columns",
                  action: () => addToZone(field, "columns"),
                },
              ];
        if (numericSet.has(field)) {
          items.push({
            label: "Add to Values",
            action: () => addToZone(field, "values"),
          });
        }
        items.push({
          label: "Add to Filters",
          action: () => addToZone(field, "filters"),
        });
        return items;
      }

      if (inRows) {
        const menu = getRowChipMenu(field);
        if (!inFilters)
          menu.push({
            label: "Also add to Filters",
            action: () => addToZone(field, "filters"),
          });
        else
          menu.push({
            label: "Remove from Filters",
            action: () => removeFromFilterZone(field),
          });
        return menu;
      }
      if (inCols) {
        const menu = getColChipMenu(field);
        if (!inFilters)
          menu.push({
            label: "Also add to Filters",
            action: () => addToZone(field, "filters"),
          });
        else
          menu.push({
            label: "Remove from Filters",
            action: () => removeFromFilterZone(field),
          });
        return menu;
      }
      if (inVals) {
        return getValChipMenu(field);
      }
      return [];
    },
    [
      frozenColumns,
      localRows,
      localCols,
      localVals,
      localFilterFields,
      numericSet,
      addToZone,
      removeFromFilterZone,
      getRowChipMenu,
      getColChipMenu,
      getValChipMenu,
      isFieldFrozen,
      isLevelOfPlacedHierarchy,
      hierarchies,
      moveToZone,
      removeFromZone,
    ],
  );

  // -- Display toggles --
  const toggleRowTotals = useCallback(() => {
    setLocalShowRowTotals((current) =>
      Array.isArray(current) ? true : !current,
    );
  }, []);

  const toggleColTotals = useCallback(() => {
    setLocalShowColTotals((current) =>
      Array.isArray(current) ? true : !current,
    );
  }, []);

  const toggleSubtotals = useCallback(() => {
    setLocalShowSubtotals((current) =>
      Array.isArray(current) ? true : !current,
    );
  }, []);

  const toggleRepeatLabels = useCallback(() => {
    setLocalRepeatLabels((v) => !v);
  }, []);

  const handleRowLayoutChange = useCallback((value: RowLayout) => {
    setLocalRowLayout(value);
    if (value === "hierarchy") {
      setLocalRepeatLabels(false);
    }
  }, []);

  const toggleStickyHeaders = useCallback(() => {
    setLocalStickyHeaders((v) => !v);
  }, []);

  const toggleValuesAxis = useCallback(() => {
    setLocalValuesAxis((v) => (v === "columns" ? "rows" : "columns"));
  }, []);

  const setValuesAxisDirect = useCallback((value: "columns" | "rows") => {
    setLocalValuesAxis(value);
  }, []);

  // Derived display state
  const showRowTotals =
    localShowRowTotals === true ||
    (Array.isArray(localShowRowTotals) && localShowRowTotals.length > 0);
  const showColTotals =
    localShowColTotals === true ||
    (Array.isArray(localShowColTotals) && localShowColTotals.length > 0);
  const rowTotalsIndeterminate =
    Array.isArray(localShowRowTotals) && localShowRowTotals.length > 0;
  const colTotalsIndeterminate =
    Array.isArray(localShowColTotals) && localShowColTotals.length > 0;
  const subtotalsChecked =
    localShowSubtotals === true ||
    (Array.isArray(localShowSubtotals) && localShowSubtotals.length > 0);
  const subtotalsIndeterminate =
    Array.isArray(localShowSubtotals) && localShowSubtotals.length > 0;
  const rowTotalsDisabled = localCols.length === 0;
  const colTotalsDisabled = localRows.length === 0;

  // -- Synthetic measure builder --
  const allNumeric = syntheticSourceColumns ?? numericColumns;

  const openCreateSynthetic = useCallback(() => {
    setSynState({
      editing: true,
      editId: null,
      label: "",
      operation: "sum_over_sum",
      numerator: allNumeric[0] ?? "",
      denominator: allNumeric[1] ?? allNumeric[0] ?? "",
      formula: "",
      format: "",
      error: null,
    });
  }, [allNumeric]);

  const openEditSynthetic = useCallback((measure: SyntheticMeasureConfig) => {
    setSynState({
      editing: true,
      editId: measure.id,
      label: measure.label,
      operation: measure.operation,
      numerator: measure.numerator,
      denominator: measure.denominator,
      formula: measure.formula ?? "",
      format: measure.format ?? "",
      error: null,
    });
  }, []);

  const saveSynthetic = useCallback(() => {
    const trimmedLabel = synState.label.trim();
    if (!trimmedLabel) {
      setSynState((s) => ({ ...s, error: "Name is required." }));
      return;
    }
    if (synState.operation === "formula") {
      const trimmedFormula = synState.formula.trim();
      if (!trimmedFormula) {
        setSynState((s) => ({ ...s, error: "Formula is required." }));
        return;
      }
      try {
        const compiled = compileFormulaFn(trimmedFormula);
        if (compiled.fieldRefs.length === 0) {
          setSynState((s) => ({
            ...s,
            error: "Formula must reference at least one field.",
          }));
          return;
        }
        const numericSet = new Set(allNumeric);
        const unknownRefs = compiled.fieldRefs.filter(
          (ref) => !numericSet.has(ref),
        );
        if (unknownRefs.length > 0) {
          setSynState((s) => ({
            ...s,
            error: `Unknown field(s): ${unknownRefs.map((r) => `"${r}"`).join(", ")}. Check spelling against available fields.`,
          }));
          return;
        }
      } catch (e: unknown) {
        setSynState((s) => ({
          ...s,
          error: e instanceof Error ? e.message : "Invalid formula.",
        }));
        return;
      }
    } else if (!synState.numerator || !synState.denominator) {
      setSynState((s) => ({ ...s, error: "Choose both source fields." }));
      return;
    }
    const existing = localSynthetics.filter((m) => m.id !== synState.editId);
    if (
      existing.some((m) => m.label.toLowerCase() === trimmedLabel.toLowerCase())
    ) {
      setSynState((s) => ({
        ...s,
        error: "Synthetic measure name must be unique.",
      }));
      return;
    }
    const id =
      synState.editId ??
      `synthetic_${trimmedLabel.toLowerCase().replace(/[^a-z0-9]+/g, "_")}`;
    if (!synState.editId && existing.some((m) => m.id === id)) {
      setSynState((s) => ({
        ...s,
        error: "Generated id collides with an existing synthetic measure.",
      }));
      return;
    }
    if (!synState.editId && localVals.includes(id)) {
      setSynState((s) => ({
        ...s,
        error: "Generated id collides with an existing value field.",
      }));
      return;
    }
    const trimmedFormat = synState.format.trim();
    if (trimmedFormat && !isSupportedFormatPattern(trimmedFormat)) {
      setSynState((s) => ({
        ...s,
        error: "Format is invalid. Try patterns like .1%, $,.0f, or ,.2f.",
      }));
      return;
    }
    const measure: SyntheticMeasureConfig = {
      id,
      label: trimmedLabel,
      operation: synState.operation,
      numerator: synState.operation === "formula" ? "" : synState.numerator,
      denominator: synState.operation === "formula" ? "" : synState.denominator,
      formula:
        synState.operation === "formula" ? synState.formula.trim() : undefined,
      format: trimmedFormat || undefined,
    };
    const idx = localSynthetics.findIndex((m) => m.id === synState.editId);
    if (idx >= 0) {
      setLocalSynthetics((arr) => arr.map((m, i) => (i === idx ? measure : m)));
    } else {
      setLocalSynthetics((arr) => [...arr, measure]);
    }
    setSynState(initialSyntheticState);
  }, [synState, localSynthetics, localVals]);

  const removeSynthetic = useCallback((id: string) => {
    setLocalSynthetics((arr) => arr.filter((m) => m.id !== id));
  }, []);

  const formulaPreview =
    synState.operation === "formula"
      ? synState.formula.trim() || "(enter formula)"
      : synState.operation === "sum_over_sum"
        ? `sum(${synState.numerator}) / sum(${synState.denominator})`
        : `sum(${synState.numerator}) - sum(${synState.denominator})`;
  const trimmedFormat = synState.format.trim();
  const hasValidFormatPreview =
    trimmedFormat !== "" && isSupportedFormatPattern(trimmedFormat);
  const formatPreviewSample = trimmedFormat.includes("%")
    ? SYNTHETIC_FORMAT_PREVIEW_PERCENT
    : SYNTHETIC_FORMAT_PREVIEW_NUMBER;

  // -- DnD within panel --
  const pointerSensor = useSensor(PointerSensor, {
    activationConstraint: { distance: 5 },
  });
  const sensors = useSensors(pointerSensor);

  const [dragOverlay, setDragOverlay] = useState<{
    field: string;
    zone?: string;
  } | null>(null);

  // Why `field` can't be dropped on `toZone`, or null when it can. Only
  // hierarchy cases carry a specific message; DropZone shows its default.
  const getDropBlockReason = useCallback(
    (
      field: string,
      fromZone: ZoneKey | undefined,
      toZone: ZoneKey,
    ): string | null => {
      if (isHierarchyName(hierarchies, field)) {
        if (toZone === "values") return "Hierarchies can't be added to Values";
        if (toZone === "filters")
          return "Hierarchies can't be used as filters. Add a level instead.";
        // Rows <-> columns moves and adds are handled by moveToZone/addToZone.
        return null;
      }
      if (toZone === "rows" || toZone === "columns") {
        const conflict = getHierarchyConflict(field, hierarchies, [
          ...localRows,
          ...localCols,
        ]);
        if (conflict) return conflict;
      }
      return canDropFieldToZone({
        field,
        fromZone,
        toZone,
        numericFields: numericSet,
        rowFields: localRows,
        columnFields: localCols,
      })
        ? null
        : "";
    },
    [numericSet, localCols, localRows, hierarchies],
  );
  const canDropToZone = useCallback(
    (field: string, fromZone: ZoneKey | undefined, toZone: ZoneKey): boolean =>
      getDropBlockReason(field, fromZone, toZone) === null,
    [getDropBlockReason],
  );

  // Unified ordered list of measure ids (real fields + synthetic ids) for the
  // Values zone, resolved against localValueOrder + localVals + localSynthetics.
  const orderedValueMeasures = useMemo(
    () =>
      reconcileValueOrder(localValueOrder, {
        values: localVals,
        synthetic_measures: localSynthetics,
      } as PivotConfigV1),
    [localValueOrder, localVals, localSynthetics],
  );
  const syntheticIdSet = useMemo(
    () => new Set(localSynthetics.map((m) => m.id)),
    [localSynthetics],
  );

  const handleDragStart = useCallback(
    (event: DragStartEvent) => {
      const data = event.active.data.current as
        | {
            field?: string;
            zone?: string;
            type?: string;
            syntheticId?: string;
          }
        | undefined;
      if (data?.type === "synthetic" && data.syntheticId) {
        const measure = localSynthetics.find((m) => m.id === data.syntheticId);
        setDragOverlay({
          field: measure?.label ?? data.syntheticId,
          zone: "synthetic",
        });
      } else if (data?.field) {
        setDragOverlay({ field: data.field, zone: data.zone });
      }
      setAddMenuField(null);
    },
    [localSynthetics],
  );

  const handleDragOver = useCallback(
    (event: DragOverEvent) => {
      const { active, over } = event;
      const activeData = active.data.current as
        | { field?: string; zone?: string; type?: string }
        | undefined;
      // Synthetic chips only reorder within Values; don't highlight zones.
      if (activeData?.type === "synthetic") {
        setDragActiveZone(null);
        setDragActiveZoneInvalid(false);
        setDragInvalidReason(null);
        return;
      }
      if (!over) {
        setDragActiveZone(null);
        setDragActiveZoneInvalid(false);
        setDragInvalidReason(null);
        return;
      }
      const targetZone =
        over.data.current?.zone ??
        (over.data.current?.type === "container"
          ? String(over.id).replace("sp-zone-", "")
          : null);
      const blockReason =
        activeData?.field && targetZone
          ? getDropBlockReason(
              activeData.field,
              activeData.zone as ZoneKey | undefined,
              targetZone as ZoneKey,
            )
          : null;
      setDragActiveZone(targetZone);
      setDragActiveZoneInvalid(blockReason !== null);
      setDragInvalidReason(blockReason || null);
    },
    [getDropBlockReason],
  );

  // Shared by handleDragEnd: apply a unified reorder across the Values zone
  // (any mix of real fields and synthetic measures). Returns true if handled.
  const applyValuesReorder = useCallback(
    (activeMeasureId: string, overMeasureId: string): boolean => {
      if (activeMeasureId === overMeasureId) return false;
      const oldIdx = orderedValueMeasures.indexOf(activeMeasureId);
      const newIdx = orderedValueMeasures.indexOf(overMeasureId);
      if (oldIdx === -1 || newIdx === -1) return false;
      const next = arrayMove(orderedValueMeasures, oldIdx, newIdx);
      const synById = new Map(localSynthetics.map((m) => [m.id, m]));
      const newVals: string[] = [];
      const newSyns: SyntheticMeasureConfig[] = [];
      for (const id of next) {
        const syn = synById.get(id);
        if (syn) newSyns.push(syn);
        else newVals.push(id);
      }
      setLocalVals(newVals);
      setLocalSynthetics(newSyns);
      setLocalValueOrder(next);
      return true;
    },
    [orderedValueMeasures, localSynthetics],
  );

  const handleDragEnd = useCallback(
    (event: DragEndEvent) => {
      const { active, over } = event;
      setDragActiveZone(null);
      setDragActiveZoneInvalid(false);
      setDragInvalidReason(null);
      setDragOverlay(null);
      if (!over) return;

      const activeData = active.data.current as
        | {
            zone?: string;
            field?: string;
            type?: string;
            syntheticId?: string;
          }
        | undefined;
      const overData = over.data.current as
        | {
            zone?: string;
            field?: string;
            type?: string;
            syntheticId?: string;
          }
        | undefined;

      // Unified Values-zone reorder: real↔real, real↔synthetic,
      // synthetic↔synthetic. Detected when both active and over resolve to a
      // measure id (field name or synthetic id).
      const activeMeasureId =
        activeData?.type === "synthetic"
          ? activeData.syntheticId
          : activeData?.zone === "values"
            ? activeData.field
            : undefined;
      const overMeasureId =
        overData?.type === "synthetic"
          ? overData.syntheticId
          : overData?.zone === "values"
            ? overData.field
            : undefined;
      if (activeMeasureId && overMeasureId) {
        applyValuesReorder(activeMeasureId, overMeasureId);
        return;
      }

      // Synthetic chips cannot leave the Values zone.
      if (activeData?.type === "synthetic") return;

      const targetZone =
        overData?.zone ??
        (overData?.type === "container"
          ? String(over.id).replace("sp-zone-", "")
          : null);
      if (
        activeData?.field &&
        targetZone &&
        !canDropToZone(
          activeData.field,
          activeData.zone as ZoneKey | undefined,
          targetZone as ZoneKey,
        )
      ) {
        return;
      }

      const action = resolveDragEnd({
        activeData,
        overId: over.id,
        overData,
      });
      if (!action) return;

      if (action.type === "reorder") {
        const { zone, field, overField } = action;
        const setter =
          zone === "rows"
            ? setLocalRows
            : zone === "columns"
              ? setLocalCols
              : zone === "filters"
                ? setLocalFilterFields
                : setLocalVals;
        setter((arr) => {
          const oldIdx = arr.indexOf(field);
          const newIdx = arr.indexOf(overField);
          if (oldIdx === -1 || newIdx === -1) return arr;
          return arrayMove(arr, oldIdx, newIdx);
        });
      } else if (action.type === "cross-zone") {
        moveToZone(action.field, action.fromZone, action.toZone);
      } else if (action.type === "add-from-available") {
        addToZone(action.field, action.toZone);
      }
    },
    [moveToZone, addToZone, canDropToZone, applyValuesReorder],
  );

  const handleDragCancel = useCallback(() => {
    setDragActiveZone(null);
    setDragActiveZoneInvalid(false);
    setDragInvalidReason(null);
    setDragOverlay(null);
  }, []);

  // Sortable IDs for each zone
  const rowSortableIds = useMemo(
    () => localRows.map((f) => makeZoneItemId("rows", f)),
    [localRows],
  );
  const colSortableIds = useMemo(
    () => localCols.map((f) => makeZoneItemId("columns", f)),
    [localCols],
  );
  const valSortableIds = useMemo(
    () =>
      orderedValueMeasures.map((id) =>
        syntheticIdSet.has(id)
          ? `synthetic::${id}`
          : makeZoneItemId("values", id),
      ),
    [orderedValueMeasures, syntheticIdSet],
  );

  // -- Apply handler --
  // The config the current draft would produce, normalized as on Apply.
  const buildDraftConfig = useCallback((): PivotConfigV1 => {
    const subtotalsValue = (() => {
      if (!localShowSubtotals) return false;
      if (Array.isArray(localShowSubtotals) && localShowSubtotals.length === 0)
        return false;
      return localShowSubtotals;
    })();

    let newConfig: PivotConfigV1 = {
      ...config,
      rows: expandHierarchyFields(localRows, hierarchies),
      columns: expandHierarchyFields(localCols, hierarchies),
      values: localVals,
      aggregation: localAgg,
      show_values_as:
        Object.keys(localShowAs).length > 0 ? localShowAs : undefined,
      synthetic_measures:
        localSynthetics.length > 0 ? localSynthetics : undefined,
      show_row_totals: localShowRowTotals,
      show_column_totals: localShowColTotals,
      show_subtotals: subtotalsValue,
      row_layout: localRowLayout,
      repeat_row_labels:
        localRowLayout === "table" && localRepeatLabels ? true : undefined,
      sticky_headers: localStickyHeaders,
      values_axis: localValuesAxis !== "columns" ? localValuesAxis : undefined,
      filter_fields:
        localFilterFields.length > 0 ? localFilterFields : undefined,
      filters: Object.keys(localFilters).length > 0 ? localFilters : undefined,
    };

    // Reconcile unified value_order against the resolved values / synthetics.
    // Drop it when it equals the default `[...values, ...synthetic_ids]`.
    const reconciledOrder = reconcileValueOrder(localValueOrder, newConfig);
    const defaultOrder = [
      ...newConfig.values,
      ...(newConfig.synthetic_measures ?? []).map((m) => m.id),
    ];
    const isDefaultOrder =
      reconciledOrder.length === defaultOrder.length &&
      reconciledOrder.every((id, i) => id === defaultOrder[i]);
    if (isDefaultOrder) {
      delete newConfig.value_order;
    } else {
      newConfig.value_order = reconciledOrder;
    }

    // Cleanup after subtotals off
    if (!subtotalsValue) {
      delete newConfig.collapsed_groups;
      delete newConfig.repeat_row_labels;
    }
    if (localRowLayout === "hierarchy") {
      delete newConfig.repeat_row_labels;
    }

    newConfig = cleanupConfigAfterFieldChanges(config, newConfig);
    // A hierarchy newly placed on an axis opens at its top level.
    newConfig = applyHierarchyDefaults(config, newConfig);
    return newConfig;
  }, [
    config,
    localRows,
    localCols,
    localVals,
    localAgg,
    localShowAs,
    localSynthetics,
    localValueOrder,
    localShowRowTotals,
    localShowColTotals,
    localShowSubtotals,
    localRowLayout,
    localRepeatLabels,
    localStickyHeaders,
    localValuesAxis,
    localFilterFields,
    localFilters,
    hierarchies,
  ]);

  const handleApply = useCallback(() => {
    isApplyingRef.current = true;
    const newConfig = buildDraftConfig();
    onConfigChange(newConfig);
    configFingerprintRef.current = stringifyPivotConfig(newConfig);

    requestAnimationFrame(() => {
      isApplyingRef.current = false;
    });
    if (docked) {
      // Stay open; force a re-sync from the applied config when it arrives,
      // so normalizations made on apply don't leave a phantom "dirty" draft.
      panelFingerprintRef.current = "";
    } else {
      onClose();
    }
  }, [docked, buildDraftConfig, onConfigChange, onClose]);

  // Auto-apply: send the draft without closing the panel. The panel
  // fingerprint is set to the applied config, so its arrival doesn't reset a
  // draft the user has edited further in the meantime.
  const autoApplyDraft = useCallback(() => {
    const newConfig = buildDraftConfig();
    const newFingerprint = stringifyPivotConfig(newConfig);
    if (newFingerprint === stringifyPivotConfig(config)) {
      // Nothing effective to apply; the draft only differs from the config
      // in ways Apply normalizes away. Adopt the config so it stops differing.
      syncDraftFromConfig();
      return;
    }
    isApplyingRef.current = true;
    onConfigChange(newConfig);
    configFingerprintRef.current = newFingerprint;
    panelFingerprintRef.current = panelFieldsFingerprint(newConfig);
    requestAnimationFrame(() => {
      isApplyingRef.current = false;
    });
  }, [buildDraftConfig, config, onConfigChange, syncDraftFromConfig]);
  const autoApplyDraftRef = useRef(autoApplyDraft);
  autoApplyDraftRef.current = autoApplyDraft;

  // -- Available fields container: auto-size on mount, resize freely, persist to localStorage --
  // CSS sets height:AVAIL_CHIPS_DEFAULT_HEIGHT with no max-height so the resize handle
  // is never blocked by a CSS cap.
  //
  // A callback ref is used instead of useRef + useEffect because the component returns null
  // when !visible, meaning a regular ref is null when effects fire on the open→visible
  // state transition. The callback ref fires exactly when the element enters/leaves the DOM.
  //
  // Auto-size (no saved height):
  //   A one-shot ResizeObserver measures scrollHeight after the browser has fully laid out
  //   the flex chips (requestAnimationFrame fires too early; scrollHeight can be 0 or stale
  //   at that point). The observer disconnects immediately after the first callback so it
  //   never saves the programmatic resize to localStorage.
  //
  // Persist (user-driven resize):
  //   pointerup on document fires when the user releases the CSS resize handle. This never
  //   fires for programmatic height changes, preventing the auto-sized value from polluting
  //   the saved state and ensuring every open re-measures fresh when no user pref exists.
  const AVAIL_CHIPS_DEFAULT_HEIGHT = 100;
  const AVAIL_CHIPS_MIN_HEIGHT = 40; // matches CSS min-height
  const lsKey = `pivot-avail-fields-height-${instanceKey ?? "default"}`;
  const availChipsPointerUpRef = useRef<(() => void) | null>(null);
  const availChipsInitObserverRef = useRef<ResizeObserver | null>(null);

  const availChipsRef = useCallback(
    (el: HTMLDivElement | null) => {
      // Cleanup previous listeners/observers (handles unmount + lsKey change)
      availChipsInitObserverRef.current?.disconnect();
      availChipsInitObserverRef.current = null;
      if (availChipsPointerUpRef.current) {
        document.removeEventListener(
          "pointerup",
          availChipsPointerUpRef.current,
        );
        availChipsPointerUpRef.current = null;
      }

      if (!el) return;

      // Restore a user-saved height, or auto-size to content on first open
      let restored = false;
      try {
        const saved = localStorage.getItem(lsKey);
        if (saved) {
          el.style.height = saved;
          restored = true;
        }
      } catch {
        // localStorage unavailable (private browsing, sandboxed iframe) — proceed without it
      }

      if (!restored) {
        // One-shot ResizeObserver: fires after the browser has fully laid out the flex chips.
        // We cannot read scrollHeight while height:100px is applied because when content is
        // shorter than the container, scrollHeight equals the container height (no overflow),
        // not the content height — so the shrink condition never fires. Instead we temporarily
        // set height:"auto" to collapse the container to its natural content size, measure,
        // then apply the capped value. Both mutations happen synchronously inside the callback
        // before the next paint, so there is no visible flash.
        const initObserver = new ResizeObserver(() => {
          initObserver.disconnect();
          availChipsInitObserverRef.current = null;
          el.style.height = "auto"; // collapse to natural content height
          const natural = Math.min(
            el.scrollHeight + 2, // +2 for top/bottom border (box-sizing: border-box)
            AVAIL_CHIPS_DEFAULT_HEIGHT,
          );
          el.style.height = `${natural}px`;
        });
        initObserver.observe(el);
        availChipsInitObserverRef.current = initObserver;
      }

      // Persist only user-driven resizes: pointerup fires when the CSS resize handle is
      // released but does not fire for programmatic height changes.
      const handlePointerUp = () => {
        const h = el.style.height;
        if (!h || parseFloat(h) < AVAIL_CHIPS_MIN_HEIGHT) return;
        try {
          localStorage.setItem(lsKey, h);
        } catch {
          // localStorage unavailable — silently skip
        }
      };
      document.addEventListener("pointerup", handlePointerUp);
      availChipsPointerUpRef.current = handlePointerUp;
    },
    [lsKey], // stable: only recreates if instanceKey changes
  );

  // -- Dirty check: disable Apply when nothing changed --
  const hasChanges = useMemo(() => {
    const arrEq = (a: string[], b: string[]) =>
      a.length === b.length && a.every((v, i) => v === b[i]);
    const initRowTotals = config.show_row_totals ?? config.show_totals;
    const initColTotals = config.show_column_totals ?? config.show_totals;
    const initSynthetics = config.synthetic_measures ?? [];

    if (!arrEq(localRows, collapseHierarchyFields(config.rows, hierarchies)))
      return true;
    if (!arrEq(localCols, collapseHierarchyFields(config.columns, hierarchies)))
      return true;
    if (!arrEq(localVals, config.values)) return true;
    if (JSON.stringify(localAgg) !== JSON.stringify(config.aggregation))
      return true;
    if (JSON.stringify(localSynthetics) !== JSON.stringify(initSynthetics))
      return true;
    if (
      JSON.stringify(localValueOrder ?? null) !==
      JSON.stringify(config.value_order ?? null)
    )
      return true;
    if (JSON.stringify(localShowRowTotals) !== JSON.stringify(initRowTotals))
      return true;
    if (JSON.stringify(localShowColTotals) !== JSON.stringify(initColTotals))
      return true;
    if (
      JSON.stringify(localShowSubtotals) !==
      JSON.stringify(config.show_subtotals)
    )
      return true;
    if (localRowLayout !== (config.row_layout ?? "table")) return true;
    if (localRepeatLabels !== !!config.repeat_row_labels) return true;
    if (localStickyHeaders !== (config.sticky_headers !== false)) return true;
    if (localValuesAxis !== (config.values_axis ?? "columns")) return true;
    if (!arrEq(localFilterFields, config.filter_fields ?? [])) return true;
    if (JSON.stringify(localFilters) !== JSON.stringify(config.filters ?? {}))
      return true;
    if (
      JSON.stringify(localShowAs) !==
      JSON.stringify(config.show_values_as ?? {})
    )
      return true;
    return false;
  }, [
    config,
    localRows,
    localCols,
    localVals,
    localAgg,
    localSynthetics,
    localValueOrder,
    localShowRowTotals,
    localShowColTotals,
    localShowSubtotals,
    localRowLayout,
    localRepeatLabels,
    localStickyHeaders,
    localValuesAxis,
    localFilterFields,
    localFilters,
    localShowAs,
    hierarchies,
  ]);

  // Auto-apply the draft shortly after the last edit. Keyed on the draft's
  // content, so re-renders that don't change it don't restart the timer.
  const draftFingerprint = useMemo(
    () =>
      JSON.stringify([
        localRows,
        localCols,
        localVals,
        localAgg,
        localShowAs,
        localSynthetics,
        localValueOrder,
        localShowRowTotals,
        localShowColTotals,
        localShowSubtotals,
        localRowLayout,
        localRepeatLabels,
        localStickyHeaders,
        localValuesAxis,
        localFilterFields,
        localFilters,
      ]),
    [
      localRows,
      localCols,
      localVals,
      localAgg,
      localShowAs,
      localSynthetics,
      localValueOrder,
      localShowRowTotals,
      localShowColTotals,
      localShowSubtotals,
      localRowLayout,
      localRepeatLabels,
      localStickyHeaders,
      localValuesAxis,
      localFilterFields,
      localFilters,
    ],
  );
  useEffect(() => {
    // An open measure builder is mid-edit; its result is applied once added.
    if (!open || !autoApply || !hasChanges || synState.editing) return;
    const timer = setTimeout(
      () => autoApplyDraftRef.current(),
      AUTO_APPLY_DELAY_MS,
    );
    return () => clearTimeout(timer);
  }, [open, autoApply, hasChanges, draftFingerprint, synState.editing]);

  // -- Panel open/close animation --
  const [visible, setVisible] = useState(false);
  const [animatingOut, setAnimatingOut] = useState(false);

  useEffect(() => {
    if (open) {
      setVisible(true);
      setAnimatingOut(false);
    } else if (visible) {
      setAnimatingOut(true);
      const timer = setTimeout(() => {
        setVisible(false);
        setAnimatingOut(false);
      }, 150);
      return () => clearTimeout(timer);
    }
  }, [open]); // eslint-disable-line react-hooks/exhaustive-deps

  // -- Available field chip with add menu --
  const [addMenuField, setAddMenuField] = useState<string | null>(null);
  const addMenuRef = useRef<HTMLDivElement>(null);
  const availChipRefs = useRef<Map<string, HTMLSpanElement>>(new Map());
  const [addMenuPos, setAddMenuPos] = useState<{
    top: number;
    left: number;
  } | null>(null);
  useClickOutside(addMenuRef, () => setAddMenuField(null), !!addMenuField);

  useEffect(() => {
    if (!addMenuField) return;
    const panel = panelRef.current;
    if (!panel) return;
    const closeMenu = () => setAddMenuField(null);
    panel.addEventListener("scroll", closeMenu, { passive: true });
    window.addEventListener("resize", closeMenu);
    return () => {
      panel.removeEventListener("scroll", closeMenu);
      window.removeEventListener("resize", closeMenu);
    };
  }, [addMenuField]);

  const openAddMenu = useCallback((field: string) => {
    setAddMenuField((prev) => {
      if (prev === field) return null;
      const el = availChipRefs.current.get(field);
      const wrapperEl = containerRef.current;
      if (el && wrapperEl) {
        const chipRect = el.getBoundingClientRect();
        const wrapperRect = wrapperEl.getBoundingClientRect();
        setAddMenuPos({
          top: chipRect.bottom - wrapperRect.top + 2,
          left: chipRect.left - wrapperRect.left,
        });
      }
      return field;
    });
  }, []);

  if (!visible) return null;

  const isDocked = docked && !!dockTarget;
  const panelClassName = `${styles.panel} ${isDocked ? styles.panelDocked : ""} ${animatingOut ? styles.panelExit : styles.panelEnter}`;

  // Wraps the panel body in the positioned shell. A docked panel is portaled
  // into PivotRoot's dock slot beside the table; otherwise it is a popover
  // anchored to the toolbar settings button.
  const renderShell = (body: ReactNode): ReactElement => {
    const shell = (
      <div
        ref={containerRef}
        className={`${styles.wrapper} ${isDocked ? styles.wrapperDocked : ""}`}
      >
        <div
          ref={panelRef}
          tabIndex={-1}
          className={panelClassName}
          role={isDocked ? "region" : "dialog"}
          aria-label="Table settings"
          onKeyDown={handleKeyDown}
          data-testid="settings-panel"
          data-docked={isDocked ? "true" : undefined}
        >
          {onToggleDocked && (
            <div className={styles.panelHeader}>
              <span className={styles.panelTitle}>Table Settings</span>
              <button
                type="button"
                data-panel-header-btn
                className={styles.panelHeaderBtn}
                onClick={onToggleDocked}
                aria-pressed={isDocked}
                aria-label={
                  isDocked
                    ? "Show settings as popover"
                    : "Dock settings beside table"
                }
                title={
                  isDocked
                    ? "Show settings as popover"
                    : "Dock settings beside table"
                }
                data-testid="settings-dock-toggle"
              >
                {isDocked ? <UndockIcon /> : <DockIcon />}
              </button>
              {isDocked && (
                <button
                  type="button"
                  data-panel-header-btn
                  className={styles.panelHeaderBtn}
                  onClick={onClose}
                  aria-label="Close settings"
                  title="Close settings"
                  data-testid="settings-close"
                >
                  <CloseIcon />
                </button>
              )}
            </div>
          )}
          {body}
        </div>
      </div>
    );
    return isDocked && dockTarget ? createPortal(shell, dockTarget) : shell;
  };

  // -- Locked mode --
  if (locked) {
    return renderShell(
      <LockedView config={config} showStickyToggle={showStickyToggle} />,
    );
  }

  // -- Interactive mode --
  return renderShell(
    <>
      <DndContext
        sensors={sensors}
        collisionDetection={pointerWithin}
        onDragStart={handleDragStart}
        onDragOver={handleDragOver}
        onDragEnd={handleDragEnd}
        onDragCancel={handleDragCancel}
      >
        {/* Available Fields */}
        <span className={styles.sectionTitle}>Available Fields</span>
        <span className={styles.sectionHint}>
          Drag fields to a zone below, or click to add
        </span>
        {showFieldSearch && (
          <div className={styles.fieldSearchWrapper}>
            <input
              type="text"
              className={styles.fieldSearchInput}
              placeholder="Search fields..."
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              data-testid="settings-field-search"
            />
          </div>
        )}
        <div ref={availChipsRef} className={styles.availableFieldsChips}>
          {filteredAvailable.length === 0 ? (
            <span className={styles.noFields}>
              {searchQuery ? "No matching fields" : "No fields available"}
            </span>
          ) : (
            filteredAvailable.map((f) => (
              <DraggableAvailableChip
                key={f}
                field={f}
                displayLabel={
                  isHierarchyName(hierarchies, f)
                    ? f
                    : getRenderedValueLabel(config, f)
                }
                hierarchyLevels={
                  isHierarchyName(hierarchies, f) ? hierarchies[f] : undefined
                }
                onToggleMenu={() => {
                  if (getAvailableChipMenu(f).length === 0) return;
                  openAddMenu(f);
                }}
                isAssigned={
                  localRows.includes(f) ||
                  localCols.includes(f) ||
                  localVals.includes(f) ||
                  localFilterFields.includes(f) ||
                  isLevelOfPlacedHierarchy(f)
                }
                chipRef={(el) => {
                  if (el) availChipRefs.current.set(f, el);
                  else availChipRefs.current.delete(f);
                }}
              />
            ))
          )}
        </div>

        {/* Portaled add-menu for available field chips */}
        {addMenuField &&
          addMenuPos &&
          containerRef.current &&
          createPortal(
            <div
              ref={addMenuRef}
              className={styles.addMenu}
              style={{
                position: "absolute",
                top: addMenuPos.top,
                left: addMenuPos.left,
                zIndex: 50,
              }}
              onMouseDown={(e) => e.stopPropagation()}
            >
              {getAvailableChipMenu(addMenuField).map((item) => (
                <button
                  key={item.label}
                  type="button"
                  className={styles.addMenuItem}
                  onMouseDown={(e) => {
                    e.preventDefault();
                    e.stopPropagation();
                  }}
                  onClick={(e) => {
                    e.stopPropagation();
                    item.action();
                    setAddMenuField(null);
                  }}
                >
                  {item.label}
                </button>
              ))}
            </div>,
            containerRef.current,
          )}

        {/* Filters zone */}
        <span className={styles.sectionTitle}>Filters</span>
        <DropZone
          zoneId="filters"
          isActive={dragActiveZone === "filters" && !dragActiveZoneInvalid}
          isInvalid={dragActiveZone === "filters" && dragActiveZoneInvalid}
          invalidMessage={dragInvalidReason ?? undefined}
        >
          <SortableContext
            items={localFilterFields.map((f) => makeZoneItemId("filters", f))}
            strategy={horizontalListSortingStrategy}
          >
            {localFilterFields.length === 0 ? (
              <span className={styles.zoneEmpty}>Drop fields here</span>
            ) : (
              localFilterFields.map((field) => (
                <FilterZoneChip
                  key={field}
                  id={makeZoneItemId("filters", field)}
                  field={field}
                  displayLabel={getDimensionLabel(config, field)}
                  filter={localFilters[field]}
                  uniqueValues={
                    filterFieldValues?.[field] ??
                    pivotData?.getUniqueValues(field) ??
                    []
                  }
                  onFilterChange={handleLocalFilterChange}
                  onRemove={removeFromFilterZone}
                  portalTarget={pickerPortalTarget ?? containerRef.current}
                />
              ))
            )}
          </SortableContext>
        </DropZone>

        {/* Rows zone */}
        <span className={styles.sectionTitle}>Rows</span>
        <DropZone
          zoneId="rows"
          isActive={dragActiveZone === "rows" && !dragActiveZoneInvalid}
          isInvalid={dragActiveZone === "rows" && dragActiveZoneInvalid}
          invalidMessage={dragInvalidReason ?? undefined}
        >
          <SortableContext
            items={rowSortableIds}
            strategy={horizontalListSortingStrategy}
          >
            {localRows.length === 0 ? (
              <span className={styles.zoneEmpty}>Drop fields here</span>
            ) : (
              localRows.map((field) => {
                const gc = (config.member_groups ?? []).filter(
                  (g) => g.field === field,
                ).length;
                return (
                  <ZoneChip
                    key={field}
                    id={makeZoneItemId("rows", field)}
                    zone="rows"
                    field={field}
                    displayLabel={
                      isHierarchyName(hierarchies, field)
                        ? field
                        : getDimensionLabel(config, field)
                    }
                    isFrozen={isFieldFrozen(field)}
                    hierarchyLevels={
                      isHierarchyName(hierarchies, field)
                        ? hierarchies[field]
                        : undefined
                    }
                    onRemove={(f) => removeFromZone(f, "rows")}
                    menuItems={[]}
                    groupCount={gc}
                    onOpenGroupManager={
                      onOpenGroupManager && gc > 0
                        ? () => onOpenGroupManager(field)
                        : undefined
                    }
                  />
                );
              })
            )}
          </SortableContext>
        </DropZone>

        {/* Columns zone */}
        <span className={styles.sectionTitle}>Columns</span>
        <DropZone
          zoneId="columns"
          isActive={dragActiveZone === "columns" && !dragActiveZoneInvalid}
          isInvalid={dragActiveZone === "columns" && dragActiveZoneInvalid}
          invalidMessage={dragInvalidReason ?? undefined}
        >
          <SortableContext
            items={colSortableIds}
            strategy={horizontalListSortingStrategy}
          >
            {localCols.length === 0 ? (
              <span className={styles.zoneEmpty}>Drop fields here</span>
            ) : (
              localCols.map((field) => {
                const gc = (config.member_groups ?? []).filter(
                  (g) => g.field === field,
                ).length;
                return (
                  <ZoneChip
                    key={field}
                    id={makeZoneItemId("columns", field)}
                    zone="columns"
                    field={field}
                    displayLabel={
                      isHierarchyName(hierarchies, field)
                        ? field
                        : getDimensionLabel(config, field)
                    }
                    isFrozen={isFieldFrozen(field)}
                    hierarchyLevels={
                      isHierarchyName(hierarchies, field)
                        ? hierarchies[field]
                        : undefined
                    }
                    onRemove={(f) => removeFromZone(f, "columns")}
                    menuItems={[]}
                    groupCount={gc}
                    onOpenGroupManager={
                      onOpenGroupManager && gc > 0
                        ? () => onOpenGroupManager(field)
                        : undefined
                    }
                  />
                );
              })
            )}
          </SortableContext>
        </DropZone>

        {/* Values zone */}
        <span className={styles.sectionTitle}>Values</span>
        <DropZone
          zoneId="values"
          isActive={dragActiveZone === "values" && !dragActiveZoneInvalid}
          isInvalid={dragActiveZone === "values" && dragActiveZoneInvalid}
          invalidMessage={
            dragInvalidReason ?? "Only numeric fields can be added to Values"
          }
        >
          <SortableContext
            items={valSortableIds}
            strategy={horizontalListSortingStrategy}
          >
            {localVals.length === 0 && localSynthetics.length === 0 ? (
              <span className={styles.zoneEmpty}>Drop fields here</span>
            ) : (
              orderedValueMeasures.map((id) => {
                if (syntheticIdSet.has(id)) {
                  const measure = localSynthetics.find((m) => m.id === id);
                  if (!measure) return null;
                  return (
                    <SortableSyntheticZoneChip
                      key={`syn:${measure.id}`}
                      id={`synthetic::${measure.id}`}
                      syntheticId={measure.id}
                      label={measure.label}
                      onEdit={() => openEditSynthetic(measure)}
                      onRemove={removeSynthetic}
                    />
                  );
                }
                const field = id;
                return (
                  <ZoneChip
                    key={`fld:${field}`}
                    id={makeZoneItemId("values", field)}
                    zone="values"
                    field={field}
                    displayLabel={getRenderedValueLabel(config, field)}
                    isFrozen={frozenColumns?.has(field)}
                    isValues
                    aggLabel={
                      AGG_LABELS[localAgg?.[field] ?? "sum"]
                        ? AGG_LABELS[localAgg?.[field] ?? "sum"].slice(0, 3)
                        : "Sum"
                    }
                    aggregationControl={
                      !frozenColumns?.has(field) ? (
                        <>
                          <InlineDisplayPicker
                            field={field}
                            value={localShowAs[field] ?? "raw"}
                            onChange={handleShowAsChange}
                            portalTarget={containerRef.current}
                            testIdPrefix="settings-display"
                          />
                          <InlineAggPicker
                            field={field}
                            value={localAgg?.[field] ?? "sum"}
                            onChange={handleAggChange}
                            portalTarget={containerRef.current}
                            triggerVariant="chevron"
                          />
                        </>
                      ) : undefined
                    }
                    onRemove={(f) => removeFromZone(f, "values")}
                    menuItems={[]}
                  />
                );
              })
            )}
          </SortableContext>
        </DropZone>
        <button
          type="button"
          className={styles.addMeasureBtn}
          onClick={openCreateSynthetic}
          data-testid="settings-add-synthetic"
        >
          + Add measure
        </button>

        {/* Synthetic builder */}
        {synState.editing && (
          <div
            className={styles.syntheticBuilder}
            data-testid="settings-synthetic-builder"
          >
            <div className={styles.builderField}>
              <span className={styles.builderFieldLabel}>Name</span>
              <input
                className={styles.builderInput}
                value={synState.label}
                onChange={(e) =>
                  setSynState((s) => ({
                    ...s,
                    label: e.target.value,
                    error: null,
                  }))
                }
              />
            </div>
            <div className={styles.builderField}>
              <span className={styles.builderFieldLabel}>Operation</span>
              <BuilderSelect
                testId="settings-synthetic-operation"
                ariaLabel="Synthetic measure operation"
                value={synState.operation}
                options={SYNTHETIC_OPERATION_OPTIONS}
                onChange={(operation) =>
                  setSynState((s) => ({
                    ...s,
                    operation,
                  }))
                }
                portalTarget={containerRef.current}
              />
              {synState.operation !== "formula" &&
                synState.numerator &&
                synState.denominator && (
                  <div className={styles.formulaHint}>{formulaPreview}</div>
                )}
            </div>
            {synState.operation === "formula" ? (
              <div
                className={`${styles.builderField} ${styles.formulaSection}`}
              >
                <span className={styles.formulaLabelRow}>
                  <span className={styles.builderFieldLabel}>Formula</span>
                  <FormulaHelpTooltip />
                </span>
                <span className={styles.formulaSubtitle}>
                  Wrap field names in quotes. Fields use their configured
                  aggregation (default: Sum).
                </span>
                <FormulaFieldHints
                  formula={synState.formula}
                  numericColumns={allNumeric}
                  onInsertField={(field) =>
                    setSynState((s) => ({
                      ...s,
                      formula: s.formula + `"${field}"`,
                      error: null,
                    }))
                  }
                />
                <textarea
                  className={`${styles.builderInput} ${styles.formulaTextarea}`}
                  value={synState.formula}
                  placeholder={'e.g. "Revenue" / "Cost"'}
                  rows={3}
                  data-testid="settings-synthetic-formula"
                  onChange={(e) =>
                    setSynState((s) => ({
                      ...s,
                      formula: e.target.value,
                      error: null,
                    }))
                  }
                />
              </div>
            ) : (
              <>
                <div className={styles.builderField}>
                  <span className={styles.builderFieldLabel}>Measure A</span>
                  <BuilderSelect
                    testId="settings-synthetic-numerator"
                    ariaLabel="Synthetic measure numerator"
                    value={synState.numerator}
                    options={allNumeric.map((c) => ({
                      value: c,
                      label: c,
                    }))}
                    onChange={(numerator) =>
                      setSynState((s) => ({ ...s, numerator }))
                    }
                    portalTarget={containerRef.current}
                  />
                </div>
                <div className={styles.builderField}>
                  <span className={styles.builderFieldLabel}>Measure B</span>
                  <BuilderSelect
                    testId="settings-synthetic-denominator"
                    ariaLabel="Synthetic measure denominator"
                    value={synState.denominator}
                    options={allNumeric.map((c) => ({
                      value: c,
                      label: c,
                    }))}
                    onChange={(denominator) =>
                      setSynState((s) => ({ ...s, denominator }))
                    }
                    portalTarget={containerRef.current}
                  />
                </div>
              </>
            )}
            <div className={styles.builderField}>
              <span className={styles.builderFieldLabel}>
                Format (optional)
              </span>
              <div className={styles.formatPresets}>
                {SYNTHETIC_FORMAT_PRESETS.map((preset) => (
                  <button
                    key={preset.value}
                    type="button"
                    className={`${styles.formatPresetBtn} ${synState.format.trim() === preset.value ? styles.formatPresetBtnActive : ""}`}
                    onClick={() =>
                      setSynState((s) => ({
                        ...s,
                        format: preset.value,
                        error: null,
                      }))
                    }
                  >
                    {preset.label}
                  </button>
                ))}
              </div>
              <input
                className={styles.builderInput}
                value={synState.format}
                placeholder="e.g. .1%, $,.0f, ,.2f"
                onChange={(e) =>
                  setSynState((s) => ({
                    ...s,
                    format: e.target.value,
                    error: null,
                  }))
                }
              />
              {trimmedFormat && (
                <div className={styles.formatPreview}>
                  {hasValidFormatPreview
                    ? `Example: ${formatWithPattern(formatPreviewSample, trimmedFormat)}`
                    : "Example unavailable (invalid format pattern)"}
                </div>
              )}
            </div>
            {synState.error && (
              <div className={styles.builderError}>{synState.error}</div>
            )}
            <div className={styles.builderActions}>
              <button
                type="button"
                className={styles.builderBtn}
                onClick={() => setSynState(initialSyntheticState)}
                data-testid="settings-synthetic-cancel"
              >
                Cancel
              </button>
              <button
                type="button"
                className={`${styles.builderBtn} ${styles.builderBtnPrimary}`}
                onClick={saveSynthetic}
                data-testid="settings-synthetic-save"
              >
                Save
              </button>
            </div>
          </div>
        )}

        <DragOverlay dropAnimation={null}>
          {dragOverlay ? (
            dragOverlay.zone === "synthetic" ? (
              <span
                className={`${styles.syntheticChip} ${styles.dragOverlayChip}`}
              >
                <GripDotsIcon />
                <span className={styles.syntheticIcon}>fx</span>
                {dragOverlay.field}
              </span>
            ) : (
              <span
                className={`${dragOverlay.zone ? styles.zoneChip : styles.availableChip} ${styles.dragOverlayChip}`}
              >
                <GripDotsIcon />
                {dragOverlay.field}
              </span>
            )
          ) : null}
        </DragOverlay>
      </DndContext>

      {/* Layout section — structural controls for row and values axes */}
      {(localRows.length > 0 || localVals.length >= 1) && (
        <>
          <span className={styles.sectionTitle} style={{ marginTop: 0 }}>
            Table Layout
          </span>
          <div className={styles.layoutGrid}>
            {localRows.length > 0 && (
              <div
                className={styles.layoutRow}
                data-testid="settings-row-layout"
              >
                <span className={styles.rowLayoutLabel}>Row orientation:</span>
                <div
                  className={styles.segmentedControl}
                  role="group"
                  aria-label="Row layout"
                >
                  {ROW_LAYOUT_OPTIONS.map((option) => {
                    const isActive = localRowLayout === option.value;
                    return (
                      <button
                        key={option.value}
                        type="button"
                        className={`${styles.segmentedOption} ${isActive ? styles.segmentedOptionActive : ""}`}
                        aria-pressed={isActive}
                        onClick={() => handleRowLayoutChange(option.value)}
                        data-testid={`settings-row-layout-${option.value}`}
                      >
                        {option.label}
                      </button>
                    );
                  })}
                </div>
              </div>
            )}
            {localVals.length >= 1 &&
              (() => {
                const hasPeriodMode = Object.values(localShowAs).some((m) =>
                  isPeriodComparisonMode(m),
                );
                // Mirror Python validation: block when temporal hierarchy is active.
                // Two ways a temporal axis can be active (each independently):
                //   1. An axis field has an explicit date_grains entry (regardless of
                //      auto_date_hierarchy setting).
                //   2. auto_date_hierarchy is enabled AND a date/datetime field is on an
                //      axis (detected via columnTypes when pivotData is available).
                const axisFields = [...localRows, ...localCols];
                const columnTypes = pivotData?.getColumnTypes();
                const hasTemporalAxis = axisFields.some(
                  (f) =>
                    config.date_grains?.[f] !== undefined ||
                    (config.auto_date_hierarchy !== false &&
                      (columnTypes?.get(f) === "date" ||
                        columnTypes?.get(f) === "datetime")),
                );
                const isDisabled = hasPeriodMode || hasTemporalAxis;
                const disabledReason = hasPeriodMode
                  ? "Incompatible with period comparison show values as modes"
                  : hasTemporalAxis
                    ? "Incompatible with active temporal hierarchy on rows/columns"
                    : undefined;
                return (
                  <div
                    className={styles.layoutRow}
                    data-testid="settings-values-axis"
                    title={disabledReason}
                  >
                    <span className={styles.rowLayoutLabel}>Values axis:</span>
                    <div
                      className={`${styles.segmentedControl} ${isDisabled ? styles.segmentedControlDisabled : ""}`}
                      role="group"
                      aria-label="Values axis placement"
                    >
                      {(
                        [
                          { value: "columns", label: "Columns" },
                          { value: "rows", label: "Rows" },
                        ] as const
                      ).map((option) => {
                        const isActive = localValuesAxis === option.value;
                        return (
                          <button
                            key={option.value}
                            type="button"
                            className={`${styles.segmentedOption} ${isActive ? styles.segmentedOptionActive : ""}`}
                            aria-pressed={isActive}
                            disabled={isDisabled}
                            onClick={() =>
                              !isDisabled && setValuesAxisDirect(option.value)
                            }
                            data-testid={`settings-values-axis-${option.value}`}
                          >
                            {option.label}
                          </button>
                        );
                      })}
                    </div>
                    {disabledReason && (
                      <span className={styles.layoutIncompatible}>
                        (incompatible)
                      </span>
                    )}
                  </div>
                );
              })()}
          </div>
        </>
      )}

      {/* Display toggles */}
      <span className={styles.sectionTitle} style={{ marginTop: 0 }}>
        Display
      </span>
      <div className={styles.displayGrid}>
        <label
          className={styles.checkboxLabel}
          data-testid="settings-row-totals"
          title={
            rowTotalsDisabled
              ? "Requires at least one column dimension"
              : undefined
          }
        >
          <input
            ref={(el) => {
              if (el) el.indeterminate = rowTotalsIndeterminate;
            }}
            type="checkbox"
            checked={showRowTotals}
            onChange={toggleRowTotals}
            disabled={rowTotalsDisabled}
          />
          <span>Row Totals</span>
        </label>
        <label
          className={styles.checkboxLabel}
          data-testid="settings-col-totals"
          title={
            colTotalsDisabled
              ? "Requires at least one row dimension"
              : undefined
          }
        >
          <input
            ref={(el) => {
              if (el) el.indeterminate = colTotalsIndeterminate;
            }}
            type="checkbox"
            checked={showColTotals}
            onChange={toggleColTotals}
            disabled={colTotalsDisabled}
          />
          <span>Column Totals</span>
        </label>
        {localRows.length >= 2 && (
          <label
            className={styles.checkboxLabel}
            data-testid="settings-subtotals"
          >
            <input
              ref={(el) => {
                if (el) el.indeterminate = subtotalsIndeterminate;
              }}
              type="checkbox"
              checked={localRowLayout === "hierarchy" ? true : subtotalsChecked}
              onChange={toggleSubtotals}
              disabled={localRowLayout === "hierarchy"}
            />
            <span>
              {localRowLayout === "hierarchy"
                ? "Subtotals (always on in hierarchy)"
                : "Subtotals"}
            </span>
          </label>
        )}
        {localRows.length >= 2 && (
          <label
            className={styles.checkboxLabel}
            data-testid="settings-repeat-labels"
          >
            <input
              type="checkbox"
              checked={localRepeatLabels}
              onChange={toggleRepeatLabels}
              disabled={localRowLayout === "hierarchy"}
            />
            <span>Repeat Labels</span>
          </label>
        )}
        {showStickyToggle && (
          <label
            className={styles.checkboxLabel}
            data-testid="settings-sticky-headers"
          >
            <input
              type="checkbox"
              checked={localStickyHeaders}
              onChange={toggleStickyHeaders}
            />
            <span>Sticky Headers</span>
          </label>
        )}
      </div>

      {/* Read-only display of active analytical filters (set via column header menus). */}
      {((config.top_n_filters ?? []).length > 0 ||
        (config.value_filters ?? []).length > 0) && (
        <div data-testid="settings-analytical-filters">
          <span className={styles.sectionTitle}>Analytical Filters</span>
          <div
            style={{
              fontSize: 11,
              color: "var(--st-text-color)",
              opacity: 0.6,
              marginBottom: 4,
              marginTop: 2,
            }}
          >
            Set via column header menus. Totals include all data.
          </div>
          {(config.top_n_filters ?? []).map((f, i) => (
            <div
              key={`topn-${i}`}
              style={{
                fontSize: 11,
                padding: "2px 6px",
                marginBottom: 2,
                borderRadius: 4,
                background:
                  "color-mix(in srgb, var(--st-primary-color) 10%, transparent)",
                color: "var(--st-primary-color)",
              }}
            >
              {f.direction === "top" ? "Top" : "Bottom"} {f.n} {f.field} by{" "}
              {f.by}
              {f.axis === "columns" ? " (cols)" : ""}
            </div>
          ))}
          {(config.value_filters ?? []).map((f, i) => (
            <div
              key={`vf-${i}`}
              style={{
                fontSize: 11,
                padding: "2px 6px",
                marginBottom: 2,
                borderRadius: 4,
                background:
                  "color-mix(in srgb, var(--st-primary-color) 10%, transparent)",
                color: "var(--st-primary-color)",
              }}
            >
              {f.field} · {f.by} {f.operator} {f.value}
              {f.operator === "between" && f.value2 !== undefined
                ? ` – ${f.value2}`
                : ""}
              {f.axis === "columns" ? " (cols)" : ""}
            </div>
          ))}
        </div>
      )}

      {!synState.editing && (
        <div className={styles.footer}>
          {onToggleAutoApply && (
            <label
              className={`${styles.checkboxLabel} ${styles.autoApplyToggle}`}
              title="Apply each change as you make it, without pressing Apply"
            >
              <input
                type="checkbox"
                checked={autoApply}
                onChange={onToggleAutoApply}
                data-testid="settings-auto-apply"
              />
              Auto-apply
            </label>
          )}
          {autoApply ? (
            // Changes are already applied: nothing to reset or apply. A docked
            // panel closes from its header.
            !isDocked && (
              <button
                type="button"
                className={styles.cancelBtn}
                onClick={onClose}
                data-testid="settings-done"
              >
                Close
              </button>
            )
          ) : (
            <>
              {isDocked ? (
                <button
                  type="button"
                  className={styles.cancelBtn}
                  onClick={resetLocalState}
                  disabled={!hasChanges}
                  data-testid="settings-reset"
                >
                  Reset
                </button>
              ) : (
                <button
                  type="button"
                  className={styles.cancelBtn}
                  onClick={onClose}
                  data-testid="settings-cancel"
                >
                  Cancel
                </button>
              )}
              <button
                type="button"
                className={styles.applyBtn}
                onClick={handleApply}
                disabled={!hasChanges}
                data-testid="settings-apply"
              >
                Apply
              </button>
            </>
          )}
        </div>
      )}
    </>,
  );
};

export default SettingsPanel;
