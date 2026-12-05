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
 * Named dimension hierarchies (e.g. Org = org_level1 > org_level2 > org_level3).
 *
 * Storage model: `config.rows` / `config.columns` always hold the *expanded*
 * level fields, so the engine, renderers, sorting, filtering, export and the
 * Python hybrid path treat hierarchy levels as ordinary nested dimensions.
 * Drill-down node by node comes from the existing subtotal + collapsed-group
 * machinery.
 *
 * The UI works on a *logical* view where a full, in-order, contiguous run of a
 * hierarchy's levels is shown as one token (the hierarchy name). These helpers
 * convert between the two views and apply the defaults that make a freshly
 * added hierarchy open at its top level.
 */

import type { PivotConfigV1 } from "./types";

export type Hierarchies = Readonly<Record<string, readonly string[]>>;

const EMPTY: Hierarchies = Object.freeze({});

/** Valid hierarchies from the config (2+ levels each). */
export function getHierarchies(config: PivotConfigV1): Hierarchies {
  const h = config.hierarchies;
  if (!h) return EMPTY;
  const out: Record<string, readonly string[]> = {};
  for (const [name, levels] of Object.entries(h)) {
    if (Array.isArray(levels) && levels.length >= 2) out[name] = levels;
  }
  return out;
}

export function hasHierarchies(hierarchies: Hierarchies): boolean {
  return Object.keys(hierarchies).length > 0;
}

export function isHierarchyName(
  hierarchies: Hierarchies,
  field: string,
): boolean {
  return Object.prototype.hasOwnProperty.call(hierarchies, field);
}

/** Name of the hierarchy that `field` is a level of, if any. */
export function findHierarchyForLevel(
  hierarchies: Hierarchies,
  field: string,
): string | undefined {
  for (const [name, levels] of Object.entries(hierarchies)) {
    if (levels.includes(field)) return name;
  }
  return undefined;
}

/**
 * Logical view: replace each full, in-order, contiguous run of a hierarchy's
 * levels with the hierarchy name. Partial or reordered runs stay as plain
 * level fields.
 */
export function collapseHierarchyFields(
  fields: readonly string[],
  hierarchies: Hierarchies,
): string[] {
  if (!hasHierarchies(hierarchies)) return [...fields];
  const out: string[] = [];
  let i = 0;
  outer: while (i < fields.length) {
    for (const [name, levels] of Object.entries(hierarchies)) {
      if (
        levels[0] === fields[i] &&
        levels.every((level, k) => fields[i + k] === level)
      ) {
        out.push(name);
        i += levels.length;
        continue outer;
      }
    }
    out.push(fields[i]);
    i += 1;
  }
  return out;
}

/**
 * Storage view: replace hierarchy names with their level fields. A level that
 * would appear twice (e.g. listed on its own and inside its hierarchy) is kept
 * only at its first position.
 */
export function expandHierarchyFields(
  fields: readonly string[],
  hierarchies: Hierarchies,
): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  for (const field of fields) {
    const parts = isHierarchyName(hierarchies, field)
      ? hierarchies[field]
      : [field];
    for (const part of parts) {
      if (seen.has(part)) continue;
      seen.add(part);
      out.push(part);
    }
  }
  return out;
}

/** Config with rows/columns in the logical (hierarchy-token) view. */
export function toLogicalConfig(config: PivotConfigV1): PivotConfigV1 {
  const h = getHierarchies(config);
  if (!hasHierarchies(h)) return config;
  return {
    ...config,
    rows: collapseHierarchyFields(config.rows, h),
    columns: collapseHierarchyFields(config.columns, h),
  };
}

/** Inverse of toLogicalConfig: rows/columns back to level fields. */
export function fromLogicalConfig(config: PivotConfigV1): PivotConfigV1 {
  const h = getHierarchies(config);
  if (!hasHierarchies(h)) return config;
  return {
    ...config,
    rows: expandHierarchyFields(config.rows, h),
    columns: expandHierarchyFields(config.columns, h),
  };
}

/**
 * Why `field` can't go to a rows/columns zone given the current logical zone
 * contents, or null if it can. Hierarchies and their own levels are mutually
 * exclusive on the axes: the hierarchy already includes every level.
 */
export function getHierarchyConflict(
  field: string,
  hierarchies: Hierarchies,
  logicalAxisFields: readonly string[],
): string | null {
  if (isHierarchyName(hierarchies, field)) return null;
  const owner = findHierarchyForLevel(hierarchies, field);
  if (owner && logicalAxisFields.includes(owner)) {
    return `${field} is already included in the ${owner} hierarchy`;
  }
  return null;
}

/**
 * When a hierarchy is added to a zone, drop any of its levels that were placed
 * there individually, so the hierarchy owns them.
 */
export function removeHierarchyLevels(
  logicalFields: readonly string[],
  hierarchies: Hierarchies,
  hierarchyName: string,
): string[] {
  const levels = new Set(hierarchies[hierarchyName] ?? []);
  return logicalFields.filter((f) => !levels.has(f));
}

/**
 * Defaults for hierarchies that `next` places on an axis and `prev` didn't:
 *
 * - rows: subtotals switched on (needed for collapsible groups in the table
 *   layout) and all row groups collapsed, so the
 *   hierarchy opens at its top level and expands one node at a time.
 * - columns: all column groups collapsed.
 *
 * Expects storage-view (expanded) configs.
 */
export function applyHierarchyDefaults(
  prev: PivotConfigV1,
  next: PivotConfigV1,
): PivotConfigV1 {
  const h = getHierarchies(next);
  if (!hasHierarchies(h)) return next;
  const prevRows = new Set(collapseHierarchyFields(prev.rows, h));
  const prevCols = new Set(collapseHierarchyFields(prev.columns, h));
  const addedOnRows = collapseHierarchyFields(next.rows, h).filter(
    (f) => isHierarchyName(h, f) && !prevRows.has(f),
  );
  const addedOnCols = collapseHierarchyFields(next.columns, h).filter(
    (f) => isHierarchyName(h, f) && !prevCols.has(f),
  );
  if (addedOnRows.length === 0 && addedOnCols.length === 0) return next;

  const updated: PivotConfigV1 = { ...next };
  if (addedOnRows.length > 0) {
    // Collapsible row groups need subtotals at every level above the leaves,
    // including outer dimensions placed before the hierarchy. The tree layout
    // implies them already.
    if (updated.row_layout !== "hierarchy") updated.show_subtotals = true;
    if (updated.rows.length >= 2) updated.collapsed_groups = ["__ALL__"];
  }
  if (addedOnCols.length > 0 && updated.columns.length >= 2) {
    updated.collapsed_col_groups = ["__ALL__"];
  }
  return updated;
}
