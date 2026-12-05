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

import { tableFromIPC, Table, Type, Vector } from "apache-arrow";
import type { DataRecord } from "./PivotData";
import type { ColumnarDataSource, ColumnType, ColumnTypeMap } from "./types";

/**
 * CCv2 delivers DataFrames as Apache Arrow Table objects (not raw Uint8Array).
 * The framework's `reconstructMixedData` already calls `tableFromIPC` and
 * replaces the placeholder with a `Table` instance before the data reaches
 * the component's renderer function.
 *
 * We accept `unknown` because the `PivotTableData.dataframe` is typed as
 * `unknown`, and handle both Table instances and raw Uint8Array for safety.
 */

function toTable(arrowData: unknown): Table | null {
  if (!arrowData) return null;

  if (arrowData instanceof Table) {
    return arrowData;
  }

  if (arrowData instanceof Uint8Array) {
    if (arrowData.byteLength === 0) return null;
    try {
      return tableFromIPC(arrowData);
    } catch {
      console.warn("Failed to parse Arrow IPC data");
      return null;
    }
  }

  // In some environments the Table prototype check fails due to different
  // module instances. Fall back to duck-typing: if it has schema.fields
  // and numRows, treat it as a Table.
  if (
    typeof arrowData === "object" &&
    arrowData !== null &&
    "schema" in arrowData &&
    "numRows" in arrowData &&
    "getChild" in arrowData
  ) {
    return arrowData as Table;
  }

  return null;
}

const ARROW_TYPE_MAP: Record<number, ColumnType> = {
  2: "integer", // Type.Int
  3: "float", // Type.Float
  5: "string", // Type.Utf8
  6: "boolean", // Type.Bool
  7: "float", // Type.Decimal
  8: "date", // Type.Date
  10: "datetime", // Type.Timestamp
  20: "string", // Type.LargeUtf8
};

/** The parts of an Arrow dictionary column chunk read by `decodeDictionary`. */
interface DictionaryChunk {
  readonly length: number;
  readonly nullCount: number;
  readonly values: ArrayLike<number> | BigInt64Array;
  readonly dictionary?: Vector;
  getValid(index: number): boolean;
}

/**
 * Values of a dictionary-encoded column as a flat array, decoding each
 * dictionary entry once. Arrow's own `get(i)` decodes the UTF-8 string on
 * every read, which dominated aggregation time on large string dimensions.
 * Returns null when the layout isn't the expected one (the caller then reads
 * through `get`).
 */
function decodeDictionary(vec: Vector): unknown[] | null {
  const out: unknown[] = new Array(vec.length);
  const decodedDictionaries = new Map<Vector, unknown[]>();
  let row = 0;
  for (const chunk of vec.data as unknown as DictionaryChunk[]) {
    const codes = chunk.values;
    const dictionary = chunk.dictionary;
    if (!dictionary || codes instanceof BigInt64Array) return null;
    let entries = decodedDictionaries.get(dictionary);
    if (!entries) {
      entries = new Array(dictionary.length);
      for (let i = 0; i < dictionary.length; i++)
        entries[i] = dictionary.get(i);
      decodedDictionaries.set(dictionary, entries);
    }
    const hasNulls = chunk.nullCount > 0;
    for (let i = 0; i < chunk.length; i++, row++) {
      out[row] = hasNulls && !chunk.getValid(i) ? null : entries[codes[i]!];
    }
  }
  return row === vec.length ? out : null;
}

export class ArrowDataSource implements ColumnarDataSource {
  private readonly columnMap = new Map<string, Vector>();
  private readonly float64Cache = new Map<string, Float64Array | null>();
  /** Per-column value readers, built on first read of each column. */
  private readonly readers = new Map<string, (rowIndex: number) => unknown>();

  constructor(private readonly table: Table) {
    for (const field of table.schema.fields) {
      const child = table.getChild(field.name);
      if (child) this.columnMap.set(field.name, child);
    }
  }

  get numRows(): number {
    return this.table.numRows;
  }

  getValue(rowIndex: number, fieldName: string): unknown {
    let read = this.readers.get(fieldName);
    if (!read) {
      read = this.createReader(fieldName);
      this.readers.set(fieldName, read);
    }
    return read(rowIndex);
  }

  private createReader(fieldName: string): (rowIndex: number) => unknown {
    const vec = this.columnMap.get(fieldName);
    if (!vec) return () => undefined;
    if (vec.type.typeId === Type.Dictionary) {
      const values = decodeDictionary(vec);
      if (values) return (rowIndex) => values[rowIndex];
    }
    return (rowIndex) => vec.get(rowIndex);
  }

  getColumnNames(): string[] {
    return this.table.schema.fields.map((f) => f.name);
  }

  getFloat64Column(fieldName: string): Float64Array | null {
    if (this.float64Cache.has(fieldName)) {
      return this.float64Cache.get(fieldName)!;
    }
    const vec = this.columnMap.get(fieldName);
    if (!vec) {
      this.float64Cache.set(fieldName, null);
      return null;
    }
    try {
      const arr = vec.toArray();
      if (arr instanceof Float64Array) {
        this.float64Cache.set(fieldName, arr);
        return arr;
      }
      if (
        arr instanceof Float32Array ||
        arr instanceof Int32Array ||
        arr instanceof Int16Array ||
        arr instanceof Int8Array ||
        arr instanceof Uint32Array ||
        arr instanceof Uint16Array ||
        arr instanceof Uint8Array
      ) {
        const f64 = new Float64Array(arr.length);
        for (let i = 0; i < arr.length; i++) f64[i] = arr[i]!;
        this.float64Cache.set(fieldName, f64);
        return f64;
      }
    } catch {
      // toArray() not supported for this type
    }
    this.float64Cache.set(fieldName, null);
    return null;
  }

  getColumnTypes(): ColumnTypeMap {
    const result: ColumnTypeMap = new Map();
    for (const field of this.table.schema.fields) {
      // Dictionary-encoded columns (pandas categoricals) take the type of
      // their values.
      const typeId =
        field.type.typeId === Type.Dictionary
          ? field.type.dictionary.typeId
          : field.type.typeId;
      const mapped = ARROW_TYPE_MAP[typeId];
      if (mapped) result.set(field.name, mapped);
    }
    return result;
  }
}

export class DataRecordSource implements ColumnarDataSource {
  constructor(
    private readonly records: DataRecord[],
    private readonly columns: string[],
  ) {}

  get numRows(): number {
    return this.records.length;
  }

  getValue(rowIndex: number, fieldName: string): unknown {
    return this.records[rowIndex]![fieldName];
  }

  getColumnNames(): string[] {
    return this.columns;
  }
}

export function createArrowDataSource(
  arrowData: unknown,
): ColumnarDataSource | null {
  const table = toTable(arrowData);
  if (!table) return null;
  return new ArrowDataSource(table);
}

/**
 * Parse Arrow data (Table or IPC buffer) into plain JS records suitable
 * for the PivotData engine.
 */
export function parseArrowToRecords(arrowData: unknown): DataRecord[] {
  const table = toTable(arrowData);
  if (!table) return [];

  const columnNames = table.schema.fields.map((f) => f.name);
  const columns = columnNames.map((name) => ({
    name,
    vector: table.getChild(name),
  }));
  const numRows = table.numRows;
  const records: DataRecord[] = new Array(numRows);

  for (let i = 0; i < numRows; i++) {
    const record: DataRecord = {};
    for (const column of columns) {
      record[column.name] = column.vector ? column.vector.get(i) : null;
    }
    records[i] = record;
  }

  return records;
}

/**
 * Extract column names from Arrow data without fully materializing records.
 */
export function getArrowColumnNames(arrowData: unknown): string[] {
  const table = toTable(arrowData);
  if (!table) return [];
  return table.schema.fields.map((f) => f.name);
}

/**
 * Detect which columns are numeric (for auto-detecting values/measures).
 */
export function getNumericColumns(arrowData: unknown): string[] {
  const table = toTable(arrowData);
  if (!table) return [];
  return table.schema.fields
    .filter((f) => {
      const typeId = f.type.typeId;
      // Arrow numeric type IDs: Int=2, Float=3, Decimal=7
      return typeId === 2 || typeId === 3 || typeId === 7;
    })
    .map((f) => f.name);
}

export { toTable };
