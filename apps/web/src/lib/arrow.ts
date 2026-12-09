import type { Table } from "apache-arrow";

export type Row = Record<string, unknown>;

/**
 * Convert an Arrow value into plain JS that JSON.stringify and chart libraries accept.
 * - BIGINT/HUGEINT arrive as BigInt (breaks JSON.stringify) -> number when safe, else string.
 * - Rows (StructRow) and LIST/STRUCT values are Arrow objects -> use toJSON(), never toArray():
 *   a StructRow also has toArray(), which drops the column names.
 */
export function toPlain(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (typeof value === "bigint") {
    const n = Number(value);
    return Number.isSafeInteger(n) ? n : value.toString();
  }
  if (typeof value !== "object" || value instanceof Date) return value;

  const maybe = value as { toJSON?: () => unknown };
  const json = typeof maybe.toJSON === "function" ? maybe.toJSON() : value;
  if (Array.isArray(json)) return json.map(toPlain);
  if (ArrayBuffer.isView(json)) return Array.from(json as unknown as ArrayLike<unknown>, toPlain);
  if (json !== null && typeof json === "object") {
    return Object.fromEntries(Object.entries(json).map(([k, x]) => [k, toPlain(x)]));
  }
  return json;
}

export function tableToRows(table: Table): Row[] {
  return table.toArray().map((r) => toPlain(r) as Row);
}
