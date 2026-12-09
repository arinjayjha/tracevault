"use client";

import type { AsyncDuckDB, AsyncDuckDBConnection } from "@duckdb/duckdb-wasm";
import { tableToRows, type Row } from "./arrow";

export type Manifest = {
  generated_at: string;
  data_through: string | null;
  git_sha: string | null;
  total_bytes: number;
  files: Record<string, { file: string; rows: number; bytes: number }>;
};

type Engine = { db: AsyncDuckDB; conn: AsyncDuckDBConnection; manifest: Manifest };

let enginePromise: Promise<Engine> | null = null;

/** Absolute URL for a static asset. The DuckDB worker runs from a blob: URL, where relative
 *  paths do not resolve, so every URL handed to it must be absolute. */
function absolute(path: string): string {
  return new URL(path, window.location.origin).href;
}

async function init(): Promise<Engine> {
  // Client-only dynamic import: nothing of DuckDB-WASM runs at build/SSR time.
  const duckdb = await import("@duckdb/duckdb-wasm");

  // selectBundle picks the single-threaded "eh" bundle unless the page is cross-origin isolated
  // (static hosting can't send COOP/COEP headers, so we never rely on the threaded "coi" bundle).
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  const workerUrl = URL.createObjectURL(
    new Blob([`importScripts("${bundle.mainWorker!}");`], { type: "text/javascript" }),
  );
  const worker = new Worker(workerUrl);
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), worker);
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  URL.revokeObjectURL(workerUrl);

  const res = await fetch(absolute("/data/manifest.json"), { cache: "no-cache" });
  if (!res.ok) throw new Error(`manifest.json: HTTP ${res.status}`);
  const manifest = (await res.json()) as Manifest;

  const conn = await db.connect();
  await conn.query("SET TimeZone = 'UTC'");
  for (const [view, { file }] of Object.entries(manifest.files)) {
    await db.registerFileURL(file, absolute(`/data/${file}`), duckdb.DuckDBDataProtocol.HTTP, false);
    await conn.query(`CREATE OR REPLACE VIEW ${view} AS SELECT * FROM read_parquet('${file}')`);
  }
  return { db, conn, manifest };
}

export function getEngine(): Promise<Engine> {
  enginePromise ??= init().catch((err) => {
    enginePromise = null; // allow a retry after a failed start
    throw err;
  });
  return enginePromise;
}

export async function query(sql: string): Promise<{ rows: Row[]; ms: number }> {
  const { conn } = await getEngine();
  const t0 = performance.now();
  const table = await conn.query(sql);
  return { rows: tableToRows(table), ms: performance.now() - t0 };
}
