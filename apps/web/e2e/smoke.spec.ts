import { expect, test } from "@playwright/test";
import { readFileSync } from "node:fs";
import { join } from "node:path";

type Manifest = { files: Record<string, { rows: number }> };

test("overview KPIs are computed in the browser by DuckDB-WASM", async ({ page }) => {
  const consoleErrors: string[] = [];
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrors.push(msg.text());
  });
  page.on("pageerror", (err) => consoleErrors.push(err.message));

  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("AI Agent Telemetry Lakehouse");

  // KPI cards appear only after DuckDB-WASM started and queried the Parquet file.
  const traces = page.getByTestId("kpi-total-traces");
  await expect(traces).toBeVisible({ timeout: 45_000 });
  await expect(page.getByTestId("kpi-error")).toHaveCount(0);
  expect(Number((await traces.innerText()).replace(/,/g, ""))).toBeGreaterThan(0);
  await expect(page.getByTestId("query-ms")).toContainText("Query ran in your browser");

  // The page must reflect the exported data (manifest written by tracevault_pipeline/export_wasm.py).
  const manifest = JSON.parse(
    readFileSync(join(__dirname, "..", "out", "data", "manifest.json"), "utf8"),
  ) as Manifest;
  expect(manifest.files.kpis.rows).toBe(1);

  expect(consoleErrors).toEqual([]);
});
