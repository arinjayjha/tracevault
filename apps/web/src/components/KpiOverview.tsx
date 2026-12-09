"use client";

import { useEffect, useState } from "react";
import { getEngine, query } from "@/lib/duckdb";

type Kpis = {
  total_traces: number;
  total_spans: number;
  total_tokens: number;
  trace_error_rate: number | null;
  p95_trace_duration_ms: number | null;
};

type State =
  | { status: "loading" }
  | { status: "error"; message: string }
  | { status: "ready"; kpis: Kpis; ms: number; dataThrough: string | null };

const fmt = new Intl.NumberFormat("en-US");

function Card({ label, value, testId }: { label: string; value: string; testId: string }) {
  return (
    <div className="rounded-xl border border-plum bg-eggplant-card p-5">
      <div className="text-xs uppercase tracking-wider text-muted">{label}</div>
      <div className="mt-2 text-3xl font-semibold text-orchid" data-testid={testId}>
        {value}
      </div>
    </div>
  );
}

export default function KpiOverview() {
  const [state, setState] = useState<State>({ status: "loading" });

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const { manifest } = await getEngine();
        const { rows, ms } = await query("SELECT * FROM kpis");
        if (!cancelled) {
          setState({ status: "ready", kpis: rows[0] as Kpis, ms, dataThrough: manifest.data_through });
        }
      } catch (err) {
        if (!cancelled) setState({ status: "error", message: String(err) });
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  if (state.status === "loading") {
    return (
      <p className="text-muted" data-testid="kpi-loading">
        Starting DuckDB-WASM in your browser…
      </p>
    );
  }
  if (state.status === "error") {
    return (
      <p className="text-error" role="alert" data-testid="kpi-error">
        ⚠ Could not load data: {state.message}
      </p>
    );
  }

  const { kpis, ms, dataThrough } = state;
  return (
    <section aria-label="Headline KPIs">
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <Card label="Total traces" value={fmt.format(kpis.total_traces)} testId="kpi-total-traces" />
        <Card label="Total spans" value={fmt.format(kpis.total_spans)} testId="kpi-total-spans" />
        <Card label="Total tokens" value={fmt.format(kpis.total_tokens)} testId="kpi-total-tokens" />
        <Card
          label="p95 trace duration"
          value={kpis.p95_trace_duration_ms == null ? "–" : `${fmt.format(Math.round(kpis.p95_trace_duration_ms))} ms`}
          testId="kpi-p95"
        />
      </div>
      <p className="mt-4 font-mono text-xs text-muted" data-testid="query-ms">
        Query ran in your browser in {ms.toFixed(1)} ms · data through {dataThrough ?? "n/a"}
      </p>
    </section>
  );
}
