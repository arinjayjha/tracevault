import KpiOverview from "@/components/KpiOverview";

export default function Home() {
  return (
    <main className="mx-auto w-full max-w-5xl flex-1 px-6 py-12">
      <header className="mb-10">
        <p className="font-mono text-xs uppercase tracking-widest text-orchid">TraceVault</p>
        <h1 className="mt-2 text-3xl font-semibold">AI Agent Telemetry Lakehouse</h1>
        <p className="mt-2 max-w-2xl text-muted">
          Every number below is computed live in your browser by DuckDB-WASM, reading Gold Parquet
          files produced by an Iceberg + dbt pipeline. No backend.
        </p>
      </header>
      <KpiOverview />
    </main>
  );
}
