# TraceVault web (static Next.js + DuckDB-WASM)

Static export (`out/`) that queries Gold Parquet files in the browser. No backend.

```bash
make web-data     # (repo root) run the Lite pipeline and export Parquet into public/data
pnpm dev          # local dev server
pnpm build        # static export -> out/
pnpm exec playwright test   # smoke test against out/ (build first)
```

Notes (see `docs/versions.md` at the repo root):
- `cacheComponents`/`partialPrefetching` are disabled: not supported with `output: "export"`.
- `apache-arrow` must match the version `@duckdb/duckdb-wasm` depends on (single Arrow copy).
- All URLs handed to DuckDB-WASM are absolute (its worker runs from a `blob:` URL).
- `vercel.json` disables Git auto-deploys: `public/data` is not in git, so Git-triggered
  builds would publish an empty site. Deploys go through `vercel deploy --prebuilt`.
- Next.js writes `AGENTS.md` for coding agents; it is committed on purpose.
