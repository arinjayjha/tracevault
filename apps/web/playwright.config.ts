import { defineConfig, devices } from "@playwright/test";

const PORT = 4173;
// Set BASE_URL to test a deployed site (e.g. the Vercel production URL) instead of local out/.
const REMOTE = process.env.BASE_URL;

export default defineConfig({
  testDir: "./e2e",
  timeout: 60_000,
  retries: process.env.CI ? 1 : 0,
  reporter: process.env.CI ? [["list"], ["html", { open: "never" }]] : "list",
  use: {
    baseURL: REMOTE ?? `http://localhost:${PORT}`,
    trace: "retain-on-failure",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
  // Serve the static export exactly as a static host would (run `pnpm build` first).
  webServer: REMOTE
    ? undefined
    : {
        command: `pnpm exec serve out -l ${PORT} --no-clipboard`,
        url: `http://localhost:${PORT}`,
        reuseExistingServer: !process.env.CI,
      },
});
