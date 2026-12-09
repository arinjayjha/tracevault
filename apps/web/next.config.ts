import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // Fully static site: deployable to Vercel, GitHub Pages or Cloudflare Pages.
  output: "export",
  // Not supported with static export yet (node_modules/next/dist/docs/app/guides/static-exports.md).
  cacheComponents: false,
  partialPrefetching: false,
  turbopack: {
    rules: {
      "*.css": {
        loaders: ["@tailwindcss/turbopack"],
        as: "*.css",
      },
    },
  },
};

export default nextConfig;
