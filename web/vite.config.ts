import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin } from "vite";

function normalizeBasePath(raw: string | undefined): string {
  if (!raw || raw === "/") return "/";
  const trimmed = raw.replace(/^\/+|\/+$/g, "");
  return `/${trimmed}/`;
}

const BASE_PATH = normalizeBasePath(process.env.VITE_BASE_PATH);

/**
 * Inject every built hashed asset under `dist/assets/` into `dist/sw.js` so the
 * offline macOS PWA pre-caches the Web Worker and lazy ExcelJS chunks on install
 * (eliminating cold-offline gaps without external SW plugin dependencies).
 */
function injectSwPrecacheManifest(): Plugin {
  return {
    name: "gvi-sw-precache-manifest",
    apply: "build",
    closeBundle() {
      const distDir = path.resolve(import.meta.dirname, "dist");
      const swPath = path.join(distDir, "sw.js");
      const assetsDir = path.join(distDir, "assets");
      if (!fs.existsSync(swPath) || !fs.existsSync(assetsDir)) return;

      const assetFiles = fs
        .readdirSync(assetsDir)
        .filter((f) => !f.endsWith(".map"))
        .sort()
        .map((f) => `${BASE_PATH}assets/${f}`);

      const buildHash = crypto
        .createHash("sha256")
        .update(assetFiles.join("\n"))
        .digest("hex")
        .slice(0, 10);

      let sw = fs.readFileSync(swPath, "utf-8");
      sw = sw.replace(
        'const CACHE_NAME = "gvi-app-shell-v0.2.0";',
        `const CACHE_NAME = "gvi-app-shell-v0.2.0-${buildHash}";`,
      );
      sw = sw.replace(
        "const PRECACHE_ASSETS = [];",
        `const PRECACHE_ASSETS = ${JSON.stringify(assetFiles)};`,
      );
      fs.writeFileSync(swPath, sw, "utf-8");
    },
  };
}

export default defineConfig({
  base: BASE_PATH,
  plugins: [react(), injectSwPrecacheManifest()],
  worker: {
    format: "es",
  },
  build: {
    target: "es2022",
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks: {
          table: ["@tanstack/react-table", "@tanstack/react-virtual"],
        },
      },
    },
  },
});
