import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin } from "vite";

const PKG = JSON.parse(
  fs.readFileSync(path.resolve(import.meta.dirname, "package.json"), "utf-8"),
) as { version: string };
const APP_VERSION = PKG.version;

function normalizeBasePath(raw: string | undefined): string {
  if (!raw || raw === "/") return "/";
  const trimmed = raw.replace(/^\/+|\/+$/g, "");
  return `/${trimmed}/`;
}

const BASE_PATH = normalizeBasePath(process.env.VITE_BASE_PATH);
const STRICT_META_CSP = process.env.VITE_STRICT_META_CSP === "1";

const STATIC_META_CSP =
  "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; " +
  "img-src 'self' data: blob:; worker-src 'self' blob:; connect-src 'none'; " +
  "object-src 'none'; base-uri 'none'; form-action 'none'";

/**
 * Inject every built hashed asset under `dist/assets/` into `dist/sw.js` so the
 * offline macOS PWA pre-caches the Web Worker and lazy ExcelJS chunks on install
 * (eliminating cold-offline gaps without external SW plugin dependencies).
 * When `VITE_STRICT_META_CSP=1` (e.g. GitHub Pages, which ignores `_headers`),
 * also injects a strict zero-egress `<meta http-equiv="Content-Security-Policy">`.
 */
function injectSwPrecacheManifest(): Plugin {
  return {
    name: "gvi-sw-precache-manifest",
    apply: "build",
    transformIndexHtml(html) {
      if (!STRICT_META_CSP) return html;
      return html.replace(
        "<meta charset=\"UTF-8\" />",
        `<meta charset="UTF-8" />\n    <meta http-equiv="Content-Security-Policy" content="${STATIC_META_CSP}" />`,
      );
    },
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
        /const CACHE_NAME = "gvi-app-shell-v[^"]+";/,
        `const CACHE_NAME = "gvi-app-shell-v${APP_VERSION}-${buildHash}";`,
      );
      sw = sw.replace(
        'const BASE_URL = "/";',
        `const BASE_URL = ${JSON.stringify(BASE_PATH)};`,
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
  define: {
    __APP_VERSION__: JSON.stringify(APP_VERSION),
  },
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
