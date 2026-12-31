import fs from "node:fs";
import { defineConfig } from "@playwright/test";

const SYSTEM_CHROME =
  process.env.PLAYWRIGHT_CHROME_PATH ??
  ["/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"].find((p) =>
    fs.existsSync(p),
  );

export default defineConfig({
  testDir: "./e2e",
  timeout: 30_000,
  fullyParallel: false,
  retries: process.env.CI ? 1 : 0,
  use: {
    baseURL: "http://127.0.0.1:4173",
    viewport: { width: 1440, height: 880 },
    deviceScaleFactor: process.env.CAPTURE_SCREENSHOTS ? 2 : 1,
    acceptDownloads: true,
    launchOptions: SYSTEM_CHROME && !process.env.CI ? { executablePath: SYSTEM_CHROME } : undefined,
  },
  webServer: {
    command: "npm run preview -- --host 127.0.0.1 --port 4173 --strictPort",
    url: "http://127.0.0.1:4173",
    reuseExistingServer: !process.env.CI,
    timeout: 30_000,
  },
});
