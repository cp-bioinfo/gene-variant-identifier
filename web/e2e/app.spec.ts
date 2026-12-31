import fs from "node:fs";
import path from "node:path";
import { expect, test } from "@playwright/test";

const CAPTURE = process.env.CAPTURE_SCREENSHOTS === "1";
const ASSETS_DIR = path.resolve(import.meta.dirname, "../../docs/assets");

test.describe("Gene Variant Identifier Local-First Web App E2E", () => {
  test("runs SnpEff demo end-to-end with zero external network egress, interactive filters, Output Navigator, and XLSX/CSV export", async ({
    page,
  }) => {
    const externalRequests: string[] = [];
    const pageErrors: string[] = [];

    page.on("request", (req) => {
      const url = req.url();
      if (url.startsWith("http://") || url.startsWith("https://")) {
        const parsed = new URL(url);
        if (parsed.hostname !== "127.0.0.1" && parsed.hostname !== "localhost") {
          externalRequests.push(url);
        }
      }
    });
    page.on("pageerror", (err) => pageErrors.push(err.message));

    await page.goto("/");
    await expect(page.getByRole("heading", { name: "Gene Variant Identifier" })).toBeVisible();

    // Load bundled multi-pool SnpEff demo
    await page.getByRole("button", { name: "Load SnpEff Demo" }).click();
    await expect(page.getByText("sample_a.txt")).toBeVisible();
    await expect(page.getByText("sample_e.txt")).toBeVisible();

    if (CAPTURE) {
      fs.mkdirSync(ASSETS_DIR, { recursive: true });
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-pools.png") });
    }

    // Run analysis inside Web Worker -> automatically navigates to Output Navigator
    await page.getByRole("button", { name: /Run Analysis/ }).first().click();
    await expect(page.getByText("Surviving Variants")).toBeVisible({ timeout: 15_000 });
    await expect(page.getByRole("button", { name: /Candidate: Gene/ })).toBeVisible();

    // Capture unobstructed Output Navigator hero + Row Inspector drawer view
    if (CAPTURE) {
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-output-table.png") });
      await page.locator(".vtable-row-body").nth(1).click();
      await expect(page.locator(".drawer-panel")).toBeVisible();
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-output.png") });
      await page.getByRole("button", { name: "Close" }).click();
    }

    // Open Candidate: Gene sheet and click first body row to open Row Inspector drawer
    await page.getByRole("button", { name: /Candidate: Gene/ }).click();
    await expect(page.getByText("AT1G00002").first()).toBeVisible();
    await page.locator(".vtable-row-body").first().click();
    await expect(page.locator(".drawer-panel")).toBeVisible();
    await expect(page.locator(".drawer-panel")).toContainText("Sheet: Candidate: Gene");
    await page.getByRole("button", { name: "Close" }).click();

    // Test global search
    const searchInput = page.getByPlaceholder("Search chromo, position, gene, effect...");
    await searchInput.fill("AT3G12345");
    await expect(page.getByText("AT3G12345").first()).toBeVisible();
    await searchInput.fill("");

    // Verify XLSX export downloads valid ZIP/XLSX magic bytes
    const [xlsxDownload] = await Promise.all([
      page.waitForEvent("download"),
      page.getByRole("button", { name: "Export .xlsx" }).click(),
    ]);
    const xlsxPath = await xlsxDownload.path();
    expect(xlsxPath).not.toBeNull();
    const xlsxBytes = fs.readFileSync(xlsxPath!);
    expect(xlsxBytes[0]).toBe(0x50); // 'P'
    expect(xlsxBytes[1]).toBe(0x4b); // 'K'

    // Verify CSV export downloads formula-safe CSV
    const [csvDownload] = await Promise.all([
      page.waitForEvent("download"),
      page.getByRole("button", { name: "Filtered .csv" }).click(),
    ]);
    const csvPath = await csvDownload.path();
    expect(fs.readFileSync(csvPath!, "utf-8")).toContain("Gene_ID");

    // Inspect Filters tab (bidirectional visual + YAML + attrition funnel)
    await page.getByRole("button", { name: /2\. Filters/ }).click();
    await expect(page.getByText("Last Run Attrition Funnel")).toBeVisible();

    if (CAPTURE) {
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-filters.png") });
    }

    // Verify typing into rule name keeps focus (regression test for FilterBuilder key fix)
    const firstRuleInput = page.getByLabel("Rule name").first();
    await firstRuleInput.click();
    await firstRuleInput.pressSequentially(" Check");
    await expect(firstRuleInput).toBeFocused();

    // Switch to YAML mode and verify valid YAML preview
    await page.getByRole("button", { name: "YAML Editor" }).click();
    await expect(page.getByText(/Valid filter YAML/)).toBeVisible();
    await page.getByRole("button", { name: "Visual Builder" }).click();

    // Inspect Genes of Interest tab
    await page.getByRole("button", { name: /3\. Genes of Interest/ }).click();
    await expect(page.getByText("Pathway_A").first()).toBeVisible();
    await expect(page.getByText("AT3G12345").first()).toBeVisible();

    if (CAPTURE) {
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-genes.png") });
    }

    // Verify macOS Install modal opens cleanly
    await page.getByRole("button", { name: /Install on macOS/ }).click();
    await expect(page.getByText(/File → Add to Dock/)).toBeVisible();

    expect(externalRequests).toEqual([]);
    expect(pageErrors).toEqual([]);
  });

  test("runs VCF demo end-to-end and exports tabix-compatible BGZF .vcf.gz", async ({ page }) => {
    await page.goto("/");
    await page.getByRole("button", { name: "Load VCF Demo" }).click();
    await expect(page.getByText("eff_sample.vcf")).toBeVisible();

    await page.getByRole("button", { name: /Run Analysis/ }).first().click();
    await expect(page.getByText("Surviving Variants")).toBeVisible({ timeout: 15_000 });

    const [vcfGzDownload] = await Promise.all([
      page.waitForEvent("download"),
      page.getByRole("button", { name: ".vcf.gz", exact: true }).click(),
    ]);
    const gzPath = await vcfGzDownload.path();
    expect(gzPath).not.toBeNull();
    const bytes = fs.readFileSync(gzPath!);
    // Verify BGZF magic (1f 8b 08 04) + BC subfield (42 43)
    expect(bytes[0]).toBe(0x1f);
    expect(bytes[1]).toBe(0x8b);
    expect(bytes[3] & 0x04).toBe(0x04);
    expect(bytes[12]).toBe(0x42);
    expect(bytes[13]).toBe(0x43);
  });
});
