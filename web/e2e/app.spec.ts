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
    await expect(
      page.getByRole("heading", { name: "Gene Variant Identifier", exact: true }),
    ).toBeVisible();

    // First-load guided walkthrough opens automatically on initial visit
    const tourDialog = page.getByRole("dialog", { name: "Welcome to Gene Variant Identifier" });
    await expect(tourDialog).toBeVisible();
    await tourDialog.getByRole("button", { name: /Next/ }).click();
    await expect(tourDialog.getByText("Step 1: Organize & Drop Your Pools")).toBeVisible();
    await tourDialog.getByRole("button", { name: /Next/ }).click();
    await expect(tourDialog.getByText(/Filter Noise & Flag Genes of Interest/)).toBeVisible();
    await tourDialog.getByRole("button", { name: /Next/ }).click();
    await expect(tourDialog.getByText("Gray — Background")).toBeVisible();
    await tourDialog.getByRole("button", { name: "Get Started" }).click();
    await expect(tourDialog).toBeHidden();

    // Reloading should NOT re-open the walkthrough once completed
    await page.reload();
    await expect(page.getByRole("dialog", { name: "Welcome to Gene Variant Identifier" })).toBeHidden();

    // Verify unified brand icon, plain-language offline pill, GitHub source link, and Quick Guide button
    await expect(page.locator("header .brand-icon")).toHaveAttribute("src", /icon\.svg$/);
    await expect(
      page.getByText(/Works 100% offline • Nothing ever uploaded • No trackers or telemetry/),
    ).toBeVisible();
    await expect(page.getByRole("link", { name: "GitHub", exact: true })).toHaveAttribute(
      "href",
      "https://github.com/cp-bioinfo/gene-variant-identifier",
    );

    // Persistent release-specific citation footer is visible on every tab
    const footer = page.getByRole("contentinfo", { name: "Software citation" });
    await expect(footer).toBeVisible();
    await expect(footer).toContainText("Cite (v0.3.0):");
    await expect(footer.getByRole("button", { name: "Copy Citation" })).toBeVisible();
    await expect(footer.getByRole("button", { name: "BibTeX" })).toBeVisible();

    // Quick Guide button re-opens the walkthrough anytime
    await page.getByRole("button", { name: "Quick Guide" }).click();
    await expect(page.getByRole("dialog", { name: "Welcome to Gene Variant Identifier" })).toBeVisible();
    await page.getByRole("button", { name: "Skip" }).click();
    await expect(page.getByRole("dialog", { name: "Welcome to Gene Variant Identifier" })).toBeHidden();

    // Inline (i) info tooltip reveals plain-English help on click and closes on Escape
    await page.getByRole("button", { name: "About variant pools" }).click();
    await expect(page.getByRole("tooltip")).toContainText("How pools are organized");
    await page.keyboard.press("Escape");
    await expect(page.getByRole("tooltip")).toBeHidden();

    // Load bundled multi-pool SnpEff demo
    await page.getByRole("button", { name: "Load SnpEff Demo" }).click();
    await expect(page.getByText("sample_a.txt")).toBeVisible();
    await expect(page.getByText("sample_e.txt")).toBeVisible();

    // Clicking any listed file opens Quick View with line filtering and paging controls
    await page.getByRole("button", { name: /sample_a\.txt/ }).click();
    const quickView = page.getByRole("dialog", { name: /sample_a\.txt/ });
    await expect(quickView).toBeVisible();
    await expect(quickView.getByText(/Showing lines 1–/)).toBeVisible();
    await quickView.getByLabel("Filter file lines").fill("STOP_GAINED");
    await expect(quickView.getByText(/Showing matches/)).toBeVisible();
    await expect(quickView.locator(".quickview-mark").first()).toHaveText("STOP_GAINED");
    await quickView.getByRole("button", { name: "Headers (#)" }).click();
    await expect(quickView.getByText(/No lines match the current filter/)).toBeVisible();
    await quickView.getByRole("button", { name: "Clear Filter" }).click();
    await expect(quickView.getByText(/Showing lines 1–/)).toBeVisible();
    await quickView.getByRole("button", { name: "Close file quick view" }).click();
    await expect(quickView).toBeHidden();

    if (CAPTURE) {
      fs.mkdirSync(ASSETS_DIR, { recursive: true });
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-pools.png") });
    }

    // Run analysis inside Web Worker -> automatically navigates to Output Navigator
    await page.getByRole("button", { name: /Run Analysis/ }).first().click();
    await expect(page.getByText("Surviving Variants")).toBeVisible({ timeout: 15_000 });
    await expect(page.getByRole("tab", { name: /Candidate Enriched Allele/ })).toBeVisible();
    await expect(page.getByRole("tab", { name: /Candidate Functional Sibling\/Clone/ })).toBeVisible();

    // Capture unobstructed Output Navigator hero + Row Inspector drawer view
    if (CAPTURE) {
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-output-table.png") });
      await page.locator(".vtable-row-body").nth(1).click();
      await expect(page.locator(".drawer-panel")).toBeVisible();
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-output.png") });
      await page.getByRole("button", { name: "Close" }).click();
    }

    // Open Candidate Enriched Allele sheet tab and click first body row to open Row Inspector drawer
    const candGeneTab = page.getByRole("tab", { name: /Candidate Enriched Allele/ });
    await candGeneTab.click();
    await expect(candGeneTab).toHaveAttribute("aria-selected", "true");
    await expect(page.getByText("AT1G00002").first()).toBeVisible();
    await page.locator(".vtable-row-body").first().click();
    await expect(page.locator(".drawer-panel")).toBeVisible();
    await expect(page.locator(".drawer-panel")).toContainText("Sheet: Candidate Enriched Allele");
    await expect(page.locator(".drawer-panel")).toContainText("Multiple Isoform Impacts");

    // Clicking a source file / Locate button from the Row Inspector opens Quick View filtered to that variant
    await page.locator(".drawer-panel").getByRole("button", { name: /Locate / }).first().click();
    const drawerQuickView = page.getByRole("dialog", { name: /pool_1 \/ sample_/ });
    await expect(drawerQuickView).toBeVisible();
    await expect(drawerQuickView.locator(".quickview-mark").first()).toBeVisible();
    await drawerQuickView.getByRole("button", { name: "Close file quick view" }).click();
    await expect(drawerQuickView).toBeHidden();

    await page.getByRole("button", { name: "Close" }).click();

    // Test global search (AT2G00010 is a genuine 3-pool Candidate Enriched Allele)
    const searchInput = page.getByPlaceholder("Search chromo, position, gene, effect...");
    await searchInput.fill("AT2G00010");
    await expect(page.getByText("AT2G00010").first()).toBeVisible();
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
    const csvText = fs.readFileSync(csvPath!, "utf-8");
    expect(csvText).toContain("Gene_ID");
    expect(csvText).toContain("Multiple Isoform Impacts");

    // Inspect Filters tab (bidirectional visual + YAML + attrition funnel)
    await page.getByRole("tab", { name: /2\. Filters/ }).click();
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

    // Inspect Genes of Interest tab (GVI-404 UX checks + screenshot)
    await page.getByRole("tab", { name: /3\. Genes of Interest/ }).click();
    await expect(page.getByText("Pathway_A").first()).toBeVisible();
    await expect(page.getByText("AT3G12345").first()).toBeVisible();
    await expect(page.getByPlaceholder("List name")).toBeVisible();
    await expect(page.getByRole("button", { name: "Mouse Ensembl (ENSMUSG...)" })).toBeVisible();
    await expect(page.getByRole("button", { name: "Mouse MGI (MGI:#####)" })).toBeVisible();
    await expect(footer).toBeVisible();

    if (CAPTURE) {
      await page.screenshot({ path: path.join(ASSETS_DIR, "screenshot-genes.png") });
    }

    await page.getByRole("button", { name: "About gene ID pattern" }).click();
    await expect(page.getByRole("tooltip")).toContainText("to accept all gene names, or for species not listed");
    await page.keyboard.press("Escape");

    // Verify macOS Install modal opens cleanly
    await page.getByRole("button", { name: /Install on macOS/ }).click();
    await expect(page.getByText(/File → Add to Dock/)).toBeVisible();

    expect(externalRequests).toEqual([]);
    expect(pageErrors).toEqual([]);
  });

  test("runs VCF demo end-to-end and exports tabix-compatible BGZF .vcf.gz", async ({ page }) => {
    await page.goto("/");
    await page.getByRole("button", { name: "Skip" }).click();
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

    // Clicking a VCF provenance file inside the Row Inspector opens Quick View
    await page.locator(".vtable-row-body").first().click();
    await expect(page.locator(".drawer-panel")).toBeVisible();
    await page.locator(".drawer-panel").getByRole("button", { name: /pool_1\/eff_sample\.vcf/ }).first().click();
    const vcfQuickView = page.getByRole("dialog", { name: /eff_sample\.vcf/ });
    await expect(vcfQuickView).toBeVisible();
    await vcfQuickView.getByRole("button", { name: "Headers (#)" }).click();
    await expect(vcfQuickView).toContainText("##fileformat=VCF");
    await vcfQuickView.getByRole("button", { name: "Close file quick view" }).click();
  });

  test("first-load walkthrough Try Sample Data button runs bundled demo directly", async ({
    page,
  }) => {
    await page.goto("/");
    const tourDialog = page.getByRole("dialog", { name: "Welcome to Gene Variant Identifier" });
    await expect(tourDialog).toBeVisible();
    await tourDialog.getByRole("button", { name: "Try Sample Data" }).click();
    await expect(tourDialog).toBeHidden();
    await expect(page.getByText("Surviving Variants")).toBeVisible({ timeout: 15_000 });
    await expect(page.getByRole("tab", { name: /Candidate Enriched Allele/ })).toBeVisible();
  });

  test("file quick view supports multi-page navigation and filtered paging on larger files", async ({
    page,
  }) => {
    await page.goto("/");
    await page.getByRole("button", { name: "Skip" }).click();

    const syntheticLines = [
      "# Chromo\tPosition\tReference\tChange\tChange_type\tHomozygous\tQuality\tCoverage\tGene_ID\tEffect",
      ...Array.from(
        { length: 120 },
        (_, i) =>
          `chr1\t${1000 + i}\tA\tG\tSNP\tHom\t90\t30\tAT1G${String(i).padStart(5, "0")}\tNON_SYNONYMOUS_CODING`,
      ),
    ].join("\n");

    const fileInput = page.locator('input[type="file"][accept*=".vcf"]');
    await fileInput.setInputFiles({
      name: "large_sample.txt",
      mimeType: "text/plain",
      buffer: Buffer.from(syntheticLines, "utf-8"),
    });

    await page.getByRole("button", { name: /large_sample\.txt/ }).click();
    const qv = page.getByRole("dialog", { name: /large_sample\.txt/ });
    await expect(qv).toBeVisible();
    await qv.getByLabel("Lines per page").selectOption("50");
    await expect(qv.getByText(/Showing lines 1–50 of 121/)).toBeVisible();

    await qv.getByRole("button", { name: "Next page" }).click();
    await expect(qv.getByText(/Showing lines 51–100 of 121/)).toBeVisible();

    await qv.getByRole("button", { name: "Last page" }).click();
    await expect(qv.getByText(/Showing lines 101–121 of 121/)).toBeVisible();
    await expect(qv).toContainText("AT1G00119");

    await qv.getByLabel("Filter file lines").fill("AT1G00110");
    await expect(qv.getByText(/Showing matches 1–1 of 1/)).toBeVisible();
    await expect(qv.locator(".quickview-lineno").first()).toHaveText("112");
  });

  test("info tooltips stay strictly within the viewport on narrow wrapped layouts", async ({
    page,
  }) => {
    await page.setViewportSize({ width: 760, height: 700 });
    await page.goto("/");
    await page.getByRole("button", { name: "Skip" }).click();

    await page.getByRole("button", { name: "About local auto-save" }).click();
    const tooltip = page.getByRole("tooltip");
    await expect(tooltip).toBeVisible();
    const box = await tooltip.boundingBox();
    expect(box).not.toBeNull();
    expect(box!.x).toBeGreaterThanOrEqual(8);
    expect(box!.x + box!.width).toBeLessThanOrEqual(760 - 8);
    expect(box!.y).toBeGreaterThanOrEqual(8);
    expect(box!.y + box!.height).toBeLessThanOrEqual(700 - 8);
  });

  test("tablists support ArrowLeft, ArrowRight, Home, and End keyboard navigation", async ({
    page,
  }) => {
    await page.goto("/");
    await page.getByRole("button", { name: "Skip" }).click();

    // Workspace tabs skip disabled Output Navigator before a run
    const poolsTab = page.getByRole("tab", { name: /1\. Pools & Files/ });
    const filtersTab = page.getByRole("tab", { name: /2\. Filters & Columns/ });
    const genesTab = page.getByRole("tab", { name: /3\. Genes of Interest/ });

    await poolsTab.focus();
    await page.keyboard.press("ArrowRight");
    await expect(filtersTab).toBeFocused();
    await expect(filtersTab).toHaveAttribute("aria-selected", "true");

    await page.keyboard.press("End");
    await expect(genesTab).toBeFocused();
    await expect(genesTab).toHaveAttribute("aria-selected", "true");

    // ArrowRight wraps around disabled Output tab back to Pools
    await page.keyboard.press("ArrowRight");
    await expect(poolsTab).toBeFocused();
    await expect(poolsTab).toHaveAttribute("aria-selected", "true");

    // Run demo and verify workbook sheet tablist keyboard navigation
    await page.getByRole("button", { name: "Load SnpEff Demo" }).click();
    await page.getByRole("button", { name: /Run Analysis/ }).first().click();
    await expect(page.getByText("Surviving Variants")).toBeVisible({ timeout: 15_000 });

    const pool1Tab = page.getByRole("tab", { name: /^pool_1\b/ });
    const pool2Tab = page.getByRole("tab", { name: /^pool_2\b/ });
    const flaggedTab = page.getByRole("tab", { name: /Flagged Gene/ });

    await pool1Tab.focus();
    await page.keyboard.press("ArrowRight");
    await expect(pool2Tab).toBeFocused();
    await expect(pool2Tab).toHaveAttribute("aria-selected", "true");

    await page.keyboard.press("End");
    await expect(flaggedTab).toBeFocused();
    await expect(flaggedTab).toHaveAttribute("aria-selected", "true");

    await page.keyboard.press("Home");
    await expect(pool1Tab).toBeFocused();
    await expect(pool1Tab).toHaveAttribute("aria-selected", "true");
  });
});
