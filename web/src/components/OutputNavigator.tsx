import { useDeferredValue, useEffect, useMemo, useRef, useState, type CSSProperties } from "react";
import {
  flexRender,
  getCoreRowModel,
  getFilteredRowModel,
  getSortedRowModel,
  useReactTable,
  type ColumnDef,
  type SortingState,
  type VisibilityState,
} from "@tanstack/react-table";
import { useVirtualizer } from "@tanstack/react-virtual";
import { ArrowDown, ArrowUp, ArrowUpDown, Columns3, Download, FileText, Search, X } from "lucide-react";
import { COL, COLUMNS, outputColumnTitle, type VariantRow } from "../engine/columns.ts";
import { exportRowsToCsv } from "../engine/csvExporter.ts";
import type { InputPoolFile, PipelineRunResult } from "../engine/pipeline.ts";
import { extractSampleName } from "../engine/snpeffParser.ts";
import { downloadText } from "../utils/download.ts";
import { handleTabListKeyDown } from "../utils/tablistKeyboard.ts";
import { InfoTip } from "./InfoTip.tsx";

interface Props {
  result: PipelineRunResult;
  files: readonly InputPoolFile[];
  onPreviewFile: (file: InputPoolFile, initialSearch?: string) => void;
  onExportXlsx: () => void;
  onExportVcf: (gzip: boolean) => void;
  isExporting: boolean;
}

type QuickFilter =
  | "all"
  | "background"
  | "cand_pos"
  | "cand_gene"
  | "flagged"
  | "hom_only"
  | "high_impact";

const QUICK_FILTERS: ReadonlyArray<{ id: QuickFilter; label: string; swatch?: string }> = [
  { id: "all", label: "All Rows" },
  { id: "background", label: "Background (>0)", swatch: "#64748b" },
  { id: "cand_pos", label: "Functional Sibling/Clone", swatch: "#ca8a04" },
  { id: "cand_gene", label: "Enriched Allele", swatch: "#16a34a" },
  { id: "flagged", label: "Flagged Genes", swatch: "#0284c7" },
  { id: "hom_only", label: "Hom Only" },
  { id: "high_impact", label: "HIGH Impact" },
];

const SUMMARY_SHEET_ACCENTS: Readonly<Record<string, string>> = {
  [COLUMNS[COL.background].title]: "#64748b",
  [COLUMNS[COL.cand_pos].title]: "#ca8a04",
  [COLUMNS[COL.cand_gene].title]: "#16a34a",
  [COLUMNS[COL.flagged_gene].title]: "#0284c7",
};

function formatCellValue(colKey: string, val: unknown): string {
  if (val === null || val === undefined) return "";
  if (colKey === COL.cand_gene_hom_ratio && typeof val === "number") {
    return `${Math.round(val * 100)}%`;
  }
  if (typeof val === "boolean") return val ? "True" : "False";
  return String(val);
}

function rowHighlightClass(row: VariantRow): string {
  if (Number(row[COL.background] ?? 0) > 0) return "vtable-row-bg";
  if (Number(row[COL.cand_pos] ?? 0) > 0) return "vtable-row-pos";
  if (Number(row[COL.cand_gene] ?? 0) > 0) return "vtable-row-gene";
  return "";
}

function estimateColumnWidth(colKey: string): number {
  if (colKey === COL.effect || colKey === COL.transcript_id) return 190;
  if (colKey === COL.gene_id || colKey === COL.gene_name) return 130;
  if (colKey === COL.pos || colKey === COL.chromo) return 105;
  if (colKey === COL.ref || colKey === COL.change || colKey === COL.hh) return 90;
  if (colKey === COL.cand_gene_hom_ratio) return 155;
  return 135;
}

export function OutputNavigator({
  result,
  files,
  onPreviewFile,
  onExportXlsx,
  onExportVcf,
  isExporting,
}: Props) {
  const { analysis, vcfProvenance } = result;
  const [activeSheet, setActiveSheet] = useState<string>(analysis.sheetOrder[0] ?? "");
  const [globalFilter, setGlobalFilter] = useState("");
  const [quickFilter, setQuickFilter] = useState<QuickFilter>("all");
  const [sorting, setSorting] = useState<SortingState>([]);
  const [columnVisibility, setColumnVisibility] = useState<VisibilityState>({});
  const [showColumnMenu, setShowColumnMenu] = useState(false);
  const [inspectedRow, setInspectedRow] = useState<VariantRow | null>(null);
  const deferredGlobalFilter = useDeferredValue(globalFilter);

  useEffect(() => {
    setActiveSheet(result.analysis.sheetOrder[0] ?? "");
    setInspectedRow(null);
    setSorting([]);
    setQuickFilter("all");
    setGlobalFilter("");
  }, [result]);

  const safeSheetName = analysis.sheets[activeSheet] ? activeSheet : (analysis.sheetOrder[0] ?? "");
  const activeTable = analysis.sheets[safeSheetName] ?? { columns: [], rows: [] };

  const filteredData = useMemo(() => {
    const base = activeTable.rows as VariantRow[];
    if (quickFilter === "all") return base;
    return base.filter((row) => {
      switch (quickFilter) {
        case "background":
          return Number(row[COL.background] ?? 0) > 0;
        case "cand_pos":
          return Number(row[COL.cand_pos] ?? 0) > 0 && Number(row[COL.background] ?? 0) === 0;
        case "cand_gene":
          return Number(row[COL.cand_gene] ?? 0) > 0 && Number(row[COL.background] ?? 0) === 0;
        case "flagged":
          return Boolean(row[COL.flagged_gene]);
        case "hom_only":
          return String(row[COL.hh] ?? "") === "Hom";
        case "high_impact":
          return String(row[COL.effect_impact] ?? "").toUpperCase() === "HIGH";
        default:
          return true;
      }
    });
  }, [activeTable.rows, quickFilter]);

  const columns = useMemo<ColumnDef<VariantRow>[]>(
    () =>
      activeTable.columns.map((colKey) => ({
        id: colKey,
        accessorFn: (row) => row[colKey],
        header: outputColumnTitle(colKey),
        size: estimateColumnWidth(colKey),
        cell: (info) => formatCellValue(colKey, info.getValue()),
      })),
    [activeTable.columns],
  );

  const table = useReactTable({
    data: filteredData,
    columns,
    state: {
      sorting,
      globalFilter: deferredGlobalFilter,
      columnVisibility,
    },
    onSortingChange: setSorting,
    onGlobalFilterChange: setGlobalFilter,
    onColumnVisibilityChange: setColumnVisibility,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    getFilteredRowModel: getFilteredRowModel(),
  });

  const { rows } = table.getRowModel();
  const scrollRef = useRef<HTMLDivElement>(null);

  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 34,
    overscan: 12,
  });

  const totalWidth = table
    .getVisibleLeafColumns()
    .reduce((sum, col) => sum + col.getSize(), 0);

  function downloadFilteredCsv() {
    const visibleCols = table.getVisibleLeafColumns().map((c) => c.id);
    const visibleRows = rows.map((r) => r.original);
    const csv = exportRowsToCsv(visibleCols, visibleRows);
    downloadText(csv, `${safeSheetName.replace(/[^a-zA-Z0-9_-]+/g, "_")}.csv`, "text/csv;charset=utf-8");
  }

  const bgCount = analysis.sheets[COLUMNS[COL.background].title]?.rows.length ?? 0;
  const posCount = analysis.sheets[COLUMNS[COL.cand_pos].title]?.rows.length ?? 0;
  const geneRows = analysis.sheets[COLUMNS[COL.cand_gene].title]?.rows ?? [];
  const uniqueCandGenes = new Set(geneRows.map((r) => String(r[COL.gene_id] ?? ""))).size;
  const flaggedCount = analysis.sheets[COLUMNS[COL.flagged_gene].title]?.rows.length ?? 0;

  const filesByKey = useMemo(() => {
    const map = new Map<string, InputPoolFile>();
    for (const f of files) map.set(`${f.pool}\0${f.filename}`, f);
    return map;
  }, [files]);

  const inspectedSourceFiles = useMemo<InputPoolFile[]>(() => {
    if (!inspectedRow || files.length === 0) return [];
    const poolName =
      typeof inspectedRow[COL.pool] === "string" && inspectedRow[COL.pool]
        ? String(inspectedRow[COL.pool])
        : result.poolDirs.includes(safeSheetName)
          ? safeSheetName
          : null;

    const sampleNames = new Set<string>();
    if (typeof inspectedRow[COL.sample] === "string" && inspectedRow[COL.sample]) {
      sampleNames.add(String(inspectedRow[COL.sample]));
    } else if (poolName) {
      // On pool pivot sheets, sample columns carry numeric counts > 0
      const knownCols = new Set<string>(Object.values(COL));
      for (const colKey of activeTable.columns) {
        if (!knownCols.has(colKey) && Number(inspectedRow[colKey] ?? 0) > 0) {
          sampleNames.add(colKey);
        }
      }
    }

    const matched: InputPoolFile[] = [];
    const seen = new Set<string>();
    for (const f of files) {
      if (poolName && f.pool !== poolName) continue;
      const key = `${f.pool}\0${f.filename}`;
      if (seen.has(key)) continue;
      const baseSample = extractSampleName(f.filename);
      const vcfProv = vcfProvenance.find((p) => p.pool === f.pool && p.filename === f.filename);
      const matchesSample =
        sampleNames.size === 0 ||
        sampleNames.has(baseSample) ||
        (vcfProv ? vcfProv.samples.some((s) => sampleNames.has(s)) : false);
      if (matchesSample) {
        seen.add(key);
        matched.push(f);
      }
    }
    return matched;
  }, [inspectedRow, files, safeSheetName, result.poolDirs, activeTable.columns, vcfProvenance]);

  const poolSheetNames = analysis.sheetOrder.filter((s) => result.poolDirs.includes(s));
  const summarySheetNames = analysis.sheetOrder.filter((s) => !result.poolDirs.includes(s));

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
      {/* Top KPI summary bar */}
      <div className="kpi-grid">
        <div className="kpi-card" style={{ "--kpi-accent": "#1d4ed8" } as CSSProperties}>
          <div className="kpi-label heading-with-tip">
            Surviving Variants
            <InfoTip label="About Surviving Variants" title="Variants after filtering" align="left">
              Total variant rows kept across all loaded sample files after your filter rules were
              applied.
            </InfoTip>
          </div>
          <div className="kpi-value">{result.loadedRows.length.toLocaleString()}</div>
          <div className="muted">from {result.totalInputRows.toLocaleString()} input rows</div>
        </div>
        <div className="kpi-card" style={{ "--kpi-accent": "#64748b" } as CSSProperties}>
          <div className="kpi-label heading-with-tip">
            Background Hits
            <InfoTip label="About Background Hits" title="Gray rows — Background">
              Exact same mutation (chromosome, position, ref, and change) found in 2 or more pools.
              Usually parental or shared background variation to filter out.
            </InfoTip>
          </div>
          <div className="kpi-value">{bgCount.toLocaleString()}</div>
          <div className="muted">shared across pools</div>
        </div>
        <div className="kpi-card" style={{ "--kpi-accent": "#ca8a04" } as CSSProperties}>
          <div className="kpi-label heading-with-tip">
            Candidate Functional Sibling/Clone
            <InfoTip
              label="About Candidate Functional Sibling/Clone"
              title="Yellow rows — Candidate Functional Sibling/Clone"
            >
              Exact mutation shared by multiple samples inside the same pool and absent from all
              other pools.
            </InfoTip>
          </div>
          <div className="kpi-value">{posCount.toLocaleString()}</div>
          <div className="muted">within-pool, non-bg</div>
        </div>
        <div className="kpi-card" style={{ "--kpi-accent": "#16a34a" } as CSSProperties}>
          <div className="kpi-label heading-with-tip">
            Candidate Enriched Allele
            <InfoTip
              label="About Candidate Enriched Allele"
              title="Green rows — Candidate Enriched Allele"
            >
              Independent non-background mutations hitting the same gene across 2 or more samples —
              strong evidence that this gene drives the phenotype.
            </InfoTip>
          </div>
          <div className="kpi-value">{uniqueCandGenes.toLocaleString()}</div>
          <div className="muted">{geneRows.length.toLocaleString()} rows across pools</div>
        </div>
        <div className="kpi-card" style={{ "--kpi-accent": "#0284c7" } as CSSProperties}>
          <div className="kpi-label heading-with-tip">
            Flagged Gene Hits
            <InfoTip label="About Flagged Gene Hits" title="Blue tag — Genes of Interest" align="right">
              Surviving variants that land in one of the custom gene lists you added on Tab 3.
            </InfoTip>
          </div>
          <div className="kpi-value">{flaggedCount.toLocaleString()}</div>
          <div className="muted">analyzed in {result.elapsedMs.toFixed(0)} ms</div>
        </div>
      </div>

      {/* Main Output Navigator card */}
      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="heading-with-tip">
              4. Interactive Output Navigator
              <InfoTip label="How to read color-coded results" title="Row color legend" align="left">
                <strong>Gray:</strong> Background (seen in multiple pools).{" "}
                <strong>Yellow:</strong> Candidate Functional Sibling/Clone (shared within one
                pool). <strong>Green:</strong> Candidate Enriched Allele (non-background hits
                converging on the same gene). Click any row to view all fields in the side drawer.
              </InfoTip>
            </h2>
            <div className="muted">
              Click column headers to sort (Shift-click for multi-sort). Click any row to inspect full
              variant &amp; provenance details.
            </div>
          </div>

          <div className="row-flex">
            <InfoTip label="About export formats" title="Export formats" align="right">
              <strong>.xlsx</strong> saves the full multi-tab, color-coded Excel workbook.{" "}
              <strong>.vcf / .vcf.gz</strong> preserves VCF headers for downstream pipelines
              (enabled when VCF files were loaded). <strong>Filtered .csv</strong> exports only the
              currently visible rows on this tab.
            </InfoTip>
            <button className="btn btn-primary btn-sm" disabled={isExporting} onClick={onExportXlsx}>
              <Download size={13} /> Export .xlsx
            </button>
            <button
              className="btn btn-sm"
              disabled={isExporting || vcfProvenance.length === 0}
              onClick={() => onExportVcf(false)}
              title={
                vcfProvenance.length === 0
                  ? "VCF export requires VCF inputs to preserve headers and genotypes"
                  : "Export provenance-preserving VCF"
              }
            >
              <Download size={13} /> .vcf
            </button>
            <button
              className="btn btn-sm"
              disabled={isExporting || vcfProvenance.length === 0}
              onClick={() => onExportVcf(true)}
              title={
                vcfProvenance.length === 0
                  ? "VCF export requires VCF inputs to preserve headers and genotypes"
                  : "Export compressed .vcf.gz with provenance headers"
              }
            >
              <Download size={13} /> .vcf.gz
            </button>
            <button className="btn btn-sm" onClick={downloadFilteredCsv}>
              <Download size={13} /> Filtered .csv
            </button>
          </div>
        </div>

        {/* Connected Workbook Sheet Tabs */}
        <div
          className="sheet-tabs"
          role="tablist"
          aria-label="Output workbook sheets"
          onKeyDown={handleTabListKeyDown}
        >
          {poolSheetNames.map((sheetName) => {
            const count = analysis.sheets[sheetName]?.rows.length ?? 0;
            const isSelected = sheetName === safeSheetName;
            return (
              <button
                key={sheetName}
                type="button"
                role="tab"
                aria-selected={isSelected}
                tabIndex={isSelected ? 0 : -1}
                className={`sheet-tab ${isSelected ? "active" : ""}`}
                onClick={() => {
                  setActiveSheet(sheetName);
                  setSorting([]);
                  setInspectedRow(null);
                }}
              >
                {sheetName}
                <span className="badge">{count.toLocaleString()}</span>
              </button>
            );
          })}

          {poolSheetNames.length > 0 && summarySheetNames.length > 0 && (
            <span className="sheet-tab-divider" aria-hidden="true" />
          )}

          {summarySheetNames.map((sheetName) => {
            const count = analysis.sheets[sheetName]?.rows.length ?? 0;
            const isSelected = sheetName === safeSheetName;
            const accent = SUMMARY_SHEET_ACCENTS[sheetName];
            return (
              <button
                key={sheetName}
                type="button"
                role="tab"
                aria-selected={isSelected}
                tabIndex={isSelected ? 0 : -1}
                className={`sheet-tab ${isSelected ? "active" : ""}`}
                style={accent ? ({ "--tab-accent": accent } as CSSProperties) : undefined}
                onClick={() => {
                  setActiveSheet(sheetName);
                  setSorting([]);
                  setInspectedRow(null);
                }}
              >
                {accent && (
                  <span
                    className="sheet-tab-swatch"
                    style={{ background: accent }}
                    aria-hidden="true"
                  />
                )}
                {sheetName}
                <span className="badge">{count.toLocaleString()}</span>
              </button>
            );
          })}
        </div>

        {/* Connected Tab Panel */}
        <div className="tab-panel" role="tabpanel" aria-label={safeSheetName}>
          {/* Filter & Search Toolbar */}
          <div className="row-flex" style={{ justifyContent: "space-between", marginBottom: 10 }}>
            <div className="row-flex" style={{ flex: 1 }}>
              <div style={{ position: "relative", minWidth: 240, flex: "0 1 320px" }}>
                <Search
                  size={14}
                  style={{
                    position: "absolute",
                    left: 9,
                    top: "50%",
                    transform: "translateY(-50%)",
                    color: "var(--text-muted)",
                  }}
                />
                <input
                  className="input"
                  style={{ width: "100%", paddingLeft: 30 }}
                  value={globalFilter}
                  onChange={(e) => setGlobalFilter(e.target.value)}
                  placeholder="Search chromo, position, gene, effect..."
                />
              </div>

              <div className="chip-row">
                {QUICK_FILTERS.map((qf) => (
                  <button
                    key={qf.id}
                    type="button"
                    className={`chip ${quickFilter === qf.id ? "active" : ""}`}
                    aria-pressed={quickFilter === qf.id}
                    onClick={() => setQuickFilter(qf.id)}
                  >
                    {qf.swatch && (
                      <span
                        className="chip-swatch"
                        style={{ background: qf.swatch }}
                        aria-hidden="true"
                      />
                    )}
                    {qf.label}
                  </button>
                ))}
              </div>
            </div>

            <div className="row-flex">
              <span className="muted">
                Showing <strong>{rows.length.toLocaleString()}</strong> of{" "}
                {activeTable.rows.length.toLocaleString()}
              </span>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => setShowColumnMenu((prev) => !prev)}
              >
                <Columns3 size={13} /> Columns
              </button>
            </div>
          </div>

          {showColumnMenu && (
            <div className="rule-card" style={{ marginBottom: 10 }}>
              <div className="row-flex" style={{ justifyContent: "space-between" }}>
                <strong style={{ fontSize: 12.5 }}>Toggle Visible Columns</strong>
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => setColumnVisibility({})}
                >
                  Show All
                </button>
              </div>
              <div className="chip-row">
                {table.getAllLeafColumns().map((col) => (
                  <button
                    key={col.id}
                    type="button"
                    className={`chip ${col.getIsVisible() ? "active" : ""}`}
                    onClick={() => col.toggleVisibility()}
                  >
                    {outputColumnTitle(col.id)}
                  </button>
                ))}
              </div>
            </div>
          )}

          {/* Virtualized Data Grid */}
          <div ref={scrollRef} className="vtable-scroll">
            <div style={{ minWidth: `${Math.max(totalWidth, 640)}px` }}>
              <div className="vtable-head">
                {table.getHeaderGroups().map((hg) => (
                  <div key={hg.id} className="vtable-row">
                    {hg.headers.map((header) => {
                      const sorted = header.column.getIsSorted();
                      return (
                        <div
                          key={header.id}
                          className="vtable-cell vtable-th"
                          style={{ width: header.getSize() }}
                          onClick={header.column.getToggleSortingHandler()}
                          title="Click to sort; Shift-click for multi-column sort"
                        >
                          <span>
                            {flexRender(header.column.columnDef.header, header.getContext())}
                          </span>
                          {sorted === "asc" ? (
                            <ArrowUp size={12} />
                          ) : sorted === "desc" ? (
                            <ArrowDown size={12} />
                          ) : (
                            <ArrowUpDown size={11} className="vtable-sort-idle" />
                          )}
                        </div>
                      );
                    })}
                  </div>
                ))}
              </div>

              {rows.length === 0 ? (
                <div style={{ padding: 32, textAlign: "center" }} className="muted">
                  No rows match the active filter on <strong>{safeSheetName}</strong>.
                </div>
              ) : (
                <div
                  style={{
                    height: `${virtualizer.getTotalSize()}px`,
                    position: "relative",
                  }}
                >
                  {virtualizer.getVirtualItems().map((vRow) => {
                    const row = rows[vRow.index];
                    const cls = rowHighlightClass(row.original);
                    return (
                      <div
                        key={row.id}
                        className={`vtable-row vtable-row-body ${cls}`}
                        style={{
                          height: `${vRow.size}px`,
                          transform: `translateY(${vRow.start}px)`,
                        }}
                        onClick={() => setInspectedRow(row.original)}
                      >
                        {row.getVisibleCells().map((cell) => (
                          <div
                            key={cell.id}
                            className="vtable-cell"
                            style={{ width: cell.column.getSize() }}
                            title={formatCellValue(cell.column.id, cell.getValue())}
                          >
                            {flexRender(cell.column.columnDef.cell, cell.getContext())}
                          </div>
                        ))}
                      </div>
                    );
                  })}
                </div>
              )}
            </div>
          </div>
        </div>
      </div>

      {/* Variant Detail Inspector Drawer */}
      {inspectedRow && (
        <div className="drawer-backdrop" onClick={() => setInspectedRow(null)}>
          <div className="drawer-panel" onClick={(e) => e.stopPropagation()}>
            <div className="row-flex" style={{ justifyContent: "space-between" }}>
              <div>
                <h2 style={{ margin: 0, fontSize: 16 }}>
                  {String(inspectedRow[COL.chromo] ?? "")}:{String(inspectedRow[COL.pos] ?? "")}
                </h2>
                <div className="muted">
                  {String(inspectedRow[COL.gene_id] ?? "")} • Sheet: {safeSheetName}
                </div>
              </div>
              <button className="btn btn-sm" onClick={() => setInspectedRow(null)}>
                <X size={14} /> Close
              </button>
            </div>

            {inspectedSourceFiles.length > 0 && (
              <div className="rule-card">
                <strong style={{ fontSize: 12.5 }}>
                  Source File{inspectedSourceFiles.length === 1 ? "" : "s"} (click to quick-view)
                </strong>
                <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                  {inspectedSourceFiles.map((f) => {
                    const posStr =
                      inspectedRow[COL.pos] !== undefined && inspectedRow[COL.pos] !== null
                        ? String(inspectedRow[COL.pos])
                        : "";
                    return (
                      <div
                        key={`${f.pool}/${f.filename}`}
                        className="row-flex"
                        style={{ justifyContent: "space-between", gap: 6 }}
                      >
                        <button
                          type="button"
                          className="file-link-btn"
                          onClick={() => onPreviewFile(f)}
                          title={`Quick-view ${f.pool}/${f.filename}`}
                        >
                          <FileText size={13} color="#2563eb" style={{ flexShrink: 0 }} />
                          <span className="file-link-name">
                            {f.pool}/{f.filename}
                          </span>
                        </button>
                        {posStr && (
                          <button
                            type="button"
                            className="btn btn-sm"
                            onClick={() => onPreviewFile(f, posStr)}
                            title={`Open ${f.filename} filtered to position ${posStr}`}
                          >
                            <Search size={11} /> Locate {posStr}
                          </button>
                        )}
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            <table className="kv-table">
              <tbody>
                {activeTable.columns.map((colKey) => (
                  <tr key={colKey}>
                    <th>{outputColumnTitle(colKey)}</th>
                    <td style={{ wordBreak: "break-word" }}>
                      {formatCellValue(colKey, inspectedRow[colKey]) || "—"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>

            {vcfProvenance.length > 0 && (
              <div className="rule-card">
                <strong style={{ fontSize: 12.5 }}>
                  Captured VCF Provenance ({vcfProvenance.length} source file(s))
                </strong>
                {vcfProvenance.map((p) => {
                  const matchedFile = filesByKey.get(`${p.pool}\0${p.filename}`);
                  return (
                    <div key={`${p.pool}/${p.filename}`} style={{ fontSize: 12 }} className="muted">
                      {matchedFile ? (
                        <button
                          type="button"
                          className="file-link-btn"
                          style={{ fontSize: 12, fontWeight: 600 }}
                          onClick={() => onPreviewFile(matchedFile)}
                          title={`Quick-view ${p.pool}/${p.filename}`}
                        >
                          <FileText size={12} color="#2563eb" style={{ flexShrink: 0 }} />
                          <span className="file-link-name">
                            {p.pool}/{p.filename}
                          </span>
                        </button>
                      ) : (
                        <strong>
                          {p.pool}/{p.filename}
                        </strong>
                      )}{" "}
                      — samples: {p.samples.join(", ")} • INFO: {p.infoIds.join(", ")}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
