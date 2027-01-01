import { useMemo, useRef, useState } from "react";
import { AlertTriangle, Download, Plus, Trash2, Upload } from "lucide-react";
import { GENE_ID_PRESETS } from "../engine/columns.ts";
import {
  buildFlaggedGenesTable,
  parseFlaggedGeneText,
  type FlaggedGeneList,
} from "../engine/flaggedGenes.ts";
import { DEFAULT_LIMITS } from "../engine/limits.ts";
import { downloadBytes } from "../utils/download.ts";
import { handleTabListKeyDown } from "../utils/tablistKeyboard.ts";
import { InfoTip } from "./InfoTip.tsx";

interface Props {
  lists: readonly FlaggedGeneList[];
  details: boolean;
  geneIdPattern: string;
  onChangeLists: (lists: FlaggedGeneList[]) => void;
  onChangeDetails: (details: boolean) => void;
  onChangeGeneIdPattern: (pattern: string) => void;
  onParseFlaggedXlsx: (bytes: Uint8Array) => Promise<FlaggedGeneList[]>;
  onExportFlaggedXlsx: (lists: readonly FlaggedGeneList[]) => Promise<Uint8Array>;
}

export function FlaggedGenesManager({
  lists,
  details,
  geneIdPattern,
  onChangeLists,
  onChangeDetails,
  onChangeGeneIdPattern,
  onParseFlaggedXlsx,
  onExportFlaggedXlsx,
}: Props) {
  const [activeIdx, setActiveIdx] = useState(0);
  const [newListName, setNewListName] = useState("");
  const [pasteText, setPasteText] = useState("");
  const [importError, setImportError] = useState<string | null>(null);
  const fileRef = useRef<HTMLInputElement>(null);

  const safeIdx = Math.min(activeIdx, Math.max(0, lists.length - 1));
  const activeList = lists[safeIdx] ?? null;

  const { preview, patternError } = useMemo(() => {
    try {
      return {
        preview: buildFlaggedGenesTable(lists, { details, geneIdPattern }),
        patternError: null as string | null,
      };
    } catch (err) {
      return {
        preview: null,
        patternError: err instanceof Error ? err.message : String(err),
      };
    }
  }, [lists, details, geneIdPattern]);

  function addList() {
    const trimmed = newListName.trim() || `List_${lists.length + 1}`;
    const next = [...lists, { name: trimmed, rawEntries: [] }];
    onChangeLists(next);
    setActiveIdx(next.length - 1);
    setNewListName("");
  }

  function removeList(idx: number) {
    const next = lists.filter((_, i) => i !== idx);
    onChangeLists(next);
    setActiveIdx(Math.max(0, idx - 1));
  }

  function addPastedGenes() {
    if (!activeList || !pasteText.trim()) return;
    const incoming = parseFlaggedGeneText(pasteText);
    const merged = Array.from(new Set([...activeList.rawEntries, ...incoming]));
    const next = lists.map((l, i) => (i === safeIdx ? { ...l, rawEntries: merged } : l));
    onChangeLists(next);
    setPasteText("");
  }

  function removeGene(entry: string) {
    if (!activeList) return;
    const next = lists.map((l, i) =>
      i === safeIdx ? { ...l, rawEntries: l.rawEntries.filter((e) => e !== entry) } : l,
    );
    onChangeLists(next);
  }

  async function handleImportWorkbook(file: File | undefined) {
    if (!file) return;
    setImportError(null);
    try {
      if (file.size > DEFAULT_LIMITS.maxCompressedBytes) {
        throw new Error(
          `File size (${file.size} bytes) exceeds maximum allowed (${DEFAULT_LIMITS.maxCompressedBytes} bytes).`,
        );
      }
      const bytes = new Uint8Array(await file.arrayBuffer());
      if (file.name.toLowerCase().endsWith(".xlsx")) {
        const imported = await onParseFlaggedXlsx(bytes);
        onChangeLists(imported);
        setActiveIdx(0);
      } else {
        const text = new TextDecoder().decode(bytes);
        const entries = parseFlaggedGeneText(text);
        const baseName = file.name.replace(/\.[^.]+$/, "") || "Imported_List";
        onChangeLists([...lists, { name: baseName, rawEntries: entries }]);
        setActiveIdx(lists.length);
      }
    } catch (err) {
      setImportError(err instanceof Error ? err.message : String(err));
    }
  }

  async function handleExportWorkbook() {
    setImportError(null);
    try {
      const bytes = await onExportFlaggedXlsx(lists);
      downloadBytes(
        bytes,
        "flagged_genes.xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      );
    } catch (err) {
      setImportError(err instanceof Error ? err.message : String(err));
    }
  }

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="heading-with-tip">
              3. Genes of Interest (Optional)
              <InfoTip label="About Genes of Interest" title="Highlighting known pathways" align="left">
                Optional: add one or more lists of genes you already suspect (such as a pathway or
                previous screen hits). Any surviving variant in those genes is tagged in blue and
                collected on the <strong>Flagged Gene</strong> tab.
              </InfoTip>
            </h2>
            <div className="muted">
              Curate named gene lists (or import an Excel/CSV/TXT file). Matched genes are surfaced
              on the <strong>Flagged Gene</strong> output tab.
            </div>
          </div>
          <div className="row-flex">
            <button className="btn btn-sm" onClick={() => fileRef.current?.click()}>
              <Upload size={13} /> Import .xlsx / .csv / .txt
            </button>
            <button
              className="btn btn-sm"
              disabled={lists.length === 0}
              onClick={() => void handleExportWorkbook()}
            >
              <Download size={13} /> Export flagged_genes.xlsx
            </button>
            <input
              ref={fileRef}
              type="file"
              accept=".xlsx,.csv,.tsv,.txt"
              style={{ display: "none" }}
              onChange={(e) => {
                void handleImportWorkbook(e.target.files?.[0]);
                e.target.value = "";
              }}
            />
          </div>
        </div>

        {importError && <div className="alert alert-error" style={{ marginBottom: 12 }}>{importError}</div>}

        <div className="grid-2" style={{ marginBottom: 14 }}>
          <div className="rule-card">
            <label className="muted heading-with-tip" style={{ fontWeight: 600 }}>
              Organism Gene ID Pattern
              <InfoTip label="About gene ID pattern" title="Automatic typo check" align="left">
                Checks pasted gene IDs against your organism&apos;s naming format so headers or
                typos are caught right away. Pick <strong>Any Gene ID</strong> (or clear the box) to
                accept all gene names, or for species not listed.
              </InfoTip>
            </label>
            <div className="chip-row">
              {GENE_ID_PRESETS.map((preset) => (
                <button
                  key={preset.id}
                  className={`chip ${geneIdPattern === preset.pattern ? "active" : ""}`}
                  onClick={() => onChangeGeneIdPattern(preset.pattern)}
                >
                  {preset.label}
                </button>
              ))}
            </div>
            <input
              className="input"
              value={geneIdPattern}
              onChange={(e) => onChangeGeneIdPattern(e.target.value)}
              placeholder="Empty accepts any non-empty gene ID"
            />
            {patternError && <div style={{ color: "var(--danger)", fontSize: 12 }}>{patternError}</div>}
          </div>

          <div className="rule-card">
            <label className="muted heading-with-tip" style={{ fontWeight: 600 }}>
              Summary &amp; Detail Columns
              <InfoTip label="About detail columns" title="Per-list columns" align="right">
                When checked, the results include a separate True/False column for each named list so
                you can see exactly which pathway a gene belongs to.
              </InfoTip>
            </label>
            <label className="row-flex" style={{ cursor: "pointer" }}>
              <input
                type="checkbox"
                checked={details}
                onChange={(e) => onChangeDetails(e.target.checked)}
              />
              <span>Include per-list boolean columns in output sheets (<code>Flagged Genes Details</code>)</span>
            </label>
            <div className="muted">
              Active matched unique genes:{" "}
              <strong>{preview ? preview.byGene.size.toLocaleString() : 0}</strong> across{" "}
              <strong>{lists.length}</strong> list(s).
            </div>
          </div>
        </div>

        <div className="row-flex" style={{ marginBottom: 12 }}>
          <input
            className="input"
            style={{ width: 220 }}
            value={newListName}
            onChange={(e) => setNewListName(e.target.value)}
            placeholder="List name"
          />
          <button className="btn btn-primary btn-sm" onClick={addList}>
            <Plus size={13} /> Add Gene List
          </button>
        </div>

        {lists.length > 0 && (
          <div>
            <div
              className="sheet-tabs"
              role="tablist"
              aria-label="Genes of Interest lists"
              onKeyDown={handleTabListKeyDown}
            >
              {lists.map((list, idx) => (
                <button
                  key={`${list.name}-${idx}`}
                  type="button"
                  role="tab"
                  aria-selected={idx === safeIdx}
                  tabIndex={idx === safeIdx ? 0 : -1}
                  className={`sheet-tab ${idx === safeIdx ? "active" : ""}`}
                  onClick={() => setActiveIdx(idx)}
                >
                  {list.name}
                  <span className="badge">{list.rawEntries.length}</span>
                </button>
              ))}
            </div>

            {activeList && (
              <div
                className="tab-panel"
                role="tabpanel"
                aria-label={activeList.name}
                style={{ display: "flex", flexDirection: "column", gap: 10 }}
              >
                <div className="row-flex" style={{ justifyContent: "space-between" }}>
                  <strong>{activeList.name}</strong>
                  <button
                    type="button"
                    className="btn btn-danger btn-sm"
                    onClick={() => removeList(safeIdx)}
                  >
                    <Trash2 size={12} /> Delete List
                  </button>
                </div>

                <div className="row-flex" style={{ alignItems: "flex-start" }}>
                  <textarea
                    className="textarea"
                    rows={3}
                    style={{ flex: 1 }}
                    value={pasteText}
                    onChange={(e) => setPasteText(e.target.value)}
                    placeholder="Paste gene IDs separated by newlines, commas, or tabs (e.g. AT3G12345, ATMG00001)"
                  />
                  <button type="button" className="btn btn-primary" onClick={addPastedGenes}>
                    <Plus size={14} /> Add Genes
                  </button>
                </div>

                {preview && (preview.rejectedByList[activeList.name]?.length ?? 0) > 0 && (
                  <div className="alert alert-error">
                    <span className="row-flex">
                      <AlertTriangle size={14} />
                      Rejected by active gene-ID regex:{" "}
                      {preview.rejectedByList[activeList.name].join(", ")}
                    </span>
                  </div>
                )}

                <div className="chip-row">
                  {activeList.rawEntries.length === 0 ? (
                    <span className="muted">No genes in this list yet.</span>
                  ) : (
                    activeList.rawEntries.map((gene, gIdx) => (
                      <span
                        key={`${gene}-${gIdx}`}
                        className="chip"
                        style={{ display: "inline-flex", alignItems: "center", gap: 6, cursor: "default" }}
                      >
                        {gene}
                        <button
                          type="button"
                          onClick={() => removeGene(gene)}
                          style={{
                            border: "none",
                            background: "transparent",
                            cursor: "pointer",
                            padding: 0,
                            color: "var(--danger)",
                            fontWeight: 700,
                          }}
                          title={`Remove ${gene}`}
                        >
                          ×
                        </button>
                      </span>
                    ))
                  )}
                </div>
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
