import { useRef, useState } from "react";
import { FileText, FolderOpen, Play, Trash2, Upload } from "lucide-react";
import { natsortCompare } from "../engine/columns.ts";
import type { FlaggedGeneList } from "../engine/flaggedGenes.ts";
import { DEFAULT_LIMITS } from "../engine/limits.ts";
import { parseLegacyConfigYaml, type InputPoolFile, type LegacyYamlConfig } from "../engine/pipeline.ts";
import { InfoTip } from "./InfoTip.tsx";

interface Props {
  files: readonly InputPoolFile[];
  ignoredFiles: readonly string[];
  onAddFiles: (
    poolFiles: InputPoolFile[],
    detectedConfig: LegacyYamlConfig | null,
    detectedFlagged: FlaggedGeneList[] | null,
    ignored: string[],
  ) => void;
  onParseFlaggedXlsx: (bytes: Uint8Array) => Promise<FlaggedGeneList[]>;
  onRemoveFile: (pool: string, filename: string) => void;
  onRenamePool: (oldPool: string, newPool: string) => void;
  onClearFiles: () => void;
  onPreviewFile: (file: InputPoolFile) => void;
  onLoadDemo: (kind: "snpeff" | "vcf") => void;
  onRun: () => void;
  isRunning: boolean;
}

interface DroppedEntry {
  relativePath: string;
  file: File;
}

async function collectDroppedEntries(items: DataTransferItemList): Promise<DroppedEntry[]> {
  const results: DroppedEntry[] = [];

  async function walkEntry(entry: FileSystemEntry, prefix: string): Promise<void> {
    if (entry.isFile) {
      const fileEntry = entry as FileSystemFileEntry;
      await new Promise<void>((resolve, reject) => {
        fileEntry.file((file) => {
          results.push({ relativePath: prefix ? `${prefix}/${file.name}` : file.name, file });
          resolve();
        }, reject);
      });
    } else if (entry.isDirectory) {
      const dirEntry = entry as FileSystemDirectoryEntry;
      const reader = dirEntry.createReader();
      const readBatch = (): Promise<FileSystemEntry[]> =>
        new Promise((resolve, reject) => reader.readEntries(resolve, reject));
      let batch = await readBatch();
      while (batch.length > 0) {
        for (const child of batch) {
          await walkEntry(child, prefix ? `${prefix}/${entry.name}` : entry.name);
        }
        batch = await readBatch();
      }
    }
  }

  // Synchronously snapshot DataTransferItemList before any await; Chromium/Safari
  // clear DataTransferItemList across microtask yields.
  const entriesToWalk: FileSystemEntry[] = [];
  const directFiles: File[] = [];
  for (let i = 0; i < items.length; i++) {
    const item = items[i];
    const webkitEntry =
      typeof item.webkitGetAsEntry === "function" ? item.webkitGetAsEntry() : null;
    if (webkitEntry) {
      entriesToWalk.push(webkitEntry);
    } else {
      const f = item.getAsFile();
      if (f) directFiles.push(f);
    }
  }
  for (const entry of entriesToWalk) {
    await walkEntry(entry, "");
  }
  for (const f of directFiles) {
    results.push({ relativePath: f.name, file: f });
  }
  return results;
}

function inferPoolFromPath(relativePath: string, fallbackPool: string): string {
  const parts = relativePath.split(/[\\/]/).filter(Boolean);
  // e.g. experiment_root/pool_1/sample_a.txt -> pool_1
  if (parts.length >= 2) {
    return parts[parts.length - 2];
  }
  return fallbackPool;
}

export function PoolManager({
  files,
  ignoredFiles,
  onAddFiles,
  onParseFlaggedXlsx,
  onRemoveFile,
  onRenamePool,
  onClearFiles,
  onPreviewFile,
  onLoadDemo,
  onRun,
  isRunning,
}: Props) {
  const [dragging, setDragging] = useState(false);
  const [defaultPool, setDefaultPool] = useState("pool_1");
  const folderInputRef = useRef<HTMLInputElement>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);

  async function ingestEntries(entries: DroppedEntry[]) {
    const poolFiles: InputPoolFile[] = [];
    let detectedConfig: LegacyYamlConfig | null = null;
    let detectedFlagged: FlaggedGeneList[] | null = null;
    const ignored: string[] = [];

    for (const { relativePath, file } of entries) {
      const lower = file.name.toLowerCase();
      if (file.name.startsWith(".")) continue;
      if (file.size > DEFAULT_LIMITS.maxCompressedBytes) {
        ignored.push(
          `${relativePath} (exceeds ${(DEFAULT_LIMITS.maxCompressedBytes / (1024 * 1024)).toFixed(0)} MiB limit)`,
        );
        continue;
      }
      const bytes = new Uint8Array(await file.arrayBuffer());

      const pathParts = relativePath.split(/[\\/]/).filter(Boolean);
      const isTopLevel = pathParts.length <= 2;

      if ((lower.endsWith(".yaml") || lower.endsWith(".yml")) && isTopLevel) {
        try {
          detectedConfig = parseLegacyConfigYaml(new TextDecoder().decode(bytes));
        } catch {
          ignored.push(`${relativePath} (invalid YAML)`);
        }
      } else if (lower.endsWith(".xlsx") && isTopLevel) {
        try {
          detectedFlagged = await onParseFlaggedXlsx(bytes);
        } catch {
          ignored.push(`${relativePath} (unreadable or unsafe .xlsx)`);
        }
      } else if (
        lower.endsWith(".vcf") ||
        lower.endsWith(".vcf.gz") ||
        lower.endsWith(".txt") ||
        lower.endsWith(".tsv") ||
        lower.endsWith(".snpeff")
      ) {
        const pool = inferPoolFromPath(relativePath, defaultPool);
        poolFiles.push({ pool, filename: file.name, data: bytes });
      } else {
        ignored.push(relativePath);
      }
    }

    onAddFiles(poolFiles, detectedConfig, detectedFlagged, ignored);
  }

  async function handleFileList(fileList: FileList | null) {
    if (!fileList || fileList.length === 0) return;
    const entries: DroppedEntry[] = [];
    for (let i = 0; i < fileList.length; i++) {
      const f = fileList[i];
      const rel = (f as File & { webkitRelativePath?: string }).webkitRelativePath || f.name;
      entries.push({ relativePath: rel, file: f });
    }
    await ingestEntries(entries);
  }

  const poolsMap = new Map<string, InputPoolFile[]>();
  for (const f of files) {
    const list = poolsMap.get(f.pool) ?? [];
    list.push(f);
    poolsMap.set(f.pool, list);
  }
  const sortedPools = Array.from(poolsMap.keys()).sort(natsortCompare);
  const totalBytes = files.reduce((sum, f) => sum + f.data.byteLength, 0);

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="heading-with-tip">
              1. Load Variant Pools &amp; Experiment Folder
              <InfoTip label="About variant pools" title="How pools are organized" align="left">
                Place each mutant pool&apos;s files in its own subfolder (e.g. <code>pool_1/</code>,{" "}
                <code>pool_2/</code>, plus an optional <code>parental/</code> control folder). Variants
                found in multiple pools are tagged as background so unique candidates stand out.
              </InfoTip>
            </h2>
            <div className="muted">
              Drop an entire experiment folder (or individual SnpEff TXT / VCF / VCF.GZ files).
              Existing <code>gene_variant_identifier.yaml</code> and{" "}
              <code>flagged_genes.xlsx</code> files are detected automatically.
            </div>
          </div>
          <div className="row-flex">
            <button className="btn" onClick={() => onLoadDemo("snpeff")}>
              Load SnpEff Demo
            </button>
            <button className="btn" onClick={() => onLoadDemo("vcf")}>
              Load VCF Demo
            </button>
            <button
              className="btn btn-primary"
              disabled={files.length === 0 || isRunning}
              onClick={onRun}
            >
              <Play size={14} /> Run Analysis
            </button>
          </div>
        </div>

        <div
          className={`dropzone ${dragging ? "dragging" : ""}`}
          onDragOver={(e) => {
            e.preventDefault();
            setDragging(true);
          }}
          onDragLeave={() => setDragging(false)}
          onDrop={async (e) => {
            e.preventDefault();
            setDragging(false);
            try {
              if (e.dataTransfer.items) {
                const entries = await collectDroppedEntries(e.dataTransfer.items);
                await ingestEntries(entries);
              }
            } catch (err) {
              onAddFiles([], null, null, [
                `Drop failed: ${err instanceof Error ? err.message : String(err)}`,
              ]);
            }
          }}
        >
          <Upload size={26} style={{ color: "#2563eb", marginBottom: 8 }} />
          <div style={{ fontWeight: 600, marginBottom: 6 }}>
            Drag &amp; drop an experiment folder or variant files here
          </div>
          <div className="muted" style={{ marginBottom: 14 }}>
            Everything stays on your computer — nothing is ever uploaded anywhere.
          </div>

          <div className="row-flex" style={{ justifyContent: "center" }}>
            <button className="btn btn-primary" onClick={() => folderInputRef.current?.click()}>
              <FolderOpen size={14} /> Select Experiment Folder
            </button>
            <button className="btn" onClick={() => fileInputRef.current?.click()}>
              <Upload size={14} /> Add Files to Pool:
            </button>
            <input
              className="input"
              style={{ width: 120 }}
              value={defaultPool}
              onChange={(e) => setDefaultPool(e.target.value)}
              aria-label="Target pool name for individual files"
            />
          </div>

          <input
            ref={folderInputRef}
            type="file"
            multiple
            webkitdirectory=""
            style={{ display: "none" }}
            onChange={(e) => {
              void handleFileList(e.target.files);
              e.target.value = "";
            }}
          />
          <input
            ref={fileInputRef}
            type="file"
            multiple
            accept=".vcf,.gz,.txt,.tsv,.snpeff,.yaml,.yml,.xlsx"
            style={{ display: "none" }}
            onChange={(e) => {
              void handleFileList(e.target.files);
              e.target.value = "";
            }}
          />
        </div>
      </div>

      {ignoredFiles.length > 0 && (
        <div className="alert alert-error">
          <span>
            <strong>Ignored unrecognized files:</strong> {ignoredFiles.join(", ")}
          </span>
        </div>
      )}

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="heading-with-tip">
              Loaded Pools ({sortedPools.length} pool{sortedPools.length === 1 ? "" : "s"},{" "}
              {files.length} file{files.length === 1 ? "" : "s"},{" "}
              {(totalBytes / 1024).toFixed(1)} KiB)
              <InfoTip label="About managing pools" title="Managing loaded pools" align="left">
                Each box represents one pool in your comparison. Click any filename to quick-view,
                page through, and search its raw contents; edit any pool box to rename it.
              </InfoTip>
            </h2>
          </div>
          {files.length > 0 && (
            <button className="btn btn-danger btn-sm" onClick={onClearFiles}>
              <Trash2 size={13} /> Clear Files
            </button>
          )}
        </div>

        {sortedPools.length === 0 ? (
          <div className="muted">
            No files loaded yet. Drop a folder above or click <strong>Load SnpEff Demo</strong> /{" "}
            <strong>Load VCF Demo</strong> to try the full workspace immediately.
          </div>
        ) : (
          <div className="grid-2">
            {sortedPools.map((poolName) => {
              const poolFiles = poolsMap.get(poolName) ?? [];
              return (
                <div key={poolName} className="rule-card">
                  <div className="row-flex" style={{ justifyContent: "space-between" }}>
                    <input
                      className="input"
                      style={{ fontWeight: 600, width: 170 }}
                      defaultValue={poolName}
                      onBlur={(e) => {
                        const next = e.target.value.trim();
                        if (next && next !== poolName) onRenamePool(poolName, next);
                      }}
                      aria-label={`Rename pool ${poolName}`}
                    />
                    <span className="badge">{poolFiles.length} file(s)</span>
                  </div>
                  <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
                    {poolFiles.map((f) => (
                      <div
                        key={`${f.pool}/${f.filename}`}
                        className="row-flex"
                        style={{
                          justifyContent: "space-between",
                          background: "#fff",
                          padding: "5px 8px",
                          borderRadius: 6,
                          border: "1px solid var(--border)",
                        }}
                      >
                        <button
                          type="button"
                          className="file-link-btn"
                          onClick={() => onPreviewFile(f)}
                          title={`Quick-view ${f.pool}/${f.filename}`}
                        >
                          <FileText size={13} color="#2563eb" style={{ flexShrink: 0 }} />
                          <span className="file-link-name">{f.filename}</span>
                          <span className="muted">
                            ({(f.data.byteLength / 1024).toFixed(1)} KiB)
                          </span>
                        </button>
                        <button
                          className="btn btn-sm"
                          onClick={() => onRemoveFile(f.pool, f.filename)}
                          title="Remove file"
                        >
                          <Trash2 size={12} />
                        </button>
                      </div>
                    ))}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}
