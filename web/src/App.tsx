import { useCallback, useEffect, useRef, useState } from "react";
import {
  Download,
  ExternalLink,
  FolderKanban,
  HelpCircle,
  Laptop,
  Play,
  RefreshCw,
  RotateCcw,
  Server,
  ShieldCheck,
  SlidersHorizontal,
  Square,
  Star,
  Table2,
  X,
} from "lucide-react";
import {
  detectLocalBridge,
  type LocalBridgeClient,
  type LocalBridgeHealth,
} from "./bridge/localBridge.ts";
import { monitorServiceWorkerUpdates } from "./utils/swUpdater.ts";
import { CitationFooter } from "./components/CitationFooter.tsx";
import { FilterBuilder } from "./components/FilterBuilder.tsx";
import { FileQuickViewModal } from "./components/FileQuickViewModal.tsx";
import { FlaggedGenesManager } from "./components/FlaggedGenesManager.tsx";
import {
  GuidedTourModal,
  REPO_URL,
  hasSeenTour,
  markTourSeen,
} from "./components/GuidedTourModal.tsx";
import { InfoTip } from "./components/InfoTip.tsx";
import { OutputNavigator } from "./components/OutputNavigator.tsx";
import { PoolManager } from "./components/PoolManager.tsx";
import { buildSnpEffDemo, buildVcfDemo } from "./data/demoDatasets.ts";
import { COL, DEFAULT_GENE_ID_PATTERN, DEFAULT_HOM_VALUE } from "./engine/columns.ts";
import type { FilePreviewQuery } from "./engine/filePreview.ts";
import type { RuleSpec } from "./engine/filterTree.ts";
import type { FlaggedGeneList } from "./engine/flaggedGenes.ts";
import type { InputPoolFile, LegacyYamlConfig, PipelineRunResult } from "./engine/pipeline.ts";
import {
  clearWorkspace,
  loadWorkspace,
  requestPersistentStorage,
  saveWorkspace,
} from "./storage/workspaceStorage.ts";
import { AnalysisWorkerClient, CancelledError } from "./worker/workerClient.ts";
import { downloadBytes } from "./utils/download.ts";
import { handleTabListKeyDown } from "./utils/tablistKeyboard.ts";

type ActiveTab = "pools" | "filters" | "genes" | "output";

const DEFAULT_SELECT_COLS = [
  COL.chromo,
  COL.pos,
  COL.ref,
  COL.change,
  COL.change_type,
  COL.hh,
  COL.gene_id,
  COL.gene_name,
  COL.transcript_id,
  COL.effect,
  COL.effect_impact,
];

export function App() {
  const workerRef = useRef<AnalysisWorkerClient | null>(null);
  const isDirtyRef = useRef(false);
  const saveTimerRef = useRef<number | null>(null);

  useEffect(() => {
    const client = new AnalysisWorkerClient();
    workerRef.current = client;
    return () => {
      client.cancelAll();
      workerRef.current = null;
    };
  }, []);

  const [tab, setTab] = useState<ActiveTab>("pools");
  const [files, setFiles] = useState<InputPoolFile[]>([]);
  const [ignoredFiles, setIgnoredFiles] = useState<string[]>([]);
  const [rules, setRules] = useState<RuleSpec[]>([]);
  const [selectColumns, setSelectColumns] = useState<string[]>(DEFAULT_SELECT_COLS);
  const [flaggedLists, setFlaggedLists] = useState<FlaggedGeneList[]>([]);
  const [flaggedDetails, setFlaggedDetails] = useState<boolean>(true);
  const [geneIdPattern, setGeneIdPattern] = useState<string>(DEFAULT_GENE_ID_PATTERN);
  const [homValue, setHomValue] = useState<string>(DEFAULT_HOM_VALUE);

  const [isRunning, setIsRunning] = useState(false);
  const [isExporting, setIsExporting] = useState(false);
  const [progress, setProgress] = useState<{ pct: number; stage: string } | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [result, setResult] = useState<PipelineRunResult | null>(null);
  const [storageKind, setStorageKind] = useState<string>("checking");
  const [showMacModal, setShowMacModal] = useState(false);
  const [showTour, setShowTour] = useState<boolean>(() => !hasSeenTour());
  const [previewTarget, setPreviewTarget] = useState<{
    file: InputPoolFile;
    initialSearch?: string;
  } | null>(null);
  const [pendingUpdate, setPendingUpdate] = useState<(() => void) | null>(null);
  const [dismissedUpdate, setDismissedUpdate] = useState(false);

  // Monitor PWA Service Worker updates without interrupting active analyses
  useEffect(() => {
    if (typeof window === "undefined" || !("serviceWorker" in navigator) || !import.meta.env.PROD) {
      return;
    }
    return monitorServiceWorkerUpdates(
      navigator.serviceWorker,
      `${import.meta.env.BASE_URL}sw.js`,
      (applyUpdate) => {
        setPendingUpdate(() => applyUpdate);
        setDismissedUpdate(false);
      },
    );
  }, []);

  // Strictly localhost-only `gvi-serve` bridge state (dormant on any public origin)
  const [bridgeClient, setBridgeClient] = useState<LocalBridgeClient | null>(null);
  const [bridgeHealth, setBridgeHealth] = useState<LocalBridgeHealth | null>(null);
  const [bridgeDirs, setBridgeDirs] = useState<string[]>([]);
  const [useLocalBridge, setUseLocalBridge] = useState(false);
  const [bridgePoolRoot, setBridgePoolRoot] = useState(".");
  const [bridgeFormat, setBridgeFormat] = useState<"xlsx" | "vcf.gz" | "bcf">("xlsx");
  const [bridgeLastArtifact, setBridgeLastArtifact] = useState<{
    relpath: string;
    fullPath: string;
    truncatedSheets: readonly string[];
  } | null>(null);

  useEffect(() => {
    let active = true;
    void detectLocalBridge().then((connected) => {
      if (!active || !connected) return;
      setBridgeClient(connected.client);
      setBridgeHealth(connected.health);
      setBridgeDirs(connected.directories);
      setBridgePoolRoot(connected.directories[1] ?? ".");
      setUseLocalBridge(true);
    });
    return () => {
      active = false;
    };
  }, []);

  // Restore saved workspace settings from OPFS / localStorage on mount
  useEffect(() => {
    let active = true;
    void (async () => {
      await requestPersistentStorage();
      const saved = await loadWorkspace();
      if (!active) return;
      if (saved) {
        setRules([...saved.filterRules]);
        setSelectColumns([...saved.selectColumns]);
        setFlaggedLists([...saved.flaggedGeneLists]);
        setFlaggedDetails(saved.flaggedGeneDetails);
        setGeneIdPattern(saved.geneIdPattern);
        setHomValue(saved.homValue);
        setStorageKind("restored");
      } else {
        setStorageKind("ready");
      }
    })();
    return () => {
      active = false;
    };
  }, []);

  // Auto-persist workspace config locally to OPFS only after explicit user edits
  useEffect(() => {
    if (storageKind === "checking" || !isDirtyRef.current) return;
    if (saveTimerRef.current !== null) window.clearTimeout(saveTimerRef.current);
    saveTimerRef.current = window.setTimeout(() => {
      saveTimerRef.current = null;
      if (!isDirtyRef.current) return;
      void saveWorkspace({
        version: 1,
        savedAt: new Date().toISOString(),
        filterRules: rules,
        selectColumns,
        flaggedGeneLists: flaggedLists,
        flaggedGeneDetails: flaggedDetails,
        geneIdPattern,
        homValue,
      }).then((backend) => setStorageKind(backend));
    }, 350);
    return () => {
      if (saveTimerRef.current !== null) {
        window.clearTimeout(saveTimerRef.current);
        saveTimerRef.current = null;
      }
    };
  }, [rules, selectColumns, flaggedLists, flaggedDetails, geneIdPattern, homValue, storageKind]);

  function markDirty() {
    isDirtyRef.current = true;
  }

  function handleAddFiles(
    poolFiles: InputPoolFile[],
    detectedConfig: LegacyYamlConfig | null,
    detectedFlagged: FlaggedGeneList[] | null,
    ignored: string[],
  ) {
    setErrorMsg(null);
    if (poolFiles.length > 0) {
      setFiles((prev) => {
        const keyOf = (f: InputPoolFile) => `${f.pool}\0${f.filename}`;
        const map = new Map(prev.map((f) => [keyOf(f), f]));
        for (const incoming of poolFiles) map.set(keyOf(incoming), incoming);
        return Array.from(map.values());
      });
    }
    if (detectedConfig) {
      markDirty();
      setRules(detectedConfig.filters);
      if (detectedConfig.selectColumns.length > 0) {
        setSelectColumns(detectedConfig.selectColumns);
      }
      if (detectedConfig.flaggedGenesDetails !== undefined) {
        setFlaggedDetails(detectedConfig.flaggedGenesDetails);
      }
    }
    if (detectedFlagged) {
      markDirty();
      setFlaggedLists(detectedFlagged);
    }
    if (ignored.length > 0) {
      setIgnoredFiles((prev) => Array.from(new Set([...prev, ...ignored])));
    }
  }

  function handleCloseTour() {
    markTourSeen();
    setShowTour(false);
  }

  const handleOpenFilePreview = useCallback((file: InputPoolFile, initialSearch?: string) => {
    setPreviewTarget({ file, initialSearch });
  }, []);

  const handleCloseFilePreview = useCallback(() => {
    setPreviewTarget(null);
    void workerRef.current?.closeFilePreview();
  }, []);

  const handleQueryFilePreview = useCallback(
    (fileKey: string, query: FilePreviewQuery, data?: Uint8Array) =>
      workerRef.current!.queryFilePreview(fileKey, query, data),
    [],
  );

  async function runPipelineWith(params: {
    files: readonly InputPoolFile[];
    filterRules: readonly RuleSpec[];
    selectColumns: readonly string[];
    flaggedGeneLists: readonly FlaggedGeneList[];
    flaggedGeneDetails: boolean;
    geneIdPattern: string;
    homValue: string;
  }) {
    if (params.files.length === 0 || !workerRef.current) return;
    setErrorMsg(null);
    setIsRunning(true);
    setProgress({ pct: 5, stage: "Starting analysis..." });

    try {
      const res = await workerRef.current.run(
        params,
        (pct, stage) => setProgress({ pct, stage }),
      );
      setResult(res);
      setTab("output");
    } catch (err) {
      if (!(err instanceof CancelledError)) {
        setErrorMsg(err instanceof Error ? err.message : String(err));
      }
    } finally {
      setIsRunning(false);
      setProgress(null);
    }
  }

  function handleLoadDemo(kind: "snpeff" | "vcf") {
    const demo = kind === "snpeff" ? buildSnpEffDemo() : buildVcfDemo();
    markDirty();
    setErrorMsg(null);
    setIgnoredFiles([]);
    setResult(null);
    setFiles([...demo.files]);
    setRules([...demo.filterRules]);
    setSelectColumns([...demo.selectColumns]);
    setFlaggedLists([...demo.flaggedGeneLists]);
    setFlaggedDetails(demo.flaggedGeneDetails);
    setGeneIdPattern(DEFAULT_GENE_ID_PATTERN);
    setHomValue(DEFAULT_HOM_VALUE);
  }

  function handleTrySampleData() {
    handleCloseTour();
    const demo = buildSnpEffDemo();
    markDirty();
    setErrorMsg(null);
    setIgnoredFiles([]);
    setResult(null);
    setFiles([...demo.files]);
    setRules([...demo.filterRules]);
    setSelectColumns([...demo.selectColumns]);
    setFlaggedLists([...demo.flaggedGeneLists]);
    setFlaggedDetails(demo.flaggedGeneDetails);
    setGeneIdPattern(DEFAULT_GENE_ID_PATTERN);
    setHomValue(DEFAULT_HOM_VALUE);
    void runPipelineWith({
      files: demo.files,
      filterRules: demo.filterRules,
      selectColumns: demo.selectColumns,
      flaggedGeneLists: demo.flaggedGeneLists,
      flaggedGeneDetails: demo.flaggedGeneDetails,
      geneIdPattern: DEFAULT_GENE_ID_PATTERN,
      homValue: DEFAULT_HOM_VALUE,
    });
  }

  async function handleRun() {
    await runPipelineWith({
      files,
      filterRules: rules,
      selectColumns,
      flaggedGeneLists: flaggedLists,
      flaggedGeneDetails: flaggedDetails,
      geneIdPattern,
      homValue,
    });
  }

  async function handleRunBridge() {
    if (!bridgeClient) return;
    setErrorMsg(null);
    setIsRunning(true);
    setProgress({ pct: 25, stage: `Running Python/pysam engine on ${bridgePoolRoot}...` });
    try {
      const out = await bridgeClient.analyze({
        poolRoot: bridgePoolRoot,
        filters: rules,
        selectColumns,
        flaggedGeneDetails: flaggedDetails,
        geneIdPattern,
        homValue,
        format: bridgeFormat,
      });
      setResult(out.runResult);
      setBridgeLastArtifact({
        relpath: out.outputRelpath,
        fullPath: out.outputFile,
        truncatedSheets: out.truncatedSheets,
      });
      setTab("output");
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setIsRunning(false);
      setProgress(null);
    }
  }

  async function handleDownloadBridgeArtifact() {
    if (!bridgeClient || !bridgeLastArtifact) return;
    setIsExporting(true);
    setErrorMsg(null);
    try {
      const bytes = await bridgeClient.downloadArtifact(bridgeLastArtifact.relpath);
      const fname = bridgeLastArtifact.relpath.split(/[\\/]/).pop() ?? "gvi-output";
      downloadBytes(bytes, fname, "application/octet-stream");
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setIsExporting(false);
    }
  }

  function handleCancel() {
    workerRef.current?.cancelAll();
    setIsRunning(false);
    setProgress(null);
  }

  async function handleExportXlsx() {
    if (!result || !workerRef.current) return;
    setIsExporting(true);
    setErrorMsg(null);
    try {
      const bytes = await workerRef.current.exportXlsx(result.analysis);
      const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-");
      downloadBytes(
        bytes,
        `gvi-report-${stamp}.xlsx`,
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      );
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setIsExporting(false);
    }
  }

  async function handleExportVcf(gzip: boolean) {
    if (!result || !workerRef.current) return;
    setIsExporting(true);
    setErrorMsg(null);
    try {
      const bytes = await workerRef.current.exportVcf(
        result.analysis,
        result.vcfProvenance,
        result.appliedFilterNames,
        gzip,
      );
      const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-");
      downloadBytes(
        bytes,
        `gvi-candidates-${stamp}.${gzip ? "vcf.gz" : "vcf"}`,
        gzip ? "application/gzip" : "text/plain;charset=utf-8",
      );
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setIsExporting(false);
    }
  }

  async function handleResetWorkspace() {
    isDirtyRef.current = false;
    if (saveTimerRef.current !== null) {
      window.clearTimeout(saveTimerRef.current);
      saveTimerRef.current = null;
    }
    await clearWorkspace();
    setFiles([]);
    setIgnoredFiles([]);
    setRules([]);
    setSelectColumns(DEFAULT_SELECT_COLS);
    setFlaggedLists([]);
    setFlaggedDetails(true);
    setGeneIdPattern(DEFAULT_GENE_ID_PATTERN);
    setHomValue(DEFAULT_HOM_VALUE);
    setResult(null);
    setPreviewTarget(null);
    setErrorMsg(null);
    setStorageKind("cleared");
    setTab("pools");
  }

  const storageLabel =
    storageKind === "checking"
      ? "Loading saved settings..."
      : storageKind === "cleared"
        ? "Settings cleared"
        : "Saved on this device";

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <img
            className="brand-icon"
            src={`${import.meta.env.BASE_URL}icon.svg`}
            alt=""
            width={26}
            height={26}
          />
          <h1>Gene Variant Identifier</h1>
          <span className="topbar-divider" aria-hidden="true" />
          <span className="privacy-note">
            <ShieldCheck size={14} color="#4ade80" style={{ flexShrink: 0 }} />
            <span>Works 100% offline • Nothing ever uploaded • No trackers or telemetry</span>
            <InfoTip
              label="How offline privacy works"
              title="100% private & offline"
              align="left"
              variant="dark"
            >
              All file reading, variant filtering, and Excel export run directly inside your
              browser. Your genomic files stay on this computer, and once opened this app works even
              with Wi-Fi turned off.
            </InfoTip>
          </span>
        </div>

        <div className="topbar-actions">
          <button
            type="button"
            className="topbar-tool-btn"
            onClick={() => setShowTour(true)}
          >
            <HelpCircle size={13} /> Quick Guide
          </button>
          <button
            type="button"
            className="topbar-tool-btn"
            onClick={() => setShowMacModal(true)}
          >
            <Laptop size={13} /> Install on macOS
          </button>
          <span className="topbar-divider" aria-hidden="true" />
          <a
            className="topbar-link"
            href={REPO_URL}
            target="_blank"
            rel="noopener noreferrer"
            title="View source code, documentation, and CLI releases on GitHub"
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="currentColor"
              aria-hidden="true"
            >
              <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
            </svg>
            <span>GitHub</span>
            <ExternalLink size={11} style={{ opacity: 0.7 }} aria-hidden="true" />
          </a>
          <span className="topbar-divider" aria-hidden="true" />
          <button
            type="button"
            className="topbar-tool-btn"
            onClick={() => void handleResetWorkspace()}
            title="Clear saved settings and loaded files from this browser"
          >
            <RotateCcw size={13} /> Reset
          </button>
        </div>
      </header>

      <nav className="nav-bar" aria-label="Workspace navigation">
        <div
          className="nav-tabs"
          role="tablist"
          aria-label="Workspace sections"
          onKeyDown={handleTabListKeyDown}
        >
          <button
            type="button"
            role="tab"
            aria-selected={tab === "pools"}
            tabIndex={tab === "pools" ? 0 : -1}
            className={`nav-tab ${tab === "pools" ? "active" : ""}`}
            onClick={() => setTab("pools")}
          >
            <FolderKanban size={14} /> 1. Pools &amp; Files
            <span className="badge">{files.length}</span>
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === "filters"}
            tabIndex={tab === "filters" ? 0 : -1}
            className={`nav-tab ${tab === "filters" ? "active" : ""}`}
            onClick={() => setTab("filters")}
          >
            <SlidersHorizontal size={14} /> 2. Filters &amp; Columns
            <span className="badge">{rules.length}</span>
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === "genes"}
            tabIndex={tab === "genes" ? 0 : -1}
            className={`nav-tab ${tab === "genes" ? "active" : ""}`}
            onClick={() => setTab("genes")}
          >
            <Star size={14} /> 3. Genes of Interest
            <span className="badge">{flaggedLists.length}</span>
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === "output"}
            tabIndex={tab === "output" ? 0 : -1}
            className={`nav-tab ${tab === "output" ? "active" : ""}`}
            onClick={() => setTab("output")}
            disabled={!result}
            title={!result ? "Run an analysis first to inspect results" : undefined}
          >
            <Table2 size={14} /> 4. Output Navigator
            {result && <span className="badge">{result.analysis.sheetOrder.length}</span>}
          </button>
        </div>

        <div className="nav-actions">
          <span className="muted heading-with-tip" style={{ fontSize: 12 }}>
            {storageLabel}
            <InfoTip label="About local auto-save" title="Automatic local save" align="right">
              Your filter rules, selected columns, and Genes of Interest lists are saved
              automatically inside this browser so they are ready next time you open the app. Variant
              data files stay in memory for the current session only.
            </InfoTip>
          </span>
          {isRunning ? (
            <button className="btn btn-danger btn-sm" onClick={handleCancel}>
              <Square size={13} /> Cancel
            </button>
          ) : (
            <button
              className="btn btn-primary btn-sm"
              disabled={files.length === 0}
              onClick={() => void handleRun()}
            >
              <Play size={13} /> Run Analysis
            </button>
          )}
        </div>
      </nav>

      <main className="main-content">
        {pendingUpdate && !dismissedUpdate && (
          <div className="alert alert-success" role="status">
            <span className="row-flex" style={{ gap: 8 }}>
              <RefreshCw size={15} />
              <span>
                A new version of Gene Variant Identifier is downloaded and ready offline.
              </span>
            </span>
            <div className="row-flex" style={{ gap: 8 }}>
              <button
                className="btn btn-primary btn-sm"
                disabled={isRunning || isExporting}
                onClick={() => pendingUpdate()}
              >
                <RefreshCw size={13} /> {isRunning ? "Finish Run First..." : "Update & Reload"}
              </button>
              <button className="btn btn-sm" onClick={() => setDismissedUpdate(true)}>
                Later
              </button>
            </div>
          </div>
        )}

        {bridgeClient && bridgeHealth && (
          <div className="card" style={{ padding: "12px 16px", borderColor: "#0284c7" }}>
            <div className="row-flex" style={{ justifyContent: "space-between", flexWrap: "wrap", gap: 10 }}>
              <div className="row-flex" style={{ gap: 8 }}>
                <Server size={16} color="#0284c7" />
                <strong>Local Python Bridge (127.0.0.1)</strong>
                <span className="muted" style={{ fontSize: 12 }}>
                  v{bridgeHealth.version} • workspace: <code>{bridgeHealth.workspace_root}</code>
                </span>
              </div>
              <div className="row-flex" style={{ gap: 6 }}>
                <button
                  className={`btn btn-sm ${!useLocalBridge ? "btn-primary" : ""}`}
                  onClick={() => setUseLocalBridge(false)}
                >
                  Browser Worker
                </button>
                <button
                  className={`btn btn-sm ${useLocalBridge ? "btn-primary" : ""}`}
                  onClick={() => setUseLocalBridge(true)}
                >
                  Local Python / pysam (Multi-GB &amp; BCF)
                </button>
              </div>
            </div>

            {useLocalBridge && (
              <div className="row-flex" style={{ marginTop: 10, flexWrap: "wrap", gap: 8 }}>
                <label className="muted" style={{ fontSize: 12.5 }}>
                  Experiment folder:
                </label>
                <select
                  className="select"
                  value={bridgePoolRoot}
                  onChange={(e) => setBridgePoolRoot(e.target.value)}
                >
                  {bridgeDirs.map((d) => (
                    <option key={d} value={d}>
                      {d}
                    </option>
                  ))}
                </select>
                <label className="muted" style={{ fontSize: 12.5 }}>
                  Export:
                </label>
                <select
                  className="select"
                  value={bridgeFormat}
                  onChange={(e) => setBridgeFormat(e.target.value as "xlsx" | "vcf.gz" | "bcf")}
                >
                  <option value="xlsx">.xlsx workbook</option>
                  <option value="vcf.gz">BGZF .vcf.gz</option>
                  <option value="bcf">Binary .bcf</option>
                </select>
                <button
                  className="btn btn-primary btn-sm"
                  disabled={isRunning}
                  onClick={() => void handleRunBridge()}
                >
                  <Play size={13} /> Run on Local Python Engine
                </button>
                {bridgeLastArtifact && (
                  <button
                    className="btn btn-sm"
                    disabled={isExporting}
                    onClick={() => void handleDownloadBridgeArtifact()}
                  >
                    <Download size={13} /> Download {bridgeLastArtifact.relpath}
                  </button>
                )}
              </div>
            )}
          </div>
        )}

        {progress && (
          <div className="card" style={{ padding: "10px 14px" }}>
            <div className="row-flex" style={{ justifyContent: "space-between", marginBottom: 6 }}>
              <span style={{ fontWeight: 500, fontSize: 13 }}>{progress.stage}</span>
              <span className="muted">{progress.pct}%</span>
            </div>
            <div className="progress-track">
              <div className="progress-fill" style={{ width: `${progress.pct}%` }} />
            </div>
          </div>
        )}

        {errorMsg && (
          <div className="alert alert-error">
            <span>{errorMsg}</span>
            <button className="btn btn-sm" onClick={() => setErrorMsg(null)}>
              <X size={13} />
            </button>
          </div>
        )}

        {tab === "pools" && (
          <PoolManager
            files={files}
            ignoredFiles={ignoredFiles}
            onAddFiles={handleAddFiles}
            onParseFlaggedXlsx={(bytes) => workerRef.current!.parseFlaggedGenesXlsx(bytes)}
            onRemoveFile={(pool, filename) => {
              setFiles((prev) => prev.filter((f) => !(f.pool === pool && f.filename === filename)));
              setResult(null);
            }}
            onRenamePool={(oldPool, newPool) => {
              setFiles((prev) =>
                prev.map((f) => (f.pool === oldPool ? { ...f, pool: newPool } : f)),
              );
              setResult(null);
            }}
            onClearFiles={() => {
              setFiles([]);
              setIgnoredFiles([]);
              setResult(null);
              setPreviewTarget(null);
            }}
            onPreviewFile={handleOpenFilePreview}
            onLoadDemo={handleLoadDemo}
            onRun={() => void handleRun()}
            isRunning={isRunning}
          />
        )}

        {tab === "filters" && (
          <FilterBuilder
            rules={rules}
            selectColumns={selectColumns}
            homValue={homValue}
            audits={result?.aggregatedAudits ?? []}
            onChangeRules={(next) => {
              markDirty();
              setRules(next);
            }}
            onChangeSelectColumns={(next) => {
              markDirty();
              setSelectColumns(next);
            }}
            onChangeHomValue={(next) => {
              markDirty();
              setHomValue(next);
            }}
          />
        )}

        {tab === "genes" && (
          <FlaggedGenesManager
            lists={flaggedLists}
            details={flaggedDetails}
            geneIdPattern={geneIdPattern}
            onChangeLists={(next) => {
              markDirty();
              setFlaggedLists(next);
            }}
            onChangeDetails={(next) => {
              markDirty();
              setFlaggedDetails(next);
            }}
            onChangeGeneIdPattern={(next) => {
              markDirty();
              setGeneIdPattern(next);
            }}
            onParseFlaggedXlsx={(bytes) => workerRef.current!.parseFlaggedGenesXlsx(bytes)}
            onExportFlaggedXlsx={(listsToExport) =>
              workerRef.current!.exportFlaggedGenesXlsx(listsToExport)
            }
          />
        )}

        {tab === "output" && result && (
          <OutputNavigator
            result={result}
            files={files}
            onPreviewFile={handleOpenFilePreview}
            onExportXlsx={() => void handleExportXlsx()}
            onExportVcf={(gz) => void handleExportVcf(gz)}
            isExporting={isExporting}
          />
        )}
      </main>

      <CitationFooter />

      {previewTarget && (
        <FileQuickViewModal
          key={`${previewTarget.file.pool}\0${previewTarget.file.filename}\0${previewTarget.initialSearch ?? ""}`}
          file={previewTarget.file}
          initialSearch={previewTarget.initialSearch}
          onQuery={handleQueryFilePreview}
          onClose={handleCloseFilePreview}
        />
      )}

      {showTour && (
        <GuidedTourModal onClose={handleCloseTour} onTrySampleData={handleTrySampleData} />
      )}

      {showMacModal && (
        <div className="modal-backdrop" onClick={() => setShowMacModal(false)}>
          <div className="modal-panel" onClick={(e) => e.stopPropagation()}>
            <div className="row-flex" style={{ justifyContent: "space-between", marginBottom: 10 }}>
              <h2 style={{ margin: 0, fontSize: 17 }}>Install on macOS (Works Offline)</h2>
              <button className="btn btn-sm" onClick={() => setShowMacModal(false)}>
                <X size={14} />
              </button>
            </div>
            <p className="muted">
              Save Gene Variant Identifier to your Mac Dock as a standalone offline app — no Python
              installation, no security warning pop-ups, and your files never leave your computer.
            </p>
            <ol style={{ paddingLeft: 20, lineHeight: 1.7 }}>
              <li>
                <strong>Safari (macOS 14+):</strong> Open the menu bar →{" "}
                <strong>File → Add to Dock...</strong> → click <strong>Add</strong>. Launch anytime
                from your Dock, even completely offline.
              </li>
              <li>
                <strong>Chrome / Edge:</strong> Click the <strong>Install App</strong> icon in the
                address bar to create a standalone macOS Applications shortcut.
              </li>
              <li>
                <strong>Working with multi-GB cohorts or `.bcf` files?</strong> See the command-line
                tool and documentation on{" "}
                <a href={REPO_URL} target="_blank" rel="noopener noreferrer" className="inline-link">
                  GitHub
                </a>
                .
              </li>
            </ol>
          </div>
        </div>
      )}
    </div>
  );
}
