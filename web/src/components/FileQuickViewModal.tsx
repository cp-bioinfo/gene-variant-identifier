import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import {
  Check,
  ChevronLeft,
  ChevronRight,
  ChevronsLeft,
  ChevronsRight,
  Copy,
  FileText,
  Search,
  WrapText,
  X,
} from "lucide-react";
import type {
  FilePreviewPage,
  FilePreviewQuery,
  LineKindFilter,
} from "../engine/filePreview.ts";
import { compileSafeRegex } from "../engine/limits.ts";
import type { InputPoolFile } from "../engine/pipeline.ts";

interface FileQuickViewModalProps {
  file: InputPoolFile;
  initialSearch?: string;
  onQuery: (
    fileKey: string,
    query: FilePreviewQuery,
    data?: Uint8Array,
  ) => Promise<FilePreviewPage>;
  onClose: () => void;
}

const PAGE_SIZES = [50, 100, 250, 500] as const;
const MAX_HIGHLIGHTS_PER_LINE = 24;

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

function buildHighlightMatcher(
  search: string,
  caseSensitive: boolean,
  useRegex: boolean,
): RegExp | null {
  if (!search) return null;
  try {
    if (useRegex) {
      const safe = compileSafeRegex(search);
      return new RegExp(safe.source, caseSensitive ? "g" : "gi");
    }
    const escaped = search.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    return new RegExp(escaped, caseSensitive ? "g" : "gi");
  } catch {
    return null;
  }
}

function renderHighlightedLine(text: string, matcher: RegExp | null): ReactNode {
  if (!matcher || !text) return text || "\u00a0";
  matcher.lastIndex = 0;
  const parts: ReactNode[] = [];
  let lastIdx = 0;
  let count = 0;

  let m: RegExpExecArray | null;
  while ((m = matcher.exec(text)) !== null) {
    if (m[0].length === 0) {
      matcher.lastIndex++;
      continue;
    }
    if (m.index > lastIdx) {
      parts.push(text.slice(lastIdx, m.index));
    }
    parts.push(
      <mark key={`${m.index}-${count}`} className="quickview-mark">
        {m[0]}
      </mark>,
    );
    lastIdx = m.index + m[0].length;
    count++;
    if (count >= MAX_HIGHLIGHTS_PER_LINE) break;
  }

  if (count === 0) return text;
  if (lastIdx < text.length) parts.push(text.slice(lastIdx));
  return parts;
}

export function FileQuickViewModal({
  file,
  initialSearch = "",
  onQuery,
  onClose,
}: FileQuickViewModalProps) {
  const sessionKeyRef = useRef<string>(
    `${file.pool}\0${file.filename}\0${file.data.byteLength}\0${Date.now()}`,
  );
  const sentDataForKeyRef = useRef<string | null>(null);
  const viewportRef = useRef<HTMLDivElement>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const requestSeqRef = useRef(0);

  const [searchInput, setSearchInput] = useState(initialSearch);
  const [debouncedSearch, setDebouncedSearch] = useState(initialSearch);
  const [caseSensitive, setCaseSensitive] = useState(false);
  const [useRegex, setUseRegex] = useState(false);
  const [lineKind, setLineKind] = useState<LineKindFilter>("all");
  const [page, setPage] = useState(1);
  const [pageInput, setPageInput] = useState("1");
  const [pageSize, setPageSize] = useState<number>(100);
  const [wrapLines, setWrapLines] = useState(false);

  const [pageData, setPageData] = useState<FilePreviewPage | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);

  // Close on Escape
  useEffect(() => {
    function handleKey(e: KeyboardEvent) {
      if (e.key === "Escape") onClose();
    }
    document.addEventListener("keydown", handleKey);
    return () => document.removeEventListener("keydown", handleKey);
  }, [onClose]);

  // Debounce live search typing; clear immediately when emptied
  useEffect(() => {
    if (searchInput === debouncedSearch) return;
    if (searchInput === "") {
      setDebouncedSearch("");
      setPage(1);
      return;
    }
    const timer = window.setTimeout(() => {
      setDebouncedSearch(searchInput);
      setPage(1);
    }, 120);
    return () => window.clearTimeout(timer);
  }, [searchInput, debouncedSearch]);

  // Query Worker for current page / filter state
  useEffect(() => {
    let active = true;
    const seq = ++requestSeqRef.current;
    const key = sessionKeyRef.current;
    const needsBytes = sentDataForKeyRef.current !== key;

    const query: FilePreviewQuery = {
      search: debouncedSearch,
      caseSensitive,
      useRegex,
      lineKind,
      page,
      pageSize,
    };

    setLoading(true);
    setError(null);

    void (async () => {
      try {
        let res: FilePreviewPage;
        try {
          res = await onQuery(key, query, needsBytes ? file.data : undefined);
        } catch (firstErr) {
          // If worker restarted (e.g. after cancel), retry once with full bytes
          const msg = firstErr instanceof Error ? firstErr.message : String(firstErr);
          if (!needsBytes && msg.includes("session expired")) {
            res = await onQuery(key, query, file.data);
          } else {
            throw firstErr;
          }
        }
        if (!active || seq !== requestSeqRef.current) return;
        sentDataForKeyRef.current = key;
        setPageData(res);
        setPageInput(String(res.page));
        if (res.page !== page) setPage(res.page);
        if (viewportRef.current) viewportRef.current.scrollTop = 0;
      } catch (err) {
        if (!active || seq !== requestSeqRef.current) return;
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        if (active && seq === requestSeqRef.current) setLoading(false);
      }
    })();

    return () => {
      active = false;
    };
  }, [file.data, debouncedSearch, caseSensitive, useRegex, lineKind, page, pageSize, onQuery]);

  const highlightMatcher = useMemo(
    () => buildHighlightMatcher(debouncedSearch, caseSensitive, useRegex),
    [debouncedSearch, caseSensitive, useRegex],
  );

  function jumpToPage(raw: string) {
    const parsed = Number.parseInt(raw, 10);
    if (!Number.isFinite(parsed) || !pageData) {
      setPageInput(String(pageData?.page ?? page));
      return;
    }
    const clamped = Math.max(1, Math.min(pageData.totalPages, parsed));
    setPage(clamped);
    setPageInput(String(clamped));
  }

  async function handleCopyPage() {
    if (!pageData || pageData.lines.length === 0) return;
    const text = pageData.lines.map((l) => l.text).join("\n");
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      // Clipboard API may be unavailable in restricted contexts
    }
  }

  const isFiltered = debouncedSearch !== "" || lineKind !== "all";
  const rangeStart =
    pageData && pageData.matchedLines > 0 ? (pageData.page - 1) * pageData.pageSize + 1 : 0;
  const rangeEnd = pageData ? rangeStart + pageData.lines.length - 1 : 0;

  return (
    <div
      className="modal-backdrop"
      onClick={onClose}
      role="dialog"
      aria-modal="true"
      aria-labelledby="quickview-title"
    >
      <div className="modal-panel quickview-modal" onClick={(e) => e.stopPropagation()}>
        {/* Header */}
        <div className="quickview-header">
          <div className="row-flex" style={{ gap: 10, minWidth: 0 }}>
            <FileText size={18} color="#2563eb" style={{ flexShrink: 0 }} />
            <div style={{ minWidth: 0 }}>
              <h2 id="quickview-title" className="quickview-title" title={`${file.pool}/${file.filename}`}>
                <span className="muted" style={{ fontWeight: 500 }}>
                  {file.pool} /{" "}
                </span>
                {file.filename}
              </h2>
              <div className="row-flex" style={{ gap: 6, marginTop: 2 }}>
                <span className="badge">
                  {pageData?.wasGzipped
                    ? `${formatBytes(pageData.rawBytes)} gz → ${formatBytes(pageData.decodedBytes)}`
                    : formatBytes(file.data.byteLength)}
                </span>
                {pageData && (
                  <span className="badge">{pageData.totalLines.toLocaleString()} lines</span>
                )}
                {loading && (
                  <span className="muted" style={{ fontSize: 12 }}>
                    Loading...
                  </span>
                )}
              </div>
            </div>
          </div>

          <div className="row-flex">
            <button
              type="button"
              className="btn btn-sm"
              disabled={!pageData || pageData.lines.length === 0}
              onClick={() => void handleCopyPage()}
              title="Copy the lines currently shown on this page"
            >
              {copied ? <Check size={13} color="#15803d" /> : <Copy size={13} />}
              {copied ? "Copied" : "Copy Page"}
            </button>
            <button
              type="button"
              className="btn btn-sm"
              onClick={onClose}
              aria-label="Close file quick view"
            >
              <X size={14} /> Close
            </button>
          </div>
        </div>

        {/* Search & Filter Toolbar */}
        <div className="quickview-toolbar">
          <div className="quickview-search-wrap">
            <Search size={14} className="quickview-search-icon" />
            <input
              ref={searchInputRef}
              className="input quickview-search-input"
              value={searchInput}
              onChange={(e) => setSearchInput(e.target.value)}
              placeholder="Filter lines (e.g. chr1, position, gene ID, STOP_GAINED)..."
              aria-label="Filter file lines"
            />
            {searchInput && (
              <button
                type="button"
                className="quickview-search-clear"
                onClick={() => {
                  setSearchInput("");
                  searchInputRef.current?.focus();
                }}
                aria-label="Clear line filter"
              >
                <X size={13} />
              </button>
            )}
          </div>

          <div className="quickview-controls">
            <div className="segmented-group" role="group" aria-label="Line type filter">
              {(
                [
                  { id: "all", label: "All" },
                  { id: "headers", label: "Headers (#)" },
                  { id: "data", label: "Data" },
                ] as const
              ).map((opt) => (
                <button
                  key={opt.id}
                  type="button"
                  className={`segmented-btn ${lineKind === opt.id ? "active" : ""}`}
                  onClick={() => {
                    setLineKind(opt.id);
                    setPage(1);
                  }}
                >
                  {opt.label}
                </button>
              ))}
            </div>

            <button
              type="button"
              className={`chip ${caseSensitive ? "active" : ""}`}
              onClick={() => {
                setCaseSensitive((prev) => !prev);
                setPage(1);
              }}
              title="Match exact uppercase/lowercase"
              aria-pressed={caseSensitive}
            >
              Aa
            </button>
            <button
              type="button"
              className={`chip ${useRegex ? "active" : ""}`}
              onClick={() => {
                setUseRegex((prev) => !prev);
                setPage(1);
              }}
              title="Treat search text as a regular expression"
              aria-pressed={useRegex}
            >
              .*
            </button>
            <button
              type="button"
              className={`chip ${wrapLines ? "active" : ""}`}
              onClick={() => setWrapLines((prev) => !prev)}
              title="Wrap long lines instead of scrolling horizontally"
              aria-pressed={wrapLines}
            >
              <WrapText size={12} style={{ verticalAlign: "-2px", marginRight: 3 }} />
              Wrap
            </button>

            <label className="row-flex" style={{ gap: 4, fontSize: 12 }}>
              <span className="muted" style={{ fontSize: 12 }}>
                Per page:
              </span>
              <select
                className="select"
                style={{ padding: "3px 7px", fontSize: 12 }}
                value={pageSize}
                onChange={(e) => {
                  setPageSize(Number(e.target.value));
                  setPage(1);
                }}
                aria-label="Lines per page"
              >
                {PAGE_SIZES.map((sz) => (
                  <option key={sz} value={sz}>
                    {sz}
                  </option>
                ))}
              </select>
            </label>
          </div>
        </div>

        {error && (
          <div className="alert alert-error" style={{ marginBottom: 8 }}>
            <span>{error}</span>
          </div>
        )}

        {/* Code / Line Viewport */}
        <div
          ref={viewportRef}
          className={`quickview-viewport ${wrapLines ? "quickview-wrap" : ""}`}
          role="region"
          aria-label="File contents"
        >
          {!pageData && loading ? (
            <div className="quickview-empty muted">Decoding file contents...</div>
          ) : pageData && pageData.lines.length === 0 ? (
            <div className="quickview-empty">
              <div className="muted" style={{ marginBottom: 8 }}>
                {pageData.totalLines === 0
                  ? "This file is empty."
                  : "No lines match the current filter."}
              </div>
              {isFiltered && (
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => {
                    setSearchInput("");
                    setLineKind("all");
                    setPage(1);
                  }}
                >
                  Clear Filter
                </button>
              )}
            </div>
          ) : (
            <table className="quickview-table">
              <tbody>
                {pageData?.lines.map((line) => (
                  <tr
                    key={line.lineNumber}
                    className={line.isHeader ? "quickview-line-header" : "quickview-line-data"}
                  >
                    <td className="quickview-lineno" aria-label={`Line ${line.lineNumber}`}>
                      {line.lineNumber}
                    </td>
                    <td className="quickview-text">
                      {renderHighlightedLine(line.text, highlightMatcher)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>

        {/* Footer Paging Bar */}
        <div className="quickview-footer">
          <div className="muted" style={{ fontSize: 12.5 }}>
            {pageData ? (
              pageData.matchedLines === 0 ? (
                <>0 matching lines (of {pageData.totalLines.toLocaleString()} total)</>
              ) : isFiltered ? (
                <>
                  Showing matches <strong>{rangeStart.toLocaleString()}</strong>–
                  <strong>{rangeEnd.toLocaleString()}</strong> of{" "}
                  <strong>{pageData.matchedLines.toLocaleString()}</strong> (from{" "}
                  {pageData.totalLines.toLocaleString()} total lines)
                </>
              ) : (
                <>
                  Showing lines <strong>{rangeStart.toLocaleString()}</strong>–
                  <strong>{rangeEnd.toLocaleString()}</strong> of{" "}
                  <strong>{pageData.totalLines.toLocaleString()}</strong>
                </>
              )
            ) : (
              "Preparing preview..."
            )}
          </div>

          <div className="row-flex" style={{ gap: 6 }}>
            <button
              type="button"
              className="btn btn-sm"
              disabled={!pageData || pageData.page <= 1}
              onClick={() => setPage(1)}
              aria-label="First page"
              title="First page"
            >
              <ChevronsLeft size={13} />
            </button>
            <button
              type="button"
              className="btn btn-sm"
              disabled={!pageData || pageData.page <= 1}
              onClick={() => setPage((p) => Math.max(1, p - 1))}
              aria-label="Previous page"
            >
              <ChevronLeft size={13} /> Prev
            </button>

            <form
              className="row-flex"
              style={{ gap: 4 }}
              onSubmit={(e) => {
                e.preventDefault();
                jumpToPage(pageInput);
              }}
            >
              <span className="muted" style={{ fontSize: 12.5 }}>
                Page
              </span>
              <input
                className="input quickview-page-input"
                type="number"
                min={1}
                max={pageData?.totalPages ?? 1}
                value={pageInput}
                onChange={(e) => setPageInput(e.target.value)}
                onBlur={() => jumpToPage(pageInput)}
                aria-label="Page number"
              />
              <span className="muted" style={{ fontSize: 12.5 }}>
                of {(pageData?.totalPages ?? 1).toLocaleString()}
              </span>
            </form>

            <button
              type="button"
              className="btn btn-sm"
              disabled={!pageData || pageData.page >= pageData.totalPages}
              onClick={() => setPage((p) => Math.min(pageData?.totalPages ?? p, p + 1))}
              aria-label="Next page"
            >
              Next <ChevronRight size={13} />
            </button>
            <button
              type="button"
              className="btn btn-sm"
              disabled={!pageData || pageData.page >= pageData.totalPages}
              onClick={() => pageData && setPage(pageData.totalPages)}
              aria-label="Last page"
              title="Last page"
            >
              <ChevronsRight size={13} />
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
