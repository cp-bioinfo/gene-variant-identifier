/**
 * Fast, memory-bounded text file preview engine for SnpEff TXT/TSV and VCF/VCF.GZ files.
 * Builds a compact line-start offset index (Uint32Array) for O(1) random-access paging
 * and caches filtered line indices for instant paging through search results.
 */

import {
  compileSafeRegex,
  DEFAULT_LIMITS,
  isGzipBytes,
  safeGunzip,
  type EngineLimits,
} from "./limits.ts";

export type LineKindFilter = "all" | "headers" | "data";

export interface FilePreviewQuery {
  readonly search: string;
  readonly caseSensitive: boolean;
  readonly useRegex: boolean;
  readonly lineKind: LineKindFilter;
  readonly page: number;
  readonly pageSize: number;
}

export interface PreviewLine {
  readonly lineNumber: number; // 1-based original line number
  readonly text: string;
  readonly isHeader: boolean;
}

export interface FilePreviewPage {
  readonly totalLines: number;
  readonly matchedLines: number;
  readonly page: number;
  readonly pageSize: number;
  readonly totalPages: number;
  readonly rawBytes: number;
  readonly decodedBytes: number;
  readonly wasGzipped: boolean;
  readonly lines: readonly PreviewLine[];
}

export interface IndexedTextFile {
  readonly text: string;
  readonly lineStarts: Uint32Array;
  readonly totalLines: number;
  readonly rawBytes: number;
  readonly decodedBytes: number;
  readonly wasGzipped: boolean;
}

interface CachedMatchSet {
  readonly signature: string;
  readonly indices: Uint32Array; // 0-based line indices into lineStarts
}

/**
 * Decode a raw file buffer (automatically gunzipping `.vcf.gz` / BGZF streams under
 * strict zip-bomb guardrails) and build a compact 0-based line-start offset table.
 */
export function indexFileForPreview(
  data: Uint8Array,
  limits: Pick<EngineLimits, "maxCompressedBytes" | "maxDecompressedBytes"> = DEFAULT_LIMITS,
): IndexedTextFile {
  const rawBytes = data.byteLength;
  const wasGzipped = isGzipBytes(data);
  let decodedBytesBuf: Uint8Array;
  if (wasGzipped) {
    decodedBytesBuf = safeGunzip(data, limits);
  } else {
    if (rawBytes > limits.maxDecompressedBytes) {
      throw new Error(
        `File size (${rawBytes} bytes) exceeds preview limit (${limits.maxDecompressedBytes} bytes).`,
      );
    }
    decodedBytesBuf = data;
  }

  const text = new TextDecoder("utf-8", { fatal: false }).decode(decodedBytesBuf);
  const lineStarts = buildLineStarts(text);
  const totalLines = lineStarts.length === 0 ? 0 : lineStarts.length - 1;

  return {
    text,
    lineStarts,
    totalLines,
    rawBytes,
    decodedBytes: decodedBytesBuf.byteLength,
    wasGzipped,
  };
}

/**
 * Returns a Uint32Array of length `totalLines + 1`, where line `i` occupies
 * `text.slice(lineStarts[i], lineStarts[i + 1])` (stripped of trailing `\r?\n`).
 */
export function buildLineStarts(text: string): Uint32Array {
  const len = text.length;
  if (len === 0) return new Uint32Array(0);

  const starts: number[] = [0];
  let pos = 0;
  while (pos < len) {
    const nl = text.indexOf("\n", pos);
    if (nl === -1) {
      starts.push(len);
      break;
    }
    const next = nl + 1;
    starts.push(next);
    pos = next;
  }
  return Uint32Array.from(starts);
}

export function getLineText(indexed: IndexedTextFile, lineIdx: number): string {
  const start = indexed.lineStarts[lineIdx];
  let end = indexed.lineStarts[lineIdx + 1];
  if (end > start && indexed.text.charCodeAt(end - 1) === 10) end--; // '\n'
  if (end > start && indexed.text.charCodeAt(end - 1) === 13) end--; // '\r'
  return indexed.text.slice(start, end);
}

function isHeaderLine(indexed: IndexedTextFile, lineIdx: number): boolean {
  const start = indexed.lineStarts[lineIdx];
  const end = indexed.lineStarts[lineIdx + 1];
  return start < end && indexed.text.charCodeAt(start) === 35; // '#'
}

function filterSignature(query: FilePreviewQuery): string {
  return `${query.lineKind}\0${query.caseSensitive ? "1" : "0"}\0${query.useRegex ? "1" : "0"}\0${query.search}`;
}

/**
 * Stateful single-file preview session that caches the decoded line index and the
 * most recent search match array so paging through large files or search results is O(1).
 */
export class FilePreviewSession {
  readonly key: string;
  readonly indexed: IndexedTextFile;
  private cachedMatch: CachedMatchSet | null = null;

  constructor(key: string, data: Uint8Array, limits?: Pick<EngineLimits, "maxCompressedBytes" | "maxDecompressedBytes">) {
    this.key = key;
    this.indexed = indexFileForPreview(data, limits);
  }

  query(rawQuery: FilePreviewQuery): FilePreviewPage {
    const pageSize = Math.max(10, Math.min(1000, Math.floor(rawQuery.pageSize || 100)));
    const search = rawQuery.search ?? "";
    const isUnfiltered = search === "" && rawQuery.lineKind === "all";

    let matchedLines: number;
    let matchIndices: Uint32Array | null = null;

    if (isUnfiltered) {
      matchedLines = this.indexed.totalLines;
    } else {
      const sig = filterSignature({ ...rawQuery, search, pageSize });
      if (this.cachedMatch && this.cachedMatch.signature === sig) {
        matchIndices = this.cachedMatch.indices;
      } else {
        matchIndices = this.computeMatchingIndices(
          search,
          rawQuery.caseSensitive,
          rawQuery.useRegex,
          rawQuery.lineKind,
        );
        this.cachedMatch = { signature: sig, indices: matchIndices };
      }
      matchedLines = matchIndices.length;
    }

    const totalPages = Math.max(1, Math.ceil(matchedLines / pageSize));
    const page = Math.max(1, Math.min(totalPages, Math.floor(rawQuery.page || 1)));
    const startOffset = (page - 1) * pageSize;
    const endOffset = Math.min(matchedLines, startOffset + pageSize);

    const lines: PreviewLine[] = [];
    for (let i = startOffset; i < endOffset; i++) {
      const lineIdx = matchIndices ? matchIndices[i] : i;
      lines.push({
        lineNumber: lineIdx + 1,
        text: getLineText(this.indexed, lineIdx),
        isHeader: isHeaderLine(this.indexed, lineIdx),
      });
    }

    return {
      totalLines: this.indexed.totalLines,
      matchedLines,
      page,
      pageSize,
      totalPages,
      rawBytes: this.indexed.rawBytes,
      decodedBytes: this.indexed.decodedBytes,
      wasGzipped: this.indexed.wasGzipped,
      lines,
    };
  }

  private computeMatchingIndices(
    search: string,
    caseSensitive: boolean,
    useRegex: boolean,
    lineKind: LineKindFilter,
  ): Uint32Array {
    let regex: RegExp | null = null;
    const needle = caseSensitive ? search : search.toLowerCase();

    if (search !== "" && useRegex) {
      const base = compileSafeRegex(search);
      regex = new RegExp(base.source, caseSensitive ? "" : "i");
    }

    const matches: number[] = [];
    const total = this.indexed.totalLines;
    for (let i = 0; i < total; i++) {
      const header = isHeaderLine(this.indexed, i);
      if (lineKind === "headers" && !header) continue;
      if (lineKind === "data" && header) continue;

      if (search !== "") {
        const line = getLineText(this.indexed, i);
        if (regex) {
          if (!regex.test(line)) continue;
        } else {
          const hay = caseSensitive ? line : line.toLowerCase();
          if (!hay.includes(needle)) continue;
        }
      }
      matches.push(i);
    }

    return Uint32Array.from(matches);
  }
}
