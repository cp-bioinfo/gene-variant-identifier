/**
 * Client-side security and resource guardrails (GVI-201 / GVI-206):
 * chunked zip-bomb caps (gzip/BGZF and .xlsx ZIP), YAML alias caps,
 * row caps, multi-allelic expansion caps, structural ReDoS guards,
 * and spreadsheet formula-injection neutralization.
 */

import { Gunzip, Unzip, UnzipInflate, UnzipPassThrough } from "fflate";

export interface EngineLimits {
  readonly maxCompressedBytes: number;
  readonly maxDecompressedBytes: number;
  readonly maxTotalRows: number;
  readonly maxRecordExpansion: number;
  readonly maxRegexLength: number;
  readonly maxYamlBytes: number;
  readonly maxYamlAliases: number;
}

export const DEFAULT_LIMITS: EngineLimits = {
  maxCompressedBytes: 100 * 1024 * 1024, // 100 MiB per file
  maxDecompressedBytes: 250 * 1024 * 1024, // 250 MiB decompressed cap (zip-bomb protection)
  maxTotalRows: 500_000,
  maxRecordExpansion: 10_000,
  maxRegexLength: 256,
  maxYamlBytes: 512 * 1024, // 512 KiB filter/config YAML cap
  maxYamlAliases: 32, // blocks YAML alias-expansion ("billion laughs") DoS
};

export class GuardrailError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "GuardrailError";
  }
}

/**
 * Parse a quantifier immediately at `pattern[idx]`.
 * Returns `{ repeating, nextIdx }` or `null` if no quantifier starts at `idx`.
 * Optional `?` and `{0,1}` / `{1}` are non-repeating; `*`, `+`, `{m,}` and `{m,n}` (n > 1) are repeating.
 */
function readQuantifier(pattern: string, idx: number): { repeating: boolean; nextIdx: number } | null {
  const ch = pattern[idx];
  if (ch === "*" || ch === "+") {
    const nextIdx = pattern[idx + 1] === "?" || pattern[idx + 1] === "+" ? idx + 2 : idx + 1;
    return { repeating: true, nextIdx };
  }
  if (ch === "?") {
    const nextIdx = pattern[idx + 1] === "?" || pattern[idx + 1] === "+" ? idx + 2 : idx + 1;
    return { repeating: false, nextIdx };
  }
  if (ch === "{") {
    const m = /^\{(\d+)(?:,(\d*))?\}/.exec(pattern.slice(idx));
    if (m) {
      const min = Number(m[1]);
      const hasComma = m[0].includes(",");
      const maxStr = m[2];
      const repeating = hasComma ? (maxStr === "" ? true : Number(maxStr) > 1) : min > 1;
      let nextIdx = idx + m[0].length;
      if (pattern[nextIdx] === "?" || pattern[nextIdx] === "+") nextIdx++;
      return { repeating, nextIdx };
    }
  }
  return null;
}

/**
 * Structural ReDoS analyzer: rejects nested repeating quantifiers across arbitrary
 * group depths (`((a+))+`, `(a{1,10})+`, `((?:a+))+`), alternation inside any
 * repeating group (`(a|aa)+`, `(a|a)*`), and multiple unbounded wildcards (`.*.*`).
 * Allows benign optional groups such as `(?:\.[0-9]+)?`.
 */
function assertSafeRegexStructure(pattern: string): void {
  interface GroupFrame {
    hasRepeating: boolean;
    hasAlternation: boolean;
  }

  const stack: GroupFrame[] = [{ hasRepeating: false, hasAlternation: false }];
  let inCharClass = false;
  let wildcardCount = 0;

  let i = 0;
  while (i < pattern.length) {
    const ch = pattern[i];
    if (ch === "\\") {
      i += 2;
      continue;
    }
    if (inCharClass) {
      if (ch === "]") inCharClass = false;
      i++;
      continue;
    }
    if (ch === "[") {
      inCharClass = true;
      i++;
      continue;
    }
    if (ch === "(") {
      stack.push({ hasRepeating: false, hasAlternation: false });
      i++;
      if (pattern[i] === "?") {
        // Skip group modifiers like (?:, (?=, (?!, (?<=, (?<!, (?<name>
        i++;
        if (pattern[i] === "<" && pattern[i + 1] !== "=" && pattern[i + 1] !== "!") {
          const closeAngle = pattern.indexOf(">", i + 1);
          if (closeAngle > i) i = closeAngle + 1;
        } else if (pattern[i] === ":" || pattern[i] === "=" || pattern[i] === "!") {
          i++;
        } else if (pattern[i] === "<" && (pattern[i + 1] === "=" || pattern[i + 1] === "!")) {
          i += 2;
        }
      }
      continue;
    }
    if (ch === ")") {
      if (stack.length > 1) {
        const closed = stack.pop()!;
        const parent = stack[stack.length - 1];
        const quant = readQuantifier(pattern, i + 1);
        if (quant) {
          if (quant.repeating) {
            if (closed.hasRepeating) {
              throw new GuardrailError(
                `Regex pattern rejected due to nested repeating quantifier risk: ${pattern}`,
              );
            }
            if (closed.hasAlternation) {
              throw new GuardrailError(
                `Regex pattern rejected due to alternation inside repeating group: ${pattern}`,
              );
            }
            parent.hasRepeating = true;
          } else if (closed.hasRepeating) {
            parent.hasRepeating = true;
          }
          i = quant.nextIdx;
          continue;
        }
        if (closed.hasRepeating) parent.hasRepeating = true;
      }
      i++;
      continue;
    }
    if (ch === "|") {
      stack[stack.length - 1].hasAlternation = true;
      i++;
      continue;
    }
    if (ch === ".") {
      const quant = readQuantifier(pattern, i + 1);
      if (quant && quant.repeating) {
        wildcardCount++;
        if (wildcardCount > 1) {
          throw new GuardrailError(
            `Regex pattern rejected due to multiple overlapping wildcards: ${pattern}`,
          );
        }
        stack[stack.length - 1].hasRepeating = true;
        i = quant.nextIdx;
        continue;
      }
    }
    const quant = readQuantifier(pattern, i);
    if (quant) {
      if (quant.repeating) {
        stack[stack.length - 1].hasRepeating = true;
      }
      i = quant.nextIdx;
      continue;
    }
    i++;
  }
}

export function compileSafeRegex(
  pattern: string,
  options: { anchored?: boolean; fullmatch?: boolean; maxLength?: number } = {},
): RegExp {
  const maxLen = options.maxLength ?? DEFAULT_LIMITS.maxRegexLength;
  if (pattern.length > maxLen) {
    throw new GuardrailError(
      `Regex pattern length (${pattern.length}) exceeds maximum allowed (${maxLen} characters).`,
    );
  }
  assertSafeRegexStructure(pattern);
  const source = options.fullmatch
    ? `^(?:${pattern})$`
    : options.anchored
      ? `^(?:${pattern})`
      : pattern;
  try {
    return new RegExp(source);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw new Error(`Invalid regular expression: ${msg}`);
  }
}

/**
 * Guard against YAML alias-expansion ("billion laughs") DoS before invoking `yaml.load`.
 */
export function assertSafeYamlText(
  text: string,
  limits: Pick<EngineLimits, "maxYamlBytes" | "maxYamlAliases"> = DEFAULT_LIMITS,
): void {
  const byteLen = new TextEncoder().encode(text).byteLength;
  if (byteLen > limits.maxYamlBytes) {
    throw new GuardrailError(
      `YAML input (${byteLen} bytes) exceeds maximum allowed (${limits.maxYamlBytes} bytes).`,
    );
  }
  // Count YAML anchor (&name) and alias (*name) tokens; legitimate GVI filter configs use 0..a few.
  const aliasMatches = text.match(/(?:^|[\s,[\]{}:])[*&][A-Za-z0-9_-]+/gm);
  if (aliasMatches && aliasMatches.length > limits.maxYamlAliases) {
    throw new GuardrailError(
      `YAML input contains ${aliasMatches.length} anchor/alias tokens (max ${limits.maxYamlAliases}); possible alias-expansion attack.`,
    );
  }
}

// Feed DEFLATE streams in 4 KiB slices: RFC 1951 max compression ratio is 1032:1,
// so each slice can expand by at most ~4 MiB before the cap check aborts immediately.
const INFLATE_SLICE_BYTES = 4096;

/**
 * Decompress a gzip or multi-member BGZF stream (`.vcf.gz`) in bounded 4 KiB slices
 * while enforcing a strict output byte cap to neutralize zip bombs before memory exhaustion.
 */
export function safeGunzip(
  compressed: Uint8Array,
  limits: Pick<EngineLimits, "maxCompressedBytes" | "maxDecompressedBytes"> = DEFAULT_LIMITS,
): Uint8Array {
  if (compressed.byteLength > limits.maxCompressedBytes) {
    throw new GuardrailError(
      `Compressed input (${compressed.byteLength} bytes) exceeds limit (${limits.maxCompressedBytes} bytes).`,
    );
  }

  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  let offset = 0;
  while (offset < compressed.byteLength) {
    if (
      offset + 2 <= compressed.byteLength &&
      compressed[offset] === 0x1f &&
      compressed[offset + 1] === 0x8b
    ) {
      const memberEnd = detectBgzfBlockEnd(compressed, offset);
      const sliceEnd = memberEnd !== null ? memberEnd : compressed.byteLength;

      const gunzip = new Gunzip((chunk) => {
        totalBytes += chunk.byteLength;
        if (totalBytes > limits.maxDecompressedBytes) {
          throw new GuardrailError(
            `Decompressed payload exceeds limit (${limits.maxDecompressedBytes} bytes); possible zip bomb.`,
          );
        }
        chunks.push(chunk);
      });

      for (let pos = offset; pos < sliceEnd; pos += INFLATE_SLICE_BYTES) {
        const end = Math.min(pos + INFLATE_SLICE_BYTES, sliceEnd);
        gunzip.push(compressed.subarray(pos, end), end >= sliceEnd);
      }

      if (memberEnd !== null) {
        offset = memberEnd;
      } else {
        break;
      }
    } else {
      break;
    }
  }

  const out = new Uint8Array(totalBytes);
  let pos = 0;
  for (const chunk of chunks) {
    out.set(chunk, pos);
    pos += chunk.byteLength;
  }
  return out;
}

/**
 * Stream-verify a ZIP archive (e.g. `.xlsx` workbook) in bounded 4 KiB chunks before
 * passing it to ExcelJS, stopping zip bombs (including header-lying archives) immediately.
 */
export function assertSafeZipArchive(
  bytes: Uint8Array,
  limits: Pick<EngineLimits, "maxCompressedBytes" | "maxDecompressedBytes"> = DEFAULT_LIMITS,
  maxEntries = 500,
): void {
  if (bytes.byteLength > limits.maxCompressedBytes) {
    throw new GuardrailError(
      `Archive size (${bytes.byteLength} bytes) exceeds limit (${limits.maxCompressedBytes} bytes).`,
    );
  }
  let entryCount = 0;
  let totalInflated = 0;

  const unzip = new Unzip((file) => {
    entryCount++;
    if (entryCount > maxEntries) {
      throw new GuardrailError(
        `Archive contains more than ${maxEntries} entries; rejected as unsafe.`,
      );
    }
    if (file.originalSize !== undefined && file.originalSize > limits.maxDecompressedBytes) {
      throw new GuardrailError(
        `Archive entry '${file.name}' claims ${file.originalSize} bytes, exceeding limit (${limits.maxDecompressedBytes} bytes).`,
      );
    }
    file.ondata = (err, data) => {
      if (err) throw err;
      totalInflated += data.byteLength;
      if (totalInflated > limits.maxDecompressedBytes) {
        throw new GuardrailError(
          `Decompressed archive exceeds limit (${limits.maxDecompressedBytes} bytes); possible zip bomb.`,
        );
      }
    };
    file.start();
  });
  unzip.register(UnzipInflate);
  unzip.register(UnzipPassThrough);

  for (let pos = 0; pos < bytes.byteLength; pos += INFLATE_SLICE_BYTES) {
    const end = Math.min(pos + INFLATE_SLICE_BYTES, bytes.byteLength);
    unzip.push(bytes.subarray(pos, end), end >= bytes.byteLength);
  }
}

/**
 * Inspect a gzip member header at `offset` for the BGZF `BC` subfield (RFC 1952 + SAMv1).
 * Returns the exclusive byte end of this BGZF block, or `null` if standard non-BGZF gzip.
 */
function detectBgzfBlockEnd(data: Uint8Array, offset: number): number | null {
  if (offset + 18 > data.byteLength) return null;
  const flg = data[offset + 3];
  const hasFextra = (flg & 0x04) !== 0;
  if (!hasFextra) return null;

  const xlen = data[offset + 10] | (data[offset + 11] << 8);
  let pos = offset + 12;
  const extraEnd = pos + xlen;
  if (extraEnd > data.byteLength) return null;

  while (pos + 4 <= extraEnd) {
    const si1 = data[pos];
    const si2 = data[pos + 1];
    const slen = data[pos + 2] | (data[pos + 3] << 8);
    if (si1 === 66 && si2 === 67 && slen === 2 && pos + 6 <= extraEnd) {
      const bsize = data[pos + 4] | (data[pos + 5] << 8);
      const blockEnd = offset + bsize + 1;
      if (blockEnd > offset && blockEnd <= data.byteLength) {
        return blockEnd;
      }
      return null;
    }
    pos += 4 + slen;
  }
  return null;
}

export function isGzipBytes(data: Uint8Array): boolean {
  return data.byteLength >= 2 && data[0] === 0x1f && data[1] === 0x8b;
}

const FORMULA_TRIGGER_RE = /^[\s\t\r\n]*[=+\-@]|^[\t\r\n]/;

/**
 * Neutralize spreadsheet formula injection for CSV/TSV, XLSX headers, and untrusted text cells.
 */
export function neutralizeFormulaCell(value: string): string {
  return FORMULA_TRIGGER_RE.test(value) ? `'${value}` : value;
}

/**
 * Strict integer parser matching Python int64 parsing without truncating trailing garbage (e.g. "12abc").
 */
export function parseStrictInt(raw: string, fallback: number): number {
  const trimmed = raw.trim();
  if (!/^[+-]?\d+$/.test(trimmed)) return fallback;
  const n = Number(trimmed);
  return Number.isSafeInteger(n) ? n : fallback;
}

/**
 * Strict finite float parser matching Python float64 parsing without truncating trailing garbage.
 */
export function parseStrictFloat(raw: string, fallback: number): number {
  const trimmed = raw.trim();
  if (!trimmed) return fallback;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : fallback;
}

/**
 * Iterate over lines in a large text string without allocating an intermediate
 * `text.split(/\r?\n/)` array of hundreds of thousands of substrings.
 * Return `false` from `onLine` to stop early; returns the character offset of the next line.
 */
export function forEachLine(
  text: string,
  onLine: (line: string, nextOffset: number) => boolean | void,
  startOffset = 0,
): number {
  const len = text.length;
  let pos = startOffset;
  while (pos < len) {
    let nl = text.indexOf("\n", pos);
    let nextPos: number;
    let lineEnd: number;
    if (nl === -1) {
      lineEnd = len;
      nextPos = len;
    } else {
      lineEnd = nl > pos && text.charCodeAt(nl - 1) === 13 ? nl - 1 : nl;
      nextPos = nl + 1;
    }
    const line = text.slice(pos, lineEnd);
    const keepGoing = onLine(line, nextPos);
    pos = nextPos;
    if (keepGoing === false) return pos;
  }
  return pos;
}
