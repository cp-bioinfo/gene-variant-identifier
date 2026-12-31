/**
 * Client-side security and resource guardrails (GVI-201 / GVI-206):
 * zip-bomb caps, row caps, multi-allelic expansion caps, and ReDoS regex guards.
 */

import { Gunzip } from "fflate";

export interface EngineLimits {
  readonly maxCompressedBytes: number;
  readonly maxDecompressedBytes: number;
  readonly maxTotalRows: number;
  readonly maxRecordExpansion: number;
  readonly maxRegexLength: number;
}

export const DEFAULT_LIMITS: EngineLimits = {
  maxCompressedBytes: 100 * 1024 * 1024, // 100 MiB per file
  maxDecompressedBytes: 250 * 1024 * 1024, // 250 MiB decompressed cap (zip-bomb protection)
  maxTotalRows: 500_000,
  maxRecordExpansion: 10_000,
  maxRegexLength: 256,
};

export class GuardrailError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "GuardrailError";
  }
}

/**
 * Detect common catastrophic-backtracking ReDoS patterns (nested quantifiers)
 * and enforce length bounds before compiling user-supplied regular expressions.
 */
const NESTED_QUANTIFIER_RE = /(\([^()]*[+*][^()]*\)|\[[^\]]+\][+*])\s*(?:[+*]|\{\d*,\d*\})/;
const OVERLAPPING_WILDCARD_RE = /(\.\*|\.\+).*(\.\*|\.\+)/;

export function compileSafeRegex(
  pattern: string,
  options: { anchored?: boolean; maxLength?: number } = {},
): RegExp {
  const maxLen = options.maxLength ?? DEFAULT_LIMITS.maxRegexLength;
  if (pattern.length > maxLen) {
    throw new GuardrailError(
      `Regex pattern length (${pattern.length}) exceeds maximum allowed (${maxLen} characters).`,
    );
  }
  if (NESTED_QUANTIFIER_RE.test(pattern)) {
    throw new GuardrailError(
      `Regex pattern rejected due to nested quantifier backtracking risk: ${pattern}`,
    );
  }
  if (OVERLAPPING_WILDCARD_RE.test(pattern) && pattern.length > 64) {
    throw new GuardrailError(
      `Regex pattern rejected due to multiple overlapping wildcards: ${pattern}`,
    );
  }
  const source = options.anchored ? `^(?:${pattern})` : pattern;
  try {
    return new RegExp(source);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw new Error(`Invalid regular expression: ${msg}`);
  }
}

/**
 * Decompress a gzip or multi-member BGZF stream (`.vcf.gz`) while enforcing a strict
 * output byte cap to neutralize zip bombs before memory exhaustion.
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
  let failure: Error | null = null;

  // BGZF files consist of concatenated gzip members. Process sequentially so
  // every member is inflated and bounded by maxDecompressedBytes.
  let offset = 0;
  while (offset < compressed.byteLength) {
    // Check gzip magic header 0x1f 0x8b
    if (
      offset + 2 <= compressed.byteLength &&
      compressed[offset] === 0x1f &&
      compressed[offset + 1] === 0x8b
    ) {
      // Parse BGZF extra subfield (BC) if present to slice exact member boundaries cleanly,
      // otherwise let fflate inflate from `offset`.
      const memberEnd = detectBgzfBlockEnd(compressed, offset);
      const slice =
        memberEnd !== null ? compressed.subarray(offset, memberEnd) : compressed.subarray(offset);

      const gunzip = new Gunzip((chunk) => {
        totalBytes += chunk.byteLength;
        if (totalBytes > limits.maxDecompressedBytes) {
          failure = new GuardrailError(
            `Decompressed payload exceeds limit (${limits.maxDecompressedBytes} bytes); possible zip bomb.`,
          );
          return;
        }
        chunks.push(chunk);
      });

      gunzip.push(slice, true);
      if (failure) throw failure;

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
      // BSIZE = total block size minus 1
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

const FORMULA_TRIGGER_RE = /^[=+\-@\t\r]/;

/**
 * Neutralize spreadsheet formula injection for CSV/TSV and untrusted text cells.
 */
export function neutralizeFormulaCell(value: string): string {
  return FORMULA_TRIGGER_RE.test(value) ? `'${value}` : value;
}
