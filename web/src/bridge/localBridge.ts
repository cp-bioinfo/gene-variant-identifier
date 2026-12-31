/**
 * Strictly localhost-only client for the optional `gvi-serve` Python/pysam bridge (GVI-107).
 *
 * Security invariant: `extractLocalBridgeToken` returns `null` for every non-loopback
 * hostname so this module remains completely dormant on any public static deployment
 * (where CSP `connect-src 'none'` forbids all network calls).
 */

import type { AnalysisOutput, DataTable } from "../engine/analysis.ts";
import type { RuleSpec } from "../engine/filterTree.ts";
import type { PipelineRunResult } from "../engine/pipeline.ts";

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost"]);

export function extractLocalBridgeToken(hostname: string, hash: string): string | null {
  if (!LOOPBACK_HOSTS.has(hostname.toLowerCase())) {
    return null;
  }
  const clean = hash.startsWith("#") ? hash.slice(1) : hash;
  if (!clean) return null;
  const params = new URLSearchParams(clean);
  const token = params.get("token")?.trim() ?? "";
  return token.length >= 16 ? token : null;
}

export interface LocalBridgeHealth {
  readonly status: string;
  readonly version: string;
  readonly workspace_root: string;
}

export interface LocalBridgeAnalyzeResponse {
  readonly output_file: string;
  readonly output_relpath: string;
  readonly pools: readonly string[];
  readonly sheets: Readonly<Record<string, number>>;
  readonly applied_filters: readonly string[];
  readonly vcf_provenance_files: readonly string[];
  readonly elapsed_ms: number;
  readonly preview?: {
    readonly sheetOrder: readonly string[];
    readonly sheets: Readonly<Record<string, DataTable>>;
    readonly truncatedSheets: readonly string[];
    readonly previewLimit: number;
  };
}

export class LocalBridgeClient {
  private readonly token: string;

  constructor(token: string) {
    this.token = token;
  }

  private authHeaders(extra?: Record<string, string>): Record<string, string> {
    return {
      Authorization: `Bearer ${this.token}`,
      ...extra,
    };
  }

  async health(): Promise<LocalBridgeHealth> {
    const resp = await fetch("/api/health", { headers: this.authHeaders() });
    if (!resp.ok) throw new Error(`Local bridge health check failed (${resp.status}).`);
    return (await resp.json()) as LocalBridgeHealth;
  }

  async listWorkspaces(): Promise<{ workspace_root: string; directories: string[] }> {
    const resp = await fetch("/api/workspaces", { headers: this.authHeaders() });
    if (!resp.ok) throw new Error(`Failed to list workspace directories (${resp.status}).`);
    return (await resp.json()) as { workspace_root: string; directories: string[] };
  }

  async analyze(params: {
    poolRoot: string;
    filters: readonly RuleSpec[];
    selectColumns: readonly string[];
    flaggedGeneDetails: boolean;
    geneIdPattern: string;
    homValue: string;
    format: "xlsx" | "vcf" | "vcf.gz" | "bcf";
  }): Promise<{
    runResult: PipelineRunResult;
    outputFile: string;
    outputRelpath: string;
    truncatedSheets: readonly string[];
  }> {
    const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-");
    const outputName = `gvi-local-${stamp}.${params.format}`;

    const resp = await fetch("/api/analyze", {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({
        pool_root: params.poolRoot,
        filters: params.filters.length > 0 ? params.filters : undefined,
        columns: params.selectColumns.length > 0 ? params.selectColumns : undefined,
        flagged_gene_details: params.flaggedGeneDetails,
        gene_id_pattern: params.geneIdPattern,
        hom_value: params.homValue,
        format: params.format,
        output: outputName,
        include_preview: true,
        preview_limit: 5000,
      }),
    });
    const payload = (await resp.json()) as LocalBridgeAnalyzeResponse & { error?: string };
    if (!resp.ok) {
      throw new Error(payload.error || `Local Python analysis failed (${resp.status}).`);
    }

    const preview = payload.preview ?? {
      sheetOrder: Object.keys(payload.sheets),
      sheets: {},
      truncatedSheets: [],
      previewLimit: 5000,
    };
    const firstSheet = preview.sheets[preview.sheetOrder[0] ?? ""];
    const analysis: AnalysisOutput = {
      sheetOrder: preview.sheetOrder,
      sheets: preview.sheets,
      enriched: firstSheet ?? { columns: [], rows: [] },
    };

    const totalSurviving = payload.pools.reduce((sum, p) => sum + (payload.sheets[p] ?? 0), 0);
    const runResult: PipelineRunResult = {
      poolDirs: payload.pools,
      loadedColumns: firstSheet?.columns ?? [],
      loadedRows: firstSheet?.rows ?? [],
      analysis,
      vcfProvenance: payload.vcf_provenance_files.map((p) => ({
        pool: "local",
        filename: p.split(/[\\/]/).pop() ?? p,
        headerLines: [],
        contigs: [],
        infoIds: [],
        formatIds: [],
        filterIds: [],
        samples: [],
        records: [],
      })),
      aggregatedAudits: [],
      appliedFilterNames: payload.applied_filters,
      totalInputRows: totalSurviving,
      skippedFiles: [],
      elapsedMs: payload.elapsed_ms,
    };

    return {
      runResult,
      outputFile: payload.output_file,
      outputRelpath: payload.output_relpath,
      truncatedSheets: preview.truncatedSheets,
    };
  }

  async downloadArtifact(relpath: string): Promise<Uint8Array> {
    const resp = await fetch(`/api/download?file=${encodeURIComponent(relpath)}`, {
      headers: this.authHeaders(),
    });
    if (!resp.ok) throw new Error(`Failed to download artifact (${resp.status}).`);
    return new Uint8Array(await resp.arrayBuffer());
  }
}

/**
 * Inspect `window.location` once on mount; if launched by `gvi-serve` on localhost
 * with a `#token=...` fragment, strip the fragment from browser history and return
 * a verified `LocalBridgeClient`.
 */
export async function detectLocalBridge(): Promise<{
  client: LocalBridgeClient;
  health: LocalBridgeHealth;
  directories: string[];
} | null> {
  if (typeof window === "undefined") return null;
  const token = extractLocalBridgeToken(window.location.hostname, window.location.hash);
  if (!token) return null;

  // Scrub token from address bar & browser history immediately
  window.history.replaceState(null, "", window.location.pathname + window.location.search);

  const client = new LocalBridgeClient(token);
  try {
    const [health, ws] = await Promise.all([client.health(), client.listWorkspaces()]);
    return { client, health, directories: ws.directories };
  } catch {
    return null;
  }
}
