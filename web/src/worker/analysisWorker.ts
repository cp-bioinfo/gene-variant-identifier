/**
 * Dedicated Web Worker isolating all variant parsing, filtering, multi-pool analysis,
 * Flagged Genes `.xlsx` parsing/export, and client-side XLSX/VCF export off the main thread (GVI-206).
 */

import type { AnalysisOutput } from "../engine/analysis.ts";
import {
  exportFlaggedGenesXlsx,
  parseFlaggedGenesXlsx,
  type FlaggedGeneList,
} from "../engine/flaggedGenes.ts";
import { runPipeline, type PipelineRequest, type PipelineRunResult } from "../engine/pipeline.ts";
import { exportAnalysisToVcf } from "../engine/vcfExporter.ts";
import type { VcfSourceProvenance } from "../engine/vcfParser.ts";
import { exportAnalysisToXlsx } from "../engine/xlsxExporter.ts";

export type WorkerRequest =
  | { type: "run"; requestId: number; payload: PipelineRequest }
  | { type: "export_xlsx"; requestId: number; analysis: AnalysisOutput }
  | {
      type: "export_vcf";
      requestId: number;
      analysis: AnalysisOutput;
      provenance: readonly VcfSourceProvenance[];
      filterNames: readonly string[];
      gzip: boolean;
    }
  | { type: "parse_flagged_xlsx"; requestId: number; bytes: Uint8Array }
  | { type: "export_flagged_xlsx"; requestId: number; lists: readonly FlaggedGeneList[] };

export type WorkerResponse =
  | { type: "progress"; requestId: number; pct: number; stage: string }
  | { type: "run_result"; requestId: number; result: PipelineRunResult }
  | { type: "flagged_lists_result"; requestId: number; lists: FlaggedGeneList[] }
  | { type: "export_result"; requestId: number; bytes: Uint8Array }
  | { type: "error"; requestId: number; message: string };

self.onmessage = async (event: MessageEvent<WorkerRequest>) => {
  const msg = event.data;
  try {
    if (msg.type === "run") {
      const result = runPipeline(msg.payload, (pct, stage) => {
        const update: WorkerResponse = { type: "progress", requestId: msg.requestId, pct, stage };
        self.postMessage(update);
      });
      const response: WorkerResponse = { type: "run_result", requestId: msg.requestId, result };
      self.postMessage(response);
    } else if (msg.type === "export_xlsx") {
      const bytes = await exportAnalysisToXlsx(msg.analysis);
      const response: WorkerResponse = { type: "export_result", requestId: msg.requestId, bytes };
      self.postMessage(response, [bytes.buffer]);
    } else if (msg.type === "export_vcf") {
      const bytes = exportAnalysisToVcf(msg.analysis, msg.provenance, {
        version: "0.2.0",
        filterNames: msg.filterNames,
        gzip: msg.gzip,
      });
      const response: WorkerResponse = { type: "export_result", requestId: msg.requestId, bytes };
      self.postMessage(response, [bytes.buffer]);
    } else if (msg.type === "parse_flagged_xlsx") {
      const lists = await parseFlaggedGenesXlsx(msg.bytes);
      const response: WorkerResponse = {
        type: "flagged_lists_result",
        requestId: msg.requestId,
        lists,
      };
      self.postMessage(response);
    } else if (msg.type === "export_flagged_xlsx") {
      const bytes = await exportFlaggedGenesXlsx(msg.lists);
      const response: WorkerResponse = { type: "export_result", requestId: msg.requestId, bytes };
      self.postMessage(response, [bytes.buffer]);
    }
  } catch (err) {
    const response: WorkerResponse = {
      type: "error",
      requestId: msg.requestId,
      message: err instanceof Error ? err.message : String(err),
    };
    self.postMessage(response);
  }
};
