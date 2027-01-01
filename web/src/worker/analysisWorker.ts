/**
 * Dedicated Web Worker isolating all variant parsing, filtering, multi-pool analysis,
 * Flagged Genes `.xlsx` parsing/export, and client-side XLSX/VCF export off the main thread (GVI-206).
 */

import type { AnalysisOutput } from "../engine/analysis.ts";
import {
  FilePreviewSession,
  type FilePreviewPage,
  type FilePreviewQuery,
} from "../engine/filePreview.ts";
import {
  exportFlaggedGenesXlsx,
  parseFlaggedGenesXlsx,
  type FlaggedGeneList,
} from "../engine/flaggedGenes.ts";
import { runPipeline, type PipelineRequest, type PipelineRunResult } from "../engine/pipeline.ts";
import { exportAnalysisToVcf } from "../engine/vcfExporter.ts";
import type { VcfSourceProvenance } from "../engine/vcfParser.ts";
import { exportAnalysisToXlsx } from "../engine/xlsxExporter.ts";
import { APP_VERSION } from "../utils/citation.ts";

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
  | { type: "export_flagged_xlsx"; requestId: number; lists: readonly FlaggedGeneList[] }
  | {
      type: "preview_file";
      requestId: number;
      fileKey: string;
      data?: Uint8Array;
      query: FilePreviewQuery;
    }
  | { type: "close_preview"; requestId: number };

export type WorkerResponse =
  | { type: "progress"; requestId: number; pct: number; stage: string }
  | { type: "run_result"; requestId: number; result: PipelineRunResult }
  | { type: "flagged_lists_result"; requestId: number; lists: FlaggedGeneList[] }
  | { type: "export_result"; requestId: number; bytes: Uint8Array }
  | { type: "preview_result"; requestId: number; page: FilePreviewPage }
  | { type: "preview_closed"; requestId: number }
  | { type: "error"; requestId: number; message: string };

let activePreviewSession: FilePreviewSession | null = null;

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
        version: APP_VERSION,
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
    } else if (msg.type === "preview_file") {
      if (!activePreviewSession || activePreviewSession.key !== msg.fileKey) {
        if (!msg.data) {
          throw new Error("File preview session expired; please reopen the file.");
        }
        activePreviewSession = new FilePreviewSession(msg.fileKey, msg.data);
      }
      const page = activePreviewSession.query(msg.query);
      const response: WorkerResponse = { type: "preview_result", requestId: msg.requestId, page };
      self.postMessage(response);
    } else if (msg.type === "close_preview") {
      activePreviewSession = null;
      const response: WorkerResponse = { type: "preview_closed", requestId: msg.requestId };
      self.postMessage(response);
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
