/**
 * Typed main-thread client for the analysis Web Worker with instant cancellation (`terminate()`).
 */

import type { AnalysisOutput } from "../engine/analysis.ts";
import type { FilePreviewPage, FilePreviewQuery } from "../engine/filePreview.ts";
import type { FlaggedGeneList } from "../engine/flaggedGenes.ts";
import type { PipelineRequest, PipelineRunResult } from "../engine/pipeline.ts";
import type { VcfSourceProvenance } from "../engine/vcfParser.ts";
import type { WorkerRequest, WorkerResponse } from "./analysisWorker.ts";

export class CancelledError extends Error {
  constructor() {
    super("Analysis cancelled by user.");
    this.name = "CancelledError";
  }
}

export class AnalysisWorkerClient {
  private worker: Worker | null = null;
  private nextId = 1;
  private pending = new Map<
    number,
    {
      resolve: (val: unknown) => void;
      reject: (err: Error) => void;
      onProgress?: (pct: number, stage: string) => void;
    }
  >();

  private ensureWorker(): Worker {
    if (!this.worker) {
      this.worker = new Worker(new URL("./analysisWorker.ts", import.meta.url), {
        type: "module",
      });
      this.worker.onmessage = (event: MessageEvent<WorkerResponse>) => {
        const msg = event.data;
        const entry = this.pending.get(msg.requestId);
        if (!entry) return;
        if (msg.type === "progress") {
          entry.onProgress?.(msg.pct, msg.stage);
        } else if (msg.type === "run_result") {
          this.pending.delete(msg.requestId);
          entry.resolve(msg.result);
        } else if (msg.type === "flagged_lists_result") {
          this.pending.delete(msg.requestId);
          entry.resolve(msg.lists);
        } else if (msg.type === "export_result") {
          this.pending.delete(msg.requestId);
          entry.resolve(msg.bytes);
        } else if (msg.type === "preview_result") {
          this.pending.delete(msg.requestId);
          entry.resolve(msg.page);
        } else if (msg.type === "preview_closed") {
          this.pending.delete(msg.requestId);
          entry.resolve(undefined);
        } else if (msg.type === "error") {
          this.pending.delete(msg.requestId);
          entry.reject(new Error(msg.message));
        }
      };
      this.worker.onerror = (event) => {
        const err = new Error(event.message || "Worker encountered an unexpected error.");
        this.failAll(err);
      };
      this.worker.onmessageerror = () => {
        this.failAll(new Error("Worker message deserialization failed."));
      };
    }
    return this.worker;
  }

  private failAll(err: Error): void {
    for (const entry of this.pending.values()) entry.reject(err);
    this.pending.clear();
    this.worker?.terminate();
    this.worker = null;
  }

  private send<T>(
    req: WorkerRequest,
    onProgress?: (pct: number, stage: string) => void,
  ): Promise<T> {
    const worker = this.ensureWorker();
    return new Promise<T>((resolve, reject) => {
      this.pending.set(req.requestId, {
        resolve: resolve as (val: unknown) => void,
        reject,
        onProgress,
      });
      try {
        worker.postMessage(req);
      } catch (err) {
        this.pending.delete(req.requestId);
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  run(
    payload: PipelineRequest,
    onProgress?: (pct: number, stage: string) => void,
  ): Promise<PipelineRunResult> {
    const requestId = this.nextId++;
    return this.send<PipelineRunResult>({ type: "run", requestId, payload }, onProgress);
  }

  exportXlsx(analysis: AnalysisOutput): Promise<Uint8Array> {
    const requestId = this.nextId++;
    return this.send<Uint8Array>({ type: "export_xlsx", requestId, analysis });
  }

  exportVcf(
    analysis: AnalysisOutput,
    provenance: readonly VcfSourceProvenance[],
    filterNames: readonly string[],
    gzip: boolean,
  ): Promise<Uint8Array> {
    const requestId = this.nextId++;
    return this.send<Uint8Array>({
      type: "export_vcf",
      requestId,
      analysis,
      provenance,
      filterNames,
      gzip,
    });
  }

  parseFlaggedGenesXlsx(bytes: Uint8Array): Promise<FlaggedGeneList[]> {
    const requestId = this.nextId++;
    return this.send<FlaggedGeneList[]>({ type: "parse_flagged_xlsx", requestId, bytes });
  }

  exportFlaggedGenesXlsx(lists: readonly FlaggedGeneList[]): Promise<Uint8Array> {
    const requestId = this.nextId++;
    return this.send<Uint8Array>({ type: "export_flagged_xlsx", requestId, lists });
  }

  queryFilePreview(
    fileKey: string,
    query: FilePreviewQuery,
    data?: Uint8Array,
  ): Promise<FilePreviewPage> {
    const requestId = this.nextId++;
    return this.send<FilePreviewPage>({ type: "preview_file", requestId, fileKey, data, query });
  }

  closeFilePreview(): Promise<void> {
    if (!this.worker) return Promise.resolve();
    const requestId = this.nextId++;
    return this.send<void>({ type: "close_preview", requestId });
  }

  cancelAll(): void {
    if (this.worker) {
      this.worker.terminate();
      this.worker = null;
    }
    for (const entry of this.pending.values()) {
      entry.reject(new CancelledError());
    }
    this.pending.clear();
  }
}
