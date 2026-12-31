/**
 * Local-only workspace persistence via Origin Private File System (OPFS) with
 * `navigator.storage.persist()` protection against Safari's 7-day eviction heuristic,
 * falling back cleanly to `localStorage` in restricted browser contexts.
 * Restored payloads are runtime-validated with Zod so corrupted state cannot crash startup.
 */

import { z } from "zod";
import { BooleanFilterTree, type RuleSpec } from "../engine/filterTree.ts";
import type { FlaggedGeneList } from "../engine/flaggedGenes.ts";

export interface SavedWorkspace {
  readonly version: 1;
  readonly savedAt: string;
  readonly filterRules: readonly RuleSpec[];
  readonly selectColumns: readonly string[];
  readonly flaggedGeneLists: readonly FlaggedGeneList[];
  readonly flaggedGeneDetails: boolean;
  readonly geneIdPattern: string;
  readonly homValue: string;
}

const SavedWorkspaceSchema = z.object({
  version: z.literal(1),
  savedAt: z.string(),
  filterRules: z.array(z.unknown()),
  selectColumns: z.array(z.string()),
  flaggedGeneLists: z.array(
    z.object({
      name: z.string(),
      rawEntries: z.array(z.string()),
    }),
  ),
  flaggedGeneDetails: z.boolean(),
  geneIdPattern: z.string(),
  homValue: z.string(),
});

function parseSavedWorkspace(raw: string): SavedWorkspace | null {
  try {
    const parsed = SavedWorkspaceSchema.safeParse(JSON.parse(raw));
    if (!parsed.success) return null;
    // Validate filter rules through BooleanFilterTree so malformed rules never restore
    const tree = new BooleanFilterTree(parsed.data.filterRules);
    return {
      version: 1,
      savedAt: parsed.data.savedAt,
      filterRules: tree.rules.map((r) => r.spec),
      selectColumns: parsed.data.selectColumns,
      flaggedGeneLists: parsed.data.flaggedGeneLists,
      flaggedGeneDetails: parsed.data.flaggedGeneDetails,
      geneIdPattern: parsed.data.geneIdPattern,
      homValue: parsed.data.homValue,
    };
  } catch {
    return null;
  }
}

const OPFS_FILE = "gvi-workspace-v1.json";
const LS_KEY = "gvi_workspace_v1";

export async function requestPersistentStorage(): Promise<boolean> {
  try {
    if (navigator.storage && typeof navigator.storage.persist === "function") {
      return await navigator.storage.persist();
    }
  } catch {
    // Private browsing or unsupported browser
  }
  return false;
}

export async function saveWorkspace(workspace: SavedWorkspace): Promise<"opfs" | "localStorage" | "none"> {
  const payload = JSON.stringify(workspace);
  try {
    if (navigator.storage && typeof navigator.storage.getDirectory === "function") {
      const root = await navigator.storage.getDirectory();
      const handle = await root.getFileHandle(OPFS_FILE, { create: true });
      const writable = await handle.createWritable();
      await writable.write(payload);
      await writable.close();
      return "opfs";
    }
  } catch {
    // Fall back to localStorage below
  }
  try {
    localStorage.setItem(LS_KEY, payload);
    return "localStorage";
  } catch {
    return "none";
  }
}

export async function loadWorkspace(): Promise<SavedWorkspace | null> {
  try {
    if (navigator.storage && typeof navigator.storage.getDirectory === "function") {
      const root = await navigator.storage.getDirectory();
      const handle = await root.getFileHandle(OPFS_FILE);
      const file = await handle.getFile();
      const text = await file.text();
      return parseSavedWorkspace(text);
    }
  } catch {
    // Not present in OPFS or unavailable
  }
  try {
    const raw = localStorage.getItem(LS_KEY);
    return raw ? parseSavedWorkspace(raw) : null;
  } catch {
    return null;
  }
}

export async function clearWorkspace(): Promise<void> {
  try {
    if (navigator.storage && typeof navigator.storage.getDirectory === "function") {
      const root = await navigator.storage.getDirectory();
      await root.removeEntry(OPFS_FILE);
    }
  } catch {
    // Ignore if absent
  }
  try {
    localStorage.removeItem(LS_KEY);
  } catch {
    // Ignore
  }
}
