import { useState } from "react";
import { ArrowDown, ArrowUp, CheckCircle2, Code2, Download, Plus, SlidersHorizontal, Trash2, XCircle } from "lucide-react";
import { COL, INPUT_SELECTABLE_COLUMNS } from "../engine/columns.ts";
import {
  BooleanFilterTree,
  serializeRulesToYaml,
  type ExprSpec,
  type LeafOperator,
  type RuleAudit,
  type RuleSpec,
} from "../engine/filterTree.ts";
import { downloadText } from "../utils/download.ts";
import { InfoTip } from "./InfoTip.tsx";

interface Props {
  rules: readonly RuleSpec[];
  selectColumns: readonly string[];
  homValue: string;
  audits: readonly RuleAudit[];
  onChangeRules: (rules: RuleSpec[]) => void;
  onChangeSelectColumns: (cols: string[]) => void;
  onChangeHomValue: (val: string) => void;
}

const OPERATORS: ReadonlyArray<{ value: LeafOperator | "expr"; label: string }> = [
  { value: "eq", label: "= (equals)" },
  { value: "ne", label: "≠ (not equals)" },
  { value: "ge", label: "≥ (greater or equal)" },
  { value: "gt", label: "> (greater than)" },
  { value: "le", label: "≤ (less or equal)" },
  { value: "lt", label: "< (less than)" },
  { value: "startswith", label: "starts with" },
  { value: "endswith", label: "ends with" },
  { value: "matches", label: "matches regex" },
  { value: "expr", label: "safe expr (query)" },
];

const COLUMN_PRESETS: Record<string, string[]> = {
  "Standard SnpEff": [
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
  ],
  "Standard VCF": [
    COL.chromo,
    COL.pos,
    COL.ref,
    COL.change,
    COL.change_type,
    COL.hh,
    COL.gene_id,
    COL.gene_name,
    COL.transcript_id,
    COL.exon_rank,
    COL.effect,
    COL.effect_impact,
  ],
  "Compact": [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.effect],
};

function getLeafInfo(spec: ExprSpec): {
  kind: "leaf" | "expr" | "compound";
  column: string;
  op: LeafOperator | "expr";
  value: string;
} {
  if (spec.expr !== undefined) {
    return { kind: "expr", column: COL.qual, op: "expr", value: spec.expr };
  }
  if (spec.and || spec.or || spec.not) {
    return { kind: "compound", column: COL.qual, op: "eq", value: "" };
  }
  const op = (OPERATORS.map((o) => o.value).find(
    (k) => k !== "expr" && spec[k as LeafOperator] !== undefined,
  ) ?? "eq") as LeafOperator;
  return {
    kind: "leaf",
    column: spec.column ?? COL.qual,
    op,
    value: String(spec[op] ?? ""),
  };
}

function buildExprSpec(column: string, op: LeafOperator | "expr", rawVal: string): ExprSpec {
  if (op === "expr") {
    return { expr: rawVal };
  }
  const isNumericOp = op === "gt" || op === "ge" || op === "lt" || op === "le";
  const parsedVal = isNumericOp
    ? Number(rawVal)
    : op === "eq" || op === "ne"
      ? rawVal !== "" && !Number.isNaN(Number(rawVal))
        ? Number(rawVal)
        : rawVal
      : rawVal;
  return { column, [op]: parsedVal };
}

export function FilterBuilder({
  rules,
  selectColumns,
  homValue,
  audits,
  onChangeRules,
  onChangeSelectColumns,
  onChangeHomValue,
}: Props) {
  const [mode, setMode] = useState<"visual" | "yaml">("visual");
  const [yamlDraft, setYamlDraft] = useState(() => serializeRulesToYaml(rules));
  const [yamlError, setYamlError] = useState<string | null>(null);

  function syncVisualToYaml(nextRules: RuleSpec[]) {
    onChangeRules(nextRules);
    setYamlDraft(serializeRulesToYaml(nextRules));
    setYamlError(null);
  }

  function handleYamlEdit(text: string) {
    setYamlDraft(text);
    try {
      const tree = BooleanFilterTree.fromYamlText(text);
      setYamlError(null);
      onChangeRules(tree.rules.map((r) => r.spec));
    } catch (err) {
      setYamlError(err instanceof Error ? err.message : String(err));
    }
  }

  function addPresetRule(rule: RuleSpec) {
    syncVisualToYaml([...rules, rule]);
  }

  function updateRule(idx: number, updated: RuleSpec) {
    const next = [...rules];
    next[idx] = updated;
    syncVisualToYaml(next);
  }

  function moveRule(idx: number, delta: -1 | 1) {
    const target = idx + delta;
    if (target < 0 || target >= rules.length) return;
    const next = [...rules];
    const [item] = next.splice(idx, 1);
    next.splice(target, 0, item);
    syncVisualToYaml(next);
  }

  function removeRule(idx: number) {
    syncVisualToYaml(rules.filter((_, i) => i !== idx));
  }

  function toggleColumn(key: string) {
    if (selectColumns.includes(key)) {
      onChangeSelectColumns(selectColumns.filter((k) => k !== key));
    } else {
      onChangeSelectColumns([...selectColumns, key]);
    }
  }

  function downloadYaml() {
    const text = serializeRulesToYaml(rules);
    downloadText(text, "gvi-filters.yaml", "text/yaml;charset=utf-8");
  }

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="heading-with-tip">
              2. Filter Rules (Visual &amp; YAML)
              <InfoTip label="About filter rules" title="How filter rules work" align="left">
                Rules run in order from top to bottom on every sample before pools are compared.{" "}
                <strong>INCLUDE</strong> keeps only matching variants; <strong>EXCLUDE</strong>{" "}
                removes matching variants (for example, silent synonymous changes).
              </InfoTip>
            </h2>
            <div className="muted">
              Trim low-quality or silent variants before comparing across pools. Use the visual
              presets or edit YAML directly.
            </div>
          </div>
          <div className="row-flex">
            <button
              className={`btn btn-sm ${mode === "visual" ? "btn-primary" : ""}`}
              onClick={() => {
                setYamlDraft(serializeRulesToYaml(rules));
                setMode("visual");
              }}
            >
              <SlidersHorizontal size={13} /> Visual Builder
            </button>
            <button
              className={`btn btn-sm ${mode === "yaml" ? "btn-primary" : ""}`}
              onClick={() => {
                setYamlDraft(serializeRulesToYaml(rules));
                setMode("yaml");
              }}
            >
              <Code2 size={13} /> YAML Editor
            </button>
            <button className="btn btn-sm" onClick={downloadYaml}>
              <Download size={13} /> Export YAML
            </button>
          </div>
        </div>

        <div className="row-flex" style={{ marginBottom: 12 }}>
          <span className="muted">Quick presets:</span>
          <button
            className="btn btn-sm"
            onClick={() =>
              addPresetRule({ name: "Minimum Quality", include: { column: COL.qual, ge: 30 } })
            }
          >
            + Quality ≥ 30
          </button>
          <button
            className="btn btn-sm"
            onClick={() =>
              addPresetRule({ name: "Minimum Coverage", include: { column: COL.cov, gt: 5 } })
            }
          >
            + Coverage &gt; 5
          </button>
          <button
            className="btn btn-sm"
            onClick={() =>
              addPresetRule({
                name: "Exclude Synonymous",
                exclude: { column: COL.effect, eq: "SYNONYMOUS_CODING" },
              })
            }
          >
            + Exclude Synonymous
          </button>
          <button
            className="btn btn-sm"
            onClick={() =>
              addPresetRule({
                name: "High or Moderate Impact",
                include: {
                  or: [
                    { column: COL.effect_impact, eq: "HIGH" },
                    { column: COL.effect_impact, eq: "MODERATE" },
                  ],
                },
              })
            }
          >
            + High/Moderate Impact
          </button>
          <button
            className="btn btn-sm"
            onClick={() =>
              addPresetRule({
                name: "Custom Rule",
                include: { column: COL.effect, eq: "STOP_GAINED" },
              })
            }
          >
            <Plus size={12} /> Blank Rule
          </button>
        </div>

        {mode === "visual" ? (
          rules.length === 0 ? (
            <div className="muted">No filter rules configured — all incoming variants will be retained.</div>
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {rules.map((rule, idx) => {
                const isExclude = rule.exclude !== undefined;
                const expr = (isExclude ? rule.exclude : rule.include)!;
                const info = getLeafInfo(expr);

                return (
                  <div key={idx} className="rule-card">
                    <div className="row-flex" style={{ justifyContent: "space-between" }}>
                      <div className="row-flex">
                        <input
                          className="input"
                          style={{ width: 200, fontWeight: 600 }}
                          value={rule.name}
                          onChange={(e) => updateRule(idx, { ...rule, name: e.target.value })}
                          aria-label="Rule name"
                        />
                        <select
                          className="select"
                          value={isExclude ? "exclude" : "include"}
                          onChange={(e) => {
                            const modeVal = e.target.value;
                            updateRule(
                              idx,
                              modeVal === "exclude"
                                ? { name: rule.name, exclude: expr }
                                : { name: rule.name, include: expr },
                            );
                          }}
                        >
                          <option value="include">INCLUDE matching</option>
                          <option value="exclude">EXCLUDE matching</option>
                        </select>
                      </div>
                      <div className="row-flex">
                        <button className="btn btn-sm" onClick={() => moveRule(idx, -1)} disabled={idx === 0}>
                          <ArrowUp size={12} />
                        </button>
                        <button
                          className="btn btn-sm"
                          onClick={() => moveRule(idx, 1)}
                          disabled={idx === rules.length - 1}
                        >
                          <ArrowDown size={12} />
                        </button>
                        <button className="btn btn-danger btn-sm" onClick={() => removeRule(idx)}>
                          <Trash2 size={12} />
                        </button>
                      </div>
                    </div>

                    {info.kind === "compound" ? (
                      <div className="row-flex" style={{ justifyContent: "space-between" }}>
                        <code style={{ fontSize: 12, color: "var(--text-muted)" }}>
                          Compound nested boolean tree ({expr.and ? "AND" : expr.or ? "OR" : "NOT"}) — edit in YAML view
                        </code>
                        <button className="btn btn-sm" onClick={() => setMode("yaml")}>
                          Edit in YAML
                        </button>
                      </div>
                    ) : (
                      <div className="row-flex">
                        {info.op !== "expr" && (
                          <select
                            className="select"
                            value={info.column}
                            onChange={(e) => {
                              const nextExpr = buildExprSpec(e.target.value, info.op, info.value);
                              updateRule(
                                idx,
                                isExclude
                                  ? { name: rule.name, exclude: nextExpr }
                                  : { name: rule.name, include: nextExpr },
                              );
                            }}
                          >
                            {INPUT_SELECTABLE_COLUMNS.map((col) => (
                              <option key={col.key} value={col.key}>
                                {col.title} ({col.key})
                              </option>
                            ))}
                          </select>
                        )}
                        <select
                          className="select"
                          value={info.op}
                          onChange={(e) => {
                            const nextOp = e.target.value as LeafOperator | "expr";
                            const nextExpr = buildExprSpec(
                              info.column,
                              nextOp,
                              nextOp === "expr" ? "qual >= 30 and cov > 5" : info.value,
                            );
                            updateRule(
                              idx,
                              isExclude
                                ? { name: rule.name, exclude: nextExpr }
                                : { name: rule.name, include: nextExpr },
                            );
                          }}
                        >
                          {OPERATORS.map((op) => (
                            <option key={op.value} value={op.value}>
                              {op.label}
                            </option>
                          ))}
                        </select>
                        <input
                          className="input"
                          style={{ flex: 1, minWidth: 160 }}
                          value={info.value}
                          onChange={(e) => {
                            const nextExpr = buildExprSpec(info.column, info.op, e.target.value);
                            updateRule(
                              idx,
                              isExclude
                                ? { name: rule.name, exclude: nextExpr }
                                : { name: rule.name, include: nextExpr },
                            );
                          }}
                          placeholder={info.op === "expr" ? "e.g. qual >= 30 and cov > 5" : "Value"}
                        />
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
            <textarea
              className="textarea"
              rows={14}
              value={yamlDraft}
              onChange={(e) => handleYamlEdit(e.target.value)}
            />
            {yamlError ? (
              <div className="alert alert-error">
                <span className="row-flex">
                  <XCircle size={15} /> {yamlError}
                </span>
              </div>
            ) : (
              <div className="alert alert-success">
                <span className="row-flex">
                  <CheckCircle2 size={15} /> Valid filter YAML ({rules.length} rule(s) synced).
                </span>
              </div>
            )}
          </div>
        )}
      </div>

      {audits.length > 0 && (
        <div className="card">
          <div className="card-header">
            <h2 className="heading-with-tip">
              Last Run Attrition Funnel
              <InfoTip label="About the attrition funnel" title="Filter impact summary" align="left">
                Shows how many variant rows entered each rule, how many passed, and how many were
                removed — helpful for spotting a filter that is too strict.
              </InfoTip>
            </h2>
            <span className="muted">Rows retained &amp; dropped per named rule across all files</span>
          </div>
          <table className="kv-table">
            <thead>
              <tr>
                <th>Rule</th>
                <th>Before</th>
                <th>After</th>
                <th>Dropped</th>
              </tr>
            </thead>
            <tbody>
              {audits.map((a, idx) => (
                <tr key={`${a.name}-${idx}`}>
                  <td style={{ fontWeight: 500 }}>{a.name}</td>
                  <td>{a.before.toLocaleString()}</td>
                  <td>{a.after.toLocaleString()}</td>
                  <td style={{ color: a.dropped > 0 ? "var(--danger)" : "var(--text-muted)" }}>
                    {a.dropped > 0 ? `-${a.dropped.toLocaleString()}` : "0"}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="heading-with-tip">
              Output Columns &amp; Homozygous Label
              <InfoTip label="About output columns" title="Choosing report columns" align="left">
                Pick which variant details appear in every pool sheet and summary tab. Pick a preset
                on the right or toggle individual chips below.
              </InfoTip>
            </h2>
            <div className="muted">
              Select which variant columns appear in your pool tables and exported reports.
            </div>
          </div>
          <div className="row-flex">
            {Object.entries(COLUMN_PRESETS).map(([label, cols]) => (
              <button
                key={label}
                className="btn btn-sm"
                onClick={() => onChangeSelectColumns(cols)}
              >
                {label}
              </button>
            ))}
          </div>
        </div>

        <div className="chip-row" style={{ marginBottom: 14 }}>
          {INPUT_SELECTABLE_COLUMNS.map((col) => {
            const active = selectColumns.includes(col.key);
            return (
              <button
                key={col.key}
                className={`chip ${active ? "active" : ""}`}
                onClick={() => toggleColumn(col.key)}
              >
                {col.title} ({col.key})
              </button>
            );
          })}
        </div>

        <div className="row-flex">
          <label htmlFor="homValueInput" className="muted heading-with-tip" style={{ fontWeight: 500 }}>
            Homozygous value in <code>hh</code> column:
            <InfoTip label="About homozygous label" title="Homozygosity calculation" align="left">
              The exact text your variant files use for homozygous calls (usually <code>Hom</code>).
              Used to compute the Homozygous % on Candidate Enriched Allele hits.
            </InfoTip>
          </label>
          <input
            id="homValueInput"
            className="input"
            style={{ width: 130 }}
            value={homValue}
            onChange={(e) => onChangeHomValue(e.target.value)}
          />
        </div>
      </div>
    </div>
  );
}
