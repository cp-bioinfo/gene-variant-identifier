/**
 * Exact-parity declarative BooleanFilterTree with Zod validation,
 * hand-written Pratt/recursive-descent AST `expr:` evaluator (zero eval/Function),
 * ReDoS guardrails, and per-rule attrition audit stats.
 */

import yaml from "js-yaml";
import { z } from "zod";
import type { CellValue, VariantRow } from "./columns.ts";
import { assertSafeYamlText, compileSafeRegex } from "./limits.ts";

export class FilterConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FilterConfigError";
  }
}

export class FilterEvaluationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FilterEvaluationError";
  }
}

export interface RuleAudit {
  readonly name: string;
  readonly before: number;
  readonly after: number;
  readonly dropped: number;
}

export interface FilterResult<T extends VariantRow = VariantRow> {
  readonly rows: T[];
  readonly inputRows: number;
  readonly outputRows: number;
  readonly audits: readonly RuleAudit[];
}

export type LeafOperator =
  | "eq"
  | "ne"
  | "gt"
  | "lt"
  | "ge"
  | "le"
  | "startswith"
  | "endswith"
  | "matches";

export interface ExprSpec {
  and?: ExprSpec[];
  or?: ExprSpec[];
  not?: ExprSpec;
  column?: string;
  eq?: CellValue;
  ne?: CellValue;
  gt?: number;
  lt?: number;
  ge?: number;
  le?: number;
  startswith?: string;
  endswith?: string;
  matches?: string;
  expr?: string;
}

export interface RuleSpec {
  name: string;
  include?: ExprSpec;
  exclude?: ExprSpec;
}

const LEAF_OPS: readonly LeafOperator[] = [
  "eq",
  "ne",
  "gt",
  "lt",
  "ge",
  "le",
  "startswith",
  "endswith",
  "matches",
];

const ScalarSchema = z.union([z.string(), z.number(), z.boolean()]);

const ExprSpecSchema: z.ZodType<ExprSpec> = z.lazy(() =>
  z
    .object({
      and: z.array(ExprSpecSchema).optional(),
      or: z.array(ExprSpecSchema).optional(),
      not: ExprSpecSchema.optional(),
      column: z.string().min(1).optional(),
      eq: ScalarSchema.optional(),
      ne: ScalarSchema.optional(),
      gt: z.number().optional(),
      lt: z.number().optional(),
      ge: z.number().optional(),
      le: z.number().optional(),
      startswith: z.string().optional(),
      endswith: z.string().optional(),
      matches: z.string().optional(),
      expr: z.string().optional(),
    })
    .strict()
    .superRefine((val, ctx) => {
      const compounds = [val.and, val.or, val.not].filter((x) => x !== undefined);
      const leafOps = LEAF_OPS.filter((op) => val[op] !== undefined);

      if (compounds.length > 0) {
        if (compounds.length > 1 || val.column !== undefined || leafOps.length > 0 || val.expr !== undefined) {
          ctx.addIssue({
            code: "custom",
            message: "Compound rule cannot combine multiple boolean operators or leaf predicates.",
          });
        }
        if (val.and !== undefined && val.and.length === 0) {
          ctx.addIssue({ code: "custom", message: "'and' requires at least one child rule." });
        }
        if (val.or !== undefined && val.or.length === 0) {
          ctx.addIssue({ code: "custom", message: "'or' requires at least one child rule." });
        }
        return;
      }

      if (val.expr !== undefined) {
        if (val.column !== undefined || leafOps.length > 0) {
          ctx.addIssue({
            code: "custom",
            message: "'expr' cannot be combined with 'column' or leaf operators.",
          });
          return;
        }
        try {
          parseSafeExpr(val.expr);
        } catch (err) {
          ctx.addIssue({
            code: "custom",
            message: err instanceof Error ? err.message : String(err),
          });
        }
        return;
      }

      if (val.column === undefined) {
        ctx.addIssue({
          code: "custom",
          message: "Leaf rule must specify 'column' and one comparison operator, or 'expr'.",
        });
        return;
      }
      if (leafOps.length !== 1) {
        ctx.addIssue({
          code: "custom",
          message: `Leaf rule for column '${val.column}' must specify exactly one operator.`,
        });
        return;
      }
      if (val.matches !== undefined) {
        try {
          compileSafeRegex(val.matches, { anchored: true });
        } catch (err) {
          ctx.addIssue({
            code: "custom",
            message: err instanceof Error ? err.message : String(err),
          });
        }
      }
    }),
);

const RuleSpecSchema: z.ZodType<RuleSpec> = z
  .object({
    name: z.string().min(1),
    include: ExprSpecSchema.optional(),
    exclude: ExprSpecSchema.optional(),
  })
  .strict()
  .superRefine((val, ctx) => {
    const hasInclude = val.include !== undefined;
    const hasExclude = val.exclude !== undefined;
    if (hasInclude === hasExclude) {
      ctx.addIssue({
        code: "custom",
        message: "Only include and exclude allowed as top-level rules.",
      });
    }
  });

// --- Safe Recursive-Descent AST Evaluator for `expr:` (Zero eval / new Function) ---

type TokenKind =
  | "IDENT"
  | "NUMBER"
  | "STRING"
  | "OP"
  | "PUNCT"
  | "EOF";

interface Token {
  kind: TokenKind;
  value: string;
}

const ALLOWLISTED_METHODS = new Set([
  "startswith",
  "endswith",
  "contains",
  "match",
  "fullmatch",
  "lower",
  "upper",
  "strip",
  "isin",
  "isna",
  "notna",
  "isnull",
  "notnull",
]);

function tokenizeExpr(source: string): Token[] {
  const cleaned = source.trim();
  if (!cleaned) {
    throw new FilterConfigError("'expr' must be a non-empty query expression string.");
  }
  if (cleaned.includes("@") || cleaned.includes("__") || cleaned.includes(";") || cleaned.includes("\n")) {
    throw new FilterConfigError(
      "Unsafe token in 'expr' ('@', '__', ';', and newlines are not permitted).",
    );
  }

  const tokens: Token[] = [];
  let i = 0;
  while (i < cleaned.length) {
    const ch = cleaned[i];
    if (/\s/.test(ch)) {
      i++;
      continue;
    }
    if (ch === "'" || ch === '"') {
      const quote = ch;
      i++;
      let buf = "";
      while (i < cleaned.length && cleaned[i] !== quote) {
        if (cleaned[i] === "\\" && i + 1 < cleaned.length) {
          buf += cleaned[i + 1];
          i += 2;
        } else {
          buf += cleaned[i];
          i++;
        }
      }
      if (i >= cleaned.length) {
        throw new FilterConfigError("Unterminated string literal in 'expr'.");
      }
      i++;
      tokens.push({ kind: "STRING", value: buf });
      continue;
    }
    if (ch === "`") {
      i++;
      let buf = "";
      while (i < cleaned.length && cleaned[i] !== "`") {
        buf += cleaned[i];
        i++;
      }
      if (i >= cleaned.length) {
        throw new FilterConfigError("Unterminated backtick column identifier in 'expr'.");
      }
      i++;
      tokens.push({ kind: "IDENT", value: buf });
      continue;
    }
    if (/[0-9]/.test(ch) || (ch === "." && i + 1 < cleaned.length && /[0-9]/.test(cleaned[i + 1]))) {
      const start = i;
      while (i < cleaned.length && /[0-9.]/.test(cleaned[i])) i++;
      if (i < cleaned.length && (cleaned[i] === "e" || cleaned[i] === "E")) {
        let expIdx = i + 1;
        if (expIdx < cleaned.length && (cleaned[expIdx] === "+" || cleaned[expIdx] === "-")) {
          expIdx++;
        }
        if (expIdx < cleaned.length && /[0-9]/.test(cleaned[expIdx])) {
          i = expIdx;
          while (i < cleaned.length && /[0-9]/.test(cleaned[i])) i++;
        }
      }
      tokens.push({ kind: "NUMBER", value: cleaned.slice(start, i) });
      continue;
    }
    const two = cleaned.slice(i, i + 2);
    if (two === "==" || two === "!=" || two === "<=" || two === ">=" || two === "//") {
      tokens.push({ kind: "OP", value: two });
      i += 2;
      continue;
    }
    if ("<>+-*/%&|~".includes(ch)) {
      tokens.push({ kind: "OP", value: ch });
      i++;
      continue;
    }
    if ("()[],.".includes(ch)) {
      tokens.push({ kind: "PUNCT", value: ch });
      i++;
      continue;
    }
    if (/[A-Za-z_]/.test(ch)) {
      const start = i;
      while (i < cleaned.length && /[A-Za-z0-9_]/.test(cleaned[i])) i++;
      tokens.push({ kind: "IDENT", value: cleaned.slice(start, i) });
      continue;
    }
    throw new FilterConfigError(`Unexpected character '${ch}' in 'expr'.`);
  }
  tokens.push({ kind: "EOF", value: "" });
  return tokens;
}

type AstNode =
  | { type: "literal"; value: CellValue | CellValue[] }
  | { type: "column"; name: string }
  | { type: "unary"; op: "not" | "-" | "+"; arg: AstNode }
  | { type: "binary"; op: string; left: AstNode; right: AstNode }
  | { type: "compare"; head: AstNode; ops: string[]; comparators: AstNode[] }
  | {
      type: "method";
      target: AstNode;
      namespace: "str" | null;
      method: string;
      args: AstNode[];
      compiledRegex?: RegExp;
    };

const MAX_AST_DEPTH = 64;

export function parseSafeExpr(source: string): AstNode {
  const tokens = tokenizeExpr(source);
  let pos = 0;
  let depth = 0;

  const peek = () => tokens[pos];
  const consume = () => tokens[pos++];

  function withDepth<T>(fn: () => T): T {
    depth++;
    if (depth > MAX_AST_DEPTH) {
      throw new FilterConfigError(`Expression nesting exceeds maximum depth (${MAX_AST_DEPTH}).`);
    }
    try {
      return fn();
    } finally {
      depth--;
    }
  }

  function parseOr(): AstNode {
    return withDepth(() => {
      let left = parseAnd();
      while (
        (peek().kind === "IDENT" && peek().value === "or") ||
        (peek().kind === "OP" && peek().value === "|")
      ) {
        consume();
        left = { type: "binary", op: "or", left, right: parseAnd() };
      }
      return left;
    });
  }

  function parseAnd(): AstNode {
    let left = parseNot();
    while (
      (peek().kind === "IDENT" && peek().value === "and") ||
      (peek().kind === "OP" && peek().value === "&")
    ) {
      consume();
      left = { type: "binary", op: "and", left, right: parseNot() };
    }
    return left;
  }

  function parseNot(): AstNode {
    if (
      (peek().kind === "IDENT" && peek().value === "not") ||
      (peek().kind === "OP" && peek().value === "~")
    ) {
      consume();
      return withDepth(() => ({ type: "unary", op: "not", arg: parseNot() }));
    }
    return parseComparison();
  }

  function parseComparison(): AstNode {
    const head = parseAdditive();
    const ops: string[] = [];
    const comparators: AstNode[] = [];
    while (true) {
      const tok = peek();
      if (tok.kind === "OP" && ["==", "!=", "<", "<=", ">", ">="].includes(tok.value)) {
        consume();
        ops.push(tok.value);
        comparators.push(parseAdditive());
      } else if (tok.kind === "IDENT" && tok.value === "in") {
        consume();
        ops.push("in");
        comparators.push(parseAdditive());
      } else if (
        tok.kind === "IDENT" &&
        tok.value === "not" &&
        tokens[pos + 1]?.kind === "IDENT" &&
        tokens[pos + 1]?.value === "in"
      ) {
        consume();
        consume();
        ops.push("not in");
        comparators.push(parseAdditive());
      } else {
        break;
      }
    }
    if (ops.length === 0) return head;
    if (ops.length === 1) {
      return { type: "binary", op: ops[0], left: head, right: comparators[0] };
    }
    return { type: "compare", head, ops, comparators };
  }

  function parseAdditive(): AstNode {
    let left = parseMultiplicative();
    while (peek().kind === "OP" && (peek().value === "+" || peek().value === "-")) {
      const op = consume().value;
      left = { type: "binary", op, left, right: parseMultiplicative() };
    }
    return left;
  }

  function parseMultiplicative(): AstNode {
    let left = parseUnary();
    while (
      peek().kind === "OP" &&
      (peek().value === "*" || peek().value === "/" || peek().value === "//" || peek().value === "%")
    ) {
      const op = consume().value;
      left = { type: "binary", op, left, right: parseUnary() };
    }
    return left;
  }

  function parseUnary(): AstNode {
    if (peek().kind === "OP" && (peek().value === "-" || peek().value === "+")) {
      const op = consume().value as "-" | "+";
      return withDepth(() => ({ type: "unary", op, arg: parseUnary() }));
    }
    return parsePostfix();
  }

  function parseScalarLiteral(): CellValue {
    let sign = 1;
    if (peek().kind === "OP" && (peek().value === "-" || peek().value === "+")) {
      sign = consume().value === "-" ? -1 : 1;
      const numTok = peek();
      if (numTok.kind !== "NUMBER") {
        throw new FilterConfigError("Expected numeric literal after unary sign in sequence literal.");
      }
      consume();
      return sign * Number(numTok.value);
    }
    const item = parsePrimary();
    if (item.type !== "literal" || Array.isArray(item.value)) {
      throw new FilterConfigError("List/tuple literals in 'expr' must contain scalar values.");
    }
    return item.value;
  }

  function parsePostfix(): AstNode {
    let node = parsePrimary();
    while (peek().kind === "PUNCT" && peek().value === ".") {
      consume(); // '.'
      const attrTok = consume();
      if (attrTok.kind !== "IDENT") {
        throw new FilterConfigError("Expected attribute name after '.' in 'expr'.");
      }
      let namespace: "str" | null = null;
      let methodName = attrTok.value;
      if (methodName === "str") {
        namespace = "str";
        if (peek().kind !== "PUNCT" || peek().value !== ".") {
          throw new FilterConfigError("Expected method call after '.str' in 'expr'.");
        }
        consume();
        const innerTok = consume();
        if (innerTok.kind !== "IDENT") {
          throw new FilterConfigError("Expected string method name after '.str.' in 'expr'.");
        }
        methodName = innerTok.value;
      }
      if (!ALLOWLISTED_METHODS.has(methodName)) {
        throw new FilterConfigError(`Disallowed method '${methodName}' in 'expr'.`);
      }
      if (peek().kind !== "PUNCT" || peek().value !== "(") {
        throw new FilterConfigError(`Expected '(' after method '${methodName}' in 'expr'.`);
      }
      consume(); // '('
      const args: AstNode[] = [];
      if (!(peek().kind === "PUNCT" && peek().value === ")")) {
        args.push(parseOr());
        while (peek().kind === "PUNCT" && peek().value === ",") {
          consume();
          args.push(parseOr());
        }
      }
      if (peek().kind !== "PUNCT" || peek().value !== ")") {
        throw new FilterConfigError(`Expected ')' closing call to '${methodName}' in 'expr'.`);
      }
      consume(); // ')'
      let compiledRegex: RegExp | undefined;
      if (methodName === "match" || methodName === "fullmatch" || methodName === "contains") {
        const firstArg = args[0];
        if (!firstArg || firstArg.type !== "literal" || typeof firstArg.value !== "string") {
          throw new FilterConfigError(
            `Regex method '${methodName}' in 'expr' requires a string literal pattern.`,
          );
        }
        compiledRegex = compileSafeRegex(firstArg.value, {
          anchored: methodName === "match",
          fullmatch: methodName === "fullmatch",
        });
      }
      node = { type: "method", target: node, namespace, method: methodName, args, compiledRegex };
    }
    return node;
  }

  function parsePrimary(): AstNode {
    const tok = peek();
    if (tok.kind === "NUMBER") {
      consume();
      return { type: "literal", value: Number(tok.value) };
    }
    if (tok.kind === "STRING") {
      consume();
      return { type: "literal", value: tok.value };
    }
    if (tok.kind === "PUNCT" && tok.value === "(") {
      consume();
      if (peek().kind === "PUNCT" && peek().value === ")") {
        consume();
        return { type: "literal", value: [] };
      }
      const first = parseOr();
      if (peek().kind === "PUNCT" && peek().value === ",") {
        // Tuple literal: ("A", "B") or (1,)
        const items: CellValue[] = [];
        const extractScalar = (n: AstNode): CellValue => {
          if (n.type === "literal" && !Array.isArray(n.value)) return n.value;
          if (
            n.type === "unary" &&
            (n.op === "-" || n.op === "+") &&
            n.arg.type === "literal" &&
            typeof n.arg.value === "number"
          ) {
            return n.op === "-" ? -n.arg.value : n.arg.value;
          }
          throw new FilterConfigError("Tuple literals in 'expr' must contain scalar values.");
        };
        items.push(extractScalar(first));
        while (peek().kind === "PUNCT" && peek().value === ",") {
          consume();
          if (peek().kind === "PUNCT" && peek().value === ")") break;
          items.push(parseScalarLiteral());
        }
        if (peek().kind !== "PUNCT" || peek().value !== ")") {
          throw new FilterConfigError("Missing closing ')' in tuple literal.");
        }
        consume();
        return { type: "literal", value: items };
      }
      if (peek().kind !== "PUNCT" || peek().value !== ")") {
        throw new FilterConfigError("Missing closing ')' in 'expr'.");
      }
      consume();
      return first;
    }
    if (tok.kind === "PUNCT" && tok.value === "[") {
      consume();
      const items: CellValue[] = [];
      if (!(peek().kind === "PUNCT" && peek().value === "]")) {
        items.push(parseScalarLiteral());
        while (peek().kind === "PUNCT" && peek().value === ",") {
          consume();
          if (peek().kind === "PUNCT" && peek().value === "]") break;
          items.push(parseScalarLiteral());
        }
      }
      if (peek().kind !== "PUNCT" || peek().value !== "]") {
        throw new FilterConfigError("Missing closing ']' in 'expr'.");
      }
      consume();
      return { type: "literal", value: items };
    }
    if (tok.kind === "IDENT") {
      consume();
      if (tok.value === "True" || tok.value === "true") return { type: "literal", value: true };
      if (tok.value === "False" || tok.value === "false") return { type: "literal", value: false };
      if (tok.value === "None" || tok.value === "null") return { type: "literal", value: null };
      if (peek().kind === "PUNCT" && peek().value === "(") {
        throw new FilterConfigError(
          `Direct function call '${tok.value}(...)' is not permitted in 'expr'.`,
        );
      }
      return { type: "column", name: tok.value };
    }
    throw new FilterConfigError(`Unexpected token '${tok.value}' in 'expr'.`);
  }

  const ast = parseOr();
  if (peek().kind !== "EOF") {
    throw new FilterConfigError(`Unexpected trailing token '${peek().value}' in 'expr'.`);
  }
  return ast;
}

function isMissing(val: unknown): boolean {
  return val === null || val === undefined || (typeof val === "number" && Number.isNaN(val));
}

function evalComparisonPair(
  op: string,
  l: CellValue | CellValue[],
  r: CellValue | CellValue[],
): boolean {
  if (op === "in" || op === "not in") {
    const arr = Array.isArray(r) ? r : [];
    const found = !isMissing(l) && arr.some((item) => item === l || String(item) === String(l));
    return op === "in" ? found : !found;
  }
  if (op === "==" || op === "!=") {
    const eq = compareEqual(l as CellValue, r as CellValue);
    return op === "==" ? eq : !eq;
  }
  const ln = toNumeric(l as CellValue);
  const rn = toNumeric(r as CellValue);
  if (Number.isNaN(ln) || Number.isNaN(rn)) return false;
  switch (op) {
    case "<":
      return ln < rn;
    case "<=":
      return ln <= rn;
    case ">":
      return ln > rn;
    case ">=":
      return ln >= rn;
    default:
      return false;
  }
}

function evalAst(node: AstNode, row: VariantRow, ruleName: string): CellValue | CellValue[] {
  switch (node.type) {
    case "literal":
      return node.value;
    case "column":
      if (!Object.hasOwn(row, node.name)) {
        throw new FilterEvaluationError(
          `Column in rule '${ruleName}' not found in dataset: ${node.name}`,
        );
      }
      return row[node.name];
    case "unary": {
      const val = evalAst(node.arg, row, ruleName);
      if (node.op === "not") return !Boolean(val);
      if (node.op === "+") return typeof val === "number" ? +val : Number.NaN;
      return typeof val === "number" ? -val : Number.NaN;
    }
    case "compare": {
      let leftVal = evalAst(node.head, row, ruleName);
      for (let i = 0; i < node.ops.length; i++) {
        const rightVal = evalAst(node.comparators[i], row, ruleName);
        if (!evalComparisonPair(node.ops[i], leftVal, rightVal)) return false;
        leftVal = rightVal;
      }
      return true;
    }
    case "binary": {
      if (node.op === "and") {
        return Boolean(evalAst(node.left, row, ruleName)) && Boolean(evalAst(node.right, row, ruleName));
      }
      if (node.op === "or") {
        return Boolean(evalAst(node.left, row, ruleName)) || Boolean(evalAst(node.right, row, ruleName));
      }
      const l = evalAst(node.left, row, ruleName);
      const r = evalAst(node.right, row, ruleName);
      if (
        node.op === "in" ||
        node.op === "not in" ||
        node.op === "==" ||
        node.op === "!=" ||
        node.op === "<" ||
        node.op === "<=" ||
        node.op === ">" ||
        node.op === ">="
      ) {
        return evalComparisonPair(node.op, l, r);
      }
      const ln = toNumeric(l as CellValue);
      const rn = toNumeric(r as CellValue);
      if (Number.isNaN(ln) || Number.isNaN(rn)) {
        return Number.NaN;
      }
      switch (node.op) {
        case "+":
          return ln + rn;
        case "-":
          return ln - rn;
        case "*":
          return ln * rn;
        case "/":
          return rn === 0 ? Number.NaN : ln / rn;
        case "//":
          return rn === 0 ? Number.NaN : Math.floor(ln / rn);
        case "%":
          return rn === 0 ? Number.NaN : ((ln % rn) + rn) % rn;
        default:
          return false;
      }
    }
    case "method": {
      const target = evalAst(node.target, row, ruleName) as CellValue;
      const args = node.args.map((a) => evalAst(a, row, ruleName));
      switch (node.method) {
        case "isna":
        case "isnull":
          return isMissing(target);
        case "notna":
        case "notnull":
          return !isMissing(target);
        case "isin": {
          const list = Array.isArray(args[0]) ? args[0] : [];
          return !isMissing(target) && list.some((item) => compareEqual(target, item));
        }
        case "lower":
          return isMissing(target) ? null : String(target).toLowerCase();
        case "upper":
          return isMissing(target) ? null : String(target).toUpperCase();
        case "strip":
          return isMissing(target) ? null : String(target).trim();
        case "startswith":
          return !isMissing(target) && String(target).startsWith(String(args[0] ?? ""));
        case "endswith":
          return !isMissing(target) && String(target).endsWith(String(args[0] ?? ""));
        case "contains":
        case "match":
        case "fullmatch": {
          if (isMissing(target)) return false;
          const re =
            node.compiledRegex ??
            compileSafeRegex(String(args[0] ?? ""), {
              anchored: node.method === "match",
              fullmatch: node.method === "fullmatch",
            });
          return re.test(String(target));
        }
        default:
          return false;
      }
    }
  }
}

function toNumeric(val: CellValue): number {
  if (isMissing(val)) return Number.NaN;
  if (typeof val === "number") return val;
  if (typeof val === "boolean") return val ? 1 : 0;
  const s = String(val).trim();
  if (!s) return Number.NaN;
  return Number(s);
}

function compareEqual(cell: CellValue, target: CellValue): boolean {
  if (isMissing(cell)) return false;
  if (typeof target === "boolean") {
    if (typeof cell === "boolean") return cell === target;
    return String(cell).toLowerCase() === String(target);
  }
  if (typeof target === "number") {
    const n = toNumeric(cell);
    return !Number.isNaN(n) && n === target;
  }
  if (typeof target === "string") {
    return String(cell) === target;
  }
  return cell === target;
}

type RowPredicate = (row: VariantRow, ruleName: string) => boolean;

function compileExpr(spec: ExprSpec): RowPredicate {
  if (spec.not !== undefined) {
    const inner = compileExpr(spec.not);
    return (row, name) => !inner(row, name);
  }
  if (spec.or !== undefined) {
    const children = spec.or.map(compileExpr);
    return (row, name) => children.some((fn) => fn(row, name));
  }
  if (spec.and !== undefined) {
    const children = spec.and.map(compileExpr);
    return (row, name) => children.every((fn) => fn(row, name));
  }
  if (spec.expr !== undefined) {
    const ast = parseSafeExpr(spec.expr);
    return (row, name) => Boolean(evalAst(ast, row, name));
  }

  const col = spec.column!;
  const getCell = (row: VariantRow, name: string): CellValue => {
    if (!Object.hasOwn(row, col)) {
      throw new FilterEvaluationError(`Column in rule '${name}' not found in dataset: ${col}`);
    }
    return row[col];
  };

  if (spec.eq !== undefined) {
    const target = spec.eq;
    return (row, name) => compareEqual(getCell(row, name), target);
  }
  if (spec.ne !== undefined) {
    const target = spec.ne;
    return (row, name) => {
      const cell = getCell(row, name);
      return !isMissing(cell) && !compareEqual(cell, target);
    };
  }
  if (spec.gt !== undefined) {
    const target = spec.gt;
    return (row, name) => {
      const n = toNumeric(getCell(row, name));
      return !Number.isNaN(n) && n > target;
    };
  }
  if (spec.lt !== undefined) {
    const target = spec.lt;
    return (row, name) => {
      const n = toNumeric(getCell(row, name));
      return !Number.isNaN(n) && n < target;
    };
  }
  if (spec.ge !== undefined) {
    const target = spec.ge;
    return (row, name) => {
      const n = toNumeric(getCell(row, name));
      return !Number.isNaN(n) && n >= target;
    };
  }
  if (spec.le !== undefined) {
    const target = spec.le;
    return (row, name) => {
      const n = toNumeric(getCell(row, name));
      return !Number.isNaN(n) && n <= target;
    };
  }
  if (spec.startswith !== undefined) {
    const prefix = spec.startswith;
    return (row, name) => {
      const cell = getCell(row, name);
      return !isMissing(cell) && String(cell).startsWith(prefix);
    };
  }
  if (spec.endswith !== undefined) {
    const suffix = spec.endswith;
    return (row, name) => {
      const cell = getCell(row, name);
      return !isMissing(cell) && String(cell).endsWith(suffix);
    };
  }
  if (spec.matches !== undefined) {
    const regex = compileSafeRegex(spec.matches, { anchored: true });
    return (row, name) => {
      const cell = getCell(row, name);
      return !isMissing(cell) && regex.test(String(cell));
    };
  }
  throw new FilterConfigError(`Unknown rule operator for column '${col}'.`);
}

interface CompiledRule {
  readonly name: string;
  readonly spec: RuleSpec;
  readonly predicate: RowPredicate;
}

export class BooleanFilterTree {
  readonly rules: readonly CompiledRule[];

  constructor(config: readonly unknown[] | null | undefined) {
    const rawList = config ? Array.from(config) : [];
    this.rules = rawList.map((raw, idx) => BooleanFilterTree.compileRule(idx, raw));
  }

  static fromYamlText(yamlText: string, key = "Filters"): BooleanFilterTree {
    const trimmed = yamlText.trim();
    if (!trimmed) return new BooleanFilterTree([]);
    assertSafeYamlText(trimmed);
    let loaded: unknown;
    try {
      loaded = yaml.load(trimmed);
    } catch (err) {
      throw new FilterConfigError(
        `YAML syntax error: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
    if (loaded === null || loaded === undefined) return new BooleanFilterTree([]);
    if (Array.isArray(loaded)) return new BooleanFilterTree(loaded);
    if (typeof loaded === "object") {
      const mapping = loaded as Record<string, unknown>;
      const rules = mapping[key];
      if (rules === undefined || rules === null) return new BooleanFilterTree([]);
      if (!Array.isArray(rules)) {
        throw new FilterConfigError(`Expected list under '${key}' in filter YAML.`);
      }
      return new BooleanFilterTree(rules);
    }
    throw new FilterConfigError(`Unsupported filter YAML root type: ${typeof loaded}`);
  }

  private static compileRule(index: number, raw: unknown): CompiledRule {
    const label =
      raw && typeof raw === "object" && "name" in raw && typeof (raw as { name: unknown }).name === "string"
        ? (raw as { name: string }).name
        : `#${index}`;
    const parsed = RuleSpecSchema.safeParse(raw);
    if (!parsed.success) {
      const details = parsed.error.issues
        .map((issue) => `${issue.path.join(".") || "rule"}: ${issue.message}`)
        .join("; ");
      throw new FilterConfigError(`Invalid filter rule '${label}': ${details}`);
    }
    const spec = parsed.data;
    const predicate: RowPredicate =
      spec.include !== undefined
        ? compileExpr(spec.include)
        : (() => {
            const inner = compileExpr(spec.exclude!);
            return (row, name) => !inner(row, name);
          })();
    return { name: spec.name, spec, predicate };
  }

  applyWithAudit<T extends VariantRow>(rows: readonly T[]): FilterResult<T> {
    const inputRows = rows.length;
    let current = Array.from(rows);
    const audits: RuleAudit[] = [];

    for (const rule of this.rules) {
      const before = current.length;
      if (before === 0) {
        audits.push({ name: rule.name, before: 0, after: 0, dropped: 0 });
        continue;
      }
      current = current.filter((row) => rule.predicate(row, rule.name));
      const after = current.length;
      audits.push({ name: rule.name, before, after, dropped: before - after });
    }

    return {
      rows: current,
      inputRows,
      outputRows: current.length,
      audits,
    };
  }

  apply<T extends VariantRow>(rows: readonly T[]): T[] {
    return this.applyWithAudit(rows).rows;
  }
}

export function serializeRulesToYaml(rules: readonly RuleSpec[]): string {
  return yaml.dump(rules, { lineWidth: 100, noRefs: true });
}
