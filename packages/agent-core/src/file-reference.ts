/**
 * Reference figures for a big file, kept from one pass over it (2026-11-29).
 *
 * The check of a big file (large-file-check.ts) streams the whole file through production's parse into the exact realigner
 * and a JS reference total for ONE question shape, then compares DuckDB's answer with it. Almost all of the pass is reading
 * the file and realigning it (about 7 s per 1M rows on the 10M-row size-test file); the reference total of one shape is
 * about 0.1 s of it. So the same pass keeps figures from which the reference total of many later shapes follows, by the
 * reference accumulator's own rules (makeJsAggAccumulator in duckdb-engine.ts):
 *
 *   - over every row: the row count, and per profiled column the non-null count, the sum, the minimum and maximum, the
 *     average's parts, and the distinct values;
 *   - per value of each profiled column with few enough values: the row count, every column's non-null count, and the
 *     number columns' sums, minimums, maximums and average parts;
 *   - per profiled number, date or boolean column, how many values are not a plain value of that type (typedDirty).
 *
 * The figures are bounded so the pass stays within the desktop's memory: groups per column (REFERENCE_GROUP_CAP), grouped
 * columns times number columns (REFERENCE_WORK_CAP: the per-row work), and distinct values over all columns
 * (REFERENCE_DISTINCT_TOTAL_CAP). A column past a bound keeps no such figures, and a question that needs them gets its own
 * pass, as every question did before.
 *
 * deriveReference answers a question whose groups and filters fall on one column (or on none), exactly as the accumulator
 * would over the same rows, or returns null. One difference in arithmetic: a filtered total adds up the kept groups' sums,
 * not the rows in file order, which can move a sum of fractions in its last digits; the comparison with DuckDB allows for
 * that (aggGroupsMatch: 1e-6 plus 1e-12 of the value), as it does for DuckDB's own order of addition.
 */
import type { QuerySpec, SpecAggregation, SpecFilter } from './query-spec';

type Rows = Record<string, unknown>[];
type ApplyFilters = (rows: Rows, filters: unknown[]) => Rows;

const envInt = (name: string, fallback: number) => Math.max(1, Number(process.env[name]) || fallback);
/** Groups kept per column; a column with more values keeps none. */
export const REFERENCE_GROUP_CAP = envInt('AGENT_REFERENCE_GROUP_CAP', 20_000);
/** Grouped columns times number columns: each row updates that many group figures. */
export const REFERENCE_WORK_CAP = envInt('AGENT_REFERENCE_WORK_CAP', 64);
/** Distinct values kept over all columns together; past it, the column holding the most is let go. */
export const REFERENCE_DISTINCT_TOTAL_CAP = envInt('AGENT_REFERENCE_DISTINCT_TOTAL_CAP', 2_500_000);

/** The column types whose counts the platform reads after removing placeholders (`_selfVerifyEligibility`, TYPED). */
const TYPED = new Set(['number', 'integer', 'date', 'datetime', 'boolean']);
const NUMERIC = new Set(['number', 'integer']);

/** The accumulator's state for one column: count(col), sum, avg and min/max as makeJsAggAccumulator keeps them. */
interface ColState { nonNull: number; sum: number; avgNum: number; avgCnt: number; min: number; max: number; hasNum: boolean }
const fresh = (): ColState => ({ nonNull: 0, sum: 0, avgNum: 0, avgCnt: 0, min: Infinity, max: -Infinity, hasNum: false });

interface GroupState {
  total: number;
  /** The first value seen in the group, to evaluate a filter on (every value of a group prints the same). */
  rep: unknown;
  /** What kind of value it is: a filter reads a number, a string and a boolean that print alike differently. */
  kind: string;
  /** The group holds more than one kind of value (null and '', or true and 'true'): a filter on it cannot be derived. */
  mixed: boolean;
  /** Per column: full figures for a number column, the non-null count alone for any other. */
  cols: ColState[];
}

export interface FileReference {
  columns: string[];
  index: Map<string, number>;
  types: Array<string | null>;
  /** Number columns: the only ones whose sum, minimum, maximum and average a group keeps. */
  numeric: boolean[];
  total: number;
  base: ColState[];
  /** Per column: its groups, or null when it was past a bound. */
  groups: Array<Map<string, GroupState> | null>;
  /** Per column: its distinct count, or null when it was past a bound. */
  distinct: Array<number | null>;
  /** Per typed column (null for others): how many values are not a plain value of the column's type. */
  typedDirty: Array<number | null>;
}

/** The accumulator's group and distinct key: COALESCE(col, '') as text. */
const keyVal = (v: unknown): string => (v == null ? '' : String(v));

/**
 * parseFloat(v) as the accumulator reads it. For a number that is the number itself (JavaScript prints a number so that it
 * reads back exactly), except that -0 prints as "0"; anything else goes through parseFloat as it does there.
 */
function num(v: unknown): number {
  if (typeof v === 'number') return v === 0 ? 0 : v;
  return parseFloat(v as string);
}

const kindOf = (v: unknown): string => (v === null ? 'null' : v === undefined ? 'undefined' : typeof v);

/** Is this value, as production's parse reads it, a plain value of the column's type (one the platform counts as is)? */
export function typedClean(v: unknown, type: string | null): boolean {
  switch (type) {
    case 'number': case 'integer':
      return typeof v === 'number' && Number.isFinite(v);
    case 'boolean':
      return typeof v === 'boolean';
    case 'date': {
      if (typeof v !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(v)) return false;
      const t = Date.parse(`${v}T00:00:00Z`);
      return !Number.isNaN(t) && new Date(t).toISOString().slice(0, 10) === v;
    }
    default:
      // datetime and any other type: no plain form is known, so a count of it is not given.
      return false;
  }
}

function update(s: ColState, v: unknown, n: number): void {
  if (v != null) s.nonNull++;
  s.sum += n || 0;
  if (v != null && v !== '') { s.avgNum += n || 0; s.avgCnt++; }
  if (!Number.isNaN(n)) { s.hasNum = true; if (n < s.min) s.min = n; if (n > s.max) s.max = n; }
}

function merge(into: ColState, s: ColState): void {
  into.nonNull += s.nonNull;
  into.sum += s.sum;
  into.avgNum += s.avgNum;
  into.avgCnt += s.avgCnt;
  if (s.hasNum) { into.hasNum = true; if (s.min < into.min) into.min = s.min; if (s.max > into.max) into.max = s.max; }
}

export class FileReferenceBuilder {
  private readonly columns: string[];
  private readonly types: Array<string | null>;
  private readonly numeric: boolean[];
  private readonly numericCount: number;
  private total = 0;
  private readonly base: ColState[];
  private readonly groups: Array<Map<string, GroupState> | null>;
  private readonly distinct: Array<Set<string> | null>;
  private distinctHeld = 0;
  private readonly typedDirty: Array<number | null>;

  constructor(fullProfiles: Record<string, unknown>) {
    this.columns = Object.keys(fullProfiles).filter((c) => fullProfiles[c] != null).sort();
    this.types = this.columns.map((c) => {
      const t = (fullProfiles[c] as { primaryType?: unknown }).primaryType;
      return typeof t === 'string' ? t : null;
    });
    this.numeric = this.types.map((t) => t !== null && NUMERIC.has(t));
    this.numericCount = Math.max(1, this.numeric.filter(Boolean).length);
    this.base = this.columns.map(fresh);
    this.groups = this.columns.map(() => new Map());
    this.distinct = this.columns.map(() => new Set());
    this.typedDirty = this.types.map((t) => (t && TYPED.has(t) ? 0 : null));
  }

  accumulate(rows: Rows): void {
    const cols = this.columns;
    const width = cols.length;
    const numeric = this.numeric;
    const vals: unknown[] = new Array(width);
    const nums: number[] = new Array(width);
    const keys: string[] = new Array(width);
    for (const row of rows) {
      this.total++;
      for (let i = 0; i < width; i++) {
        const v = row[cols[i]];
        vals[i] = v;
        nums[i] = num(v);
        keys[i] = keyVal(v);
        update(this.base[i], v, nums[i]);
        const d = this.distinct[i];
        if (d) {
          const before = d.size;
          d.add(keys[i]);
          if (d.size > before) this.distinctHeld++;
        }
        const td = this.typedDirty[i];
        if (td !== null && !typedClean(v, this.types[i])) this.typedDirty[i] = td + 1;
      }
      for (let i = 0; i < width; i++) {
        const gm = this.groups[i];
        if (!gm) continue;
        const k = keys[i];
        let g = gm.get(k);
        if (!g) {
          if (gm.size >= REFERENCE_GROUP_CAP) { this.groups[i] = null; continue; }
          g = { total: 0, rep: vals[i], kind: kindOf(vals[i]), mixed: false, cols: cols.map(fresh) };
          gm.set(k, g);
        } else if (!g.mixed && kindOf(vals[i]) !== g.kind) {
          g.mixed = true;
        }
        g.total++;
        const gc = g.cols;
        for (let j = 0; j < width; j++) {
          if (numeric[j]) update(gc[j], vals[j], nums[j]);
          else if (vals[j] != null) gc[j].nonNull++;
        }
      }
    }
    this.keepWithinBounds();
  }

  /** After each batch: let go of the column holding the most distinct values, or the grouped column with the most groups. */
  private keepWithinBounds(): void {
    while (this.distinctHeld > REFERENCE_DISTINCT_TOTAL_CAP) {
      let worst = -1;
      for (let i = 0; i < this.distinct.length; i++) {
        const d = this.distinct[i];
        if (d && (worst < 0 || d.size > (this.distinct[worst] as Set<string>).size)) worst = i;
      }
      if (worst < 0) break;
      this.distinctHeld -= (this.distinct[worst] as Set<string>).size;
      this.distinct[worst] = null;
    }
    for (;;) {
      const grouped = this.groups.map((g, i) => (g ? i : -1)).filter((i) => i >= 0);
      if (grouped.length * this.numericCount <= REFERENCE_WORK_CAP) break;
      const worst = grouped.reduce((a, b) => ((this.groups[b] as Map<string, GroupState>).size > (this.groups[a] as Map<string, GroupState>).size ? b : a));
      this.groups[worst] = null;
    }
  }

  finish(): FileReference {
    return {
      columns: this.columns,
      index: new Map(this.columns.map((c, i) => [c, i])),
      types: this.types,
      numeric: this.numeric,
      total: this.total,
      base: this.base,
      groups: this.groups,
      distinct: this.distinct.map((d) => (d ? d.size : null)),
      typedDirty: this.typedDirty,
    };
  }
}

const isCountStar = (a: SpecAggregation) => a.type === 'count' && (a.column === '*' || a.column === '1');

/** One aggregation's value from a column state, as the accumulator's finalize gives it; undefined when not derivable. */
function aggValue(a: SpecAggregation, total: number, s: ColState | undefined, full: boolean, distinct: number | null | undefined): number | null | undefined {
  if (isCountStar(a)) return total;
  if (!s) return undefined;
  if (a.type === 'count') return a.distinct ? (distinct == null ? undefined : distinct) : s.nonNull;
  if (!full) return undefined;
  switch (a.type) {
    case 'sum': return s.sum;
    case 'avg': return s.avgCnt > 0 ? s.avgNum / s.avgCnt : null;
    case 'min': return s.hasNum ? s.min : null;
    case 'max': return s.hasNum ? s.max : null;
    default: return undefined;
  }
}

/** The one column a question's filters read, or null when they read more than one or a value map (another column). */
function filterColumn(filters: SpecFilter[]): string | null {
  let col: string | null = null;
  for (const f of filters) {
    if ((f as { caseWhenSpec?: unknown }).caseWhenSpec) return null;
    if (col === null) col = f.column;
    else if (f.column !== col) return null;
  }
  return col;
}

/**
 * Could reference figures answer this shape at all (before knowing which columns stayed within the bounds)? No date
 * grouping, at most one group-by column, filters on at most one column and grouped by it if grouped at all, every
 * aggregation over a profiled column, and a distinct count only over the whole file.
 */
export function referenceCouldAnswer(spec: QuerySpec, fullProfiles: Record<string, unknown>): boolean {
  if (spec.dateTruncs && spec.dateTruncs.length) return false;
  const groupBy = spec.groupBy || [];
  const aggs = spec.aggregations || [];
  const filters = spec.filters || [];
  if (groupBy.length > 1 || aggs.length === 0) return false;
  const profiled = (c: string) => fullProfiles[c] != null;
  if (groupBy.length && !profiled(groupBy[0])) return false;
  if (filters.length) {
    const fc = filterColumn(filters);
    if (fc === null || !profiled(fc)) return false;
    if (groupBy.length && groupBy[0] !== fc) return false;
  }
  for (const a of aggs) {
    if (isCountStar(a)) continue;
    if (!profiled(a.column)) return false;
    if (a.type === 'count' && a.distinct && (groupBy.length || filters.length)) return false;
  }
  return true;
}

/**
 * The reference total of this question from the figures: the rows makeJsAggAccumulator's finalize would give over the rows
 * its filters keep, or null when the figures cannot answer it (see referenceCouldAnswer; also a column past a bound, a sum,
 * minimum, maximum or average by group of a column that is not a number column, a group holding more than one kind of
 * value under a filter, or a filter with no evaluator).
 */
export function deriveReference(ref: FileReference, spec: QuerySpec, applyFilters?: ApplyFilters): Rows | null {
  const profiles: Record<string, unknown> = Object.fromEntries(ref.columns.map((c) => [c, true]));
  if (!referenceCouldAnswer(spec, profiles)) return null;
  const groupBy = spec.groupBy || [];
  const aggs = spec.aggregations || [];
  const filters = spec.filters || [];
  if (filters.length && !applyFilters) return null;
  const at = (c: string) => ref.index.get(c) as number;
  const row = (total: number, states: ColState[], base: boolean): Record<string, unknown> | null => {
    const out: Record<string, unknown> = {};
    for (const a of aggs) {
      const i = isCountStar(a) ? -1 : at(a.column);
      const v = i < 0
        ? aggValue(a, total, undefined, true, undefined)
        : aggValue(a, total, states[i], base || ref.numeric[i], base ? ref.distinct[i] : undefined);
      if (v === undefined) return null;
      out[a.alias] = v;
    }
    return out;
  };

  if (!groupBy.length && !filters.length) {
    const r = row(ref.total, ref.base, true);
    if (!r) return null;
    return ref.total === 0 ? [] : [r];
  }
  const col = groupBy.length ? groupBy[0] : filterColumn(filters)!;
  const groups = ref.groups[at(col)];
  if (!groups) return null;
  let kept = [...groups.entries()];
  if (filters.length) {
    const out: Array<[string, GroupState]> = [];
    for (const [k, g] of kept) {
      if (g.mixed) return null;
      if (applyFilters!([{ [col]: g.rep }], filters).length === 1) out.push([k, g]);
    }
    kept = out;
  }
  if (groupBy.length) {
    const rows: Rows = [];
    for (const [k, g] of kept) {
      const r = row(g.total, g.cols, false);
      if (!r) return null;
      rows.push({ [col]: k, ...r });
    }
    return rows;
  }
  let total = 0;
  const states = ref.columns.map(fresh);
  for (const [, g] of kept) {
    total += g.total;
    for (let i = 0; i < states.length; i++) merge(states[i], g.cols[i]);
  }
  const r = row(total, states, false);
  if (!r) return null;
  return total === 0 ? [] : [r];
}

/** How many values of the question's counted typed columns are not plain values of their type (null: not known). */
export function typedCountDirtyOf(ref: FileReference, columns: string[] | undefined): number | null {
  if (!columns || !columns.length) return 0;
  let n = 0;
  for (const c of columns) {
    const i = ref.index.get(c);
    const d = i === undefined ? null : ref.typedDirty[i];
    if (d == null) return null;
    n += d;
  }
  return n;
}
