/**
 * Neutral query-spec — contractVersion 2 (Phase 2 of the DuckDB local-passthrough
 * plan). The PLATFORM builds this from its already-parsed Cube.js plan; the AGENT
 * compiles it to engine SQL (DuckDB) and runs it locally, returning only small
 * result rows.
 *
 * It is a strict SUPERSET of the Phase-1 `aggregationSpec` — a plain associative
 * aggregation is the trivial case (no filters/dateTruncs). Resolved transforms
 * (filters, date_trunc) travel as DATA so the agent NEVER reaches back to the
 * platform DB.
 *
 * NOT carried here (by design, per the adversarial review): the AI #7 canonical
 * CASE-WHEN variant-merge. That collapse stays PLATFORM-side via the Phase-5 remap
 * (agent groups by the RAW key, platform re-collapses + re-reduces) — shipping the
 * canonical map as data is the drift-toward-silently-wrong vector we avoid.
 */

export type AggType = 'sum' | 'count' | 'min' | 'max' | 'avg';

export interface SpecAggregation {
  type: AggType;
  /** Source column, or '*' / '1' for COUNT(*). */
  column: string;
  alias: string;
  /** COUNT(DISTINCT col) when true (only meaningful for type 'count'). */
  distinct?: boolean;
}

export type FilterOp =
  | 'equals' | 'notEquals'
  | 'contains' | 'notContains' | 'startsWith' | 'endsWith'
  | 'gt' | 'lt' | 'gte' | 'lte'
  | 'set' | 'notSet';

export interface SpecFilter {
  column: string;
  operator: FilterOp;
  /** Single comparison value. Absent for set/notSet and multi-value filters. */
  value?: string | number;
  /** Multi-value (IN / any-of) for equals/notEquals/contains/notContains/
   *  startsWith/endsWith. Ordered ops (gt/lt/gte/lte) use a single value only. */
  values?: Array<string | number>;
}

export type Granularity = 'day' | 'week' | 'month' | 'quarter' | 'year';

/** A date_trunc applied to a group-by column (the column also appears in groupBy). */
export interface SpecDateTrunc {
  column: string;
  granularity: Granularity;
}

export interface SpecOrder {
  column: string; // a groupBy column or an aggregation alias
  dir: 'asc' | 'desc';
}

/**
 * Per-column value profile the platform ships so the agent can verify column
 * integrity (column-shift detection) IN DuckDB over the file, without paging raw
 * rows back to the platform. A distilled subset of the platform's ValueProfile —
 * exactly what a DuckDB `fits(col, profile)` predicate needs. DATA, never a DB
 * reach-back. OBSERVE-ONLY in Phase 1: the agent emits a verdict in _diag; the
 * platform compares it to the real raw-row realigner and records nothing that
 * gates a serve until the verdict is proven to agree.
 */
export interface SpecColumnProfile {
  column: string;
  /** Adjacent source columns in file order — the only columns a shifted value
   *  could have landed from; used for shift-evidence. */
  neighbors?: string[];
  expectedType?: 'number' | 'integer' | 'date' | 'datetime' | 'boolean' | 'string';
  /** Low-cardinality allowed values (omit for high-cardinality columns). */
  enumValues?: Array<string | number>;
  /** From ValueProfile.patterns.customRegex. */
  regex?: string;
  numericRange?: { min: number; max: number };
}

export interface QuerySpec {
  contractVersion: 2;
  groupBy: string[];
  aggregations: SpecAggregation[];
  filters?: SpecFilter[];
  dateTruncs?: SpecDateTrunc[];
  orderBy?: SpecOrder[];
  limit?: number;
  /** mtime:size fingerprint the platform proved this cube on — staleness guard. */
  expectedFileSig?: string;
  /** Phase-1 column-integrity verification (observe-only): when present, the agent
   *  runs a DuckDB realignment-verification scan over the file and returns the
   *  verdict in _diag.realignment*. Only columns with a CONSTRAINING profile are
   *  sent (pure-string columns can't be shift evidence). */
  profiles?: SpecColumnProfile[];
  /** Self-verify serve path: the FULL platform ValueProfile per source column (keyed by
   *  column), for running the EXACT vendored realigner over DuckDB-streamed rows. Distinct
   *  from the distilled `profiles` (which drives only the cheap observe-only SQL proxy):
   *  the exact `scoreValueAgainstProfile` needs nullRate / primaryType / the patterns object.
   *  Typed loosely (Record<col, unknown>) to keep this contract decoupled from the vendored
   *  integrity module; the agent casts each to ValueProfile. */
  fullProfiles?: Record<string, unknown>;
  /** Self-verify: the platform's `_v2ShapeSig` for this query. The agent echoes it back in
   *  _diag.selfVerifyShapeSig so the platform binds the self-verify streak to the EXACT agg
   *  shape (a SUM proof must not authorize an AVG serve). */
  selfVerifyShapeSig?: string;
  /** Self-verify of a big file (2026-11-29): the counted columns the platform reads as numbers, dates or booleans. The
   *  platform treats a placeholder in such a column as missing before it counts, which the reference total does not, so
   *  the agent counts the values of these columns that are not plain values of their type (`typedCountDirty`); the
   *  platform gives the count only when that is 0. */
  typedCountColumns?: string[];
}
