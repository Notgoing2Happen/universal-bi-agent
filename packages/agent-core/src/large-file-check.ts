/**
 * The self-verify check for a file the in-app DuckDB engine does not hold (2026-11-28).
 *
 * The engine holds a file in a table only up to AGENT_DUCKDB_INMEM_MAX_BYTES (256 MB by default, the Rust side's
 * DEFAULT_INMEM_MAX_BYTES). Above it, each query reads the file from disk, and a direct read has no stable rowid, so
 * selfVerifyStream's keyset stream over "the warm table" cannot run and the check always came back checked:false. The
 * platform therefore never served a big file's DuckDB total, and the raw path refused the file (it is over the line a
 * file may be loaded whole under). So no question about a big desktop file could be answered.
 *
 * For such a file the legs stream the FILE itself, through the production raw read's own parse (csv-parse with
 * legacyCoerce, then normalizeColumnName on the keys: parseCsvFile in query-server.ts), so the exact realigner (Leg 3)
 * and the JS reference aggregate (Leg 1) see exactly the rows production would; Leg 2 (dirty casts) comes from the
 * DuckDB counters as before. That is a stronger check than the warm-table one, whose reference aggregate reads DuckDB's
 * own strings. Memory stays bounded (one batch, plus the reference aggregate's groups).
 *
 * It takes time in proportion to the file (measured 2026-11-28 on a 10,000,000-row CSV outside the agent: about 7 s per
 * 1M rows once the realigner was the platform's current one, 35.7 s with the stale copy), longer than one relay round trip.
 * So it runs in the background and its verdict is kept per (file version, question shape, profiles): an ask while it runs
 * gets `pending` and how far the check has got; an ask after it ends gets the verdict. The platform serves the rows only on
 * a verdict whose legs all pass. CSV and TSV only: the other formats keep checked:false (their production parse is not a
 * stream this module mirrors).
 *
 * Reference figures (2026-11-29, file-reference.ts). The first pass over a file version also keeps reference figures
 * (totals, figures per value of a column, distinct counts, plain-value counts per typed column). A later question they can
 * answer is answered at once: DuckDB's total, compared with the total the figures give (deriveReference), under the
 * realigner's verdict from that pass, with no second pass over the file. Any other question gets its own pass, as before.
 *
 * A count over a column the platform reads as numbers, dates or booleans (spec.typedCountColumns): the platform treats a
 * placeholder there as missing before it counts, and the reference total does not, so the pass also counts the values of
 * those columns that are not plain values of their type (typedCountDirty); the verdict passes only when it is 0.
 */
import * as fs from 'fs';
import * as path from 'path';
import * as crypto from 'crypto';
import type { QuerySpec } from './query-spec';
import type { ValueProfile, RealignBatchOptions } from './integrity/realigner-runtime';
import { realignRows } from './integrity/realigner-runtime';
import { streamCsvRows } from './parsers/stream-csv';
import { normalizeColumnName } from './parsers/normalize';
import {
  runSpecWithCounters, makeJsAggAccumulator, aggGroupsMatch, freshRealignSummary, mergeRealignSummary,
  type SelfVerifyResult, type SpecCounters,
} from './duckdb-engine';
import {
  FileReferenceBuilder, deriveReference, referenceCouldAnswer, typedCountDirtyOf, typedClean, type FileReference,
} from './file-reference';

type Rows = Record<string, unknown>[];

/** The Rust engine's default in-memory size (duckdb_server.rs DEFAULT_INMEM_MAX_BYTES); both read the same env var. */
export const ENGINE_INMEM_MAX_BYTES_DEFAULT = 256 * 1024 * 1024;

/** Does the in-app engine hold this file in a table (so the warm-table stream can run)? */
export function engineHoldsFile(fileBytes: number): boolean {
  const max = Number(process.env.AGENT_DUCKDB_INMEM_MAX_BYTES) || ENGINE_INMEM_MAX_BYTES_DEFAULT;
  return fileBytes <= max;
}

/** The formats whose production parse this module streams. */
export function fileStreamCheckable(filePath: string): boolean {
  const ext = path.extname(filePath).toLowerCase();
  return ext === '.csv' || ext === '.tsv';
}

/**
 * Which check a self-verify request gets: this module's (the file streamed through production's parse, in the
 * background) for a CSV/TSV the engine does not hold OR that is over the line a file may be loaded whole under; the
 * warm-table check (selfVerifyStream) otherwise. A file over the load-whole line has no raw path to fall back on, and the
 * warm-table check's budget (AGENT_REALIGN_STREAM_BUDGET_MS, 12 s) fits only small files, so without this a file between
 * the line (about 50 MB) and the engine's 256 MB would still never verify.
 */
export function usesFileStreamCheck(filePath: string, fileBytes: number, loadWholeLimitBytes: number): boolean {
  if (!fileStreamCheckable(filePath)) return false;
  return !engineHoldsFile(fileBytes) || fileBytes > loadWholeLimitBytes;
}

export interface FileCheckProgress {
  rowsChecked: number;
  fileBytes: number;
  startedAt: number;
  /** null while the check runs; when it ended, why it ended without a verdict (or 'verdict'). */
  ended: null | 'verdict' | 'budget' | 'file_changed' | 'engine_miss' | 'error' | 'group_cap';
}

export interface LargeFileCheckResult extends SelfVerifyResult {
  /** The check is still running: the rows are DuckDB's and are not yet verified. */
  pending: boolean;
  progress: FileCheckProgress;
  /** Where the reference total came from: this question's own pass, or the figures of an earlier pass over this version. */
  source?: 'file-stream' | 'file-reference';
  /** With spec.typedCountColumns: how many of their values (in the rows counted) are not plain values of their type, or
   *  null when it is not known (a column with no profile). */
  typedCountDirty?: number | null;
}

type CheckResult = SelfVerifyResult & { source?: 'file-stream' | 'file-reference'; typedCountDirty?: number | null };

interface CheckEntry {
  key: string;
  duck: Promise<{ rows: Rows | null; counters: SpecCounters | null }>;
  progress: FileCheckProgress;
  done: Promise<CheckResult>;
  result: CheckResult | null;
  endedAt: number;
  lastAsked: number;
}

/** Reference figures for one file version and profiles, built by the first pass over it. */
interface RefEntry {
  key: string;
  progress: FileCheckProgress;
  /** Set when the pass that builds them ended with a verdict over the whole file. */
  reference: FileReference | null;
  realignSummary: SelfVerifyResult['realignSummary'];
  ended: boolean;
  endedAt: number;
  lastAsked: number;
}

/** A check that ended without a verdict (budget, an engine miss, an error) is tried again after this long. */
const RETRY_AFTER_MS = Math.max(1000, Number(process.env.AGENT_LARGE_FILE_CHECK_RETRY_MS) || 10 * 60 * 1000);

const checks = new Map<string, CheckEntry>();
const references = new Map<string, RefEntry>();
const MAX_KEPT = 32;
const MAX_REFERENCES_KEPT = 8;
const MAX_RUNNING = Math.max(1, Number(process.env.AGENT_LARGE_FILE_CHECKS_AT_ONCE) || 2);
const BATCH = Math.max(100, Number(process.env.AGENT_REALIGN_STREAM_BATCH) || 5000);
/**
 * A pass gives the read server's event loop a turn after this much work (2026-11-29). It ran a batch of 5,000 rows between
 * turns (35-70 ms of parse and realigner on one thread), and every other request waits a turn for each piece of file it
 * reads: during two passes a raw read of the 10M-row file took 157.8 s to be refused, where it takes 1.1 s on an idle agent.
 */
const SLICE_MS = Math.max(1, Number(process.env.AGENT_LARGE_FILE_SLICE_MS) || 8);
const giveATurn = () => new Promise<void>((r) => setImmediate(r));

/** The file version a verdict is bound to: mtime and size, the contract a large file already uses (never hashed whole). */
export function fileVersionSig(filePath: string): string | null {
  try {
    const st = fs.statSync(filePath);
    return `${Math.round(st.mtimeMs)}:${st.size}`;
  } catch {
    return null;
  }
}

/** How long a reply waits for DuckDB's total before it says the check is running (the relay's round trip is 30 s). */
const FIRST_REPLY_WAIT_MS = Math.max(0, Number(process.env.AGENT_LARGE_FILE_FIRST_REPLY_MS) || 20_000);

/** DuckDB's own time for the file (it reads it from disk): at least the engine's usual 10 s, else 1 s for each 20 MB. */
export function duckTimeoutMs(fileBytes: number): number {
  return Math.max(10_000, Math.ceil(fileBytes / (20 * 1024 * 1024)) * 1000);
}

/** How long a check may take: in proportion to the file (1 MB a second, well under the measured ~4.5 MB/s), at least a minute. */
export function fileCheckBudgetMs(fileBytes: number): number {
  const override = Number(process.env.AGENT_LARGE_FILE_CHECK_BUDGET_MS);
  if (override > 0) return override;
  return Math.max(60_000, Math.ceil(fileBytes / (1024 * 1024)) * 1000);
}

function keyOf(filePath: string, sig: string, spec: QuerySpec, fullProfiles: Record<string, ValueProfile | undefined>): string {
  const h = crypto.createHash('sha256');
  // The whole spec (its shape, filters and aliases) and the profiles: a verdict answers for exactly these.
  h.update(JSON.stringify({ ...spec, fullProfiles: undefined, expectedFileSig: undefined }));
  h.update('\u0001');
  h.update(JSON.stringify(fullProfiles));
  return `${path.resolve(filePath).toLowerCase()}|${sig}|${h.digest('hex')}`;
}

/** Reference figures answer for a file version and its profiles, whatever the question. */
function refKeyOf(filePath: string, sig: string, fullProfiles: Record<string, ValueProfile | undefined>): string {
  const h = crypto.createHash('sha256').update(JSON.stringify(fullProfiles)).digest('hex');
  return `${path.resolve(filePath).toLowerCase()}|${sig}|${h}`;
}

function runningCount(): number {
  let n = 0;
  for (const e of checks.values()) if (e.result === null) n++;
  return n;
}

function trimKept(): void {
  if (checks.size > MAX_KEPT) {
    const ended = [...checks.values()].filter((e) => e.result !== null).sort((a, b) => a.lastAsked - b.lastAsked);
    for (const e of ended) {
      if (checks.size <= MAX_KEPT) break;
      checks.delete(e.key);
    }
  }
  if (references.size > MAX_REFERENCES_KEPT) {
    const ended = [...references.values()].filter((r) => r.ended).sort((a, b) => a.lastAsked - b.lastAsked);
    for (const r of ended) {
      if (references.size <= MAX_REFERENCES_KEPT) break;
      references.delete(r.key);
    }
  }
}

const NOT_CHECKED = (duck: { rows: Rows | null; counters: SpecCounters | null }): SelfVerifyResult => ({
  checked: false, realignmentClean: false, aggregateSelfVerified: false, jsMatch: false,
  dirtyCastCount: duck.counters ? duck.counters.dirtyCastCount : 0, realignSummary: null,
  rows: duck.rows, counters: duck.counters,
});

/** The profiled type of each of the question's counted typed columns (null: no profile, so its values cannot be vouched for). */
function typedTypesOf(spec: QuerySpec, fullProfiles: Record<string, ValueProfile | undefined>): Array<string | null> {
  return (spec.typedCountColumns || []).map((c) => {
    const t = (fullProfiles[c] as { primaryType?: unknown } | undefined)?.primaryType;
    return typeof t === 'string' ? t : null;
  });
}

/**
 * Stream the file through production's parse into the realigner and the reference aggregate; the verdict at the end.
 * With `ref`, the same pass builds that file version's reference figures, and keeps reading the file for them when this
 * question's own reference aggregate is over its group cap.
 */
async function runCheck(entry: CheckEntry, spec: QuerySpec, fullProfiles: Record<string, ValueProfile | undefined>, filePath: string, sig: string, options: LargeFileCheckOptions, ref: RefEntry | null): Promise<CheckResult> {
  const endRef = (ended: FileCheckProgress['ended']) => {
    if (!ref) return;
    ref.ended = true; ref.endedAt = Date.now(); ref.progress.ended = ended;
  };
  const duck = await entry.duck;
  if (!duck.rows || !duck.counters) { entry.progress.ended = 'engine_miss'; endRef('engine_miss'); return NOT_CHECKED(duck); }
  const profileCount = Object.values(fullProfiles).filter((p) => p != null).length;
  if (profileCount === 0) { entry.progress.ended = 'error'; endRef('error'); return NOT_CHECKED(duck); }

  const budgetMs = fileCheckBudgetMs(entry.progress.fileBytes);
  const t0 = Date.now();
  const ext = path.extname(filePath).toLowerCase();
  const realignSummary = freshRealignSummary();
  const jsAgg = makeJsAggAccumulator(spec);
  const builder = ref ? new FileReferenceBuilder(fullProfiles) : null;
  const typedCols = spec.typedCountColumns || [];
  const typedTypes = typedTypesOf(spec, fullProfiles);
  let typedDirty: number | null = typedTypes.some((t) => t === null) ? null : 0;
  let jsCapped = false;
  const ralOpts: RealignBatchOptions = { quarantineMode: 'keep', exampleCap: 5 };
  let names: string[] | null = null;
  let normNames: string[] = [];
  let renamed = false;
  let batch: Rows = [];
  const filters = Array.isArray(spec.filters) ? spec.filters : [];
  if (filters.length > 0 && !options.applyFilters) { entry.progress.ended = 'error'; endRef('error'); return NOT_CHECKED(duck); }
  const flush = () => {
    if (!batch.length) return;
    // The realigner sees every row (production repairs a shifted row before any filter reads it); so do the reference
    // figures; this question's reference total sees only the rows its filters keep.
    mergeRealignSummary(realignSummary, realignRows(batch, normNames, fullProfiles, ralOpts).summary, 5);
    if (builder) builder.accumulate(batch);
    if (!jsCapped) {
      const kept = filters.length > 0 ? options.applyFilters!(batch, filters) : batch;
      jsAgg.accumulate(kept);
      if (typedDirty !== null) {
        for (const r of kept) for (let i = 0; i < typedCols.length; i++) if (!typedClean(r[typedCols[i]], typedTypes[i])) typedDirty++;
      }
      if (jsAgg.capExceeded()) jsCapped = true;
    }
    entry.progress.rowsChecked += batch.length;
    if (ref) ref.progress.rowsChecked = entry.progress.rowsChecked;
    batch = [];
  };
  const controller = new AbortController();
  let sliceAt = Date.now();
  let sinceLook = 0;
  try {
    for await (const raw of streamCsvRows(filePath, { delimiter: ext === '.tsv' ? '\t' : undefined, signal: controller.signal })) {
      if (++sinceLook >= 256) {
        sinceLook = 0;
        if (Date.now() - sliceAt >= SLICE_MS) { await giveATurn(); sliceAt = Date.now(); }
      }
      if (names === null) {
        // parseCsvFile builds the name map from the first row's keys; so does this.
        names = Object.keys(raw);
        normNames = names.map(normalizeColumnName);
        renamed = names.some((n, i) => n !== normNames[i]);
      }
      let row = raw;
      if (renamed) {
        const out: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(raw)) out[normalizeColumnName(k)] = v;
        row = out;
      }
      batch.push(row);
      if (batch.length >= BATCH) {
        flush();
        if (jsCapped && !builder) { controller.abort(); entry.progress.ended = 'group_cap'; return NOT_CHECKED(duck); }
        if (Date.now() - t0 > budgetMs) { controller.abort(); entry.progress.ended = 'budget'; endRef('budget'); return NOT_CHECKED(duck); }
        // Let the read server answer other requests after the batch's realigner and totals, too.
        await giveATurn();
        sliceAt = Date.now();
      }
    }
    flush();
  } catch {
    entry.progress.ended = 'error';
    endRef('error');
    return NOT_CHECKED(duck);
  }
  // The verdict holds only for the version it read: a file changed while it was read is not checked.
  if (fileVersionSig(filePath) !== sig) { entry.progress.ended = 'file_changed'; endRef('file_changed'); return NOT_CHECKED(duck); }

  const summary = {
    total: realignSummary.total, aligned: realignSummary.aligned, realigned: realignSummary.realigned,
    quarantined: realignSummary.quarantined, suspectedShift: realignSummary.suspectedShift,
  };
  if (ref && builder) {
    ref.reference = builder.finish();
    ref.realignSummary = summary;
    endRef('verdict');
  }
  if (jsCapped) { entry.progress.ended = 'group_cap'; return NOT_CHECKED(duck); }
  const jsMatch = aggGroupsMatch(jsAgg.finalize(), duck.rows, spec);
  const realignmentClean = realignSummary.realigned === 0 && realignSummary.suspectedShift === 0;
  entry.progress.ended = 'verdict';
  return {
    checked: true,
    realignmentClean,
    // CSV/TSV only, so no genuine-null divergence (selfVerifyStream's blankDivergence gate is for JSON/Parquet).
    aggregateSelfVerified: jsMatch && duck.counters.dirtyCastCount === 0 && (typedCols.length === 0 || typedDirty === 0),
    jsMatch,
    dirtyCastCount: duck.counters.dirtyCastCount,
    realignSummary: summary,
    rows: duck.rows,
    counters: duck.counters,
    source: 'file-stream',
    ...(typedCols.length ? { typedCountDirty: typedDirty } : {}),
  };
}

/** A question the reference figures answer: DuckDB's total now, checked against the total the figures give. */
async function answerFromReference(ref: RefEntry, js: Rows, spec: QuerySpec, filePath: string, sig: string, duckOpts: { timeoutMs: number }): Promise<LargeFileCheckResult> {
  const progress = { ...ref.progress };
  const duck = await runSpecWithCounters(spec, filePath, duckOpts).catch(() => ({ rows: null, counters: null }));
  if (!duck.rows || !duck.counters) {
    return { ...NOT_CHECKED(duck), pending: false, progress: { ...progress, ended: 'engine_miss' }, source: 'file-reference' };
  }
  // The figures are for the version that pass read: a file changed since is a new version, with figures of its own.
  if (fileVersionSig(filePath) !== sig) {
    references.delete(ref.key);
    return { ...NOT_CHECKED(duck), pending: false, progress: { ...progress, ended: 'file_changed' }, source: 'file-reference' };
  }
  const typedCols = spec.typedCountColumns || [];
  const typedDirty = typedCountDirtyOf(ref.reference as FileReference, typedCols);
  const jsMatch = aggGroupsMatch(js, duck.rows, spec);
  const rs = ref.realignSummary as NonNullable<SelfVerifyResult['realignSummary']>;
  return {
    checked: true,
    realignmentClean: rs.realigned === 0 && rs.suspectedShift === 0,
    aggregateSelfVerified: jsMatch && duck.counters.dirtyCastCount === 0 && (typedCols.length === 0 || typedDirty === 0),
    jsMatch,
    dirtyCastCount: duck.counters.dirtyCastCount,
    realignSummary: { ...rs },
    rows: duck.rows,
    counters: duck.counters,
    pending: false,
    progress,
    source: 'file-reference',
    ...(typedCols.length ? { typedCountDirty: typedDirty } : {}),
  };
}

/**
 * The self-verify result for a file the engine does not hold. In order: a kept verdict for this exact question; an
 * answer from the reference figures of an earlier pass over this file version; a wait for figures still being built that
 * will answer it; else its own pass (the first pass over a version also builds the figures). While a pass runs, the reply
 * is `pending` (with DuckDB's rows when they are back within FIRST_REPLY_WAIT_MS). A pass that cannot start (too many
 * running) is reported pending with no rows checked; the next ask starts it.
 */
export interface LargeFileCheckOptions {
  /**
   * The read server's own filter evaluation (query-server.ts applyFilters: the platform's applyFiltersInMemory, dates read
   * in UTC), passed in so this module does not import the read server. The reference total applies the question's filters
   * with it, after the realigner has seen every row, as production does (2026-11-28): without it the reference totalled
   * every row, never equalled DuckDB's filtered total, and no filtered question could pass.
   */
  applyFilters?: (rows: Rows, filters: unknown[]) => Rows;
}

export async function selfVerifyLargeFile(
  spec: QuerySpec,
  fullProfiles: Record<string, ValueProfile | undefined>,
  filePath: string,
  options: LargeFileCheckOptions = {},
): Promise<LargeFileCheckResult> {
  const sig = fileVersionSig(filePath);
  const fileBytes = sig ? Number(sig.split(':')[1]) : 0;
  const empty: FileCheckProgress = { rowsChecked: 0, fileBytes, startedAt: Date.now(), ended: null };
  const duckOpts = { timeoutMs: duckTimeoutMs(fileBytes) };
  if (!sig || !fileStreamCheckable(filePath)) {
    const duck = await runSpecWithCounters(spec, filePath, duckOpts).catch(() => ({ rows: null, counters: null }));
    return { ...NOT_CHECKED(duck), pending: false, progress: { ...empty, ended: 'error' } };
  }
  const key = keyOf(filePath, sig, spec, fullProfiles);
  let entry = checks.get(key);
  if (entry && entry.result && entry.progress.ended !== 'verdict' && Date.now() - entry.endedAt > RETRY_AFTER_MS) {
    checks.delete(key);
    entry = undefined;
  }
  // 1. A kept verdict for this exact question.
  if (entry && entry.result) {
    entry.lastAsked = Date.now();
    return { ...entry.result, pending: false, progress: { ...entry.progress } };
  }
  const refKey = refKeyOf(filePath, sig, fullProfiles);
  let ref = references.get(refKey);
  if (ref && ref.ended && !ref.reference && Date.now() - ref.endedAt > RETRY_AFTER_MS) {
    references.delete(refKey);
    ref = undefined;
  }
  if (!entry && ref) {
    // 2. Figures from an earlier pass over this version that answer it: DuckDB's total, checked against them now.
    if (ref.reference) {
      const js = deriveReference(ref.reference, spec, options.applyFilters);
      if (js) {
        ref.lastAsked = Date.now();
        return answerFromReference(ref, js, spec, filePath, sig, duckOpts);
      }
    // 3. Figures still being built that will answer it: wait for them, with no second pass over the file.
    } else if (!ref.ended && referenceCouldAnswer(spec, fullProfiles) && (!spec.filters?.length || options.applyFilters)) {
      ref.lastAsked = Date.now();
      return { ...NOT_CHECKED({ rows: null, counters: null }), pending: true, progress: { ...ref.progress }, source: 'file-reference' };
    }
  }
  // 4. Its own pass; the first pass over a version also builds the figures.
  if (!entry) {
    if (runningCount() >= MAX_RUNNING) {
      // Pending with no rows: the reply says so (selfVerifyPending) and is not marked aggregated, so no reader takes its
      // empty data for "no groups" (query-server.ts). The next ask starts the check when a slot is free.
      return { ...NOT_CHECKED({ rows: null, counters: null }), pending: true, progress: empty };
    }
    const duck = runSpecWithCounters(spec, filePath, duckOpts).catch(() => ({ rows: null, counters: null }));
    const created: CheckEntry = { key, duck, progress: { ...empty }, done: null as unknown as Promise<CheckResult>, result: null, endedAt: 0, lastAsked: Date.now() };
    let building: RefEntry | null = null;
    if (!ref) {
      building = { key: refKey, progress: { ...empty }, reference: null, realignSummary: null, ended: false, endedAt: 0, lastAsked: Date.now() };
      references.set(refKey, building);
    }
    created.done = runCheck(created, spec, fullProfiles, filePath, sig, options, building)
      .catch(async () => {
        created.progress.ended = 'error';
        if (building && !building.ended) { building.ended = true; building.endedAt = Date.now(); building.progress.ended = 'error'; }
        return NOT_CHECKED(await created.duck);
      })
      .then((r) => { created.result = r; created.endedAt = Date.now(); trimKept(); return r; });
    checks.set(key, created);
    entry = created;
  }
  entry.lastAsked = Date.now();
  if (entry.result) return { ...entry.result, pending: false, progress: { ...entry.progress } };
  // A reply goes back through the platform's relay, whose round trip is 30 s: wait for DuckDB's total only so long, and
  // otherwise say the check is running with no rows yet.
  const duck = await Promise.race([
    entry.duck,
    new Promise<null>((r) => setTimeout(() => r(null), FIRST_REPLY_WAIT_MS)),
  ]);
  return { ...NOT_CHECKED(duck || { rows: null, counters: null }), pending: true, progress: { ...entry.progress } };
}

/** For tests: forget every kept check and every kept set of reference figures. */
export function _resetLargeFileChecks(): void {
  checks.clear();
  references.clear();
}
