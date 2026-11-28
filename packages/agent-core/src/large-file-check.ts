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
 * It takes time in proportion to the file (about 69,000 rows a second, measured 2026-11-28 on a 10,000,000-row CSV:
 * about 2.5 minutes, 235 MB), longer than one relay round trip. So it runs in the background and its verdict is kept per
 * (file version, question shape, profiles): an ask while it runs gets the DuckDB rows with `pending` and how far the check
 * has got; an ask after it ends gets the verdict. The platform serves the rows only on a verdict whose legs all pass.
 * CSV and TSV only: the other formats keep checked:false (their production parse is not a stream this module mirrors).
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
}

interface CheckEntry {
  key: string;
  duck: Promise<{ rows: Rows | null; counters: SpecCounters | null }>;
  progress: FileCheckProgress;
  done: Promise<SelfVerifyResult>;
  result: SelfVerifyResult | null;
  endedAt: number;
  lastAsked: number;
}

/** A check that ended without a verdict (budget, an engine miss, an error) is tried again after this long. */
const RETRY_AFTER_MS = Math.max(1000, Number(process.env.AGENT_LARGE_FILE_CHECK_RETRY_MS) || 10 * 60 * 1000);

const checks = new Map<string, CheckEntry>();
const MAX_KEPT = 32;
const MAX_RUNNING = Math.max(1, Number(process.env.AGENT_LARGE_FILE_CHECKS_AT_ONCE) || 2);
const BATCH = Math.max(100, Number(process.env.AGENT_REALIGN_STREAM_BATCH) || 5000);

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

function runningCount(): number {
  let n = 0;
  for (const e of checks.values()) if (e.result === null) n++;
  return n;
}

function trimKept(): void {
  if (checks.size <= MAX_KEPT) return;
  const ended = [...checks.values()].filter((e) => e.result !== null).sort((a, b) => a.lastAsked - b.lastAsked);
  for (const e of ended) {
    if (checks.size <= MAX_KEPT) break;
    checks.delete(e.key);
  }
}

const NOT_CHECKED = (duck: { rows: Rows | null; counters: SpecCounters | null }): SelfVerifyResult => ({
  checked: false, realignmentClean: false, aggregateSelfVerified: false, jsMatch: false,
  dirtyCastCount: duck.counters ? duck.counters.dirtyCastCount : 0, realignSummary: null,
  rows: duck.rows, counters: duck.counters,
});

/** Stream the file through production's parse into the realigner and the reference aggregate; the verdict at the end. */
async function runCheck(entry: CheckEntry, spec: QuerySpec, fullProfiles: Record<string, ValueProfile | undefined>, filePath: string, sig: string, options: LargeFileCheckOptions = {}): Promise<SelfVerifyResult> {
  const duck = await entry.duck;
  if (!duck.rows || !duck.counters) { entry.progress.ended = 'engine_miss'; return NOT_CHECKED(duck); }
  const profileCount = Object.values(fullProfiles).filter((p) => p != null).length;
  if (profileCount === 0) { entry.progress.ended = 'error'; return NOT_CHECKED(duck); }

  const budgetMs = fileCheckBudgetMs(entry.progress.fileBytes);
  const t0 = Date.now();
  const ext = path.extname(filePath).toLowerCase();
  const realignSummary = freshRealignSummary();
  const jsAgg = makeJsAggAccumulator(spec);
  const ralOpts: RealignBatchOptions = { quarantineMode: 'keep', exampleCap: 5 };
  let names: string[] | null = null;
  let normNames: string[] = [];
  let renamed = false;
  let batch: Rows = [];
  const filters = Array.isArray(spec.filters) ? spec.filters : [];
  if (filters.length > 0 && !options.applyFilters) { entry.progress.ended = 'error'; return NOT_CHECKED(duck); }
  const flush = () => {
    if (!batch.length) return;
    // The realigner sees every row (production repairs a shifted row before any filter reads it); the reference total
    // only the rows the question's filters keep.
    mergeRealignSummary(realignSummary, realignRows(batch, normNames, fullProfiles, ralOpts).summary, 5);
    jsAgg.accumulate(filters.length > 0 ? options.applyFilters!(batch, filters) : batch);
    entry.progress.rowsChecked += batch.length;
    batch = [];
  };
  const controller = new AbortController();
  try {
    for await (const raw of streamCsvRows(filePath, { delimiter: ext === '.tsv' ? '\t' : undefined, signal: controller.signal })) {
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
        if (jsAgg.capExceeded()) { controller.abort(); entry.progress.ended = 'group_cap'; return NOT_CHECKED(duck); }
        if (Date.now() - t0 > budgetMs) { controller.abort(); entry.progress.ended = 'budget'; return NOT_CHECKED(duck); }
        // Let the read server answer other requests between batches.
        await new Promise((r) => setImmediate(r));
      }
    }
    flush();
  } catch {
    entry.progress.ended = 'error';
    return NOT_CHECKED(duck);
  }
  if (jsAgg.capExceeded()) { entry.progress.ended = 'group_cap'; return NOT_CHECKED(duck); }
  // The verdict holds only for the version it read: a file changed while it was read is not checked.
  if (fileVersionSig(filePath) !== sig) { entry.progress.ended = 'file_changed'; return NOT_CHECKED(duck); }

  const jsMatch = aggGroupsMatch(jsAgg.finalize(), duck.rows, spec);
  const realignmentClean = realignSummary.realigned === 0 && realignSummary.suspectedShift === 0;
  entry.progress.ended = 'verdict';
  return {
    checked: true,
    realignmentClean,
    // CSV/TSV only, so no genuine-null divergence (selfVerifyStream's blankDivergence gate is for JSON/Parquet).
    aggregateSelfVerified: jsMatch && duck.counters.dirtyCastCount === 0,
    jsMatch,
    dirtyCastCount: duck.counters.dirtyCastCount,
    realignSummary: {
      total: realignSummary.total, aligned: realignSummary.aligned, realigned: realignSummary.realigned,
      quarantined: realignSummary.quarantined, suspectedShift: realignSummary.suspectedShift,
    },
    rows: duck.rows,
    counters: duck.counters,
  };
}

/**
 * The self-verify result for a file the engine does not hold. Starts the check when none is kept for this
 * (file version, shape, profiles); returns its verdict when it has ended, else the DuckDB rows with `pending`.
 * A check that cannot start (too many running) is reported pending with no rows checked; the next ask starts it.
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
  if (!entry) {
    if (runningCount() >= MAX_RUNNING) {
      // Pending with no rows: the reply says so (selfVerifyPending) and is not marked aggregated, so no reader takes its
      // empty data for "no groups" (query-server.ts). The next ask starts the check when a slot is free.
      return { ...NOT_CHECKED({ rows: null, counters: null }), pending: true, progress: empty };
    }
    const duck = runSpecWithCounters(spec, filePath, duckOpts).catch(() => ({ rows: null, counters: null }));
    const created: CheckEntry = { key, duck, progress: { ...empty }, done: null as unknown as Promise<SelfVerifyResult>, result: null, endedAt: 0, lastAsked: Date.now() };
    created.done = runCheck(created, spec, fullProfiles, filePath, sig, options)
      .catch(async () => { created.progress.ended = 'error'; return NOT_CHECKED(await created.duck); })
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

/** For tests: forget every kept check. */
export function _resetLargeFileChecks(): void {
  checks.clear();
}
