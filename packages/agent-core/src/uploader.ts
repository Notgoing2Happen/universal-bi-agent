/**
 * Agent Schema Uploader
 *
 * Parses local files and sends **schema metadata only** to the platform.
 * The full file stays on the user's machine — zero data uploaded.
 *
 * Flow:
 * 1. Parse file locally (CSV, Excel, JSON)
 * 2. Extract column names, types, and ~10 sample values per column
 * 3. Compute schema hash for change detection
 * 4. POST schema metadata to /api/agent/sync (JSON, not multipart)
 * 5. Platform runs AI mapping on the metadata
 * 6. Sample values used in-memory for mapping, then discarded
 */

import * as fs from 'fs';
import * as path from 'path';
import * as crypto from 'crypto';
import { AgentConfig } from './config';
import { recordSync, getFileState, removeFileState, loadState, saveState, canonicalPathKey, computeFileHash } from './state';
import { loadWholeLimit, describeLoadWholeLimit } from './load-limit';
import { normalizeColumnName, parseCsvLine, streamCsvRows, streamJsonRows, reservoirSampleWithColumnDiscovery } from './parsers';

export interface UploadResult {
  success: boolean;
  unchanged?: boolean;
  connectionId?: string;
  isNew?: boolean;
  error?: string;
  retries?: number;
}

interface ParsedColumn {
  name: string;
  type: string;
  samples: unknown[];
}

interface TableStructureDecision {
  selectedSheet: string;
  headerRowIdx: number;
  dataStartRowIdx: number;
  dataEndRowIdx: number | null;
  delimiter?: ',' | ';' | '|' | '\t';
  confidence: number;
  reasoning: string;
  needsUserConfirmation: boolean;
}

const SAMPLE_ROWS = 10;

/**
 * Sample column values for AI #1 mapping. Replaces the original
 * first-N-rows pattern across CSV/JSON/Excel paths.
 *
 * Why: the platform's AI #1 maps columns based on per-column sample values
 * (column name + samples + table context). The OLD agent behavior took the
 * first N rows verbatim, which for sparse columns gives mostly null/empty
 * values. Result: AI #1 sees 1 non-null value and has to make a 40%-
 * confidence guess based on whatever that 1 value happens to be — and that
 * value can be unrepresentative or even a row-level data entry error.
 *
 * The fix mirrors the web-upload path's `parseFileForMapping` logic in
 * `packages/connectors/src/local-files/index.ts`:
 *   1. Gather ALL non-empty values for the column (across the full dataset)
 *   2. Fisher-Yates shuffle so samples are representative, not the first-N
 *   3. Take up to N (default 10) samples
 *
 * For sparse columns with fewer than N non-empty values total, returns
 * what's available. The platform's AI #1 already handles low-sample cases
 * by lowering confidence — getting fewer real samples is still strictly
 * better than getting N samples polluted with nulls.
 *
 * Surfaced 2026-05-30: Global_Health_Lab `location_details` column where
 * 9 of 10 first-N samples were null and the one populated value
 * ("CAS: 1129-30-2") was a row-level data error. See platform memory
 * `project_local_file_sampler_bug.md`.
 */
function sampleColumnValues(allValues: unknown[]): unknown[] {
  const nonEmpty = allValues.filter(
    (v) => v !== null && v !== undefined && String(v).trim() !== '',
  );
  // Fisher-Yates shuffle in place on a copy
  const shuffled = [...nonEmpty];
  for (let i = shuffled.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [shuffled[i], shuffled[j]] = [shuffled[j], shuffled[i]];
  }
  return shuffled.slice(0, SAMPLE_ROWS);
}

/**
 * Ask the platform's AI #10 endpoint to decide how to parse this tabular
 * file: which sheet (Excel), which header row, which delimiter (CSV-family).
 *
 * Returns null if the platform isn't reachable, the AI fails, or the agent
 * config doesn't have credentials. Callers fall back to heuristic parsing.
 */
async function getStructureDecisionFromAI(
  input: { excelBuffer?: Buffer; headText?: string },
  fileType: 'csv' | 'excel' | 'tsv' | 'json',
  fileName: string,
  contentHash: string,
  config: AgentConfig,
): Promise<TableStructureDecision | null> {
  if (!config.platformUrl || !config.apiKey) return null;
  if (fileType === 'json') return null; // JSON has its own structure, not tabular

  type RawSheet = { name: string; rows: unknown[][] };
  let sheets: RawSheet[];
  let rawTextSample: string | undefined;

  if (fileType === 'excel') {
    const XLSX = require('xlsx');
    if (!input.excelBuffer) return null;
    const workbook = XLSX.read(input.excelBuffer, { type: 'buffer' });
    const sheetNames: string[] = workbook.SheetNames || [];
    sheets = sheetNames.map((name: string) => ({
      name,
      rows: (XLSX.utils.sheet_to_json(workbook.Sheets[name], {
        header: 1,
        defval: null,
        raw: false,
      }) as unknown[][]).slice(0, 30),
    }));
  } else {
    // CSV / TSV / delimited — read first 30 lines and pre-split optimistically
    // Only the file's HEAD is read (readHeadText): the whole file was once read and turned into one string here,
    // which no file over V8's string limit (~512 MB) survives, whatever maxFileSize says (2026-11-28).
    const text = (input.headText ?? '').replace(/^﻿/, '');
    rawTextSample = text.slice(0, 2000);
    const lines = text.split(/\r?\n/).filter(l => l.length > 0).slice(0, 30);
    // Pre-split by comma; AI will detect actual delimiter from rawTextSample
    sheets = [{ name: 'default', rows: lines.map(l => parseCsvLine(l)) }];
  }

  try {
    const url = `${config.platformUrl.replace(/\/$/, '')}/api/agent/detect-table-structure`;
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Authorization': `Bearer ${config.apiKey}`,
      },
      body: JSON.stringify({ fileType, fileName, contentHash, sheets, rawTextSample }),
    });
    if (!res.ok) {
      console.warn(`[AI #10] Platform returned ${res.status} — falling back to heuristic for ${fileName}`);
      return null;
    }
    const json = await res.json() as { decision: TableStructureDecision; fromCache?: boolean; fallback?: boolean };
    if (json.fallback) {
      console.warn(`[AI #10] Platform returned fallback decision (low confidence) for ${fileName}`);
    }
    console.log(
      `[AI #10] ${fileName}: sheet="${json.decision.selectedSheet}" ` +
      `header=row${json.decision.headerRowIdx} ` +
      (json.decision.delimiter ? `delim="${json.decision.delimiter === '\t' ? '\\t' : json.decision.delimiter}" ` : '') +
      `conf=${json.decision.confidence.toFixed(2)}` +
      (json.fromCache ? ' (cached)' : ''),
    );
    return json.decision;
  } catch (err) {
    console.warn(`[AI #10] Network error for ${fileName} — falling back to heuristic:`, err instanceof Error ? err.message : err);
    return null;
  }
}

/** Coerce a string sample value into number/boolean/string. */
function coerceValue(val: string | unknown): unknown {
  if (val === null || val === undefined) return null;
  if (typeof val !== 'string') return val;
  const trimmed = val.trim();
  if (trimmed === '') return null;
  const num = Number(trimmed);
  if (!isNaN(num) && /^-?[\d.,]+$/.test(trimmed)) return num;
  if (trimmed.toLowerCase() === 'true') return true;
  if (trimmed.toLowerCase() === 'false') return false;
  return trimmed;
}

/** Split a delimited line by an arbitrary single-character delimiter. */
function splitByDelimiter(line: string, delim: string): string[] {
  if (delim === ',') return parseCsvLine(line);
  // Other delimiters typically don't quote — simple split is fine for TSV/pipe/semicolon
  return line.split(delim).map(s => s.trim());
}

/**
 * Parse a CSV file and extract schema + sample values.
 *
 * When `decision` is provided (from AI #10), uses its delimiter, header
 * row index, and data range. Otherwise falls back to the original behavior
 * (row 0 = header, comma delimiter).
 */
async function parseCsvSchema(
  filePath: string,
  decision?: TableStructureDecision | null,
): Promise<{ columns: ParsedColumn[]; rowCount: number }> {
  // Phase 2b (2026-06-08): streaming + reservoir sampling. Pre-fix this
  // function loaded the full buffer + split into all lines + parsed every
  // row's cells into a 2D array — peak memory ~3-4× file size on a 50MB
  // CSV. Post-fix peak is bounded by reservoir size (k=100 rows × N cols).
  //
  // AI #10's headerRowIdx/dataStartRowIdx/dataEndRowIdx map to csv-parse's
  // from_line/to_line:
  //   - fromLine = headerRowIdx + 1 (1-indexed). csv-parse treats that
  //     line as the header when columns: true (so caller is implicitly
  //     setting "header is here, data starts on next line").
  //   - toLine = dataEndRowIdx + 1 if set (caps where parsing stops).
  // This narrows the legacy headerRowIdx/dataStartRowIdx pair to a single
  // semantic (header IS at headerRowIdx; data ROW i+1) — the old
  // dataStartRowIdx field is unused but kept on the type for back-compat.
  const delimiter = decision?.delimiter || ',';
  const headerRowIdx = decision?.headerRowIdx ?? 0;
  const dataEndRowIdx = decision?.dataEndRowIdx ?? null;

  const streamOpts: Parameters<typeof streamCsvRows>[1] = {
    delimiter,
    coerceTypes: true,
    // csv-parse from_line is 1-indexed. headerRowIdx is 0-indexed.
    fromLine: headerRowIdx + 1,
    ...(dataEndRowIdx !== null ? { toLine: dataEndRowIdx + 1 } : {}),
  };

  // Drive the stream through reservoirSampleWithColumnDiscovery — same
  // utility used by the JSON path (Phase 2a). The reservoir keeps a
  // uniform random sample bounded by SCHEMA_SAMPLE_RESERVOIR_SIZE; the
  // column-name set is built from the FIRST row's keys (csv-parse
  // columns:true gives every row the same key set, so the column-discovery
  // is effectively first-row-wins for CSV, unlike JSON's heterogeneous
  // schemas).
  let result: Awaited<ReturnType<typeof reservoirSampleWithColumnDiscovery>>;
  try {
    result = await reservoirSampleWithColumnDiscovery(
      streamCsvRows(filePath, streamOpts),
      SCHEMA_SAMPLE_RESERVOIR_SIZE,
    );
  } catch (err) {
    // Stream-level error (csv-parse error, file I/O, etc.) — surface to
    // the uploader's catch for a structured error response.
    throw new Error(`CSV stream parsing failed: ${err instanceof Error ? err.message : String(err)}`);
  }

  if (result.rowCount === 0) return { columns: [], rowCount: 0 };

  // Dedup repeated header names so duplicates don't collide silently. The
  // legacy logic ran on the raw header row; here we run it on the keys
  // observed in the FIRST sampled row (csv-parse columns:true uses the
  // first DATA row's header line as the key source, so subsequent rows
  // all share the same key set).
  const seen = new Map<string, number>();
  const headerNameMap = new Map<string, string>(); // raw → normalized+deduped
  for (const rawName of result.allColumnNames) {
    const base = normalizeColumnName(rawName) || `column_${headerNameMap.size + 1}`;
    const count = seen.get(base) || 0;
    seen.set(base, count + 1);
    headerNameMap.set(rawName, count === 0 ? base : `${base}_${count}`);
  }

  const columns: ParsedColumn[] = result.allColumnNames.map((rawName) => {
    const name = headerNameMap.get(rawName) || rawName;
    // Extract values from the reservoir sample (already type-coerced by
    // csv-parse via legacyCoerce). Missing keys → null.
    const reservoirValues = result.sample.map((row) => {
      const v = row[rawName];
      return v === undefined ? null : v;
    });
    const samples = sampleColumnValues(reservoirValues);
    const type = inferType(samples);
    return { name, type, samples };
  });

  return { columns, rowCount: result.rowCount };
}

/**
 * Parse a JSON file and extract schema + sample values.
 *
 * Phase 2 (2026-06-08): streaming + reservoir sampling.
 *
 * Pre-fix: JSON.parse(buffer.toString('utf-8')) built the full object
 * graph in memory — for a 50MB JSON file with 1M nested rows the heap
 * peak was 100-200MB just to pick 10 sample values per column.
 *
 * Post-fix: streamJsonRows yields rows one-at-a-time;
 * reservoirSampleWithColumnDiscovery keeps a fixed-size sample +
 * accumulates the union of all observed keys. Peak memory is bounded by
 * SCHEMA_SAMPLE_RESERVOIR_SIZE rows (~50KB for 100 typical rows), not
 * file size.
 *
 * Heterogeneous-schema correctness: the reservoir variant tracks
 * `allColumnNames` separately from the sample so rare columns that
 * appear only in late rows are still discovered, even if they're not
 * in the reservoir sample. Matches the old behavior's column-discovery
 * step (`rows.forEach(row => Object.keys(row).forEach(...))`).
 *
 * Shape contract preserved:
 *   - Array root: yielded rows ARE the array entries
 *   - Object root with one array value: stream-json's `pick(rowKey)`
 *     filter yields the entries of that array
 *   - Object root with no array: stream-json's parseJsonFileBuffered
 *     fallback yields [parsed] (one row = the whole object)
 *   - Scalar root: empty stream → 0 rows, 0 columns
 */
const SCHEMA_SAMPLE_RESERVOIR_SIZE = 100;

async function parseJsonSchema(filePath: string): Promise<{ columns: ParsedColumn[]; rowCount: number }> {
  const { sample, allColumnNames, rowCount } = await reservoirSampleWithColumnDiscovery(
    streamJsonRows<Record<string, unknown>>(filePath),
    SCHEMA_SAMPLE_RESERVOIR_SIZE,
  );

  if (rowCount === 0) return { columns: [], rowCount: 0 };

  const columns: ParsedColumn[] = allColumnNames.map((rawName) => {
    const name = normalizeColumnName(rawName);
    // Extract values from the reservoir sample. Missing keys → null. The
    // sample is uniform random over the stream, so per-column null rate
    // approximates the file's true null rate.
    const reservoirValues = sample.map((row) => row[rawName] ?? null);
    const samples = sampleColumnValues(reservoirValues);
    const type = inferType(samples);
    return { name, type, samples };
  });

  return { columns, rowCount };
}

/**
 * Find the header row in a 2D array of cell values.
 * Walks down rows looking for a row that "looks like a real table header":
 *   - At least 4 non-empty cells (skips title rows + button-label rows like
 *     "Add Inventory" / "Edit Inventory" that only fill 1-2 cells)
 *   - At least 25% of the row's width is non-empty (skips sparse layout rows)
 *   - Cells are short labels, not long instructional text (>200 chars = paragraph,
 *     skip it — that's a description not a column name)
 *   - Has data BELOW it (at least one row with non-empty cells)
 *
 * Returns -1 if no header-like row is found.
 */
function findHeaderRow(rows: Array<Array<unknown>>): number {
  if (rows.length < 2) return -1;
  const maxWidth = Math.max(...rows.map(r => (r || []).length), 1);

  for (let i = 0; i < rows.length - 1; i++) {
    const row = rows[i] || [];
    const nonEmpty = row.filter(c => c !== null && c !== undefined && String(c).trim() !== '');
    if (nonEmpty.length < 4) continue;
    if (nonEmpty.length / maxWidth < 0.25) continue;

    // Skip rows containing long-text cells (likely instructional paragraphs)
    const hasLongText = nonEmpty.some(c => String(c).length > 200);
    if (hasLongText) continue;

    // Confirm there's data BELOW this row
    const nextRow = rows[i + 1] || [];
    const nextNonEmpty = nextRow.filter(c => c !== null && c !== undefined && String(c).trim() !== '');
    if (nextNonEmpty.length === 0) continue;

    return i;
  }
  return -1;
}

/**
 * Score how "tabular" a sheet is — used to pick the best sheet in a multi-tab
 * Excel file when the first sheet is something other than the data table
 * (e.g. instructions, cover page, summary).
 *
 * Higher score = more likely to be the real data sheet.
 */
function scoreSheetForDataLikelihood(rows: Array<Array<unknown>>): number {
  const headerIdx = findHeaderRow(rows);
  if (headerIdx < 0) return 0;
  const header = rows[headerIdx] || [];
  const headerCells = header.filter(c => c !== null && c !== undefined && String(c).trim() !== '').length;
  const dataRows = rows.slice(headerIdx + 1)
    .filter(row => Array.isArray(row) && row.some(c => c !== null && c !== undefined && String(c).trim() !== ''))
    .length;
  // Prefer sheets with many header cells AND many data rows
  return headerCells * Math.min(dataRows, 100); // cap data-row contribution so a 50k-row mostly-empty file doesn't dominate
}

/** Sanitize a header cell into a column key. Empty → "column_<idx>". */
function cleanHeaderName(cell: unknown, idx: number): string {
  const raw = cell == null ? '' : String(cell).trim();
  if (!raw) return `column_${idx + 1}`;
  return normalizeColumnName(raw) || `column_${idx + 1}`;
}

/**
 * Parse an Excel file and extract schema + sample values.
 *
 * Primary path: when `decision` is provided (from AI #10 on the platform),
 * use it to pick the sheet, header row, and data range. This handles any
 * file structure the AI can reason about — instructions tabs, banners,
 * footers, multi-tab workbooks, etc.
 *
 * Fallback path: when no decision is provided (offline, AI failed, or
 * config missing), fall back to a heuristic that walks all sheets and
 * picks the one with the cleanest tabular structure. Less robust but
 * keeps the agent functional when disconnected.
 */
function parseExcelSchema(
  buffer: Buffer,
  decision?: TableStructureDecision | null,
): { columns: ParsedColumn[]; rowCount: number; sheets: string[]; selectedSheet?: string } {
  const XLSX = require('xlsx');
  const workbook = XLSX.read(buffer, { type: 'buffer' });
  const sheets: string[] = workbook.SheetNames || [];

  if (sheets.length === 0) return { columns: [], rowCount: 0, sheets: [] };

  // PRIMARY: AI-driven decision
  if (decision && sheets.includes(decision.selectedSheet)) {
    const ws = workbook.Sheets[decision.selectedSheet];
    const rows: unknown[][] = XLSX.utils.sheet_to_json(ws, {
      header: 1,
      defval: null,
      raw: false,
    });

    const headerCells = rows[decision.headerRowIdx] || [];
    const seen = new Map<string, number>();
    const columnNames = headerCells.map((c, i) => {
      const base = cleanHeaderName(c, i);
      const count = seen.get(base) || 0;
      seen.set(base, count + 1);
      return count === 0 ? base : `${base}_${count}`;
    });

    const dataEndExclusive = decision.dataEndRowIdx === null
      ? rows.length
      : Math.min(rows.length, decision.dataEndRowIdx + 1);
    const dataRows = rows.slice(decision.dataStartRowIdx, dataEndExclusive)
      .filter(row => Array.isArray(row) && row.some(c => c !== null && c !== undefined && String(c).trim() !== ''));

    const columns: ParsedColumn[] = columnNames.map((name, colIdx) => {
      const allValues = dataRows.map((row) => row[colIdx] ?? null);
      const samples = sampleColumnValues(allValues);
      return { name, type: inferType(samples), samples };
    });

    return { columns, rowCount: dataRows.length, sheets, selectedSheet: decision.selectedSheet };
  }

  // FALLBACK: no AI decision — score sheets heuristically
  type SheetCandidate = { name: string; rows: unknown[][]; score: number };
  const candidates: SheetCandidate[] = sheets.map(name => {
    const ws = workbook.Sheets[name];
    const rows: unknown[][] = XLSX.utils.sheet_to_json(ws, {
      header: 1,
      defval: null,
      raw: false,
    });
    return { name, rows, score: scoreSheetForDataLikelihood(rows) };
  });
  candidates.sort((a, b) => b.score - a.score);
  const best = candidates[0];

  if (!best || best.score === 0) {
    // No sheet has a clear tabular header — last-resort fall back to first sheet, row 0
    const fallbackSheet = sheets[0];
    const rows: unknown[][] = XLSX.utils.sheet_to_json(workbook.Sheets[fallbackSheet], {
      header: 1, defval: null, raw: false,
    });
    if (rows.length === 0) return { columns: [], rowCount: 0, sheets, selectedSheet: fallbackSheet };
    const headerCells = rows[0] || [];
    const seen = new Map<string, number>();
    const columnNames = headerCells.map((c, i) => {
      const base = cleanHeaderName(c, i);
      const count = seen.get(base) || 0;
      seen.set(base, count + 1);
      return count === 0 ? base : `${base}_${count}`;
    });
    const dataRows = rows.slice(1).filter(r => Array.isArray(r) && r.some(c => c !== null && c !== undefined && String(c).trim() !== ''));
    const columns: ParsedColumn[] = columnNames.map((name, colIdx) => {
      const allValues = dataRows.map((row) => row[colIdx] ?? null);
      const samples = sampleColumnValues(allValues);
      return { name, type: inferType(samples), samples };
    });
    console.log(`[parseExcelSchema/fallback] No clear tabular sheet; using first sheet "${fallbackSheet}" row 0`);
    return { columns, rowCount: dataRows.length, sheets, selectedSheet: fallbackSheet };
  }

  const headerRowIdx = findHeaderRow(best.rows);
  const effectiveHeaderIdx = headerRowIdx >= 0 ? headerRowIdx : 0;
  const headerCells = best.rows[effectiveHeaderIdx] || [];

  const seen = new Map<string, number>();
  const columnNames = headerCells.map((c, i) => {
    const base = cleanHeaderName(c, i);
    const count = seen.get(base) || 0;
    seen.set(base, count + 1);
    return count === 0 ? base : `${base}_${count}`;
  });

  const dataRows = best.rows.slice(effectiveHeaderIdx + 1)
    .filter(row => Array.isArray(row) && row.some(c => c !== null && c !== undefined && String(c).trim() !== ''));

  console.log(`[parseExcelSchema/fallback] AI unavailable; heuristic picked "${best.name}", header row ${effectiveHeaderIdx}; ${columnNames.length} columns, ${dataRows.length} data rows`);

  const columns: ParsedColumn[] = columnNames.map((name, colIdx) => {
    const allValues = dataRows.map((row) => row[colIdx] ?? null);
    const samples = sampleColumnValues(allValues);
    return { name, type: inferType(samples), samples };
  });

  return { columns, rowCount: dataRows.length, sheets, selectedSheet: best.name };
}

/**
 * Infer column type from sample values.
 */
function inferType(samples: unknown[]): string {
  const nonNull = samples.filter(s => s !== null && s !== undefined && s !== '');
  if (nonNull.length === 0) return 'string';

  const allNumbers = nonNull.every(s => typeof s === 'number');
  if (allNumbers) {
    return nonNull.every(s => Number.isInteger(s)) ? 'integer' : 'float';
  }

  const allBooleans = nonNull.every(s => typeof s === 'boolean');
  if (allBooleans) return 'boolean';

  // Check for date patterns
  const datePattern = /^\d{4}-\d{2}-\d{2}|^\d{1,2}\/\d{1,2}\/\d{2,4}/;
  if (nonNull.every(s => typeof s === 'string' && datePattern.test(s))) return 'datetime';

  return 'string';
}

/**
 * Detect file type from extension.
 */
/** The bytes of a file's head the table-structure step reads: plenty for its 30 lines and 2,000-character sample. */
export const HEAD_SAMPLE_BYTES = 1024 * 1024;

/**
 * The start of a text file, at most `maxBytes`, cut at its last line break when the file is longer (so no line is sent
 * cut short). Reads only those bytes: never the whole file.
 */
export function readHeadText(filePath: string, maxBytes: number): string {
  const fd = fs.openSync(filePath, 'r');
  try {
    const size = fs.fstatSync(fd).size;
    const len = Math.min(size, Math.max(0, maxBytes));
    const buf = Buffer.alloc(len);
    let read = 0;
    while (read < len) {
      const n = fs.readSync(fd, buf, read, len - read, read);
      if (n <= 0) break;
      read += n;
    }
    let head = buf.subarray(0, read);
    if (size > read) {
      const lastBreak = head.lastIndexOf(0x0a);
      if (lastBreak >= 0) head = head.subarray(0, lastBreak + 1);
    }
    return head.toString('utf-8');
  } finally {
    fs.closeSync(fd);
  }
}

function detectFileType(fileName: string): string {
  const ext = fileName.toLowerCase().split('.').pop();
  if (ext === 'csv' || ext === 'tsv') return 'csv';
  if (ext === 'json') return 'json';
  if (ext === 'xlsx' || ext === 'xls') return 'excel';
  return 'unknown';
}

/**
 * Upload file schema (metadata only) to the platform.
 * The full file stays on the user's machine.
 */
export async function uploadFile(
  filePath: string,
  config: AgentConfig
): Promise<UploadResult> {
  const resolved = path.resolve(filePath);

  // Check file exists
  if (!fs.existsSync(resolved)) {
    return { success: false, error: `File not found: ${resolved}` };
  }

  const stats = fs.statSync(resolved);
  const fileName = path.basename(resolved);
  const fileType = detectFileType(fileName);

  if (fileType === 'unknown') {
    return { success: false, error: `Unsupported file type: ${fileName}` };
  }

  // Only an Excel workbook is loaded whole here (the xlsx library needs the whole buffer), so only it is held to the
  // agent's load-whole line: the smaller of maxFileSize and what this process's memory can hold (load-limit.ts).
  // CSV/TSV and JSON are registered from a head sample (the table-structure step), a streamed schema read (parseCsvSchema,
  // parseJsonSchema) and a streamed hash, so a file of any size registers, and its reads are totalled by the DuckDB
  // engine or streamed. Until 2026-11-28 every file was read whole here and refused over maxFileSize, and a CSV over
  // ~512 MB failed whatever the setting said (one string of the whole file, past V8's string limit).
  if (fileType === 'excel') {
    const limit = loadWholeLimit(config?.maxFileSize);
    if (stats.size > limit) {
      return {
        success: false,
        error:
          `Excel file "${fileName}" is ${(stats.size / 1024 / 1024).toFixed(1)} MB. An Excel workbook is read whole into the ` +
          `agent's memory, and the most it can read whole is ${describeLoadWholeLimit(config?.maxFileSize)}. ` +
          `Saving the sheet as CSV lets the agent read a file of any size.`,
      };
    }
  }

  // The whole buffer only for Excel; the file's head only for CSV/TSV.
  const excelBuffer = fileType === 'excel' ? fs.readFileSync(resolved) : undefined;
  const headText = fileType === 'csv' ? readHeadText(resolved, HEAD_SAMPLE_BYTES) : undefined;

  // A content hash of the raw file bytes, streamed (never the whole file in memory): the AI #10 cache key, so
  // re-uploads of the same file content reuse the cached structure decision.
  const fileBytesHash = await computeFileHash(resolved);

  // Ask AI #10 (on the platform) how to parse this file: which sheet, which
  // header row, which delimiter. Returns null if offline or AI fails — parsers
  // fall back to heuristics.
  let structureDecision: TableStructureDecision | null = null;
  if (fileType === 'csv' || fileType === 'excel') {
    structureDecision = await getStructureDecisionFromAI(
      { excelBuffer, headText },
      fileType,
      fileName,
      fileBytesHash,
      config,
    );
  }

  let columns: ParsedColumn[];
  let rowCount: number;

  try {
    if (fileType === 'csv') {
      // Phase 2b (2026-06-08): CSV streams through csv-parse + reservoir-sample (mirrors the JSON path); the file is
      // never held whole (since 2026-11-28 not even for the structure step or the hash).
      const result = await parseCsvSchema(resolved, structureDecision);
      columns = result.columns;
      rowCount = result.rowCount;
    } else if (fileType === 'json') {
      // Phase 2 (2026-06-08): JSON uses streamJsonRows + reservoir sampling, so peak memory is bounded by the reservoir
      // size, not the file size.
      const result = await parseJsonSchema(resolved);
      columns = result.columns;
      rowCount = result.rowCount;
    } else if (fileType === 'excel') {
      const result = parseExcelSchema(excelBuffer!, structureDecision);
      columns = result.columns;
      rowCount = result.rowCount;
    } else {
      return { success: false, error: `Unsupported file type: ${fileType}` };
    }
  } catch (err) {
    return { success: false, error: `Failed to parse file: ${err instanceof Error ? err.message : err}` };
  }

  if (columns.length === 0) {
    return { success: false, error: 'No columns found in file' };
  }

  // Compute two hashes for change detection:
  // 1. Schema hash (columns + types) — triggers AI re-mapping when columns change
  // 2. Content hash (schema + row count + file size) — triggers metadata update for new rows
  const schemaFingerprint = columns.map(c => `${c.name}:${c.type}`).join('|');
  const schemaHash = crypto.createHash('sha256').update(schemaFingerprint).digest('hex');
  const contentFingerprint = `${schemaFingerprint}|rows:${rowCount}|size:${stats.size}`;
  const contentHash = crypto.createHash('sha256').update(contentFingerprint).digest('hex');

  // Check local state
  const existing = getFileState(resolved);
  const schemaChanged = !existing || existing.hash !== schemaHash;
  const contentChanged = !existing || (existing as any).contentHash !== contentHash;

  if (!schemaChanged && !contentChanged) {
    // Verify the server connection still exists before skipping.
    // If the user deleted the connection from univintel.com, we need to re-sync.
    if (existing?.connectionId && config.platformUrl && config.apiKey) {
      try {
        const checkRes = await fetch(`${config.platformUrl}/api/agent/health`, {
          headers: { 'Authorization': `Bearer ${config.apiKey}` },
          signal: AbortSignal.timeout(5000),
        });
        if (checkRes.ok) {
          // Server is reachable — check if this specific connection exists
          const syncRes = await fetch(`${config.platformUrl}/api/agent/sync`, {
            method: 'POST',
            headers: { 'Authorization': `Bearer ${config.apiKey}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({ fileName, fileType, schemaHash, contentHash, agentFilePath: resolved, columns, rowCount, fileSize: stats.size }),
            signal: AbortSignal.timeout(10000),
          });
          if (syncRes.ok) {
            const syncData = await syncRes.json();
            if (syncData.unchanged) {
              return { success: true, unchanged: true, connectionId: existing.connectionId };
            }
            // Connection was recreated or schema changed on server — update local state
            recordSync(resolved, schemaHash, syncData.connectionId || null, stats.size);
            const state = loadState();
            const key = canonicalPathKey(resolved);
            if (state.files[key]) {
              (state.files[key] as any).contentHash = contentHash;
              saveState(state);
            }
            return { success: true, unchanged: false, connectionId: syncData.connectionId, isNew: syncData.isNew };
          }
        }
      } catch {
        // Server unreachable — skip silently, try again next sync
      }
    }
    return { success: true, unchanged: true, connectionId: existing?.connectionId || undefined };
  }

  // Send schema metadata (NOT the file) to the platform
  let lastError = '';
  for (let attempt = 0; attempt <= config.maxRetries; attempt++) {
    try {
      const response = await fetch(`${config.platformUrl}/api/agent/sync`, {
        method: 'POST',
        headers: {
          'Authorization': `Bearer ${config.apiKey}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          fileName,
          fileType,
          schemaHash,
          contentHash,
          schemaChanged,        // true = new columns, needs AI re-mapping
          agentFilePath: resolved,
          columns,
          rowCount,
          fileSize: stats.size,
        }),
      });

      if (response.ok) {
        const result = await response.json();

        // Record successful sync with both hashes
        recordSync(resolved, schemaHash, result.connectionId || null, stats.size);
        // Store content hash for row-change detection (extend state)
        const state = loadState();
        const key = canonicalPathKey(resolved);
        if (state.files[key]) {
          (state.files[key] as any).contentHash = contentHash;
          saveState(state);
        }

        return {
          success: true,
          unchanged: result.unchanged || false,
          connectionId: result.connectionId,
          isNew: result.isNew,
          retries: attempt,
        };
      }

      if (response.status >= 400 && response.status < 500) {
        const errorBody = await response.json().catch(() => ({ error: response.statusText }));
        return { success: false, error: errorBody.error || `HTTP ${response.status}` };
      }

      lastError = `HTTP ${response.status}: ${response.statusText}`;
    } catch (err) {
      lastError = err instanceof Error ? err.message : 'Unknown network error';
    }

    if (attempt < config.maxRetries) {
      const delay = config.retryBaseDelay * Math.pow(2, attempt);
      console.log(`  Retry ${attempt + 1}/${config.maxRetries} in ${delay}ms...`);
      await sleep(delay);
    }
  }

  return {
    success: false,
    error: `Failed after ${config.maxRetries + 1} attempts: ${lastError}`,
    retries: config.maxRetries,
  };
}

/**
 * Upload all supported files from a directory (one-time sync).
 */
/**
 * Notify the platform that a local file was deleted.
 * Deactivates the connection on the server side.
 */
export async function notifyFileDeletion(
  filePath: string,
  config: AgentConfig
): Promise<{ success: boolean; error?: string }> {
  const resolved = path.resolve(filePath);
  const existing = getFileState(resolved);
  if (!existing?.connectionId) {
    return { success: true }; // No connection to deactivate
  }

  try {
    const response = await fetch(`${config.platformUrl}/api/agent/sync`, {
      method: 'POST',
      headers: {
        'Authorization': `Bearer ${config.apiKey}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        fileName: path.basename(resolved),
        agentFilePath: resolved,
        connectionId: existing.connectionId,
        deleted: true,
      }),
    });

    if (response.ok) {
      removeFileState(resolved);
      return { success: true };
    }

    return { success: false, error: `HTTP ${response.status}` };
  } catch (err) {
    return { success: false, error: err instanceof Error ? err.message : 'Network error' };
  }
}

export async function syncDirectory(
  dirPath: string,
  config: AgentConfig,
  options?: { extensions?: string[]; recursive?: boolean }
): Promise<{ synced: number; unchanged: number; failed: number; errors: string[] }> {
  const extensions = options?.extensions || ['.csv', '.xlsx', '.xls', '.json'];
  const recursive = options?.recursive ?? true;

  const files = collectFiles(dirPath, extensions, recursive);

  let synced = 0;
  let unchanged = 0;
  let failed = 0;
  const errors: string[] = [];

  for (const file of files) {
    console.log(`Syncing: ${path.relative(dirPath, file)}`);
    const result = await uploadFile(file, config);

    if (result.success) {
      if (result.unchanged) {
        unchanged++;
      } else {
        synced++;
        console.log(`  ${result.isNew ? 'Created' : 'Updated'}: ${result.connectionId}`);
      }
    } else {
      failed++;
      errors.push(`${path.basename(file)}: ${result.error}`);
      console.error(`  Failed: ${result.error}`);
    }
  }

  return { synced, unchanged, failed, errors };
}

function collectFiles(dirPath: string, extensions: string[], recursive: boolean): string[] {
  const results: string[] = [];
  const resolved = path.resolve(dirPath);

  if (!fs.existsSync(resolved)) return results;

  const entries = fs.readdirSync(resolved, { withFileTypes: true });

  for (const entry of entries) {
    const fullPath = path.join(resolved, entry.name);
    if (entry.isDirectory() && recursive) {
      results.push(...collectFiles(fullPath, extensions, true));
    } else if (entry.isFile()) {
      const ext = path.extname(entry.name).toLowerCase();
      if (extensions.includes(ext) && !entry.name.startsWith('.') && !entry.name.startsWith('~')) {
        results.push(fullPath);
      }
    }
  }

  return results;
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}
