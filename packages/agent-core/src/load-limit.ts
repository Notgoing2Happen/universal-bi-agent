/**
 * The largest file the agent loads WHOLE into its own memory.
 *
 * Two different questions used to share one number, `maxFileSize` in ~/.universal-bi/config.json:
 *   1. "May this file be registered / read at all?" and
 *   2. "Can this file be parsed into memory in one piece without crashing the agent?"
 * Only the second is about memory, and only the paths that load a file whole ask it: an Excel workbook (the xlsx
 * library needs the whole buffer) and the raw read path (getOrLoadParsedRows, which holds every parsed row). A file
 * those paths load costs far more memory than its size: parsed rows held as JS objects measured about 27 times the
 * file's bytes (2026-11-28: a 628 MB CSV took the sidecar past its 2 GB heap and it died). So raising maxFileSize to
 * let a big file in made the agent try to hold it whole, and crash, instead of answering.
 *
 * So the line a whole-file load must stay under is the SMALLER of the setting and what this process's heap can hold:
 * heap limit / LOAD_WHOLE_MEMORY_FACTOR. Raising the setting can no longer make the agent load a file it cannot hold;
 * a file over the line is registered from its head and a streamed hash, totalled by the DuckDB engine (which reads it
 * from disk), and read raw by streaming. Registration of CSV/TSV/JSON never loads a file whole, so it has no size line.
 */
import * as v8 from 'v8';

/** Parsed rows held whole cost about 27x the file's bytes (measured 2026-11-28); 40 leaves room for the rest. */
export const LOAD_WHOLE_MEMORY_FACTOR = 40;

export const DEFAULT_MAX_FILE_SIZE = 50 * 1024 * 1024;

/** The bytes of file this process could load whole without running out of heap. Overridable for tests. */
export function heapSafeLoadBytes(): number {
  const factor = Number(process.env.AGENT_LOAD_WHOLE_MEMORY_FACTOR) || LOAD_WHOLE_MEMORY_FACTOR;
  const heapLimit = v8.getHeapStatistics().heap_size_limit;
  return Math.max(1, Math.floor(heapLimit / Math.max(1, factor)));
}

/** The line a whole-file load must stay under: the setting, or what memory allows, whichever is smaller. */
export function loadWholeLimit(configuredMaxFileSize: number | undefined | null): number {
  const configured = typeof configuredMaxFileSize === 'number' && configuredMaxFileSize > 0
    ? configuredMaxFileSize
    : DEFAULT_MAX_FILE_SIZE;
  return Math.min(configured, heapSafeLoadBytes());
}

/** Which of the two set the line, in words for an error message. */
export function describeLoadWholeLimit(configuredMaxFileSize: number | undefined | null): string {
  const limit = loadWholeLimit(configuredMaxFileSize);
  const mb = (n: number) => `${(n / 1024 / 1024).toFixed(0)} MB`;
  const configured = typeof configuredMaxFileSize === 'number' && configuredMaxFileSize > 0
    ? configuredMaxFileSize
    : DEFAULT_MAX_FILE_SIZE;
  return limit < configured
    ? `${mb(limit)}, what the agent's memory can hold for a file loaded whole (its maxFileSize setting is ${mb(configured)})`
    : `${mb(limit)} (its maxFileSize setting)`;
}
